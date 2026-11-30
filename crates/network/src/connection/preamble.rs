use thiserror::Error;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

const MAGIC_NUMBER: [u8; 4] = *b"SPYK";
const MAJOR_VERSION: u16 = 1;
const MINOR_VERSION: u16 = 0;

const FULL_PREAMBLE: [u8; 8] = {
    let major = MAJOR_VERSION.to_be_bytes();
    let minor = MINOR_VERSION.to_be_bytes();
    [
        MAGIC_NUMBER[0],
        MAGIC_NUMBER[1],
        MAGIC_NUMBER[2],
        MAGIC_NUMBER[3],
        major[0],
        major[1],
        minor[0],
        minor[1],
    ]
};

#[derive(Debug, Error)]
pub(crate) enum PreambleError {
    #[error("TcpStream error: {0}")]
    TcpStream(#[from] std::io::Error),

    #[error("Unexpected magic number: {0:?}")]
    UnexpectedMagicNumber([u8; 4]),

    #[error("Incompatible major version: local {local}, remote {remote}")]
    IncompatibleMajorVersion { local: u16, remote: u16 },
}

pub(crate) async fn exchange(stream: &mut TcpStream) -> Result<u16, PreambleError> {
    stream.write_all(&FULL_PREAMBLE).await?;

    let mut peer_magic_number = [0; 4];
    stream.read_exact(&mut peer_magic_number).await?;
    if peer_magic_number != MAGIC_NUMBER {
        return Err(PreambleError::UnexpectedMagicNumber(peer_magic_number));
    }

    let peer_major_version = stream.read_u16().await?;
    if peer_major_version != MAJOR_VERSION {
        return Err(PreambleError::IncompatibleMajorVersion {
            local: MAJOR_VERSION,
            remote: peer_major_version,
        });
    }

    let peer_minor_version = stream.read_u16().await?;

    Ok(MINOR_VERSION.min(peer_minor_version))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    async fn connected_pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (dialer, accepted) = tokio::join!(TcpStream::connect(addr), listener.accept());
        (dialer.unwrap(), accepted.unwrap().0)
    }

    fn preamble(magic_number: [u8; 4], major: u16, minor: u16) -> Vec<u8> {
        let mut bytes = magic_number.to_vec();
        bytes.extend_from_slice(&major.to_be_bytes());
        bytes.extend_from_slice(&minor.to_be_bytes());
        bytes
    }

    #[test]
    fn full_preamble_layout() {
        assert_eq!(FULL_PREAMBLE, *b"SPYK\x00\x01\x00\x00");
    }

    #[tokio::test]
    async fn both_sides_agree() {
        let (mut dialer, mut accepted) = connected_pair().await;
        let (dialer_result, accepted_result) =
            tokio::join!(exchange(&mut dialer), exchange(&mut accepted));
        assert_eq!(dialer_result.unwrap(), MINOR_VERSION);
        assert_eq!(accepted_result.unwrap(), MINOR_VERSION);
    }

    #[tokio::test]
    async fn sends_full_preamble() {
        let (mut dialer, mut accepted) = connected_pair().await;
        dialer.write_all(&FULL_PREAMBLE).await.unwrap();

        exchange(&mut accepted).await.unwrap();

        let mut received = [0; 8];
        dialer.read_exact(&mut received).await.unwrap();
        assert_eq!(received, FULL_PREAMBLE);
    }

    #[tokio::test]
    async fn picks_lowest_minor() {
        let (mut dialer, mut accepted) = connected_pair().await;
        dialer
            .write_all(&preamble(MAGIC_NUMBER, MAJOR_VERSION, MINOR_VERSION + 1))
            .await
            .unwrap();

        assert_eq!(exchange(&mut accepted).await.unwrap(), MINOR_VERSION);
    }

    #[tokio::test]
    async fn unexpected_magic_number() {
        let (mut dialer, mut accepted) = connected_pair().await;
        dialer
            .write_all(&preamble(*b"TEST", MAJOR_VERSION, MINOR_VERSION))
            .await
            .unwrap();

        assert!(matches!(
            exchange(&mut accepted).await,
            Err(PreambleError::UnexpectedMagicNumber(magic_number)) if magic_number == *b"TEST"
        ));
    }

    #[tokio::test]
    async fn incompatible_major_version() {
        let (mut dialer, mut accepted) = connected_pair().await;
        dialer
            .write_all(&preamble(MAGIC_NUMBER, MAJOR_VERSION + 1, MINOR_VERSION))
            .await
            .unwrap();

        assert!(matches!(
            exchange(&mut accepted).await,
            Err(PreambleError::IncompatibleMajorVersion { local, remote })
                if local == MAJOR_VERSION && remote == MAJOR_VERSION + 1
        ));
    }

    #[tokio::test]
    async fn remote_closes_early() {
        let (mut dialer, mut accepted) = connected_pair().await;
        dialer.write_all(&MAGIC_NUMBER).await.unwrap();
        dialer.shutdown().await.unwrap();

        assert!(matches!(
            exchange(&mut accepted).await,
            Err(PreambleError::TcpStream(error)) if error.kind() == std::io::ErrorKind::UnexpectedEof
        ));
    }

    #[tokio::test]
    async fn reads_only_the_preamble() {
        let (mut dialer, mut accepted) = connected_pair().await;
        let mut sent = FULL_PREAMBLE.to_vec();
        sent.extend_from_slice(b"next");
        dialer.write_all(&sent).await.unwrap();

        exchange(&mut accepted).await.unwrap();

        let mut rest = [0; 4];
        accepted.read_exact(&mut rest).await.unwrap();
        assert_eq!(&rest, b"next");
    }
}
