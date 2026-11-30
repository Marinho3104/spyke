use std::net::SocketAddr;

use thiserror::Error;
use tokio::{net::TcpStream, sync::mpsc};
use tokio_util::codec::Framed;

use crate::{
    connection::{
        peer_handle::{PeerHandle, PeerHandleCommand}, peers_manager_handle::PeersManagerHandle, preamble::{PreambleError, exchange},
    }, framing::codec::Codec,
};

const PEER_HANDLE_CHANNEL_SIZE: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct PeerId(pub(crate) u16);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Role {
    Dialer,
    Acceptor,
}

pub(crate) struct Peer {
    peer_id: PeerId,
    rx: mpsc::Receiver<PeerHandleCommand>,
    peers_manager_handle: PeersManagerHandle,
    framed: Framed<TcpStream, Codec>,
    role: Role,
    minor_version: u16
}

impl PeerId {
    pub(crate) fn new(peer_id: u16) -> Self {
        Self(peer_id)
    }
}

impl Peer {
    fn create(
        peer_id: PeerId,
        peers_manager_handle: PeersManagerHandle,
        stream: TcpStream,
        role: Role,
        minor_version: u16
    ) -> (Self, PeerHandle) {
        let (handle, rx) = PeerHandle::new(PEER_HANDLE_CHANNEL_SIZE);
        (
            Self {
                peer_id,
                framed: Framed::new(stream, Codec::new()),
                rx,
                peers_manager_handle,
                role,
                minor_version
            },
            handle,
        )
    }

    pub(crate) async fn connect(
        addr: SocketAddr,
        peer_id: PeerId,
        peers_manager_handle: PeersManagerHandle,
    ) -> Result<(Self, PeerHandle), PeerError> {
        let stream = TcpStream::connect(addr).await?;
        Ok(Self::establish(peer_id, peers_manager_handle, stream, Role::Dialer).await?)
    }

    pub(crate) async fn from_accepted() -> Result<(Self, PeerHandle), PeerError> {
        todo!()
    }

    pub(crate) async fn establish(
        peer_id: PeerId,
        peers_manager_handle: PeersManagerHandle,
        mut stream: TcpStream,
        role: Role,
    ) -> Result<(Self, PeerHandle), PeerError> {
        let minor_version = exchange(&mut stream).await?;
        Ok(Self::create(peer_id, peers_manager_handle, stream, role, minor_version))
    }
}

#[derive(Debug, Error)]
pub(crate) enum PeerError {
    #[error("TcpStream error: {0}")]
    TcpStream(#[from] std::io::Error),

    #[error("Preamble error: {0}")]
    Preamble(#[from] PreambleError)
}
