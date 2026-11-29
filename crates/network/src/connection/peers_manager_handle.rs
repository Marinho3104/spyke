use spyke_utils::background_service_handle::{BackgroundServiceHandle, OnSendErrorPanic};

use crate::connection::peer::PeerId;

#[derive(Debug)]
pub(crate) enum PeersManagerHandleCommand {
    PeerAuthentication {
        authenticated: bool,
        peer_id: PeerId,
    },
}

pub(crate) type PeersManagerHandle =
    BackgroundServiceHandle<PeersManagerHandleCommand, OnSendErrorPanic>;
