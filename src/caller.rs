use crate::cred::Credentials;
use crate::server::PeerId;

/// The peer a request or notify came from, as a `PeerHandler` sees it.
///
/// The credentials are the ones the kernel reported when the peer connected.
#[derive(Debug, Clone, Copy)]
pub struct Caller<'a> {
    pub peer: PeerId,
    pub credentials: &'a Credentials,
}
