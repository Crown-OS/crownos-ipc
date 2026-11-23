use std::os::fd::{AsFd, OwnedFd};

use crate::program::PeerProgram;

/// Kernel-verified peer identity, captured once at accept time.
#[derive(Debug)]
pub struct Credentials {
    pub uid: u32,
    pub gid: u32,
    pub pid: i32,
    /// The pidfd of the process that connected. From `SO_PEERPIDFD` it
    /// always names that process. On kernels before 6.5 it comes from
    /// `pidfd_open` of `pid`, which can name a later process that reuses the
    /// pid when the peer exits before accept. `None` when neither works. Use
    /// it, not `pid`, to look up the exe or the cgroup of the peer.
    pub pidfd: Option<OwnedFd>,
    /// What the peer ran when it connected, read once at accept. `None`
    /// when it could not be read, for example because the peer turned off
    /// `PR_SET_DUMPABLE` first. Treat `None` as unidentified, never as trusted.
    pub program: Option<PeerProgram>,
}

impl Credentials {
    /// Reads the peer of a connected Unix socket, for programs that accept
    /// connections themselves, such as a Wayland compositor.
    pub fn from_socket(fd: impl AsFd) -> std::io::Result<Self> {
        let ucred = rustix::net::sockopt::socket_peercred(&fd)?;
        let pidfd = crate::pidfd::peer_pidfd(fd.as_fd(), Some(ucred.pid)).ok();
        let pid = ucred.pid.as_raw_nonzero().get();
        let program = pidfd
            .as_ref()
            .and_then(|pidfd| PeerProgram::read(pid, pidfd));
        Ok(Self {
            uid: ucred.uid.as_raw(),
            gid: ucred.gid.as_raw(),
            pid,
            pidfd,
            program,
        })
    }
}

/// Access decision made at accept, before any bytes are read.
#[derive(Default)]
pub enum Authorizer {
    /// Allow only peers with our own effective uid (the default).
    #[default]
    SameUid,
    /// Allow an explicit set of uids, plus our own.
    Uids(Vec<u32>),
    /// Allow every peer; the service authorizes each request and notify from [`Credentials`].
    AnyUser,
    /// Arbitrary predicate over the peer credentials.
    Custom(Box<dyn Fn(&Credentials) -> bool + Send + Sync>),
}

impl std::fmt::Debug for Authorizer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Authorizer::SameUid => f.write_str("SameUid"),
            Authorizer::Uids(uids) => f.debug_tuple("Uids").field(uids).finish(),
            Authorizer::AnyUser => f.write_str("AnyUser"),
            Authorizer::Custom(_) => f.write_str("Custom(..)"),
        }
    }
}

impl Authorizer {
    pub(crate) fn allows(&self, cred: &Credentials) -> bool {
        let own = rustix::process::geteuid().as_raw();
        match self {
            Authorizer::SameUid => cred.uid == own,
            Authorizer::Uids(uids) => cred.uid == own || uids.contains(&cred.uid),
            Authorizer::AnyUser => true,
            Authorizer::Custom(pred) => pred(cred),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::net::UnixStream;

    #[test]
    fn peercred_reflects_self() {
        let (a, _b) = UnixStream::pair().expect("socketpair");
        let cred = Credentials::from_socket(&a).expect("peercred");
        assert_eq!(cred.uid, rustix::process::geteuid().as_raw());
        assert_eq!(cred.pid, std::process::id() as i32);
        assert!(cred.pidfd.is_some());
        assert!(cred.program.is_some());
    }

    #[test]
    fn authorizer_decisions() {
        let (a, _b) = UnixStream::pair().expect("socketpair");
        let cred = Credentials::from_socket(&a).expect("peercred");
        assert!(Authorizer::SameUid.allows(&cred));
        assert!(Authorizer::Uids(vec![]).allows(&cred)); // own uid is implicit
        let deny_all = Authorizer::Custom(Box::new(|_| false));
        assert!(!deny_all.allows(&cred));
        let other = Credentials {
            uid: cred.uid + 1,
            gid: cred.gid,
            pid: cred.pid,
            pidfd: None,
            program: None,
        };
        assert!(!Authorizer::SameUid.allows(&other));
        assert!(Authorizer::Uids(vec![cred.uid + 1]).allows(&other));
        assert!(Authorizer::AnyUser.allows(&cred));
        assert!(Authorizer::AnyUser.allows(&other));
    }
}
