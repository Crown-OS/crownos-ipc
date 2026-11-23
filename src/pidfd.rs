//! Process file descriptors of socket peers: the kernel names the process,
//! so a reused pid cannot pass for it.

use std::io;
use std::mem::size_of;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd};

use rustix::process::{Pid, PidfdFlags, pidfd_open};

/// `SCM_PIDFD` from `linux/socket.h`; libc does not define it yet.
pub(crate) const SCM_PIDFD: libc::c_int = 4;
const PIDFS_MAGIC: u64 = 0x5049_4446;

/// The pidfd of the process that connected `socket`. Kernels before 6.5 do
/// not know `SO_PEERPIDFD`; there the pid from `SO_PEERCRED` is opened instead.
pub(crate) fn peer_pidfd(socket: BorrowedFd<'_>, pid: Option<Pid>) -> io::Result<OwnedFd> {
    let mut raw: libc::c_int = -1;
    let mut length = size_of::<libc::c_int>() as libc::socklen_t;
    // SAFETY: `raw` and `length` are valid for writes and describe a c_int.
    let status = unsafe {
        libc::getsockopt(
            socket.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_PEERPIDFD,
            (&raw mut raw).cast(),
            &mut length,
        )
    };
    if status == 0 {
        if raw < 0 {
            return Err(io::Error::from(io::ErrorKind::NotFound));
        }
        // SAFETY: the kernel installed `raw` for this process and nothing else owns it.
        return Ok(unsafe { OwnedFd::from_raw_fd(raw) });
    }
    let error = io::Error::last_os_error();
    if error.raw_os_error() != Some(libc::ENOPROTOOPT) {
        return Err(error);
    }
    let pid = pid.ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))?;
    Ok(pidfd_open(pid, PidfdFlags::empty())?)
}

/// Asks the kernel to attach the sender's pidfd to every message read from
/// `socket`, and from each socket a listener accepts.
pub(crate) fn enable_pidfd_passing(socket: BorrowedFd<'_>) -> io::Result<()> {
    let enabled: libc::c_int = 1;
    // SAFETY: `enabled` is a valid c_int for reads of the given length.
    let status = unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_PASSPIDFD,
            (&raw const enabled).cast(),
            size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    if status == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// Which process a pidfd refers to. On pidfs (Linux 6.9 and later) each
/// process has its own inode, which stays valid after the process exits.
/// Older kernels share one inode for all pidfds, so they have no identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ProcessIdentity {
    device: u64,
    inode: u64,
}

impl ProcessIdentity {
    pub(crate) fn of(pidfd: impl AsFd) -> io::Result<Self> {
        let pidfd = pidfd.as_fd();
        if rustix::fs::fstatfs(pidfd)?.f_type as u64 != PIDFS_MAGIC {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "pidfds are not on pidfs (Linux 6.9 or later)",
            ));
        }
        let stat = rustix::fs::fstat(pidfd)?;
        Ok(Self {
            device: stat.st_dev,
            inode: stat.st_ino,
        })
    }

    /// The identity of this process, which also tells that the kernel has pidfs.
    pub(crate) fn of_this_process() -> io::Result<Self> {
        Self::of(pidfd_open(rustix::process::getpid(), PidfdFlags::empty())?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::net::UnixStream;

    #[test]
    fn the_peer_pidfd_names_this_process() -> io::Result<()> {
        let (first, _second) = UnixStream::pair()?;
        let pidfd = peer_pidfd(first.as_fd(), None)?;
        assert_eq!(
            ProcessIdentity::of(&pidfd)?,
            ProcessIdentity::of_this_process()?
        );
        Ok(())
    }

    #[test]
    fn the_parent_process_has_another_identity() -> io::Result<()> {
        let parent = rustix::process::getppid().ok_or(io::ErrorKind::NotFound)?;
        let theirs = ProcessIdentity::of(pidfd_open(parent, PidfdFlags::empty())?)?;
        assert_ne!(theirs, ProcessIdentity::of_this_process()?);
        Ok(())
    }
}
