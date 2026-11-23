//! Process file descriptors of socket peers: the kernel names the process,
//! so a reused pid cannot pass for it.

use std::io;
use std::mem::size_of;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd};

use rustix::process::{Pid, PidfdFlags, pidfd_open};

pub(crate) const SO_PASSPIDFD: libc::c_int = 76;
pub(crate) const SO_PEERPIDFD: libc::c_int = 77;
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
            SO_PEERPIDFD,
            (&raw mut raw).cast(),
            &mut length,
        )
    };
    if status == 0 && raw >= 0 {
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
            SO_PASSPIDFD,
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

/// Which process a pidfd refers to, in a form two pidfds can be compared by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProcessIdentity {
    /// On pidfs (Linux 6.9 and later) each process has its own inode, which
    /// stays valid after the process exits.
    PidfsInode { device: u64, inode: u64 },
    /// Older kernels share one anonymous inode for all pidfds, so the pid in
    /// `fdinfo` is used. It reads -1 after the process exits.
    Pid(i32),
}

impl ProcessIdentity {
    pub(crate) fn of(pidfd: impl AsFd) -> io::Result<Self> {
        let pidfd = pidfd.as_fd();
        if rustix::fs::fstatfs(pidfd)?.f_type as u64 == PIDFS_MAGIC {
            let stat = rustix::fs::fstat(pidfd)?;
            return Ok(Self::PidfsInode {
                device: stat.st_dev,
                inode: stat.st_ino,
            });
        }
        let fdinfo = std::fs::read_to_string(format!("/proc/self/fdinfo/{}", pidfd.as_raw_fd()))?;
        fdinfo
            .lines()
            .find_map(|line| line.strip_prefix("Pid:"))
            .and_then(|pid| pid.trim().parse().ok())
            .map(Self::Pid)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "pidfd fdinfo has no Pid"))
    }

    /// Whether both name the same live or exited process. A pid of zero or
    /// less names no process and never matches.
    pub(crate) fn is_same_process(self, other: Self) -> bool {
        match (self, other) {
            (Self::Pid(pid), Self::Pid(other)) => pid > 0 && pid == other,
            (first, second) => first == second,
        }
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
        let own = pidfd_open(rustix::process::getpid(), PidfdFlags::empty())?;
        assert!(ProcessIdentity::of(&pidfd)?.is_same_process(ProcessIdentity::of(&own)?));
        Ok(())
    }

    #[test]
    fn another_process_has_another_identity() -> io::Result<()> {
        let mut child = std::process::Command::new("sleep").arg("5").spawn()?;
        let pid = Pid::from_raw(child.id() as i32).ok_or(io::ErrorKind::InvalidInput)?;
        let theirs = ProcessIdentity::of(pidfd_open(pid, PidfdFlags::empty())?)?;
        let ours =
            ProcessIdentity::of(pidfd_open(rustix::process::getpid(), PidfdFlags::empty())?)?;
        child.kill()?;
        child.wait()?;
        assert!(!theirs.is_same_process(ours));
        Ok(())
    }

    #[test]
    fn a_pid_of_an_exited_process_matches_nothing() {
        assert!(!ProcessIdentity::Pid(-1).is_same_process(ProcessIdentity::Pid(-1)));
        assert!(ProcessIdentity::Pid(7).is_same_process(ProcessIdentity::Pid(7)));
    }
}
