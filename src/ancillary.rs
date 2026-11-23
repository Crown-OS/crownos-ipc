//! `recvmsg` with the ancillary data this crate accepts: `SCM_RIGHTS` and
//! `SCM_PIDFD`. Every descriptor the kernel installs is owned on return, so
//! none leaks, whatever the sender attached.

use std::io::{self, IoSliceMut};
use std::mem::{size_of, zeroed};
use std::os::fd::{AsRawFd, BorrowedFd, FromRawFd, OwnedFd, RawFd};

use crate::frame::MAX_FDS_PER_MSG;
use crate::pidfd::SCM_PIDFD;

/// Room for a full `SCM_RIGHTS` message and one `SCM_PIDFD`, with headers
/// and padding, in units that keep the buffer aligned for `cmsghdr`.
const CONTROL_WORDS: usize = 32;

pub(crate) struct Received {
    pub bytes: usize,
    pub fds: Vec<OwnedFd>,
    pub sender_pidfd: Option<OwnedFd>,
    /// The kernel dropped ancillary data that did not fit.
    pub truncated: bool,
}

pub(crate) fn receive(socket: BorrowedFd<'_>, buffer: &mut [u8]) -> io::Result<Received> {
    let mut control = [0u64; CONTROL_WORDS];
    let mut iov = [IoSliceMut::new(buffer)];
    // SAFETY: an all-zero msghdr is a valid empty header.
    let mut header: libc::msghdr = unsafe { zeroed() };
    header.msg_iov = iov.as_mut_ptr().cast();
    header.msg_iovlen = iov.len() as _;
    header.msg_control = control.as_mut_ptr().cast();
    header.msg_controllen = size_of::<[u64; CONTROL_WORDS]>() as _;
    // SAFETY: the header points at `iov` and `control`, which outlive the call.
    let bytes = unsafe { libc::recvmsg(socket.as_raw_fd(), &mut header, libc::MSG_CMSG_CLOEXEC) };
    if bytes < 0 {
        return Err(io::Error::last_os_error());
    }
    let mut received = Received {
        bytes: bytes as usize,
        fds: Vec::new(),
        sender_pidfd: None,
        truncated: header.msg_flags & libc::MSG_CTRUNC != 0,
    };
    // SAFETY: the kernel filled `control` up to `msg_controllen`; the CMSG
    // macros stay inside it, and each descriptor is read once and owned once.
    unsafe {
        let mut message = libc::CMSG_FIRSTHDR(&header);
        while !message.is_null() {
            let level = (*message).cmsg_level;
            let kind = (*message).cmsg_type;
            let payload = ((*message).cmsg_len as usize).saturating_sub(libc::CMSG_LEN(0) as usize);
            let data = libc::CMSG_DATA(message).cast::<RawFd>();
            let count = payload / size_of::<RawFd>();
            let owned = (0..count)
                .map(|index| data.add(index).read_unaligned())
                .filter(|raw| *raw >= 0)
                .map(|raw| OwnedFd::from_raw_fd(raw));
            match (level, kind) {
                (libc::SOL_SOCKET, libc::SCM_RIGHTS) => received.fds.extend(owned),
                (libc::SOL_SOCKET, SCM_PIDFD) => {
                    received.sender_pidfd = owned.reduce(|_, newest| newest)
                }
                _ => {}
            }
            message = libc::CMSG_NXTHDR(&header, message);
        }
    }
    if received.fds.len() > MAX_FDS_PER_MSG {
        received.truncated = true;
    }
    Ok(received)
}
