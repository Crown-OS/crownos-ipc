//! What the peer process runs, read once when it connects.
//!
//! `/proc/<pid>/exe` and `/proc/<pid>/cwd` cannot be read once a process
//! turns off `PR_SET_DUMPABLE`, so they are read at accept and never again.
//! A daemon that drops dumpable must connect first.

use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::fs::MetadataExt;
use std::path::PathBuf;

/// The program behind a connection, as it was at accept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerProgram {
    /// The executable, when the file at this path is the one the process
    /// runs (same device and inode).
    pub executable: PathBuf,
    /// The command line, the program name first.
    pub arguments: Vec<String>,
    /// The working directory, to resolve a relative script path. `None` when
    /// it could not be read.
    pub working_directory: Option<PathBuf>,
}

impl PeerProgram {
    /// Reads the program of `pid`. `None` when anything cannot be read, the
    /// file at the path is not the running one, or `pidfd` no longer names
    /// `pid` after the reads.
    pub(crate) fn read(pid: i32, pidfd: &OwnedFd) -> Option<Self> {
        let proc_exe = format!("/proc/{pid}/exe");
        let executable = std::fs::read_link(&proc_exe).ok()?;
        let running = std::fs::metadata(&proc_exe).ok()?;
        let on_disk = std::fs::metadata(&executable).ok()?;
        if (running.dev(), running.ino()) != (on_disk.dev(), on_disk.ino()) {
            return None;
        }
        let command_line = std::fs::read(format!("/proc/{pid}/cmdline")).ok()?;
        let arguments = command_line
            .split(|byte| *byte == 0)
            .filter(|argument| !argument.is_empty())
            .map(|argument| String::from_utf8_lossy(argument).into_owned())
            .collect();
        let working_directory = std::fs::read_link(format!("/proc/{pid}/cwd")).ok();
        pidfd_names_pid(pidfd, pid).then_some(Self {
            executable,
            arguments,
            working_directory,
        })
    }
}

/// Whether `pidfd` names the live process `pid`: the process that the pidfd
/// was opened for still runs.
pub fn pidfd_names_pid(pidfd: &OwnedFd, pid: i32) -> bool {
    std::fs::read_to_string(format!("/proc/self/fdinfo/{}", pidfd.as_raw_fd()))
        .ok()
        .and_then(|fdinfo| {
            fdinfo
                .lines()
                .find_map(|line| line.strip_prefix("Pid:"))
                .and_then(|text| text.trim().parse::<i32>().ok())
        })
        .is_some_and(|named| named > 0 && named == pid)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustix::process::{PidfdFlags, getpid, pidfd_open};

    #[test]
    fn this_process_reads_as_the_running_test() -> std::io::Result<()> {
        let pidfd = pidfd_open(getpid(), PidfdFlags::empty())?;
        let pid = getpid().as_raw_nonzero().get();
        let program = PeerProgram::read(pid, &pidfd).ok_or(std::io::ErrorKind::NotFound)?;
        assert_eq!(program.executable, std::env::current_exe()?);
        assert!(!program.arguments.is_empty());
        assert_eq!(program.working_directory, Some(std::env::current_dir()?));
        Ok(())
    }

    #[test]
    fn a_pidfd_of_another_process_does_not_vouch() -> std::io::Result<()> {
        let pidfd = pidfd_open(getpid(), PidfdFlags::empty())?;
        let other_pid = getpid().as_raw_nonzero().get() + 1;
        assert!(PeerProgram::read(other_pid, &pidfd).is_none());
        Ok(())
    }
}
