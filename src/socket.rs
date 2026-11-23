use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};

use crate::error::Error;

pub const RUNTIME_SUBDIR: &str = "crownos";

fn validate_service_name(service: &str) -> Result<(), Error> {
    let ok = !service.is_empty()
        && service.len() <= 64
        && service
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_');
    if ok {
        Ok(())
    } else {
        Err(Error::InvalidServiceName(service.to_owned()))
    }
}

/// `$XDG_RUNTIME_DIR/crownos`, created 0700 if missing. The directory must
/// be owned by us; anything else is a spoofing attempt and is refused.
pub fn socket_dir() -> Result<PathBuf, Error> {
    let base = std::env::var_os("XDG_RUNTIME_DIR").ok_or(Error::RuntimeDir)?;
    let dir = PathBuf::from(base).join(RUNTIME_SUBDIR);
    ensure_dir(&dir)?;
    Ok(dir)
}

pub(crate) fn ensure_dir(dir: &Path) -> Result<(), Error> {
    match std::fs::DirBuilder::new().mode(0o700).create(dir) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(e) => return Err(Error::Io(e)),
    }
    let meta = std::fs::metadata(dir)?;
    if !meta.is_dir() || meta.uid() != rustix::process::geteuid().as_raw() {
        return Err(Error::RuntimeDir);
    }
    Ok(())
}

pub(crate) fn socket_path_in(dir: &Path, service: &str) -> Result<PathBuf, Error> {
    validate_service_name(service)?;
    Ok(dir.join(format!("{service}.sock")))
}

/// Bind a service socket with an atomic replace: bind a hidden temp name,
/// set its mode to `socket_mode`, then rename over the final path so connecting clients
/// never observe a missing or half-configured socket. Only a stale socket is
/// replaced: a path that a live server still answers is refused, so a second
/// instance cannot orphan the first.
pub(crate) fn bind_service(
    dir: &Path,
    service: &str,
    socket_mode: u32,
) -> Result<UnixListener, Error> {
    let final_path = socket_path_in(dir, service)?;
    ensure_dir(dir)?;
    if UnixStream::connect(&final_path).is_ok() {
        return Err(Error::ServiceRunning {
            service: service.to_owned(),
            path: final_path,
        });
    }
    let tmp_path = dir.join(format!(".{service}.sock.{}", std::process::id()));
    let _ = std::fs::remove_file(&tmp_path);
    let listener = UnixListener::bind(&tmp_path)?;
    std::fs::set_permissions(&tmp_path, std::fs::Permissions::from_mode(socket_mode))?;
    std::fs::rename(&tmp_path, &final_path)?;
    listener.set_nonblocking(true)?;
    Ok(listener)
}

pub(crate) fn connect(dir: &Path, service: &str) -> Result<UnixStream, Error> {
    let path = socket_path_in(dir, service)?;
    match UnixStream::connect(&path) {
        Ok(stream) => {
            stream.set_nonblocking(true)?;
            Ok(stream)
        }
        Err(e)
            if matches!(
                e.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
            ) =>
        {
            Err(Error::ServiceUnavailable {
                service: service.to_owned(),
                path,
            })
        }
        Err(e) => Err(Error::Io(e)),
    }
}

/// A socket directory for one test, removed when dropped.
#[cfg(test)]
pub(crate) struct TestDirectory(PathBuf);

#[cfg(test)]
impl std::ops::Deref for TestDirectory {
    type Target = PathBuf;

    fn deref(&self) -> &PathBuf {
        &self.0
    }
}

#[cfg(test)]
impl AsRef<Path> for TestDirectory {
    fn as_ref(&self) -> &Path {
        &self.0
    }
}

#[cfg(test)]
impl Drop for TestDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[cfg(test)]
pub(crate) fn test_dir() -> TestDirectory {
    use std::sync::atomic::{AtomicU32, Ordering};
    static COUNTER: AtomicU32 = AtomicU32::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("crownos-ipc-test-{}-{n}", std::process::id()));
    ensure_dir(&dir).expect("test dir");
    TestDirectory(dir)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_bad_service_names() {
        for bad in [
            "",
            "UPPER",
            "with/slash",
            "with.dot",
            "a b",
            &"x".repeat(65),
        ] {
            assert!(matches!(
                validate_service_name(bad),
                Err(Error::InvalidServiceName(_))
            ));
        }
        assert!(validate_service_name("crown-pad_2").is_ok());
    }

    #[test]
    fn dir_and_socket_permissions() {
        let dir = test_dir();
        let _listener = bind_service(&dir, "permtest", 0o600).expect("bind");
        let dir_mode = std::fs::metadata(&dir)
            .expect("dir meta")
            .permissions()
            .mode();
        assert_eq!(dir_mode & 0o777, 0o700);
        let sock_mode = std::fs::metadata(dir.join("permtest.sock"))
            .expect("sock meta")
            .permissions()
            .mode();
        assert_eq!(sock_mode & 0o777, 0o600);
    }

    #[test]
    fn a_world_writable_socket_mode_is_applied() {
        let dir = test_dir();
        let _listener = bind_service(&dir, "public", 0o666).expect("bind");
        let sock_mode = std::fs::metadata(dir.join("public.sock"))
            .expect("sock meta")
            .permissions()
            .mode();
        assert_eq!(sock_mode & 0o777, 0o666);
    }

    #[test]
    fn a_live_service_keeps_its_socket() {
        let dir = test_dir();
        let first = bind_service(&dir, "live", 0o600).expect("first bind");
        assert!(matches!(
            bind_service(&dir, "live", 0o600),
            Err(Error::ServiceRunning { .. })
        ));
        connect(&dir, "live").expect("connect after refused rebind");
        first.set_nonblocking(false).expect("blocking accept");
        first.accept().expect("probe connection");
        first
            .accept()
            .expect("first listener still gets new connections");
    }

    #[test]
    fn a_stale_socket_is_replaced() {
        let dir = test_dir();
        drop(bind_service(&dir, "stale", 0o600).expect("first bind"));
        assert!(matches!(
            connect(&dir, "stale"),
            Err(Error::ServiceUnavailable { .. })
        ));
        let second = bind_service(&dir, "stale", 0o600).expect("rebind over a stale socket");
        let stream = connect(&dir, "stale").expect("connect after replace");
        second.set_nonblocking(false).expect("blocking accept");
        second.accept().expect("second listener got the connection");
        drop(stream);
    }

    #[test]
    fn connect_to_missing_service_fails_cleanly() {
        let dir = test_dir();
        assert!(matches!(
            connect(&dir, "ghost"),
            Err(Error::ServiceUnavailable { .. })
        ));
    }
}
