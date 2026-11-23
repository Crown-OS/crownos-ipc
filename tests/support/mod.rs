//! A socket directory under the temporary directory, removed when dropped.

use std::ffi::OsStr;
use std::ops::Deref;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};

pub struct TestDirectory(PathBuf);

impl Deref for TestDirectory {
    type Target = PathBuf;

    fn deref(&self) -> &PathBuf {
        &self.0
    }
}

impl AsRef<OsStr> for TestDirectory {
    fn as_ref(&self) -> &OsStr {
        self.0.as_os_str()
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

pub fn test_directory(prefix: &str) -> TestDirectory {
    static COUNTER: AtomicU32 = AtomicU32::new(0);
    let index = COUNTER.fetch_add(1, Ordering::Relaxed);
    TestDirectory(std::env::temp_dir().join(format!(
        "crownos-ipc-{prefix}-{}-{index}",
        std::process::id()
    )))
}
