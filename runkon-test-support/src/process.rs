//! Helpers for tests that start a process and check later that it is gone.

use std::path::Path;
use std::time::{Duration, Instant};

/// The pid a script wrote to `file`, once it is there in full.
pub fn read_pid(file: &Path) -> Option<i32> {
    std::fs::read_to_string(file).ok()?.trim().parse().ok()
}

/// Wait up to 10 s for a script to write its pid to `file`, and return it.
///
/// # Panics
/// When no pid is there within 10 s.
pub fn wait_for_pid(file: &Path) -> i32 {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(pid) = read_pid(file) {
            return pid;
        }
        assert!(Instant::now() < deadline, "the script never wrote its pid");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Whether `pid` (a negative one: a process group) is gone. A killed orphan stays a zombie
/// until init reaps it, so this waits up to 2 s.
pub fn gone_soon(pid: i32) -> bool {
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        // SAFETY: signal 0 only checks that the process or group exists.
        let gone = unsafe { libc::kill(pid, 0) } != 0
            && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH);
        if gone {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}
