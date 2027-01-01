//! OS-level process utilities used by multiple modules.

/// Check whether a process with the given PID is still alive.
#[cfg(unix)]
pub fn pid_is_alive(pid: u32) -> bool {
    let ret = unsafe { libc::kill(pid as libc::pid_t, 0) };
    if ret == 0 {
        return true;
    }
    let err = std::io::Error::last_os_error();
    err.raw_os_error() == Some(libc::EPERM)
}

/// The signals a shutdown ends a process with: SIGTERM, SIGINT and SIGHUP, whose numbers
/// are the same on Linux and macOS.
pub const SHUTDOWN_SIGNALS: [i32; 3] = [15, 2, 1];

/// The name of a signal in [`SHUTDOWN_SIGNALS`], or `"a signal"` for any other.
pub fn signal_name(signal: i32) -> &'static str {
    match signal {
        15 => "SIGTERM",
        2 => "SIGINT",
        1 => "SIGHUP",
        _ => "a signal",
    }
}

/// The signal an agent's process died of, when it was SIGTERM, SIGINT or SIGHUP
/// ([`SHUTDOWN_SIGNALS`]). `None` for an exit with a code, and for any other signal,
/// SIGKILL included. Where there are no signals, always `None`.
pub fn shutdown_signal(status: &std::process::ExitStatus) -> Option<i32> {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        status
            .signal()
            .filter(|signal| SHUTDOWN_SIGNALS.contains(signal))
    }
    #[cfg(not(unix))]
    {
        let _ = status;
        None
    }
}

/// Whether the process group `pgid` has no process left.
#[cfg(unix)]
fn group_gone(pgid: libc::pid_t) -> bool {
    // SAFETY: signal 0 sends nothing and has no memory effects; it only checks that the
    // group exists. `pgid` is positive, so this never addresses every process.
    let ret = unsafe { libc::kill(-pgid, 0) };
    ret != 0 && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
}

/// Stop what is left of the process group `pgid` after its leader was reaped: SIGTERM,
/// up to `grace` for the group to be gone, then SIGKILL. A group already gone is left
/// alone. Unlike [`cancel_subprocess`], it waits for the group, not the leader's pid.
#[cfg(unix)]
pub fn stop_process_group(pgid: u32, grace: std::time::Duration) {
    let Some(pgid) = libc::pid_t::try_from(pgid).ok().filter(|&p| p > 1) else {
        tracing::warn!("stop_process_group: pgid {pgid} is invalid, refusing to signal it");
        return;
    };
    if group_gone(pgid) {
        return;
    }
    // SAFETY: as in `group_gone`; a negative pid addresses the process group.
    unsafe { libc::kill(-pgid, libc::SIGTERM) };
    let deadline = std::time::Instant::now() + grace;
    while std::time::Instant::now() < deadline {
        if group_gone(pgid) {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    tracing::warn!(
        "stop_process_group: group {pgid} still running {}ms after SIGTERM, sending SIGKILL",
        grace.as_millis()
    );
    // SAFETY: as above.
    unsafe { libc::kill(-pgid, libc::SIGKILL) };
}

/// Send SIGTERM to the process group of `pid`, wait up to 5 seconds for a
/// graceful exit, then escalate to SIGKILL if the process is still alive.
#[cfg(unix)]
pub fn cancel_subprocess(pid: u32) {
    cancel_subprocess_with_grace(pid, std::time::Duration::from_secs(5));
}

/// Inner implementation of [`cancel_subprocess`] with a configurable grace period.
#[cfg(unix)]
pub fn cancel_subprocess_with_grace(pid: u32, grace_period: std::time::Duration) {
    if pid == 0 || pid == 1 {
        tracing::warn!("cancel_subprocess: pid {pid} is invalid, refusing to signal process group");
        return;
    }

    let ret = unsafe { libc::kill(-(pid as libc::pid_t), libc::SIGTERM) };
    if ret != 0 {
        let err = std::io::Error::last_os_error();
        tracing::warn!("cancel_subprocess: SIGTERM to -{pid} failed: {err}");
    }

    let deadline = std::time::Instant::now() + grace_period;
    loop {
        if !pid_is_alive(pid) {
            return;
        }
        if std::time::Instant::now() >= deadline {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }

    tracing::warn!(
        "cancel_subprocess: pid {pid} still alive after {}ms, sending SIGKILL",
        grace_period.as_millis()
    );
    let ret = unsafe { libc::kill(-(pid as libc::pid_t), libc::SIGKILL) };
    if ret != 0 {
        let err = std::io::Error::last_os_error();
        tracing::warn!("cancel_subprocess: SIGKILL to -{pid} failed: {err}");
    }
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    #[test]
    fn a_death_by_sigterm_sigint_or_sighup_is_a_shutdown_signal() {
        use std::os::unix::process::ExitStatusExt;
        for signal in [libc::SIGTERM, libc::SIGINT, libc::SIGHUP] {
            let status = std::process::ExitStatus::from_raw(signal);
            assert_eq!(super::shutdown_signal(&status), Some(signal));
        }
    }

    #[cfg(unix)]
    #[test]
    fn an_exit_code_or_sigkill_is_no_shutdown_signal() {
        use std::os::unix::process::ExitStatusExt;
        // Raw wait statuses: an exit code sits in the second byte.
        for raw in [0, 1 << 8, 143 << 8, 130 << 8, libc::SIGKILL] {
            let status = std::process::ExitStatus::from_raw(raw);
            assert_eq!(super::shutdown_signal(&status), None, "raw status {raw}");
        }
    }

    #[test]
    fn cancel_subprocess_pid_zero_is_noop() {
        // pid 0 means "every process in the process group" on Unix; we must not signal it.
        super::cancel_subprocess_with_grace(0, std::time::Duration::from_millis(1));
    }

    #[test]
    fn cancel_subprocess_pid_one_is_noop() {
        // pid 1 is init; we must not signal it.
        super::cancel_subprocess_with_grace(1, std::time::Duration::from_millis(1));
    }
}
