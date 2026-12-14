//! Post-`fork`, zero-allocation `pre_exec` descriptor sweep.
//!
//! Installing [`prepare_child_descriptors`] on a [`Command`] marks every open descriptor above
//! `STDERR_FILENO` close-on-exec between `fork` and `exec`, using only async-signal-safe system
//! calls and preallocated memory:
//!
//! - macOS enumerates open descriptors via `proc_pidinfo(PROC_PIDLISTFDS)` into a preallocated
//!   buffer bounded by [`SUPERVISOR_FD_CEILING`], then marks each non-stdio descriptor
//!   `FD_CLOEXEC`.
//! - Linux invokes `SYS_close_range(3, u32::MAX, CLOSE_RANGE_CLOEXEC)` and falls back on
//!   `ENOSYS` / `EINVAL` to a bounded `fcntl(FD_CLOEXEC)` sweep up to `RLIMIT_NOFILE`.

use std::io;
use std::process::Command;

#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "macos")]
mod macos;

#[cfg(target_os = "linux")]
use linux as platform;
#[cfg(target_os = "macos")]
use macos as platform;

/// Fixed sentinel errno returned from the `pre_exec` hook when descriptor preparation fails, so
/// callers can distinguish descriptor-sweep failures from `exec` failures without allocating in
/// the forked child.
pub const DESCRIPTOR_PREPARATION_ERRNO: libc::c_int = libc::EOWNERDEAD;

/// Maximum open descriptor count supported by the preallocated macOS buffer and Linux fallback
/// loop.
pub const SUPERVISOR_FD_CEILING: usize = 4_096;

/// Returns `true` when `error` is the fixed errno emitted by [`prepare_child_descriptors`]'s
/// `pre_exec` hook.
#[must_use]
pub fn is_descriptor_preparation_error(error: &io::Error) -> bool {
    error.raw_os_error() == Some(DESCRIPTOR_PREPARATION_ERRNO)
}

/// Install a post-`fork` `pre_exec` hook on `command` that marks every non-stdio descriptor
/// close-on-exec without allocating in the child.
///
/// # Errors
///
/// On Linux, returns an error if querying `RLIMIT_NOFILE` fails before spawning.
pub fn prepare_child_descriptors(command: &mut Command) -> io::Result<()> {
    platform::prepare_child_descriptors(command)
}

pub(crate) fn mark_descriptor_close_on_exec_with<Fcntl, LastError>(
    descriptor: libc::c_int,
    mut fcntl: Fcntl,
    last_error: LastError,
) -> io::Result<()>
where
    Fcntl: FnMut(libc::c_int, libc::c_int, libc::c_int) -> libc::c_int,
    LastError: Fn() -> io::Error,
{
    let flags = fcntl(descriptor, libc::F_GETFD, 0);
    if flags == -1 {
        let error = last_error();
        if error.raw_os_error() == Some(libc::EBADF) {
            return Ok(());
        }
        return Err(error);
    }
    if flags & libc::FD_CLOEXEC == 0 {
        let result = fcntl(descriptor, libc::F_SETFD, flags | libc::FD_CLOEXEC);
        if result == -1 {
            return Err(last_error());
        }
    }
    Ok(())
}

pub(crate) fn mark_descriptor_close_on_exec(descriptor: libc::c_int) -> io::Result<()> {
    mark_descriptor_close_on_exec_with(
        descriptor,
        |descriptor, command, argument| {
            // SAFETY: fcntl accepts any integer descriptor; invalid descriptors report EBADF.
            unsafe { libc::fcntl(descriptor, command, argument) }
        },
        io::Error::last_os_error,
    )
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::fs;
    use std::os::fd::AsRawFd as _;

    use super::*;
    use crate::fork_lock::Run as _;

    #[test]
    fn descriptor_cloexec_preserves_existing_flags() {
        let descriptor = 17;
        let original_flags = 0b1010;
        let invocations = RefCell::new(Vec::new());

        mark_descriptor_close_on_exec_with(
            descriptor,
            |actual_descriptor, command, argument| {
                invocations
                    .borrow_mut()
                    .push((actual_descriptor, command, argument));
                if command == libc::F_GETFD {
                    original_flags
                } else {
                    0
                }
            },
            || panic!("successful fcntl calls must not read errno"),
        )
        .unwrap();

        assert_eq!(
            invocations.into_inner(),
            vec![
                (descriptor, libc::F_GETFD, 0),
                (descriptor, libc::F_SETFD, original_flags | libc::FD_CLOEXEC)
            ]
        );
    }

    #[test]
    fn descriptor_cloexec_skips_an_already_marked_descriptor() {
        let invocations = Cell::new(0);

        mark_descriptor_close_on_exec_with(
            17,
            |_, command, _| {
                invocations.set(invocations.get() + 1);
                assert_eq!(command, libc::F_GETFD);
                0b1010 | libc::FD_CLOEXEC
            },
            || panic!("successful fcntl calls must not read errno"),
        )
        .unwrap();

        assert_eq!(invocations.get(), 1);
    }

    #[test]
    fn descriptor_cloexec_handles_closed_descriptors_and_propagates_errors() {
        mark_descriptor_close_on_exec(-1).unwrap();
        mark_descriptor_close_on_exec_with(
            17,
            |_, _, _| -1,
            || io::Error::from_raw_os_error(libc::EBADF),
        )
        .unwrap();

        let get_error = mark_descriptor_close_on_exec_with(
            17,
            |_, _, _| -1,
            || io::Error::from_raw_os_error(libc::EIO),
        )
        .unwrap_err();
        assert_eq!(get_error.raw_os_error(), Some(libc::EIO));

        let invocation = Cell::new(0_u8);
        let set_error = mark_descriptor_close_on_exec_with(
            17,
            |_, _, _| {
                let current = invocation.get();
                invocation.set(current + 1);
                if current == 0 { 0 } else { -1 }
            },
            || io::Error::from_raw_os_error(libc::EPERM),
        )
        .unwrap_err();
        assert_eq!(set_error.raw_os_error(), Some(libc::EPERM));
        assert_eq!(invocation.get(), 2);
    }

    #[test]
    fn prepared_child_does_not_inherit_non_stdio_descriptors() {
        let file = fs::File::open("/dev/null").unwrap();
        let descriptor = file.as_raw_fd();
        let original = unsafe { libc::fcntl(descriptor, libc::F_GETFD) };
        assert_ne!(original, -1);
        assert_ne!(
            unsafe { libc::fcntl(descriptor, libc::F_SETFD, original & !libc::FD_CLOEXEC) },
            -1
        );

        let mut command = Command::new("/bin/sh");
        command.args(["-c", &format!("test ! -e /dev/fd/{descriptor}")]);
        prepare_child_descriptors(&mut command).unwrap();
        let status = command.status_locked().unwrap();

        assert_ne!(
            unsafe { libc::fcntl(descriptor, libc::F_SETFD, original) },
            -1
        );
        assert!(status.success());
    }

    #[test]
    fn descriptor_preparation_error_classification_matches_only_sentinel() {
        assert!(is_descriptor_preparation_error(
            &io::Error::from_raw_os_error(DESCRIPTOR_PREPARATION_ERRNO)
        ));
        assert!(!is_descriptor_preparation_error(
            &io::Error::from_raw_os_error(libc::ENOENT)
        ));
    }
}
