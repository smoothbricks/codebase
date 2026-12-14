use std::io;
use std::os::unix::process::CommandExt as _;
use std::process::Command;

use super::{DESCRIPTOR_PREPARATION_ERRNO, SUPERVISOR_FD_CEILING, mark_descriptor_close_on_exec};

pub(super) fn validate_fd_listing_size(bytes: libc::c_int, capacity: usize) -> io::Result<usize> {
    if bytes < 0 {
        return Err(io::Error::last_os_error());
    }
    let bytes = bytes as usize;
    if bytes > capacity || !bytes.is_multiple_of(std::mem::size_of::<libc::proc_fdinfo>()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "open descriptor listing exceeds the supervisor FD ceiling",
        ));
    }
    Ok(bytes / std::mem::size_of::<libc::proc_fdinfo>())
}

pub(super) fn mark_macos_non_stdio_close_on_exec(
    descriptors: &mut [std::mem::MaybeUninit<libc::proc_fdinfo>],
) -> io::Result<()> {
    let capacity = std::mem::size_of_val(descriptors);
    // SAFETY: a null output buffer with size zero is the documented size-query form.
    let required = unsafe {
        libc::proc_pidinfo(
            libc::getpid(),
            libc::PROC_PIDLISTFDS,
            0,
            std::ptr::null_mut(),
            0,
        )
    };
    validate_fd_listing_size(required, capacity)?;
    // SAFETY: `descriptors` provides `capacity` writable bytes and proc_pidinfo cannot exceed the
    // supplied byte count; the returned initialized prefix is validated below.
    let bytes = unsafe {
        libc::proc_pidinfo(
            libc::getpid(),
            libc::PROC_PIDLISTFDS,
            0,
            descriptors.as_mut_ptr().cast(),
            capacity as libc::c_int,
        )
    };
    let count = validate_fd_listing_size(bytes, capacity)?;
    for descriptor in &descriptors[..count] {
        // SAFETY: `validate_fd_listing_size` proved this entry lies in the initialized byte prefix.
        let descriptor = unsafe { descriptor.assume_init_ref() }.proc_fd;
        if descriptor > libc::STDERR_FILENO {
            mark_descriptor_close_on_exec(descriptor)?;
        }
    }
    Ok(())
}

pub(super) fn prepare_child_descriptors(command: &mut Command) -> io::Result<()> {
    let mut descriptors = Box::<[libc::proc_fdinfo]>::new_uninit_slice(SUPERVISOR_FD_CEILING);

    // SAFETY: the closure owns its preallocated buffer and invokes only libc descriptor operations
    // between fork and exec; every failure is returned as a fixed errno.
    unsafe {
        command.pre_exec(move || {
            mark_macos_non_stdio_close_on_exec(&mut descriptors)
                .map_err(|_| io::Error::from_raw_os_error(DESCRIPTOR_PREPARATION_ERRNO))
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::os::fd::AsRawFd as _;

    use super::*;

    #[test]
    fn descriptor_listing_accepts_low_and_high_bounds() {
        let entry_size = std::mem::size_of::<libc::proc_fdinfo>();
        let capacity = 2 * entry_size;

        assert_eq!(validate_fd_listing_size(0, capacity).unwrap(), 0);
        assert_eq!(
            validate_fd_listing_size(entry_size as libc::c_int, capacity).unwrap(),
            1
        );
        assert_eq!(
            validate_fd_listing_size(capacity as libc::c_int, capacity).unwrap(),
            2
        );
    }

    #[test]
    fn descriptor_listing_rejects_negative_misaligned_and_overflow_sizes() {
        let entry_size = std::mem::size_of::<libc::proc_fdinfo>();
        let capacity = 2 * entry_size;

        assert!(validate_fd_listing_size(-1, capacity).is_err());
        for invalid in [
            entry_size - 1,
            capacity - 1,
            capacity + 1,
            capacity + entry_size,
        ] {
            let error = validate_fd_listing_size(invalid as libc::c_int, capacity).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidData);
            assert_eq!(
                error.to_string(),
                "open descriptor listing exceeds the supervisor FD ceiling"
            );
        }
    }

    #[test]
    fn macos_descriptor_preparation_marks_real_non_stdio_descriptor_close_on_exec() {
        let file = fs::File::open("/dev/null").unwrap();
        let descriptor = file.as_raw_fd();
        let original = unsafe { libc::fcntl(descriptor, libc::F_GETFD) };
        assert_ne!(original, -1);
        assert_ne!(
            unsafe { libc::fcntl(descriptor, libc::F_SETFD, original & !libc::FD_CLOEXEC) },
            -1
        );
        let mut descriptors = Box::<[libc::proc_fdinfo]>::new_uninit_slice(SUPERVISOR_FD_CEILING);

        mark_macos_non_stdio_close_on_exec(&mut descriptors).unwrap();
        let prepared = unsafe { libc::fcntl(descriptor, libc::F_GETFD) };
        assert_ne!(
            unsafe { libc::fcntl(descriptor, libc::F_SETFD, original) },
            -1
        );

        assert_ne!(prepared, -1);
        assert_ne!(prepared & libc::FD_CLOEXEC, 0);
    }

    #[test]
    fn macos_descriptor_preparation_never_marks_stderr_close_on_exec() {
        let original = unsafe { libc::fcntl(libc::STDERR_FILENO, libc::F_GETFD) };
        assert_ne!(original, -1);
        assert_ne!(
            unsafe {
                libc::fcntl(
                    libc::STDERR_FILENO,
                    libc::F_SETFD,
                    original & !libc::FD_CLOEXEC,
                )
            },
            -1
        );
        let mut descriptors = Box::<[libc::proc_fdinfo]>::new_uninit_slice(SUPERVISOR_FD_CEILING);

        mark_macos_non_stdio_close_on_exec(&mut descriptors).unwrap();
        let prepared = unsafe { libc::fcntl(libc::STDERR_FILENO, libc::F_GETFD) };
        assert_ne!(
            unsafe { libc::fcntl(libc::STDERR_FILENO, libc::F_SETFD, original) },
            -1
        );

        assert_ne!(prepared, -1);
        assert_eq!(prepared & libc::FD_CLOEXEC, 0);
    }
}
