//! Musl-safe `O_PATH | O_CLOEXEC` descriptor opener for Linux.
//!
//! `std::fs::OpenOptions::custom_flags` masks off `O_ACCMODE`, and musl defines `O_ACCMODE` as
//! `03 | O_SEARCH` with `O_SEARCH == O_PATH`. Passing `O_PATH` through `OpenOptions` under musl
//! therefore silently strips `O_PATH` and performs an `O_RDONLY` open, which fails with `ENXIO`
//! on `/dev/tty` or blocks on FIFOs. Calling `libc::open` directly avoids that mask on both glibc
//! and musl.

use std::ffi::CString;
use std::io;
use std::os::fd::{FromRawFd as _, OwnedFd};
use std::os::unix::ffi::OsStrExt as _;
use std::path::Path;

/// Hold `path` as a name only (`O_PATH | O_CLOEXEC`), following a final symlink: enough to stat
/// it, bind-mount it, and attach a Landlock rule to it without opening the underlying file or
/// device.
///
/// # Errors
///
/// Returns `InvalidInput` if `path` contains an interior NUL byte, or any OS error from `open(2)`.
pub fn open_path(path: &Path) -> io::Result<OwnedFd> {
    let name = CString::new(path.as_os_str().as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "path contains a NUL byte"))?;
    loop {
        // SAFETY: `name` is NUL-terminated and outlives the call; no mode is read without
        // `O_CREAT`.
        let descriptor = unsafe { libc::open(name.as_ptr(), libc::O_PATH | libc::O_CLOEXEC) };
        if descriptor >= 0 {
            // SAFETY: the kernel just returned this fresh close-on-exec descriptor.
            return Ok(unsafe { OwnedFd::from_raw_fd(descriptor) });
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::os::fd::AsRawFd as _;

    use super::*;

    fn status_flags(held: &OwnedFd) -> libc::c_int {
        // SAFETY: `F_GETFL` reads flags of an owned descriptor.
        let flags = unsafe { libc::fcntl(held.as_raw_fd(), libc::F_GETFL) };
        assert!(flags >= 0, "{}", io::Error::last_os_error());
        flags
    }

    #[test]
    fn open_path_returns_an_o_path_descriptor() {
        for path in ["/", "/proc/self/exe", "/dev/null"] {
            let held = open_path(Path::new(path)).expect(path);
            assert_ne!(status_flags(&held) & libc::O_PATH, 0, "{path}");
        }
    }

    #[test]
    fn open_path_refuses_missing_paths_and_nul_bytes() {
        let absent = open_path(Path::new("/nonexistent-cowshed-linux-sandbox-path")).unwrap_err();
        assert_eq!(absent.kind(), io::ErrorKind::NotFound);
        let nul = open_path(Path::new("/tmp/a\0b")).unwrap_err();
        assert_eq!(nul.kind(), io::ErrorKind::InvalidInput);
    }
}
