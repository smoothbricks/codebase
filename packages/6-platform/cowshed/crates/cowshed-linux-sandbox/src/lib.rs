//! Linux kernel-syscall sandbox launcher and profile schema.
//!
//! Provides:
//! - [`profile`]: platform-independent JSON profile schema with compile-time source digest
//!   verification ([`profile::BUILD`]).
//! - [`failure`]: structured system-call failure diagnostics.
//! - On Linux: `open_path` (musl-safe `O_PATH | O_CLOEXEC`), `landlock`, `mounts`,
//!   `connector`, and `launcher`.
//! - [`cowshed_linux_sandbox_dispatch`]: C-ABI entrypoint returning `-1` when argv is not a
//!   launcher invocation (and always `-1` on non-Linux targets).

#[cfg(target_os = "linux")]
pub mod connector;
pub mod failure;
#[cfg(target_os = "linux")]
pub mod landlock;
#[cfg(target_os = "linux")]
pub mod launcher;
#[cfg(target_os = "linux")]
pub mod mounts;
#[cfg(target_os = "linux")]
pub mod open_path;
pub mod profile;

/// The first argument of an in-binary launcher invocation.
pub const VERB: &str = "__sandbox-exec";

/// The fixed loopback port the Linux namespace connector listens on (`127.0.0.1:7644`).
pub const LINUX_CONNECTOR_PORT: u16 = 7644;

/// Default `-D` parameter name for a workspace's build volume.
pub const BUILD_VOLUME_PARAM: &str = "BUILD_VOLUME";
/// Default `-D` parameter name for a workspace's per-host scratch directory.
pub const SCRATCH_DIR_PARAM: &str = "SCRATCH_DIR";
/// Default `-D` parameter name for the scratch directory's parent.
pub const SCRATCH_PARENT_PARAM: &str = "SCRATCH_PARENT";

/// Parameter names accepted by the launcher's `-D NAME=<path>` flags.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Parameters<'a> {
    pub build_volume: &'a str,
    pub scratch_dir: &'a str,
    pub scratch_parent: &'a str,
}

/// Default `-D` parameter bindings matching cowshed's profile format.
pub const DEFAULT_PARAMETERS: Parameters<'static> = Parameters {
    build_volume: BUILD_VOLUME_PARAM,
    scratch_dir: SCRATCH_DIR_PARAM,
    scratch_parent: SCRATCH_PARENT_PARAM,
};

/// Run this process as a Linux sandbox launcher when `argv[1]` is [`VERB`].
///
/// Returns `None` when the process is not invoked as a launcher (and always `None` on non-Linux
/// targets). On a successful Linux launch, `exec` replaces this process and never returns; on a
/// failed launch, returns the launcher exit code (`64`, `65`, or `71`).
#[must_use]
pub fn dispatch(parameters: Parameters<'_>) -> Option<i32> {
    #[cfg(target_os = "linux")]
    {
        launcher::dispatch(parameters)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = parameters;
        None
    }
}

/// Run this process unconditionally as a dedicated Linux sandbox launcher binary.
///
/// Returns the exit code of a failed launch (`64` on non-Linux targets). A successful Linux
/// launch replaces this process via `exec` and never returns.
#[must_use]
pub fn launcher_main(parameters: Parameters<'_>) -> i32 {
    #[cfg(target_os = "linux")]
    {
        launcher::main(parameters)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = parameters;
        64
    }
}

/// C-ABI launcher entrypoint for binaries that embed this crate.
///
/// Returns `-1` when this process's argv is not a launcher invocation (and always `-1` on
/// non-Linux targets). When argv starts with [`VERB`] on Linux, a successful launch replaces this
/// process via `exec` and never returns; a failed launch returns its non-negative exit code
/// (`64`, `65`, or `71`).
#[unsafe(no_mangle)]
pub extern "C" fn cowshed_linux_sandbox_dispatch() -> i32 {
    #[cfg(target_os = "linux")]
    {
        match std::panic::catch_unwind(|| launcher::dispatch(DEFAULT_PARAMETERS)) {
            Ok(Some(code)) => code,
            Ok(None) => -1,
            Err(_) => 71,
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        -1
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn c_abi_dispatch_returns_minus_one_when_not_a_launcher_invocation() {
        assert_eq!(cowshed_linux_sandbox_dispatch(), -1);
        assert_eq!(dispatch(DEFAULT_PARAMETERS), None);
    }

    #[test]
    fn default_parameters_match_named_constants() {
        assert_eq!(DEFAULT_PARAMETERS.build_volume, BUILD_VOLUME_PARAM);
        assert_eq!(DEFAULT_PARAMETERS.scratch_dir, SCRATCH_DIR_PARAM);
        assert_eq!(DEFAULT_PARAMETERS.scratch_parent, SCRATCH_PARENT_PARAM);
        assert_eq!(VERB, "__sandbox-exec");
        assert_eq!(LINUX_CONNECTOR_PORT, 7644);
    }
}
