//! Minimal process spawn hygiene primitives for Unix processes.
//!
//! Two complementary invariants prevent descriptor leaks into spawned children:
//!
//! - [`fork_lock`] serializes two-step descriptor creation and descriptor release against
//!   concurrent spawns, so no child forked mid-release keeps a listening socket or `flock` lease
//!   open past the parent's close.
//! - [`descriptors`] installs a zero-allocation `pre_exec` sweep that marks every non-stdio
//!   descriptor close-on-exec between `fork` and `exec`.

pub mod descriptors;
pub mod fork_lock;

pub use descriptors::{
    DESCRIPTOR_PREPARATION_ERRNO, SUPERVISOR_FD_CEILING, is_descriptor_preparation_error,
    prepare_child_descriptors,
};
#[cfg(feature = "tokio")]
pub use fork_lock::RunAsync;
pub use fork_lock::{Fenced, ForkLock, Run, Spawn, create};
