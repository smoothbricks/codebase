//! Pure unmount and detach grace escalation decisions (01a_apfs.md, 02_workspaces.md).
//!
//! `specs/cowshed/laws/apfs_substrate.bend` proves the invariants of [`decide_dissent`] and
//! [`grace_expired`], and `laws.rs` binds this module directly to the emitted model and
//! property-tests full multi-step escalation loops with an injected clock.

use std::time::Duration;

use crate::DetachIntent;
use crate::mounts::UnmountMode;

#[cfg(test)]
mod laws;

/// What an unmount or whole-device detach loop does after a failed attempt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DissentAction {
    /// Return the attempt's error immediately without waiting or forcing.
    ReturnError,
    /// Wait one poll interval and retry in [`UnmountMode::Normal`].
    SleepAndRetry,
    /// Escalate once to [`UnmountMode::ForceAfterGrace`].
    ForceOnce,
}

/// Whether the grace window has elapsed, comparing logical polled waits and monotonic wall time.
pub(crate) fn grace_expired(polled: Duration, elapsed: Duration, total: Duration) -> bool {
    polled.max(elapsed) >= total
}

/// Pure transition for a failed unmount or detach attempt.
///
/// Only a busy/dissent failure in [`UnmountMode::Normal`] can earn grace:
/// - [`DetachIntent::WhenIdle`] never sleeps and never forces.
/// - [`DetachIntent::WithinGrace`] sleeps until the grace expires, then returns the refusal.
/// - [`DetachIntent::Release`] sleeps until the grace expires, then forces once.
/// - Any non-dissent failure or failure already in [`UnmountMode::ForceAfterGrace`] returns
///   immediately.
pub(crate) fn decide_dissent(
    intent: DetachIntent,
    mode: UnmountMode,
    dissented: bool,
    expired: bool,
) -> DissentAction {
    if !dissented {
        return DissentAction::ReturnError;
    }
    match mode {
        UnmountMode::ForceAfterGrace => DissentAction::ReturnError,
        UnmountMode::Normal => match (intent, expired) {
            (DetachIntent::WhenIdle, _) | (DetachIntent::WithinGrace, true) => {
                DissentAction::ReturnError
            }
            (DetachIntent::Release, true) => DissentAction::ForceOnce,
            (DetachIntent::Release | DetachIntent::WithinGrace, false) => {
                DissentAction::SleepAndRetry
            }
        },
    }
}
