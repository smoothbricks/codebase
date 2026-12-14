//! Pure re-adoption convergence and recovery decisions (02_workspaces.md, "Re-adoption: space
//! reclamation" and "Missing main image").
//!
//! `specs/cowshed/laws/apfs_substrate.bend` proves the invariants of these transitions, and
//! `laws.rs` binds this module directly to the emitted model and `proptest!` suites.

#[cfg(test)]
mod laws;

/// Observed lifecycle intent state for `main` when `adopt --re-adopt` begins.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum IntentState {
    None,
    UnfinishedReAdopt,
    CompletedReAdopt,
    Other,
}

/// Whether `adopt --re-adopt` resumes an unfinished replacement or starts a fresh one.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum EntryAction {
    ResumeRecorded,
    StartFresh,
}

/// Pure entry decision for `re_adopt_main`: an unfinished `ReAdopt` intent always resumes its
/// recorded replacement rather than starting a second one.
pub(crate) fn re_adopt_entry(state: IntentState) -> EntryAction {
    match state {
        IntentState::UnfinishedReAdopt => EntryAction::ResumeRecorded,
        IntentState::None | IntentState::CompletedReAdopt | IntentState::Other => {
            EntryAction::StartFresh
        }
    }
}

/// How many build volume records in the project are currently owned by `Linked main`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum LinkedCount {
    Zero,
    One,
    Many,
}

impl LinkedCount {
    pub(crate) fn of(count: usize) -> Self {
        match count {
            0 => Self::Zero,
            1 => Self::One,
            _ => Self::Many,
        }
    }
}

/// Pure resolution of main's build volume during missing-main recovery.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum MissingBuildPlan {
    NoBuild,
    KeepSurviving,
    PublishEmpty,
    RefuseConflict,
    RefuseIntegrity,
}

/// Decide how missing-main recovery handles main's build volume.
///
/// - A sole surviving `Linked main` volume is always kept as-is (even if a prior completed
///   re-adoption recorded a different id).
/// - Multiple `Linked main` records refuse as `Integrity`.
/// - Zero surviving volumes with a recorded build refuse as `Conflict` if any recorded path
///   lingers, otherwise publish empty under the recorded id.
pub(crate) fn missing_main_build_plan(
    linked: LinkedCount,
    recorded_build: bool,
    path_lingers: bool,
) -> MissingBuildPlan {
    match linked {
        LinkedCount::One => MissingBuildPlan::KeepSurviving,
        LinkedCount::Many => MissingBuildPlan::RefuseIntegrity,
        LinkedCount::Zero => match (recorded_build, path_lingers) {
            (false, _) => MissingBuildPlan::NoBuild,
            (true, true) => MissingBuildPlan::RefuseConflict,
            (true, false) => MissingBuildPlan::PublishEmpty,
        },
    }
}

/// Whether the re-adoption source is a retained main image or a missing main.
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum MainKind {
    Retained,
    Missing,
}

/// Build variant carried by a missing-main re-adoption record.
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum MissingBuildKind {
    None,
    Empty,
    Kept,
}

/// Pure decision for `publish_re_adopt_build`.
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PublishPlan {
    NothingToPublish,
    PublishMissingEmpty,
    SeedMissingKept,
    PublishReplacement,
    DiscardAndPublishEmpty,
    RefuseClaimMismatch,
}

/// Decide how `publish_re_adopt_build` converges from the recorded source, claim, retained image
/// presence, and whether the replacement was already published.
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
pub(crate) fn retained_build_publication_plan(
    main: MainKind,
    missing_build: MissingBuildKind,
    has_recorded_build: bool,
    has_claim: bool,
    claim_matches: bool,
    retained_present: bool,
    replacement_published: bool,
) -> PublishPlan {
    match main {
        MainKind::Missing => match (has_recorded_build, has_claim) {
            (false, false) => match missing_build {
                MissingBuildKind::None => PublishPlan::NothingToPublish,
                MissingBuildKind::Empty => PublishPlan::PublishMissingEmpty,
                MissingBuildKind::Kept => PublishPlan::SeedMissingKept,
            },
            _ => PublishPlan::RefuseClaimMismatch,
        },
        MainKind::Retained => match (has_recorded_build, has_claim) {
            (false, false) => PublishPlan::NothingToPublish,
            (true, true) if claim_matches => {
                if retained_present || replacement_published {
                    PublishPlan::PublishReplacement
                } else {
                    PublishPlan::DiscardAndPublishEmpty
                }
            }
            _ => PublishPlan::RefuseClaimMismatch,
        },
    }
}

/// State of the owner record on disk for an empty build volume slot.
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RecordState {
    Absent,
    RegisteredOurs,
    PublishedOurs,
    Foreign,
}

/// Pure decision for `publish_empty_build`'s slot convergence.
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum EmptySlotPlan {
    CreateEmpty,
    MountExisting,
    RefuseUnownedImage,
    RefuseForeignRecord,
    RefuseMissingImage,
}

/// Decide how `publish_empty_build` converges on `(image_exists, record)` without ever
/// overwriting an unowned image, a foreign record, or a published record missing its image.
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
pub(crate) fn empty_build_slot_plan(image_exists: bool, record: RecordState) -> EmptySlotPlan {
    match (image_exists, record) {
        (false, RecordState::Absent | RecordState::RegisteredOurs) => EmptySlotPlan::CreateEmpty,
        (false, RecordState::PublishedOurs | RecordState::Foreign) => {
            EmptySlotPlan::RefuseMissingImage
        }
        (true, RecordState::RegisteredOurs | RecordState::PublishedOurs) => {
            EmptySlotPlan::MountExisting
        }
        (true, RecordState::Absent) => EmptySlotPlan::RefuseUnownedImage,
        (true, RecordState::Foreign) => EmptySlotPlan::RefuseForeignRecord,
    }
}

/// Pure decision for `publish_build_replacement`'s staged-to-canonical swap.
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SwapPlan {
    Publish,
    AlreadyPublished,
    RefuseOccupied,
    RefuseMissing,
}

/// Decide how `publish_build_replacement` converges on `(staged_exists, published_exists)`.
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
pub(crate) fn build_swap_plan(staged_exists: bool, published_exists: bool) -> SwapPlan {
    match (staged_exists, published_exists) {
        (true, true) => SwapPlan::RefuseOccupied,
        (true, false) => SwapPlan::Publish,
        (false, true) => SwapPlan::AlreadyPublished,
        (false, false) => SwapPlan::RefuseMissing,
    }
}
