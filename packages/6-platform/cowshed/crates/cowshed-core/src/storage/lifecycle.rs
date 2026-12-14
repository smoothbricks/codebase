use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use async_trait::async_trait;
use thiserror::Error;

use crate::metadata::{GrantSet, WorkspaceIncarnation, WorkspaceName, WorkspaceRole};
use crate::repository::RepoId;
use cowshed_apfs::image::ImageCapacity;

/// A monotonic controller-visible revision.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Revision(u64);

impl Revision {
    pub const fn new(value: u64) -> Self {
        Self(value)
    }
    pub const fn get(self) -> u64 {
        self.0
    }
}

/// Logical identity and the exact version a lifecycle plan was made against.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LifecycleWorkspace {
    repo: RepoId,
    name: WorkspaceName,
    incarnation: WorkspaceIncarnation,
    revision: Revision,
    topology_revision: Revision,
    role: WorkspaceRole,
}

impl LifecycleWorkspace {
    pub fn new(
        repo: RepoId,
        name: WorkspaceName,
        incarnation: WorkspaceIncarnation,
        revision: Revision,
        topology_revision: Revision,
        role: WorkspaceRole,
    ) -> Result<Self, PlanError> {
        if name.is_main() != (role == WorkspaceRole::Main) {
            return Err(PlanError::RoleNameMismatch { name, role });
        }
        Ok(Self {
            repo,
            name,
            incarnation,
            revision,
            topology_revision,
            role,
        })
    }
    pub fn repo(&self) -> &RepoId {
        &self.repo
    }
    pub fn name(&self) -> &WorkspaceName {
        &self.name
    }
    pub fn incarnation(&self) -> &WorkspaceIncarnation {
        &self.incarnation
    }
    pub const fn revision(&self) -> Revision {
        self.revision
    }
    pub const fn topology_revision(&self) -> Revision {
        self.topology_revision
    }
    pub const fn role(&self) -> WorkspaceRole {
        self.role
    }
}

/// One authoritative lifecycle fact, whether a planner asserted it or a substrate observed it.
///
/// Expectation and observation are the same fact at two moments, so they are one type: a plan
/// carries the facts it was made against, the substrate rereads the facts under exclusion, and
/// revalidation is `==`. Two structurally identical enums made a mixed expected/observed pair
/// representable, cost a 40-line field-by-field match to reject, and turned "add a field to one,
/// forget the other" into a silent stale-plan miss.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LifecycleFact {
    Exists {
        repo: RepoId,
        name: WorkspaceName,
        incarnation: WorkspaceIncarnation,
        revision: Revision,
        topology_revision: Revision,
        retired: bool,
    },
    Absent {
        repo: RepoId,
        name: WorkspaceName,
        topology_revision: Revision,
    },
}

impl LifecycleFact {
    fn active(workspace: &LifecycleWorkspace) -> Self {
        Self::Exists {
            repo: workspace.repo.clone(),
            name: workspace.name.clone(),
            incarnation: workspace.incarnation.clone(),
            revision: workspace.revision,
            topology_revision: workspace.topology_revision,
            retired: false,
        }
    }
}

/// A structured stale-plan refusal. Executors return this before mutation.
#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum Conflict {
    #[error("authoritative state has {actual} facts, expected {expected}")]
    FactCount { expected: usize, actual: usize },
    #[error("authoritative fact {index} changed")]
    Stale {
        index: usize,
        expected: Box<LifecycleFact>,
        actual: Box<LifecycleFact>,
    },
}

pub fn revalidate(expected: &[LifecycleFact], actual: &[LifecycleFact]) -> Result<(), Conflict> {
    if expected.len() != actual.len() {
        return Err(Conflict::FactCount {
            expected: expected.len(),
            actual: actual.len(),
        });
    }
    for (index, (expected, actual)) in expected.iter().zip(actual).enumerate() {
        if expected != actual {
            return Err(Conflict::Stale {
                index,
                expected: Box::new(expected.clone()),
                actual: Box::new(actual.clone()),
            });
        }
    }
    Ok(())
}

macro_rules! plan_type {
    ($name:ident) => {
        #[derive(Clone, Debug, Eq, PartialEq)]
        pub struct $name {
            expected: Vec<LifecycleFact>,
            operation: Operation,
        }
        impl $name {
            pub fn expected(&self) -> &[LifecycleFact] {
                &self.expected
            }
            pub fn operation(&self) -> &Operation {
                &self.operation
            }
        }
    };
}

plan_type!(AdoptPlan);
plan_type!(CreatePlan);
plan_type!(ForkPlan);
plan_type!(RetirePlan);

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OperationIdentity {
    pub project_root: PathBuf,
    pub base_commit: String,
    pub created_at: String,
    pub branch: Option<String>,
    pub forked_from: Option<WorkspaceName>,
    pub created_trace: String,
    pub grants: GrantSet,
    /// Mint this workspace as a linked worktree of main's repository rather than a standalone
    /// clone. Carried on the identity because the fresh metadata policy builds the whole persisted
    /// info snapshot from it.
    pub git_worktree: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Operation {
    Adopt {
        repo: RepoId,
        capacity: ImageCapacity,
        source_checkout: PathBuf,
        handoff: AdoptHandoff,
        identity: OperationIdentity,
    },
    Create {
        source: WorkspaceName,
        destination: WorkspaceName,
        identity: OperationIdentity,
    },
    Fork {
        source: WorkspaceName,
        destination: WorkspaceName,
        identity: OperationIdentity,
    },
    Retire {
        workspace: WorkspaceName,
    },
}

/// How main's checkout path passes from what is there to main's mount (02_workspaces.md, adopt
/// step 5 and "Re-adoption").
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AdoptHandoff {
    /// A first adoption: main is copied from the user's tree at the checkout, which is swapped
    /// aside to `pre_cowshed_checkout`, never present before.
    Checkout { pre_cowshed_checkout: PathBuf },
    /// A re-adoption: main is copied from the replaced main's retained image, mounted read-only
    /// at `copy_source`, and mounted at the checkout path, which the replaced main left an empty
    /// mountpoint. The user's original `.pre-cowshed` tree, if any, is not touched. The
    /// replacement is published as exactly `incarnation`, which the re-adoption intent recorded
    /// before its first mutation.
    Replacement {
        copy_source: PathBuf,
        incarnation: WorkspaceIncarnation,
    },
    /// A plain re-adoption: main is copied from the user's plain checkout at the adopted path,
    /// which stays intact through staging and verification. Publication then swaps the checkout
    /// aside to `preserved`, a distinct sibling of the checkout (never `.pre-cowshed`), and mounts
    /// the replacement at the checkout path. The replacement is published as exactly
    /// `incarnation`, which the recovery intent recorded before its first mutation.
    PlainReplacement {
        preserved: PathBuf,
        incarnation: WorkspaceIncarnation,
    },
}

impl AdoptHandoff {
    /// The tree main's image is copied from.
    pub fn copy_source<'a>(&'a self, checkout: &'a Path) -> &'a Path {
        match self {
            Self::Checkout { .. } | Self::PlainReplacement { .. } => checkout,
            Self::Replacement { copy_source, .. } => copy_source,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AdoptRequest {
    pub repo: RepoId,
    /// Capacity main's image is minted at.
    pub capacity: ImageCapacity,
    pub topology_revision: Revision,
    pub source_checkout: PathBuf,
    pub handoff: AdoptHandoff,
    pub identity: OperationIdentity,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Destination {
    pub repo: RepoId,
    pub name: WorkspaceName,
    pub topology_revision: Revision,
    pub identity: OperationIdentity,
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum PlanError {
    #[error("workspace {name} does not match role {role:?}")]
    RoleNameMismatch {
        name: WorkspaceName,
        role: WorkspaceRole,
    },
    #[error("main is not a valid session destination")]
    MainDestination,
    #[error("source and destination repositories differ")]
    RepositoryMismatch,
    #[error("main cannot be retired or reclaimed")]
    MainIsPermanent,
    #[error(
        "adopt checkout and its handoff path are not distinct absolute paths, one outside the other"
    )]
    InvalidAdoptHandoff,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct PurePlanner;

pub trait LifecyclePlanner: Send + Sync {
    fn plan_adopt(&self, request: AdoptRequest) -> Result<AdoptPlan, PlanError>;
    fn plan_create(
        &self,
        from: &LifecycleWorkspace,
        destination: Destination,
    ) -> Result<CreatePlan, PlanError>;
    fn plan_fork(
        &self,
        from: &LifecycleWorkspace,
        destination: Destination,
    ) -> Result<ForkPlan, PlanError>;
    fn plan_retire(&self, workspace: &LifecycleWorkspace) -> Result<RetirePlan, PlanError>;
}

fn destination_expected(
    source: &LifecycleWorkspace,
    destination: &Destination,
) -> Result<LifecycleFact, PlanError> {
    if destination.name.is_main() {
        return Err(PlanError::MainDestination);
    }
    if source.repo != destination.repo {
        return Err(PlanError::RepositoryMismatch);
    }
    Ok(LifecycleFact::Absent {
        repo: destination.repo.clone(),
        name: destination.name.clone(),
        topology_revision: destination.topology_revision,
    })
}

impl LifecyclePlanner for PurePlanner {
    fn plan_adopt(&self, request: AdoptRequest) -> Result<AdoptPlan, PlanError> {
        let main = WorkspaceName::main();
        let other = match &request.handoff {
            AdoptHandoff::Checkout {
                pre_cowshed_checkout,
            } => pre_cowshed_checkout,
            AdoptHandoff::PlainReplacement { preserved, .. } => preserved,
            AdoptHandoff::Replacement { copy_source, .. } => copy_source,
        };
        if !request.source_checkout.is_absolute()
            || !other.is_absolute()
            || request.source_checkout == *other
            || other.starts_with(&request.source_checkout)
        {
            return Err(PlanError::InvalidAdoptHandoff);
        }
        Ok(AdoptPlan {
            expected: vec![LifecycleFact::Absent {
                repo: request.repo.clone(),
                name: main,
                topology_revision: request.topology_revision,
            }],
            operation: Operation::Adopt {
                repo: request.repo,
                capacity: request.capacity,
                source_checkout: request.source_checkout,
                handoff: request.handoff,
                identity: request.identity,
            },
        })
    }
    fn plan_create(
        &self,
        from: &LifecycleWorkspace,
        destination: Destination,
    ) -> Result<CreatePlan, PlanError> {
        let absent = destination_expected(from, &destination)?;
        Ok(CreatePlan {
            expected: vec![LifecycleFact::active(from), absent],
            operation: Operation::Create {
                source: from.name.clone(),
                destination: destination.name,
                identity: destination.identity,
            },
        })
    }
    fn plan_fork(
        &self,
        from: &LifecycleWorkspace,
        destination: Destination,
    ) -> Result<ForkPlan, PlanError> {
        let absent = destination_expected(from, &destination)?;
        Ok(ForkPlan {
            expected: vec![LifecycleFact::active(from), absent],
            operation: Operation::Fork {
                source: from.name.clone(),
                destination: destination.name,
                identity: destination.identity,
            },
        })
    }
    fn plan_retire(&self, workspace: &LifecycleWorkspace) -> Result<RetirePlan, PlanError> {
        if workspace.name.is_main() {
            return Err(PlanError::MainIsPermanent);
        }
        Ok(RetirePlan {
            expected: vec![LifecycleFact::active(workspace)],
            operation: Operation::Retire {
                workspace: workspace.name.clone(),
            },
        })
    }
}

pub trait ImmutablePlan: Send + Sync {
    fn expected(&self) -> &[LifecycleFact];
    fn operation(&self) -> &Operation;
}
macro_rules! immutable_plan { ($($ty:ty),+ $(,)?) => {$ (impl ImmutablePlan for $ty { fn expected(&self) -> &[LifecycleFact] { self.expected() } fn operation(&self) -> &Operation { self.operation() } })+}; }
immutable_plan!(AdoptPlan, CreatePlan, ForkPlan, RetirePlan,);

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LifecycleReceipt {
    pub workspace: LifecycleWorkspace,
    pub resulting_revision: Revision,
}

/// Stable identity returned by retirement and consumed by reclamation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RetiredRef {
    workspace: LifecycleWorkspace,
    resulting_revision: Revision,
}

impl RetiredRef {
    pub fn new(workspace: LifecycleWorkspace, resulting_revision: Revision) -> Self {
        Self {
            workspace,
            resulting_revision,
        }
    }

    pub fn workspace(&self) -> &LifecycleWorkspace {
        &self.workspace
    }

    pub const fn resulting_revision(&self) -> Revision {
        self.resulting_revision
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StorageGcReason {
    RetiredWorkspace,
    OrphanStagingImage,
    OrphanStagingMetadata,
    /// A staging mountpoint under the mount root whose image is gone or never published:
    /// an empty directory, or a volume still attached from an interrupted operation.
    OrphanStagingMount,
    /// A session-directory image whose grants sidecar is absent. The image is not a published
    /// workspace; GC may reclaim it after rechecking its owner lock and mountpoint.
    OrphanSessionImage,
    /// A directory directly under the mount root that is no workspace's mount: nothing is
    /// mounted at it and no session image or retired record names it. What it holds is what
    /// late writers left after a volume was retired - junk by the project's own rules, or a
    /// visible file gc names and keeps.
    OrphanMountpoint,
    /// A `<ws>-<tip>.bundle` file in `sessions/.trash/`: the recovery bundle `rm --abandon`
    /// verifies and writes there before retiring unlanded work, whose tips main's repository also
    /// keeps (02_workspaces.md, `rm` step 1). It becomes a candidate only under a sweep that
    /// explicitly authorizes reclaiming them (`StorageGcOptions::abandoned_bundles`) and is
    /// never reclaimed by a default one.
    AbandonedBundle,
}

/// What one sweep is authorized to reclaim beyond the categories that are always garbage.
///
/// A plan records the options it was made under, so `execute_gc` re-enumerates the same sweep
/// an operator asked for, and a plan built under different options is stale like any other
/// difference between the planned and the observed store.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct StorageGcOptions {
    /// Also reclaim the project trash's abandon bundles — the `sessions/.trash/<ws>-<tip>.bundle`
    /// recovery files of the commits their removal abandoned. Never a default.
    pub abandoned_bundles: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StorageGcCandidate {
    identity: [u8; 32],
    path: PathBuf,
    bytes: u64,
    reason: StorageGcReason,
}

impl StorageGcCandidate {
    pub(crate) fn new(
        identity: [u8; 32],
        path: PathBuf,
        bytes: u64,
        reason: StorageGcReason,
    ) -> Self {
        Self {
            identity,
            path,
            bytes,
            reason,
        }
    }

    pub const fn identity(&self) -> [u8; 32] {
        self.identity
    }

    pub fn path(&self) -> &std::path::Path {
        &self.path
    }

    pub const fn bytes(&self) -> u64 {
        self.bytes
    }

    pub const fn reason(&self) -> StorageGcReason {
        self.reason
    }
}

/// Storage hosts construct complete plans; callers outside storage can only read them.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StorageGcPlan {
    pub(super) repo: RepoId,
    pub(super) observed_at: std::time::SystemTime,
    pub(super) options: StorageGcOptions,
    pub(super) candidates: Vec<StorageGcCandidate>,
    pub(super) lock_paths: Vec<PathBuf>,
    pub(super) examined: usize,
    pub(super) retained: StorageGcRetained,
    pub(super) root_held_mountpoints: Vec<RootHeldMountpoint>,
}

/// A bare directory holding only the kernel's root-owned event log. Collection may move its
/// user-owned parent aside, but never deletes the privileged directory or asks the operator to
/// recursively delete unrelated work that a late writer could add to the retained parent.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RootHeldMountpoint {
    Pending(PathBuf),
    Retained(PathBuf),
}

impl RootHeldMountpoint {
    pub fn mount_point(&self) -> &std::path::Path {
        match self {
            Self::Pending(path) | Self::Retained(path) => path,
        }
    }

    pub fn cleanup_guidance(&self) -> (PathBuf, String) {
        let event_log = self.mount_point().join(".fseventsd");
        let mut hint = String::from("sudo rm -rf -- ");
        let quote = |output: &mut String, path: &std::path::Path| {
            output.push('\'');
            for character in path.to_string_lossy().chars() {
                if character == '\'' {
                    output.push_str("'\\''");
                } else {
                    output.push(character);
                }
            }
            output.push('\'');
        };
        quote(&mut hint, &event_log);
        if let Self::Retained(path) = self {
            hint.push_str(" && rmdir -- ");
            quote(&mut hint, path);
        }
        (event_log, hint)
    }
}

/// What a sweep examined and deliberately left alone, by the rule that spared it.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct StorageGcRetained {
    /// Staging entries whose workspace lifecycle lock is held: an operation is still
    /// writing them, so they are not garbage yet.
    pub active: usize,
}

impl StorageGcPlan {
    pub fn empty(repo: RepoId) -> Self {
        Self {
            repo,
            observed_at: std::time::SystemTime::UNIX_EPOCH,
            options: StorageGcOptions::default(),
            candidates: Vec::new(),
            lock_paths: Vec::new(),
            examined: 0,
            retained: StorageGcRetained::default(),
            root_held_mountpoints: Vec::new(),
        }
    }

    pub fn repo(&self) -> &RepoId {
        &self.repo
    }

    pub const fn observed_at(&self) -> std::time::SystemTime {
        self.observed_at
    }

    /// What this sweep was authorized to reclaim beyond the always-safe categories.
    pub const fn options(&self) -> StorageGcOptions {
        self.options
    }

    pub fn candidates(&self) -> &[StorageGcCandidate] {
        &self.candidates
    }

    pub fn root_held_mountpoints(&self) -> &[RootHeldMountpoint] {
        &self.root_held_mountpoints
    }

    pub(crate) fn lock_paths(&self) -> &[PathBuf] {
        &self.lock_paths
    }

    pub const fn examined(&self) -> usize {
        self.examined
    }

    pub const fn retained_active(&self) -> usize {
        self.retained.active
    }

    /// Whether two GC plans name the exact same store state and targets to reclaim, ignoring
    /// advisory `st_blocks` byte estimates that copy-on-write filesystems (such as ZFS) update
    /// asynchronously when a transaction group commits without mutating any file or metadata.
    pub(crate) fn same_targets(&self, other: &Self) -> bool {
        self.repo == other.repo
            && self.observed_at == other.observed_at
            && self.options == other.options
            && self.lock_paths == other.lock_paths
            && self.examined == other.examined
            && self.retained == other.retained
            && self.root_held_mountpoints == other.root_held_mountpoints
            && self.candidates.len() == other.candidates.len()
            && self
                .candidates
                .iter()
                .zip(&other.candidates)
                .all(|(left, right)| {
                    left.identity == right.identity
                        && left.path == right.path
                        && left.reason == right.reason
                })
    }
}

/// A GC candidate left untouched after an item-local failure.
///
/// `path` identifies the candidate and `diagnostic` preserves why this sweep deferred it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StorageGcDeferred {
    pub path: PathBuf,
    pub diagnostic: String,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct StorageGcReport {
    pub examined: usize,
    pub reclaimed: usize,
    pub retained_active: usize,
    pub released_bytes: u64,
    /// Candidate-local failures; the sweep continues with the remaining candidates.
    pub deferred: Vec<StorageGcDeferred>,
    /// Privileged event-log debris retained outside workspace names, not a collection failure.
    pub root_held_mountpoints: Vec<RootHeldMountpoint>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SubstrateStats {
    pub logical_bytes: u64,
    pub allocated_bytes: u64,
}

/// Where a published workspace stands against the kernel mount table.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MountState {
    Detached,
    Mounted {
        mount_id: u64,
    },
    /// Something is mounted at the workspace's mountpoint that does not prove itself the
    /// workspace's (01a_apfs.md, "Ownership, identity, and the volume label"): enumeration refused
    /// to join it. It is neither attached nor detached. Nothing acts on its absence, and an
    /// operation that names it refuses with this refusal.
    Unproven(Box<MountRefusal>),
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct MountIntent {
    pub browse: bool,
}

/// What a completed resize changed, both values read back from the image itself.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ResizeOutcome {
    pub previous: ImageCapacity,
    pub capacity: ImageCapacity,
}

/// How many physically contiguous runs a file's allocated bytes occupy.
///
/// The first write to a clone copies the extent map it shares with its source (01a_apfs.md,
/// "Clone cost follows extents, not size"), so the count drives that cost; how long it takes is
/// measured, not predicted from the count.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ExtentCount(u64);

impl ExtentCount {
    /// Where a fork's extent proof stops walking runs, so proof work stays bounded however
    /// fragmented an image is. Nothing warns or refuses on a count: a fork warns on its measured
    /// source clone time instead ([`SLOW_SOURCE_CLONE`]).
    pub const FORKABLE_MAX: Self = Self(7_140);

    pub const fn new(extents: u64) -> Self {
        Self(extents)
    }

    pub const fn get(self) -> u64 {
        self.0
    }
}

/// A fork whose source-image clone does more attach and mount work than this warns, naming the
/// cost and what keeps it down (01a_apfs.md, "Clone cost follows extents, not size"). The mount is
/// the clone's first write, so it carries the extent-map copy; lease waits are not counted.
pub const SLOW_SOURCE_CLONE: Duration = Duration::from_secs(4);

/// Whether a fork's measured source-image clone work warns.
pub fn source_clone_is_slow(work: Duration) -> bool {
    work > SLOW_SOURCE_CLONE
}

impl fmt::Display for ExtentCount {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// What a completed defragmentation changed: the image's extents before and after its data was
/// rewritten contiguously, and how many bytes of data the rewrite copied.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DefragmentOutcome {
    pub previous: ExtentCount,
    pub extents: ExtentCount,
    pub bytes: u64,
}

/// Canonical persistent fact read from an image/dataset and its sidecar.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StorageFact {
    pub workspace: LifecycleWorkspace,
    pub volume_key: String,
}

/// A kernel mount-table fact supplied by the platform adapter.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct KernelMountFact {
    pub mount_id: u64,
    pub volume_key: String,
}

/// What enumeration made of the mount at one published workspace's mountpoint. Joining is judged
/// per workspace (01a_apfs.md, "Ownership, identity, and the volume label": joining a kernel mount
/// into enumeration reads the marker and refuses when it does not name the expected workspace):
/// one workspace's refusal is that workspace's fact, never a failure of every other workspace's
/// enumeration.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MountJoin {
    Proven(KernelMountFact),
    Refused {
        volume_key: String,
        refusal: Box<MountRefusal>,
    },
}

impl MountJoin {
    pub fn volume_key(&self) -> &str {
        match self {
            Self::Proven(fact) => &fact.volume_key,
            Self::Refused { volume_key, .. } => volume_key,
        }
    }

    /// The join an operation that names this one workspace may act on: a refusal fails exactly
    /// the operation that names the refused workspace.
    pub fn named(self) -> Result<KernelMountFact, Box<MountRefusal>> {
        match self {
            Self::Proven(fact) => Ok(fact),
            Self::Refused { refusal, .. } => Err(refusal),
        }
    }
}

impl From<KernelMountFact> for MountJoin {
    fn from(fact: KernelMountFact) -> Self {
        Self::Proven(fact)
    }
}

/// A mount at `mount_point`, the mountpoint of `workspace`, that enumeration refused to join.
/// `mounted_from` is what the mount table or directory binding says is mounted there.
#[derive(Clone, Debug, Eq, Error, PartialEq)]
#[error("{}", refusal_message(self))]
pub struct MountRefusal {
    pub workspace: LifecycleWorkspace,
    pub mount_point: PathBuf,
    pub mounted_from: String,
    pub reason: MountRefusalReason,
}

/// Why a mount was not joined. The marker reasons are the identity authority's two answers: a
/// marker that cannot be read is not ours, and one that reads names someone else.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MountRefusalReason {
    /// The marker could not be read; the error is the one the read returned.
    MarkerUnreadable(String),
    /// The marker reads, and names another workspace or another incarnation.
    MarkerNamesAnother {
        repo: RepoId,
        workspace: WorkspaceName,
        incarnation: WorkspaceIncarnation,
    },
    /// The workspace's own volume is mounted ignoring owners.
    NonCanonicalFlags(u64),
    /// A directory payload whose binding names another directory than its mountpoint.
    MountedElsewhere(PathBuf),
}

fn refusal_message(refusal: &MountRefusal) -> String {
    let MountRefusal {
        workspace,
        mount_point,
        mounted_from: source,
        reason,
    } = refusal;
    let (repo, name, incarnation) = (workspace.repo(), workspace.name(), workspace.incarnation());
    let at = mount_point.display();
    match reason {
        MountRefusalReason::MarkerUnreadable(error) => format!(
            "workspace mount identity mismatch at {at}: the volume mounted from {source} carries no readable {repo}/{name} marker for incarnation {incarnation}: {error}"
        ),
        MountRefusalReason::MarkerNamesAnother {
            repo: found_repo,
            workspace: found,
            incarnation: found_incarnation,
        } => format!(
            "workspace mount identity mismatch at {at}: the volume mounted from {source} carries the {found_repo}/{found} marker for incarnation {found_incarnation}, not {repo}/{name} for incarnation {incarnation}"
        ),
        MountRefusalReason::NonCanonicalFlags(flags) => format!(
            "workspace mount has non-canonical flags at {at}: it ignores owners, which every workspace mount must honour; flags={flags:#x}"
        ),
        MountRefusalReason::MountedElsewhere(current) => format!(
            "workspace mount identity mismatch: {source} is mounted at {}, its mountpoint is {at}, and the tree there must carry the {repo}/{name} marker for incarnation {incarnation}",
            current.display()
        ),
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DerivedWorkspace {
    pub workspace: LifecycleWorkspace,
    pub mount_state: MountState,
}

/// Derive enumeration from canonical storage and kernel mounts.
///
/// A refused join derives its workspace [`MountState::Unproven`] and fails nothing: which
/// operation a refusal fails is decided by the operation that names the workspace
/// ([`MountJoin::named`]), never by the enumeration.
pub fn derive_workspaces(
    storage: impl IntoIterator<Item = StorageFact>,
    mounts: impl IntoIterator<Item = impl Into<MountJoin>>,
) -> Result<Vec<DerivedWorkspace>, DerivationError> {
    let storage: Vec<_> = storage.into_iter().collect();
    let mut seen_workspaces = BTreeSet::new();
    let mut seen_volume_keys = BTreeSet::new();
    for fact in &storage {
        let workspace_key = (&fact.workspace.repo, &fact.workspace.name);
        if !seen_workspaces.insert(workspace_key) {
            return Err(DerivationError::DuplicateWorkspace(
                fact.workspace.name.clone(),
            ));
        }
        if !seen_volume_keys.insert(fact.volume_key.as_str()) {
            return Err(DerivationError::DuplicateVolumeKey(fact.volume_key.clone()));
        }
    }

    let mut mounts: BTreeMap<_, _> = mounts
        .into_iter()
        .map(|mount| match mount.into() {
            MountJoin::Proven(fact) => (
                fact.volume_key,
                MountState::Mounted {
                    mount_id: fact.mount_id,
                },
            ),
            MountJoin::Refused {
                volume_key,
                refusal,
            } => (volume_key, MountState::Unproven(refusal)),
        })
        .collect();

    let mut result = Vec::with_capacity(storage.len());
    for fact in storage {
        let mount_state = mounts
            .remove(&fact.volume_key)
            .unwrap_or(MountState::Detached);
        result.push(DerivedWorkspace {
            workspace: fact.workspace,
            mount_state,
        });
    }
    result.sort_by(|a, b| a.workspace.name.cmp(&b.workspace.name));
    Ok(result)
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum DerivationError {
    #[error("duplicate canonical workspace {0}")]
    DuplicateWorkspace(WorkspaceName),
    #[error("duplicate canonical volume name {0}")]
    DuplicateVolumeKey(String),
}

/// Dispatch a blocking command or filesystem operation away from async runtime workers, inside
/// the lifecycle step it was dispatched from.
pub async fn dispatch_blocking<F, T>(task: F) -> Result<T, tokio::task::JoinError>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(cowshed_os::timing::carried(task)).await
}

/// Platform mutation boundary. `acquire` must return only after the lifecycle lock is held.
/// `read_authoritative` rereads disk/dataset and kernel facts under that lock. `apply` owns all
/// subprocess and blocking-filesystem dispatch and must use the platform blocking lane.
#[async_trait]
pub trait LifecycleBackend: Send + Sync {
    type Guard: Send;
    type Output: Send;
    type Error: Send;
    async fn acquire(&self, operation: &Operation) -> Result<Self::Guard, Self::Error>;
    async fn read_authoritative(
        &self,
        guard: &mut Self::Guard,
        expected: &[LifecycleFact],
    ) -> Result<Vec<LifecycleFact>, Self::Error>;
    async fn apply(
        &self,
        guard: &mut Self::Guard,
        operation: &Operation,
    ) -> Result<Self::Output, Self::Error>;
}

#[derive(Debug, Error)]
pub enum ExecuteError<E> {
    #[error("lifecycle conflict: {0}")]
    Conflict(#[from] Conflict),
    #[error("substrate backend failed")]
    Backend(E),
}

/// Acquire, reread, and revalidate before the first possible mutation.
pub async fn execute_checked<B: LifecycleBackend, P: ImmutablePlan>(
    backend: &B,
    plan: &P,
) -> Result<B::Output, ExecuteError<B::Error>> {
    let mut guard = backend
        .acquire(plan.operation())
        .await
        .map_err(ExecuteError::Backend)?;
    let actual = backend
        .read_authoritative(&mut guard, plan.expected())
        .await
        .map_err(ExecuteError::Backend)?;
    revalidate(plan.expected(), &actual)?;
    backend
        .apply(&mut guard, plan.operation())
        .await
        .map_err(ExecuteError::Backend)
}

/// Public substrate boundary: synchronous pure planning and asynchronous execution.
#[async_trait]
pub trait Substrate: LifecyclePlanner {
    type Error: Send;
    async fn execute_retire(&self, plan: RetirePlan) -> Result<RetiredRef, Self::Error>;
    async fn reclaim(&self, retired: RetiredRef) -> Result<(), Self::Error>;
    async fn list(&self, repo: &RepoId) -> Result<Vec<DerivedWorkspace>, Self::Error>;
    async fn mount_state(&self, workspace: &LifecycleWorkspace) -> Result<MountState, Self::Error>;
    async fn ensure_mounted(
        &self,
        workspace: &LifecycleWorkspace,
        intent: MountIntent,
    ) -> Result<PathBuf, Self::Error>;
    async fn unmount(&self, workspace: &LifecycleWorkspace) -> Result<(), Self::Error>;
    /// Grow the workspace's image to `capacity`, leaving it mounted exactly as it was found.
    async fn resize(
        &self,
        workspace: &LifecycleWorkspace,
        capacity: ImageCapacity,
    ) -> Result<ResizeOutcome, Self::Error>;
    /// Rewrite the workspace's image contiguously, leaving it mounted exactly as it was found.
    async fn defragment(
        &self,
        workspace: &LifecycleWorkspace,
    ) -> Result<DefragmentOutcome, Self::Error>;
    async fn stats(&self, workspace: &LifecycleWorkspace) -> Result<SubstrateStats, Self::Error>;
    async fn preview_gc(
        &self,
        repo: &RepoId,
        options: StorageGcOptions,
    ) -> Result<StorageGcPlan, Self::Error>;
    async fn execute_gc(&self, plan: StorageGcPlan) -> Result<StorageGcReport, Self::Error>;
}

#[cfg(test)]
mod extent_policy_tests {
    use super::{SLOW_SOURCE_CLONE, source_clone_is_slow};
    use std::time::Duration;

    #[test]
    fn a_source_clone_warns_only_past_four_seconds() {
        for (work, slow) in [
            (Duration::ZERO, false),
            (SLOW_SOURCE_CLONE, false),
            (SLOW_SOURCE_CLONE + Duration::from_nanos(1), true),
            (Duration::from_millis(6_288), true),
        ] {
            assert_eq!(source_clone_is_slow(work), slow, "{work:?}");
        }
    }
}
