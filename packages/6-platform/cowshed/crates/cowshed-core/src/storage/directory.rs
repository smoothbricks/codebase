//! A workspace store of real directories: the lifecycle host [`super::apfs::ApfsSubstrate`]
//! runs over when a workspace is not a kernel volume.
//!
//! Every payload a native store keeps in an image - a workspace, a staged image, a retired
//! workspace, a build volume - is here a real directory, found through
//! exactly the path the layout gives that image. That path always exists, so every path the
//! store's records, locks and recovery derive (`<image>.grants.json`, `<image>.ca.key`,
//! `<image>.lock`, the trash grammar, a build volume's `<id>.dmg` and its hold)
//! means the same thing it means for an image, and the production sidecar, marker, credential,
//! lock formats are used unchanged.
//!
//! Mounting puts the payload where a mounted volume's root is: the payload directory is renamed
//! onto the mountpoint (the empty directory an unmounted mountpoint is, or no entry yet), and the
//! image path becomes a symlink naming the mountpoint - the durable mount record. Everything that
//! reaches the mounted tree resolves to the mountpoint itself: `getcwd`, `git rev-parse
//! --show-toplevel` and Seatbelt's path rules see the checkout, never the store. Unmounting
//! renames the payload back and leaves an empty mountpoint. A crash between a move's two steps
//! leaves the payload at `<image>.cowshed-move` with the image path already naming the
//! mountpoint; every operation on a payload first completes that move ([`settle`]). A payload
//! moves by rename only, so the store and its mountpoints must share a filesystem; a mount across
//! filesystems refuses.
//!
//! A directory is not a volume. Nothing here answers for a volume label, a device, a capacity, a
//! read-only mount or an extent map: those requests are refused with
//! [`ApfsStorageError::Unsupported`], never answered with a success nothing backs.

pub(crate) mod build_volumes;
mod recovery;
mod runtime_host;
pub(crate) mod zfs;

use std::collections::BTreeSet;
use std::fs;
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};

use cowshed_apfs::{DetachIntent, MountAccess};

use crate::api::dto::{StoreSubstrate, SubstrateOperation};
use crate::metadata::{
    DetachedWorkspaceMetadata, MARKER_VERSION, Platform, PublicationState, SIDECAR_VERSION,
    WorkspaceIncarnation, WorkspaceInfoSnapshot, WorkspaceMarker, WorkspaceName, WorkspaceRole,
    sidecar_path,
};
use crate::repository::{OwnedRepoIds, RepoId};
use crate::workspace_credentials::{
    mint_workspace_credentials, validate_private_key, validate_public_workspace_assets,
};
use cowshed_apfs::image::{ImageCapacity, is_image_path};
use cowshed_apfs::store_lock::{
    ExistingLocks, ImageLockGuard, LockMode, acquire_existing_image_locks, acquire_image_locks,
};

use super::apfs::native::{
    checkout_mountpoint_staging_path, clone_lineage_from, empty_mountpoint, grants_sidecar_missing,
    io_error, metadata_workspace_ref, path_exists, pre_cowshed_path, read_canonical_record,
    read_dir_paths, remove_checkout_staging_mountpoint, restore_adopted_checkout_paths,
    retire_payload, swap_paths, sync_parent_path, warn_missing_session_sidecar,
    warn_session_image_issue,
};
use super::apfs::{
    ApfsExecutionHost, ApfsStorageError, ApfsSubstrateConfig, FoundMount, MarkerExpectation,
    MetadataPolicy, PendingAdoption, PublicationError, ResumableClone, ResumedMount,
    combine_cleanup, companion_path, layout, main_aware_mount_point, volume_key,
};
use super::lifecycle::{
    DefragmentOutcome, DerivedWorkspace, KernelMountFact, LifecycleFact, LifecycleWorkspace,
    MountJoin, MountRefusal, MountRefusalReason, MountState, OperationIdentity, ResizeOutcome,
    RetiredRef, Revision, StorageFact, StorageGcOptions, StorageGcPlan, StorageGcReport,
    SubstrateStats, derive_workspaces,
};
use super::{WORKSPACE_MARKER_PATH, discover_session_images, verify_no_symlinks};

fn host_error(error: impl std::fmt::Display) -> ApfsStorageError {
    ApfsStorageError::Host(error.to_string())
}

/// What a payload of the store is made of.
#[derive(Clone, Debug)]
pub(crate) enum Payloads {
    /// A real directory, moved by rename and cloned leaf by leaf.
    Directories,
    /// A ZFS dataset, mounted wherever its directory is and cloned from a snapshot.
    Datasets(zfs::ZfsPayloads),
}

/// What `cowshed setup` learns of the root helper every mutation of a ZFS store goes through
/// (09_substrates.md, "Privileged helper").
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum HelperProof {
    /// The store keeps its payloads as directories: nothing of it reaches a helper.
    NoDatasets,
    /// `helper` answered `check` as root for the cowshed root `root`.
    Proven { root: String, helper: PathBuf },
    /// `helper` did not: `cause` is the command that was run and what it said.
    Refused {
        root: String,
        helper: PathBuf,
        cause: String,
    },
}

/// Prove that the cowshed whose executable lies in `installed` can change every ZFS root it
/// serves from the store at `store_root` (the store's own, or on a store that is no dataset
/// each root that names this user): run the `check` verb of the helper that cowshed reaches, as
/// it reaches it, with no credentials a terminal cached. Nothing is changed. The first root
/// refused is the answer. An error is a store that could not be read or a helper that is not
/// installed.
pub fn prove_store_helper(
    store_root: &Path,
    installed: &Path,
) -> Result<HelperProof, ApfsStorageError> {
    let mut proof = HelperProof::NoDatasets;
    for datasets in zfs::ZfsPayloads::serving(store_root, installed)? {
        let root = datasets.root().dataset().to_string();
        let helper = datasets.helper_path().to_owned();
        match datasets.prove_helper() {
            Ok(()) => proof = HelperProof::Proven { root, helper },
            Err(error) => {
                return Ok(HelperProof::Refused {
                    root,
                    helper,
                    cause: error.to_string(),
                });
            }
        }
    }
    Ok(proof)
}

/// Where a host's sudoers reads drop-in files from.
pub const SUDOERS_DROP_INS: &str = "/etc/sudoers.d";

/// `path` as sudoers spells a command name, or `None` when it holds a character this spelling
/// does not cover. Whitespace ends a command name and `,`, `:`, `=` and `#` have a meaning of
/// their own; a backslash takes each away. A backslash, a quote, `!`, the wildcards `*`, `?`, `[`
/// and `]`, and every control character are refused rather than guessed at.
pub fn sudoers_command(path: &Path) -> Option<String> {
    let text = path.to_str()?;
    let mut spelled = String::with_capacity(text.len() + 8);
    for character in text.chars() {
        match character {
            ' ' | ',' | ':' | '=' | '#' => {
                spelled.push('\\');
                spelled.push(character);
            }
            '\\' | '"' | '!' | '*' | '?' | '[' | ']' => return None,
            other if other.is_control() => return None,
            other => spelled.push(other),
        }
    }
    Some(spelled)
}

/// The sudoers entry that admits `uid` to run as root, without a password, the helper at
/// `helper` while its bytes hash to `sha256`.
pub fn sudoers_entry(uid: u32, sha256: &str, helper: &Path) -> Option<String> {
    Some(format!(
        "#{uid} ALL=(root) NOPASSWD: sha256:{sha256} {}",
        sudoers_command(helper)?
    ))
}

/// The SHA-256 of the file at `path`, as lowercase hex: the spelling a sudoers digest takes. The
/// file is read once, in fixed chunks.
pub fn file_sha256(path: &Path) -> io::Result<String> {
    use sha2::Digest as _;
    use std::io::Read as _;
    let mut file = fs::File::open(path)?;
    let mut hasher = sha2::Sha256::new();
    let mut chunk = vec![0_u8; 1 << 16];
    loop {
        let read = file.read(&mut chunk)?;
        if read == 0 {
            break;
        }
        hasher.update(&chunk[..read]);
    }
    Ok(hasher
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect())
}

/// The root helper of the build this process runs from: `cowshed-helper` beside its executable,
/// where every distribution carries it (09_substrates.md, "Install and privilege").
pub fn build_root_helper() -> Option<PathBuf> {
    zfs::build_root_helper()
}

/// Whether this host has a `zfs`, where the helper finds it ([`cowshed_helper::host::TRUSTED_PATH`]).
pub fn zfs_installed() -> bool {
    zfs::zfs_installed()
}

/// What setup's root decision refuses among the roots that name this user, with nothing named
/// (01b_zfs.md, "One pool, one root"): each wrong root with why and the command that mends it.
/// Doctor reports them; none on a host with no `zfs` or no such root. Only reads.
pub fn refused_roots()
-> Result<Vec<crate::storage::bootstrap::zfs_root::RootStep>, ApfsStorageError> {
    use crate::storage::bootstrap::zfs_root::{RootStep, root_steps};
    let serving = roots_naming_caller()?;
    if serving.is_empty() {
        return Ok(Vec::new());
    }
    // SAFETY: reads this process's real uid.
    let uid = unsafe { libc::getuid() };
    let apple = cfg!(target_os = "macos");
    Ok(root_steps(true, None, &serving, uid, apple, |root| {
        zfs::root_evidence(root, apple)
    })?
    .into_iter()
    .filter(|step| matches!(step, RootStep::Refuse { .. }))
    .collect())
}

/// The cowshed roots whose `cowshed:owner` names this user, set on them locally, as `zfs get`
/// reads them, with no privilege; none on a host with no `zfs`.
pub fn roots_naming_caller() -> Result<Vec<cowshed_helper::name::Root>, ApfsStorageError> {
    if !zfs::zfs_installed() {
        return Ok(Vec::new());
    }
    zfs::roots_serving_this_user().map(|(_, roots)| roots)
}

/// What setup's ZFS root decision reads of `root`
/// ([`crate::storage::bootstrap::zfs_root::root_steps`]): that it does not exist, or its owner and,
/// when `apple`, its four com.apple properties, each as `zfs get` reads value and source.
pub fn root_evidence(
    root: &cowshed_helper::name::Root,
    apple: bool,
) -> Result<crate::storage::bootstrap::zfs_root::RootEvidence, ApfsStorageError> {
    zfs::root_evidence(root, apple)
}

/// The ZFS roots that name this user, and the roots `created` this setup creates, whose root
/// helper is not yet the system directory's copy of the build whose helper hashes to `sha256`,
/// admitted by `sudo` with no credentials a terminal cached (09_substrates.md, "Install and
/// privilege"). A created root awaits it only when that copy is not this build's: the sudoers
/// entry admits the helper's bytes for the user, whichever root it is asked about. Empty on a
/// host with no `zfs`, and on one whose helper is proven. Only reads, and `check` through `sudo
/// -n -k`: nothing changes and nothing prompts.
pub fn roots_awaiting_root_helper(
    sha256: &str,
    created: &[String],
) -> Result<Vec<String>, ApfsStorageError> {
    zfs::roots_awaiting_root_helper(sha256, created)
}

/// The lifecycle host of a directory store. It holds no state but its configuration: the
/// filesystem - payload directories, their records and their bindings - is the whole truth.
#[derive(Debug)]
pub struct DirectoryExecutionHost {
    config: ApfsSubstrateConfig,
    census: crate::census::CensusScope,
    payloads: Payloads,
}

/// A payload directory the executor holds, and where this handle has bound it, if anywhere.
///
/// The binding itself is durable on disk; the handle only remembers which mountpoint it made,
/// so an unmount or detach through the handle releases exactly that one.
#[derive(Debug)]
pub struct DirectoryAttachment {
    image: PathBuf,
    bound: Mutex<Option<PathBuf>>,
}

impl DirectoryAttachment {
    fn new(image: PathBuf) -> Self {
        Self {
            image,
            bound: Mutex::new(None),
        }
    }

    pub fn image(&self) -> &Path {
        &self.image
    }

    fn bound(&self) -> Option<PathBuf> {
        self.bound
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn set_bound(&self, mount_point: Option<PathBuf>) {
        *self.bound.lock().unwrap_or_else(PoisonError::into_inner) = mount_point;
    }
}

/// What occupies a mountpoint path.
#[derive(Debug, Eq, PartialEq)]
enum MountPointState {
    Absent,
    /// An empty directory: an unmounted mountpoint, or a mounted payload with nothing in it.
    Vacant,
    /// A symbolic link. A directory store never puts one at a mountpoint.
    Link,
    /// Anything else: a directory with entries, a file, a device.
    Occupied,
}

fn mount_point_state(path: &Path) -> Result<MountPointState, ApfsStorageError> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Ok(MountPointState::Absent);
        }
        Err(error) => return Err(io_error("inspect mountpoint", path, error)),
    };
    let file_type = metadata.file_type();
    if file_type.is_symlink() {
        return Ok(MountPointState::Link);
    }
    if file_type.is_dir() && empty_mountpoint(path)? {
        return Ok(MountPointState::Vacant);
    }
    Ok(MountPointState::Occupied)
}

/// Where a payload is.
#[derive(Debug, Eq, PartialEq)]
enum Payload {
    /// At its image path: not mounted.
    Home,
    /// At this mountpoint, which the image path's mount record names.
    Mounted(PathBuf),
}

const MOVE_SUFFIX: &str = ".cowshed-move";

/// The name beside its image path a payload passes through while it moves.
fn move_sibling(image: &Path) -> PathBuf {
    crate::metadata::append_suffix(image, MOVE_SUFFIX)
}

fn is_real_directory(path: &Path) -> Result<bool, ApfsStorageError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => Ok(metadata.file_type().is_dir()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(io_error("inspect payload", path, error)),
    }
}

/// Clear the move sibling of `image`: only a stale mount record, the one thing a finished or
/// rolled-back move can leave there. Anything else at that name refuses.
fn clear_move_sibling(sibling: &Path) -> Result<(), ApfsStorageError> {
    match mount_point_state(sibling)? {
        MountPointState::Absent => Ok(()),
        MountPointState::Link => fs::remove_file(sibling)
            .map_err(|error| io_error("remove stale mount record", sibling, error)),
        MountPointState::Vacant | MountPointState::Occupied => {
            Err(ApfsStorageError::Host(format!(
                "payload move name {} holds something cowshed did not leave there",
                sibling.display()
            )))
        }
    }
}

/// Where `image`'s payload is, after completing a move a crash interrupted.
///
/// A mount record whose mountpoint holds no directory, with no payload waiting beside it, names
/// a payload that is gone: refused, never repaired by guessing.
fn settle(payloads: &Payloads, image: &Path) -> Result<Payload, ApfsStorageError> {
    if let Payloads::Datasets(datasets) = payloads {
        return datasets.settle(image, &mut || Ok(()));
    }
    let metadata =
        fs::symlink_metadata(image).map_err(|error| io_error("inspect payload", image, error))?;
    let sibling = move_sibling(image);
    if metadata.file_type().is_dir() {
        // An unmount that died after its exchange leaves the old mount record beside the image.
        if mount_point_state(&sibling)? == MountPointState::Link {
            clear_move_sibling(&sibling)?;
        }
        return Ok(Payload::Home);
    }
    if !metadata.file_type().is_symlink() {
        return Err(ApfsStorageError::Host(format!(
            "payload is neither a directory nor a mount record: {}",
            image.display()
        )));
    }
    let mount_point =
        fs::read_link(image).map_err(|error| io_error("read mount record", image, error))?;
    if !mount_point.is_absolute() {
        return Err(ApfsStorageError::Host(format!(
            "mount record {} names the relative path {}",
            image.display(),
            mount_point.display()
        )));
    }
    if is_real_directory(&sibling)? {
        // A mount stopped between its exchange and its rename, or an unmount between its rename
        // and its exchange: the record names the mountpoint and the payload waits beside its
        // image path. Finishing the mount is the one step both converge through.
        match mount_point_state(&mount_point)? {
            MountPointState::Absent | MountPointState::Vacant => {}
            other => {
                return Err(ApfsStorageError::Host(format!(
                    "cannot finish moving {} onto {}: the mountpoint is {other:?}",
                    sibling.display(),
                    mount_point.display()
                )));
            }
        }
        fs::rename(&sibling, &mount_point)
            .map_err(|error| io_error("finish mounting payload", &mount_point, error))?;
        sync_parent_path(&mount_point)?;
        sync_parent_path(image)?;
    }
    if !is_real_directory(&mount_point)? {
        return Err(ApfsStorageError::Host(format!(
            "mount record {} names {}, which holds no payload",
            image.display(),
            mount_point.display()
        )));
    }
    Ok(Payload::Mounted(mount_point))
}

/// The directory `image`'s payload is at now: the image path, or the mountpoint it is mounted at.
fn payload_root(payloads: &Payloads, image: &Path) -> Result<PathBuf, ApfsStorageError> {
    Ok(match settle(payloads, image)? {
        Payload::Home => image.to_owned(),
        Payload::Mounted(mount_point) => mount_point,
    })
}

/// Where `image`'s payload is mounted, read without changing anything: for fact passes, which
/// hold no workspace lock and must not finish a move another operation is making. A move in
/// flight (the payload waiting at its move sibling) is not a mount yet.
fn observed_mount(image: &Path) -> Result<Option<PathBuf>, ApfsStorageError> {
    let metadata = match fs::symlink_metadata(image) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(io_error("inspect payload", image, error)),
    };
    if !metadata.file_type().is_symlink() || is_real_directory(&move_sibling(image))? {
        return Ok(None);
    }
    let mount_point =
        fs::read_link(image).map_err(|error| io_error("read mount record", image, error))?;
    Ok(is_real_directory(&mount_point)?.then_some(mount_point))
}

/// The mountpoint `image`'s mount record names, read without changing anything; `None` while the
/// payload is home or absent. Unlike [`observed_mount`] it says nothing of what is at the
/// mountpoint: a dataset's record stands while its mount is lost.
fn recorded_mount(image: &Path) -> Result<Option<PathBuf>, ApfsStorageError> {
    match fs::symlink_metadata(image) {
        Ok(metadata) if metadata.file_type().is_symlink() => fs::read_link(image)
            .map(Some)
            .map_err(|error| io_error("read mount record", image, error)),
        Ok(_) => Ok(None),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(io_error("inspect payload", image, error)),
    }
}

/// Where `image`'s payload directory is now, read without changing anything: its image path,
/// its move sibling while it moves, or its mountpoint.
fn observed_payload_root(image: &Path) -> Result<PathBuf, ApfsStorageError> {
    let metadata =
        fs::symlink_metadata(image).map_err(|error| io_error("inspect payload", image, error))?;
    if metadata.file_type().is_dir() {
        return Ok(image.to_owned());
    }
    let sibling = move_sibling(image);
    if is_real_directory(&sibling)? {
        return Ok(sibling);
    }
    observed_mount(image)?.ok_or_else(|| {
        ApfsStorageError::Host(format!("mount record {} names no payload", image.display()))
    })
}

/// Refuse unless `image`'s payload is at its image path: renaming a mount record into the
/// trash would move a symlink and leave the payload behind.
fn require_home(payloads: &Payloads, image: &Path) -> Result<(), ApfsStorageError> {
    match settle(payloads, image)? {
        Payload::Home => Ok(()),
        Payload::Mounted(mount_point) => Err(ApfsStorageError::Host(format!(
            "{} is still mounted at {}",
            image.display(),
            mount_point.display()
        ))),
    }
}

/// Mount `image`'s payload at `mount_point`. Idempotent where it is already mounted; refuses a
/// payload mounted elsewhere, an occupied mountpoint and a mountpoint on another filesystem.
fn bind(payloads: &Payloads, image: &Path, mount_point: &Path) -> Result<(), ApfsStorageError> {
    if !mount_point.is_absolute() {
        return Err(ApfsStorageError::InvalidPlan("mountpoint is not absolute"));
    }
    match settle(payloads, image)? {
        Payload::Mounted(current) if current == mount_point => return Ok(()),
        Payload::Mounted(current) => {
            return Err(ApfsStorageError::Host(format!(
                "{} is already mounted at {}",
                image.display(),
                current.display()
            )));
        }
        Payload::Home => {}
    }
    let parent = mount_point
        .parent()
        .ok_or(ApfsStorageError::InvalidPlan("mountpoint has no parent"))?;
    match mount_point_state(mount_point)? {
        MountPointState::Absent => fs::create_dir_all(parent)
            .map_err(|error| io_error("create mountpoint parent", parent, error))?,
        MountPointState::Vacant => {}
        MountPointState::Link => {
            return Err(ApfsStorageError::Host(format!(
                "mountpoint {} is a symbolic link",
                mount_point.display()
            )));
        }
        MountPointState::Occupied => {
            return Err(ApfsStorageError::Host(format!(
                "mountpoint {} is occupied: it is not an empty directory",
                mount_point.display()
            )));
        }
    }
    if let Payloads::Datasets(datasets) = payloads {
        return datasets.bind(image, mount_point);
    }
    let store_device = fs::symlink_metadata(image)
        .map_err(|error| io_error("inspect payload", image, error))?
        .dev();
    let mount_device = fs::metadata(parent)
        .map_err(|error| io_error("inspect mountpoint parent", parent, error))?
        .dev();
    if store_device != mount_device {
        return Err(ApfsStorageError::Host(format!(
            "cannot mount {} at {}: a directory payload moves onto its mountpoint by rename, and \
             the store and the mountpoint are on different filesystems",
            image.display(),
            mount_point.display()
        )));
    }
    let sibling = move_sibling(image);
    clear_move_sibling(&sibling)?;
    std::os::unix::fs::symlink(mount_point, &sibling)
        .map_err(|error| io_error("create mount record", &sibling, error))?;
    // One exchange makes the image path the mount record and puts the payload beside it...
    if let Err(primary) = swap_paths(image, &sibling) {
        return combine_cleanup(
            "record mount",
            primary,
            fs::remove_file(&sibling)
                .map_err(|error| io_error("remove unused mount record", &sibling, error)),
        );
    }
    // ...and one rename puts it on the mountpoint, replacing the empty directory there.
    if let Err(error) = fs::rename(&sibling, mount_point) {
        let primary = io_error("mount payload", mount_point, error);
        let rollback = swap_paths(image, &sibling).and_then(|()| {
            fs::remove_file(&sibling)
                .map_err(|error| io_error("remove unused mount record", &sibling, error))
        });
        return combine_cleanup("mount payload", primary, rollback);
    }
    sync_parent_path(mount_point)?;
    sync_parent_path(image)
}

/// Unmount `image`'s payload from `mount_point`. Not mounted is nothing to do; mounted
/// elsewhere refuses.
fn unbind(
    payloads: &Payloads,
    census: &crate::census::CensusScope,
    image: &Path,
    mount_point: &Path,
    intent: DetachIntent,
) -> Result<(), ApfsStorageError> {
    match settle(payloads, image)? {
        Payload::Home => Ok(()),
        Payload::Mounted(current) if current != mount_point => {
            Err(ApfsStorageError::Host(format!(
                "refusing to unmount {} from {}: it is mounted at {}",
                image.display(),
                mount_point.display(),
                current.display()
            )))
        }
        Payload::Mounted(_) => move_home(payloads, census, image, mount_point, intent),
    }
}

/// Unmount `image`'s payload from wherever it is mounted.
fn release_mount(
    payloads: &Payloads,
    census: &crate::census::CensusScope,
    image: &Path,
    intent: DetachIntent,
) -> Result<(), ApfsStorageError> {
    match settle(payloads, image)? {
        Payload::Home => Ok(()),
        Payload::Mounted(mount_point) => move_home(payloads, census, image, &mount_point, intent),
    }
}

/// Every process holding anything inside the tree at `root`, counted as a directory backend
/// must count them: a census taken twice, keeping only the processes both censuses name. A
/// child caught between fork and exec still carries its parent's descriptors — the parent's
/// holds, not the child's — and drops them at exec, so the second census, a full scan later,
/// no longer names it. A process that truly holds the tree is named by both.
pub(crate) fn confirmed_tree_holders(
    census: &crate::census::CensusScope,
    root: &Path,
) -> Result<Vec<cowshed_os::process::Holder>, ApfsStorageError> {
    let take = |root: &Path| {
        crate::build_volume::nx::tree_holders(census, root)
            .map_err(|error| io_error("list the processes holding a tree", root, error))
    };
    let first = take(root)?;
    if first.is_empty() {
        return Ok(first);
    }
    let second = take(root)?;
    Ok(first
        .into_iter()
        .filter(|holder| second.iter().any(|confirmed| confirmed.pid == holder.pid))
        .collect())
}

/// Move a mounted payload back to its image path and leave the empty directory an unmounted
/// mountpoint is. A mountpoint keeps no process out of a directory: whoever is inside the tree
/// moves with it. So `WhenIdle` refuses, naming them, while any process holds anything in the
/// tree - the refusal an unforced unmount of a busy volume gives - and `Release` goes ahead.
fn move_home(
    payloads: &Payloads,
    census: &crate::census::CensusScope,
    image: &Path,
    mount_point: &Path,
    intent: DetachIntent,
) -> Result<(), ApfsStorageError> {
    if intent == DetachIntent::WhenIdle {
        let open = confirmed_tree_holders(census, mount_point)?;
        if !open.is_empty() {
            return Err(ApfsStorageError::BuildVolumeHeld {
                image: image.to_owned(),
                hold: crate::metadata::append_suffix(image, ".hold"),
                holds: Vec::new(),
                open,
            });
        }
    }
    if let Payloads::Datasets(datasets) = payloads {
        return datasets.move_home(image, mount_point, intent == DetachIntent::Release);
    }
    let sibling = move_sibling(image);
    clear_move_sibling(&sibling)?;
    fs::rename(mount_point, &sibling)
        .map_err(|error| io_error("unmount payload", mount_point, error))?;
    if let Err(primary) = swap_paths(image, &sibling) {
        let rollback = fs::rename(&sibling, mount_point)
            .map_err(|error| io_error("remount payload", mount_point, error));
        return combine_cleanup("unmount payload", primary, rollback);
    }
    // The exchange left the mount record at the sibling; it is a symlink, never followed.
    fs::remove_file(&sibling)
        .map_err(|error| io_error("remove released mount record", &sibling, error))?;
    fs::create_dir(mount_point)
        .map_err(|error| io_error("leave an empty mountpoint", mount_point, error))?;
    sync_parent_path(mount_point)?;
    sync_parent_path(image)
}

/// The identity of the mount of `image`: its mount record's inode, which every mount replaces,
/// as a remount replaces a kernel mount id.
fn binding_id(image: &Path) -> Result<u64, ApfsStorageError> {
    fs::symlink_metadata(image)
        .map(|metadata| metadata.ino())
        .map_err(|error| io_error("inspect mount record", image, error))
}

/// Bytes allocated to the payload at `image`, from an `lstat` walk: symlinks inside are counted,
/// never followed, and an inode reachable by several names (a hard link) is counted once. The
/// one link followed is a mounted payload's mount record at `image` itself, which names where
/// the payload is. A clone shares blocks with its source on a copy-on-write filesystem; like
/// `st_blocks`, this reports each file's own allocation, not unique host blocks.
pub(crate) fn allocated_tree_bytes(image: &Path) -> io::Result<u64> {
    image_tree_usage(image).map(|usage| usage.allocated)
}

pub(super) fn image_tree_usage(image: &Path) -> io::Result<TreeUsage> {
    let root = if fs::symlink_metadata(image)?.file_type().is_symlink() {
        fs::read_link(image)?
    } else {
        image.to_owned()
    };
    tree_usage(&root)
}

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct TreeUsage {
    pub(super) logical: u64,
    pub(super) allocated: u64,
    pub(super) entries: u64,
}

fn tree_usage(root: &Path) -> io::Result<TreeUsage> {
    let mut usage = TreeUsage::default();
    let mut seen = BTreeSet::new();
    let mut pending = vec![root.to_owned()];
    while let Some(path) = pending.pop() {
        let metadata = fs::symlink_metadata(&path)?;
        if metadata.is_dir() {
            for entry in fs::read_dir(&path)? {
                pending.push(entry?.path());
            }
        }
        if !seen.insert((metadata.dev(), metadata.ino())) {
            continue;
        }
        let overflow = || io::Error::other("tree byte accounting overflow");
        usage.entries = usage.entries.checked_add(1).ok_or_else(overflow)?;
        if metadata.is_file() {
            usage.logical = usage
                .logical
                .checked_add(metadata.len())
                .ok_or_else(overflow)?;
        }
        usage.allocated = metadata
            .blocks()
            .checked_mul(512)
            .and_then(|bytes| usage.allocated.checked_add(bytes))
            .ok_or_else(overflow)?;
    }
    Ok(usage)
}

/// The sidecar platform of a payload this host writes: the platform it runs on.
const fn host_platform() -> Platform {
    if cfg!(target_os = "macos") {
        Platform::Macos
    } else {
        Platform::Linux
    }
}

fn read_metadata(image: &Path) -> Result<DetachedWorkspaceMetadata, ApfsStorageError> {
    DetachedWorkspaceMetadata::read_for_image(image).map_err(host_error)
}

fn ensure_parent(path: &Path) -> Result<(), ApfsStorageError> {
    let parent = path
        .parent()
        .ok_or(ApfsStorageError::InvalidPlan("image path has no parent"))?;
    fs::create_dir_all(parent).map_err(|error| io_error("create image directory", parent, error))
}

fn validate_image(image: &Path) -> Result<(), ApfsStorageError> {
    crate::metadata::validate_image_path(image).map_err(host_error)
}

impl DirectoryExecutionHost {
    /// A host over the directory store `config` names. The store root must be an absolute
    /// directory reached through no symlink; it is created when it does not exist yet.
    pub fn new(config: ApfsSubstrateConfig) -> Result<Self, ApfsStorageError> {
        Self::validate(&config)?;
        // A store that is the `store` dataset of a cowshed root keeps its payloads as datasets
        // of that root (09_substrates.md, "Fixed dataset hierarchy"); any other directory keeps
        // them as directories. The kernel's mount table says which, so nothing configures it.
        let payloads = match zfs::ZfsPayloads::of_store(&config.store_root)? {
            Some(datasets) => Payloads::Datasets(datasets),
            None => Payloads::Directories,
        };
        Ok(Self::over(config, payloads))
    }

    /// A host over project `repo`'s payloads when they are ZFS datasets, whatever filesystem
    /// holds the store; `None` for a project that keeps disk images. The project's main entry in
    /// the store says which ([`zfs::ZfsPayloads::of_project`]); a project with none yet is being
    /// adopted, and keeps datasets when `adopting` asks for ZFS. Nothing else records it.
    /// An adoption onto datasets takes the root the checkout's own `.cowshed.toml` names when it
    /// declares a parent.
    pub fn for_datasets(
        config: ApfsSubstrateConfig,
        repo: &crate::repository::RepoId,
        adopting: Option<crate::api::dto::StoreSubstrate>,
    ) -> Result<Option<Self>, ApfsStorageError> {
        Self::validate(&config)?;
        let main = super::StorageLayout::new(&config.store_root, repo)?.main_image()?;
        let datasets = adopting == Some(crate::api::dto::StoreSubstrate::Zfs);
        // Only an adoption reads the declaration: an adopted project's main entry names its root.
        let declared = if datasets {
            crate::storage::bootstrap::native::declared_substrate(&config.checkout_path)
                .map_err(host_error)?
        } else {
            None
        };
        Ok(zfs::ZfsPayloads::of_project(
            &config.store_root,
            main.image(),
            datasets,
            &super::StorageLayout::new(&config.store_root, repo)?
                .project()
                .mount_root
                .join(super::recovery::STAGING_NAMESPACE),
            declared
                .as_ref()
                .map(crate::storage::bootstrap::SubstrateConfig::parent),
        )?
        .map(|payloads| Self::over(config, Payloads::Datasets(payloads))))
    }

    fn over(config: ApfsSubstrateConfig, payloads: Payloads) -> Self {
        let census = crate::census::CensusScope::new(
            config.namespace,
            std::sync::Arc::from(config.store_root.as_path()),
        );
        let payloads = match payloads {
            Payloads::Directories => Payloads::Directories,
            Payloads::Datasets(datasets) => {
                Payloads::Datasets(datasets.with_census(census.clone()))
            }
        };
        Self {
            census,
            config,
            payloads,
        }
    }

    /// The store root is an absolute directory reached through no symlink, made when missing.
    fn validate(config: &ApfsSubstrateConfig) -> Result<(), ApfsStorageError> {
        let root = &config.store_root;
        if !root.is_absolute() || !crate::repository::is_lexically_canonical(root) {
            return Err(ApfsStorageError::Layout(
                super::StorageLayoutError::EscapesStoreRoot,
            ));
        }
        if !config.checkout_path.is_absolute() {
            return Err(ApfsStorageError::InvalidPlan(
                "directory store checkout path is not absolute",
            ));
        }
        match fs::symlink_metadata(root) {
            Ok(metadata) if metadata.file_type().is_dir() => {}
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(ApfsStorageError::Layout(
                    super::StorageLayoutError::SymlinkComponent(root.clone()),
                ));
            }
            Ok(_) => {
                return Err(ApfsStorageError::Host(format!(
                    "directory store root is not a directory: {}",
                    root.display()
                )));
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                fs::create_dir_all(root)
                    .map_err(|error| io_error("create directory store root", root, error))?;
            }
            Err(error) => return Err(io_error("inspect directory store root", root, error)),
        }
        Ok(())
    }

    pub fn config(&self) -> &ApfsSubstrateConfig {
        &self.config
    }

    /// No symlink between the store root and `path`. An image path's own final entry is exempt:
    /// while its payload is mounted it is the mount record, a symlink naming the mountpoint, and
    /// [`settle`] validates it before anything reaches the payload through it.
    fn verify_controller_path(&self, path: &Path) -> Result<(), ApfsStorageError> {
        if path == self.config.store_root {
            let metadata = fs::symlink_metadata(path)
                .map_err(|error| io_error("inspect controller store root", path, error))?;
            if metadata.file_type().is_symlink() {
                return Err(ApfsStorageError::Layout(
                    super::StorageLayoutError::SymlinkComponent(path.to_owned()),
                ));
            }
        } else if path.starts_with(&self.config.store_root) {
            let checked = match path.parent() {
                Some(parent) if is_image_path(path) && parent != self.config.store_root => parent,
                _ => path,
            };
            verify_no_symlinks(&self.config.store_root, checked)?;
        }
        Ok(())
    }

    /// A payload this host may create, bind or delete: strictly inside the store root, reached
    /// through no symlink. Everything outside the store is someone else's tree.
    fn require_store_image(&self, image: &Path) -> Result<(), ApfsStorageError> {
        if image == self.config.store_root || !image.starts_with(&self.config.store_root) {
            return Err(ApfsStorageError::Layout(
                super::StorageLayoutError::EscapesStoreRoot,
            ));
        }
        self.verify_controller_path(image)
    }

    fn find_canonical_image(
        &self,
        repo: &RepoId,
        workspace: &WorkspaceName,
    ) -> Result<Option<(PathBuf, DetachedWorkspaceMetadata)>, ApfsStorageError> {
        let image = layout(&self.config, repo)?
            .canonical_image(workspace)?
            .image()
            .to_owned();
        Ok(read_canonical_record(repo, workspace, &image)?.map(|metadata| (image, metadata)))
    }

    /// Storage-only named observation, independent of all mount records.
    pub fn canonical_metadata(
        &self,
        repo: &RepoId,
        workspace: &WorkspaceName,
    ) -> Result<Option<DetachedWorkspaceMetadata>, ApfsStorageError> {
        Ok(self
            .find_canonical_image(repo, workspace)?
            .map(|(_, metadata)| metadata))
    }

    /// Derive only this workspace from its canonical record and its proven directory binding.
    pub fn workspace_snapshot(
        &self,
        repo: &RepoId,
        workspace: &WorkspaceName,
    ) -> Result<Option<(DerivedWorkspace, DetachedWorkspaceMetadata)>, ApfsStorageError> {
        let storage = layout(&self.config, repo)?;
        let image = storage.canonical_image(workspace)?.image().to_owned();
        let mount_point = main_aware_mount_point(&self.config, repo, workspace)?;
        let published = || {
            self.canonical_metadata(repo, workspace).map(|record| {
                record.filter(|metadata| metadata.publication_state == PublicationState::Active)
            })
        };
        loop {
            let Some(metadata) = published()? else {
                return Ok(None);
            };
            let derived = (|| {
                let fact = StorageFact {
                    workspace: metadata_workspace_ref(&metadata)?,
                    volume_key: volume_key(repo, workspace),
                };
                let mut mounts = Vec::with_capacity(1);
                if let Some(current) = observed_mount(&image)? {
                    // This read names the workspace, so its own refusal is this read's failure.
                    mounts.push(
                        self.join_payload(
                            &image,
                            current,
                            mount_point.clone(),
                            &fact.workspace,
                            fact.volume_key.clone(),
                        )?
                        .named()?,
                    );
                }
                derive_workspaces([fact], mounts)?
                    .pop()
                    .ok_or(ApfsStorageError::InvalidPlan(
                        "one canonical record derived no workspace",
                    ))
            })();
            if published()?.as_ref() != Some(&metadata) {
                continue;
            }
            return derived.map(|derived| Some((derived, metadata)));
        }
    }

    /// Whether the payload a mount record places at `mount_point` is there. A directory payload
    /// is the directory the record names; a dataset is there while the kernel has it mounted.
    fn mount_stands(&self, mount_point: &Path) -> Result<bool, ApfsStorageError> {
        match &self.payloads {
            Payloads::Directories => Ok(true),
            Payloads::Datasets(datasets) => datasets.is_mounted(mount_point),
        }
    }

    fn marker_names(
        &self,
        tree: &Path,
        repo: &RepoId,
        workspace: &WorkspaceName,
        incarnation: &WorkspaceIncarnation,
    ) -> bool {
        self.marker_judge(tree, repo, workspace, incarnation)
            .is_ok()
    }

    fn marker_judge(
        &self,
        tree: &Path,
        repo: &RepoId,
        workspace: &WorkspaceName,
        incarnation: &WorkspaceIncarnation,
    ) -> Result<(), MountRefusalReason> {
        MarkerExpectation {
            repos: self.config.owned_repo_ids(repo),
            workspace: workspace.clone(),
            incarnation: incarnation.clone(),
        }
        .judge(tree)
    }

    /// Join the payload `image`'s binding names (`current`) to `workspace`, whose mountpoint is
    /// `mount_point`, or say why it is not the workspace's mount. The refusal is a value; whether
    /// it fails anything is the reader's to decide.
    fn join_payload(
        &self,
        image: &Path,
        current: PathBuf,
        mount_point: PathBuf,
        workspace: &LifecycleWorkspace,
        volume_key: String,
    ) -> Result<MountJoin, ApfsStorageError> {
        let verdict = if current == mount_point {
            self.marker_judge(
                &current,
                workspace.repo(),
                workspace.name(),
                workspace.incarnation(),
            )
        } else {
            Err(MountRefusalReason::MountedElsewhere(current))
        };
        Ok(match verdict {
            Ok(()) => MountJoin::Proven(KernelMountFact {
                mount_id: binding_id(image)?,
                volume_key,
            }),
            Err(reason) => MountJoin::Refused {
                volume_key,
                refusal: Box::new(MountRefusal {
                    workspace: workspace.clone(),
                    mount_point,
                    mounted_from: image.display().to_string(),
                    reason,
                }),
            },
        })
    }

    /// Every published workspace of `repo`: main when its sidecar is active, and each session
    /// payload with an active sidecar. A pending fence is invisible until it is activated.
    fn published_facts(&self, repo: &RepoId) -> Result<Vec<StorageFact>, ApfsStorageError> {
        let storage = layout(&self.config, repo)?;
        let mut facts = Vec::new();
        let main = WorkspaceName::main();
        if let Some((_, metadata)) = self.find_canonical_image(repo, &main)?
            && metadata.publication_state == PublicationState::Active
        {
            facts.push(StorageFact {
                workspace: metadata_workspace_ref(&metadata)?,
                volume_key: volume_key(repo, &main),
            });
        }
        let entries = read_dir_paths(&storage.project().sessions, "enumerate session payloads")?;
        for discovered in discover_session_images(entries) {
            match grants_sidecar_missing(discovered.path()) {
                Ok(false) => {}
                Ok(true) => {
                    warn_missing_session_sidecar(discovered.path());
                    continue;
                }
                Err(error) => {
                    warn_session_image_issue(
                        discovered.path(),
                        format!("cannot inspect grants sidecar: {error}"),
                    );
                    continue;
                }
            }
            let Some(metadata) =
                read_canonical_record(repo, discovered.workspace(), discovered.path())?
            else {
                continue;
            };
            if metadata.publication_state == PublicationState::PendingFence {
                continue;
            }
            facts.push(StorageFact {
                workspace: metadata_workspace_ref(&metadata)?,
                volume_key: volume_key(repo, discovered.workspace()),
            });
        }
        Ok(facts)
    }

    /// Whether `path` is a payload of this store mounted there: the marker inside it names a
    /// workspace whose image path is a mount record naming `path`. A tree that merely carries a
    /// marker (a user's checkout with a stale `.cowshed/`) is not one.
    fn mounted_payload_at(&self, path: &Path) -> Result<bool, ApfsStorageError> {
        let Ok(marker) = WorkspaceMarker::read_from(&path.join(WORKSPACE_MARKER_PATH)) else {
            return Ok(false);
        };
        let image = layout(&self.config, &marker.repo_id)?
            .canonical_image(&marker.workspace)?
            .image()
            .to_owned();
        match fs::symlink_metadata(&image) {
            Ok(metadata) if metadata.file_type().is_symlink() => fs::read_link(&image)
                .map(|target| target == path)
                .map_err(|error| io_error("read mount record", &image, error)),
            Ok(_) => Ok(false),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(io_error("inspect payload", &image, error)),
        }
    }

    /// Hand the checkout path over to a mountpoint, retaining the displaced tree at `retained`:
    /// one `RENAME_SWAP` of the original tree with an empty directory, then a rename of the tree
    /// to its retained name. Converges from an interrupted attempt and never moves a mounted main.
    fn vacate_checkout_to(
        &self,
        source_checkout: &Path,
        retained: &Path,
    ) -> Result<(), PublicationError> {
        let staging = checkout_mountpoint_staging_path(source_checkout);
        // A main mounted at the checkout means the handoff already happened. Otherwise a Git
        // checkout cannot be empty: an empty mountpoint is a completed swap only when its
        // displaced nonempty tree exists at a handoff name.
        let already_swapped = if self
            .mounted_payload_at(source_checkout)
            .map_err(PublicationError::rolled_back)?
        {
            true
        } else {
            match mount_point_state(source_checkout).map_err(PublicationError::rolled_back)? {
                MountPointState::Vacant => [staging.as_path(), retained]
                    .into_iter()
                    .try_fold(false, |found, path| {
                        Ok::<_, ApfsStorageError>(
                            found || (path_exists(path)? && !empty_mountpoint(path)?),
                        )
                    })
                    .map_err(PublicationError::rolled_back)?,
                MountPointState::Absent | MountPointState::Link | MountPointState::Occupied => {
                    false
                }
            }
        };
        if already_swapped {
            if !path_exists(&staging).map_err(PublicationError::forward_only)? {
                return Ok(());
            }
            if path_exists(retained).map_err(PublicationError::forward_only)? {
                return Err(PublicationError::forward_only(
                    ApfsStorageError::InvalidPlan(
                        "displaced adopted checkout and retained tree both exist",
                    ),
                ));
            }
            return fs::rename(&staging, retained)
                .map_err(|error| io_error("retain displaced checkout", retained, error))
                .and_then(|()| sync_parent_path(retained))
                .map_err(PublicationError::forward_only);
        }
        let metadata = fs::symlink_metadata(source_checkout).map_err(|error| {
            PublicationError::rolled_back(io_error(
                "inspect adopted checkout",
                source_checkout,
                error,
            ))
        })?;
        if !metadata.file_type().is_dir() {
            return Err(PublicationError::rolled_back(
                ApfsStorageError::InvalidPlan("adopted checkout is not the original directory"),
            ));
        }
        if path_exists(retained).map_err(PublicationError::rolled_back)? {
            return Err(PublicationError::rolled_back(
                ApfsStorageError::InvalidPlan("retained checkout already exists"),
            ));
        }
        remove_checkout_staging_mountpoint(&staging).map_err(PublicationError::rolled_back)?;
        fs::create_dir(&staging)
            .map_err(|error| io_error("create checkout mountpoint", &staging, error))
            .and_then(|()| sync_parent_path(&staging))
            .map_err(PublicationError::rolled_back)?;
        if let Err(primary) = swap_paths(source_checkout, &staging) {
            return Err(match remove_checkout_staging_mountpoint(&staging) {
                Ok(()) => PublicationError::rolled_back(primary),
                Err(cleanup) => PublicationError::forward_only(ApfsStorageError::Cleanup {
                    operation: "remove staged adopted mountpoint",
                    primary: Box::new(primary),
                    cleanup: Box::new(cleanup),
                }),
            });
        }
        match fs::rename(&staging, retained)
            .map_err(|error| io_error("retain displaced checkout", retained, error))
            .and_then(|()| sync_parent_path(retained))
        {
            Ok(()) => Ok(()),
            Err(primary) => {
                let cleanup = swap_paths(source_checkout, &staging)
                    .and_then(|()| remove_checkout_staging_mountpoint(&staging));
                Err(match cleanup {
                    Ok(()) => PublicationError::rolled_back(primary),
                    Err(cleanup) => PublicationError::forward_only(ApfsStorageError::Cleanup {
                        operation: "restore adopted checkout after failed retention",
                        primary: Box::new(primary),
                        cleanup: Box::new(cleanup),
                    }),
                })
            }
        }
    }

    /// Clone the payload `source` - read wherever it is, mounted or not - to the new payload
    /// `destination`: every leaf by `clonefile` (or a reflink, or a copy where neither exists),
    /// until a pass observes the source unchanged. A failed clone leaves no destination.
    fn clone_tree(&self, source: &Path, destination: &Path) -> Result<(), ApfsStorageError> {
        let source = payload_root(&self.payloads, source)?;
        let source = source.as_path();
        if path_exists(destination)? {
            return Err(ApfsStorageError::Host(format!(
                "clone destination already exists: {}",
                destination.display()
            )));
        }
        ensure_parent(destination)?;
        if let Payloads::Datasets(datasets) = &self.payloads {
            return datasets.clone_to(source, destination);
        }
        fs::create_dir(destination)
            .map_err(|error| io_error("create clone payload", destination, error))?;
        match crate::copy::copy_until_quiescent_blocking(source, destination) {
            Ok(_) => sync_parent_path(destination),
            Err(error) => combine_cleanup(
                "clone payload",
                host_error(error),
                self.remove_payload_tree(destination),
            ),
        }
    }

    fn remove_sidecar(image: &Path) -> Result<(), ApfsStorageError> {
        use super::deletion_log::{self, DeletionKind, DeletionOp};
        let sidecar = sidecar_path(image);
        match fs::remove_file(&sidecar) {
            Ok(()) => {
                deletion_log::log_deletion_for_image(
                    image,
                    DeletionOp::RemoveSidecar,
                    DeletionKind::Sidecar,
                    &sidecar,
                );
                sync_parent_path(&sidecar)
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(io_error("remove detached metadata", &sidecar, error)),
        }
    }

    fn remove_companion(image: &Path) -> Result<(), ApfsStorageError> {
        use super::deletion_log::{self, DeletionKind, DeletionOp};
        let companion = companion_path(image);
        match fs::remove_file(&companion) {
            Ok(()) => {
                deletion_log::log_deletion_for_image(
                    image,
                    DeletionOp::RemoveCompanion,
                    DeletionKind::Companion,
                    &companion,
                );
                sync_parent_path(&companion)
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(io_error("remove CA companion", &companion, error)),
        }
    }

    /// Release a payload inside the store as every release is (05_gateway.md, "Deleting released
    /// images"): unmount it if it is mounted (the mount record goes back to being the payload
    /// directory), rename it into its project's `sessions/.deleting` under a name no other entry
    /// has. Nothing is deleted: a directory store hands nothing to a gateway (said once per process),
    /// and a released payload stays in `.deleting`, named by nothing, until its test store goes.
    /// Its records stay for the caller.
    fn delete_payload(&self, image: &Path) -> Result<bool, ApfsStorageError> {
        self.require_store_image(image)?;
        match fs::symlink_metadata(image) {
            Ok(metadata) if metadata.file_type().is_dir() || metadata.file_type().is_symlink() => {
                if let Payloads::Datasets(datasets) = &self.payloads
                    && !datasets.is_build_payload(image)
                {
                    let forks = datasets.dependents(image)?;
                    if !forks.is_empty() {
                        return Err(ApfsStorageError::DependentForks {
                            payload: image.to_owned(),
                            forks,
                        });
                    }
                }
                let was_mounted = observed_mount(image)?;
                release_mount(&self.payloads, &self.census, image, DetachIntent::Release)?;
                if let Payloads::Datasets(datasets) = &self.payloads {
                    // Destroy directly when possible; if OpenZFS reports the dataset busy without
                    // dependent forks, fall back to `.deleting` (`zfs rename` + gateway cleanup
                    // nudge). When an external `MS_PRIVATE` namespace pins the superblock against
                    // rename as well, restore any prior host mount and surface the busy conflict.
                    return match datasets.destroy(image) {
                        Ok(Some(_)) => Ok(true),
                        Ok(None) => {
                            if let Some(mount_point) = &was_mounted {
                                let _ = bind(&self.payloads, image, mount_point);
                            }
                            Err(ApfsStorageError::DependentForks {
                                payload: image.to_owned(),
                                forks: datasets.dependents(image)?,
                            })
                        }
                        Err(ApfsStorageError::DatasetBusy { .. }) => {
                            let entry = self.deleting_entry(image)?;
                            let deleting = entry
                                .parent()
                                .expect("an entry lies in its deleting directory");
                            fs::create_dir_all(deleting).map_err(|error| {
                                io_error("create the deleting directory", deleting, error)
                            })?;
                            if let Err(error) = self.rename_payload(image, &entry) {
                                if let Some(mount_point) = &was_mounted {
                                    let _ = bind(&self.payloads, image, mount_point);
                                }
                                return Err(match error {
                                    ApfsStorageError::DatasetBusy { .. } => error,
                                    other => ApfsStorageError::Host(format!(
                                        "release the payload {} to .deleting: {other}",
                                        image.display()
                                    )),
                                });
                            }
                            sync_parent_path(image)?;
                            sync_parent_path(&entry)?;
                            if let Some(socket) = &self.config.cleanup {
                                crate::storage::cleanup::nudge(socket, &entry);
                            }
                            Ok(true)
                        }
                        Err(error) => {
                            if let Some(mount_point) = &was_mounted {
                                let _ = bind(&self.payloads, image, mount_point);
                            }
                            Err(error)
                        }
                    };
                }
                let entry = self.deleting_entry(image)?;
                let deleting = entry
                    .parent()
                    .expect("an entry lies in its deleting directory");
                fs::create_dir_all(deleting)
                    .map_err(|error| io_error("create the deleting directory", deleting, error))?;
                self.rename_payload(image, &entry).map_err(|error| {
                    ApfsStorageError::Host(format!(
                        "release the payload {} to .deleting: {error}",
                        image.display()
                    ))
                })?;
                sync_parent_path(image)?;
                sync_parent_path(&entry)?;
                static SAID: std::sync::Once = std::sync::Once::new();
                SAID.call_once(|| {
                    cowshed_os::eprintln!(
                        "cowshed: a directory store hands no release to a gateway; its released payloads wait in .deleting"
                    )
                });
                Ok(true)
            }
            Ok(_) => Err(ApfsStorageError::Host(format!(
                "payload is not a directory: {}",
                image.display()
            ))),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(io_error("inspect payload", image, error)),
        }
    }

    /// `<project>/sessions/.deleting/reclaimed-<fresh incarnation>.dmg` for a payload of a project
    /// in this store: a name no other entry has.
    fn deleting_entry(&self, image: &Path) -> Result<PathBuf, ApfsStorageError> {
        let store = &self.config().store_root;
        let outside = || {
            ApfsStorageError::Host(format!(
                "{} is not a payload of a project in the store {}",
                image.display(),
                store.display()
            ))
        };
        let mut parts = image
            .strip_prefix(store)
            .map_err(|_| outside())?
            .components();
        let (Some(owner), Some(repo)) = (parts.next(), parts.next()) else {
            return Err(outside());
        };
        let name = crate::metadata::WorkspaceName::new("reclaimed")
            .map_err(|error| ApfsStorageError::Host(error.to_string()))?;
        let incarnation =
            crate::metadata::WorkspaceIncarnation::new(uuid::Uuid::new_v4().simple().to_string())
                .map_err(|error| ApfsStorageError::Host(error.to_string()))?;
        Ok(super::apfs::deleting_image_below(
            &store
                .join(owner)
                .join(repo)
                .join(crate::repository::SESSIONS_DIRECTORY),
            &name,
            &incarnation,
        ))
    }

    /// Move the home payload at `from` to `to`.
    pub(super) fn rename_payload(&self, from: &Path, to: &Path) -> Result<(), ApfsStorageError> {
        match &self.payloads {
            Payloads::Directories => {
                fs::rename(from, to).map_err(|error| io_error("move payload", to, error))
            }
            Payloads::Datasets(datasets) => datasets.rename(from, to),
        }
    }

    /// Make the empty home payload `image`, capped at `capacity` where a payload has a cap.
    pub(super) fn create_payload(
        &self,
        image: &Path,
        capacity: ImageCapacity,
    ) -> Result<(), ApfsStorageError> {
        match &self.payloads {
            Payloads::Directories => {
                fs::create_dir(image).map_err(|error| io_error("create payload", image, error))
            }
            Payloads::Datasets(datasets) => datasets.create(image, Some(capacity.bytes())),
        }
    }

    /// Remove a payload a failed creation left, read-only directories included; symlinks inside
    /// are unlinked, never followed.
    fn remove_payload_tree(&self, image: &Path) -> Result<(), ApfsStorageError> {
        if let Payloads::Datasets(datasets) = &self.payloads {
            return datasets.destroy(image).map(drop);
        }
        cowshed_os::fsio::remove_owned_tree(image)
            .map_err(|error| io_error("remove payload tree", image, error))?;
        sync_parent_path(image)
    }
}

impl ApfsExecutionHost for DirectoryExecutionHost {
    fn has_physical_volumes(&self) -> bool {
        false
    }

    fn substrate(&self) -> StoreSubstrate {
        match &self.payloads {
            Payloads::Directories => StoreSubstrate::Directory,
            Payloads::Datasets(_) => StoreSubstrate::Zfs,
        }
    }

    type LockGuard = ImageLockGuard;

    fn census(&self) -> &crate::census::CensusScope {
        &self.census
    }

    fn check_retire_ready(
        &self,
        config: &ApfsSubstrateConfig,
        workspace: &LifecycleWorkspace,
    ) -> Result<(), ApfsStorageError> {
        let Payloads::Datasets(datasets) = &self.payloads else {
            return Ok(());
        };
        let canonical = super::apfs::layout(config, workspace.repo())?
            .canonical_image(workspace.name())?
            .image()
            .to_path_buf();
        let forks = datasets.dependents(&canonical)?;
        if !forks.is_empty() {
            return Err(ApfsStorageError::DependentForks {
                payload: canonical,
                forks,
            });
        }
        datasets.check_not_pinned_in_private_mount_ns(&canonical, "retired")
    }
    type Attachment = DirectoryAttachment;

    fn lock_images(
        &self,
        images: &[PathBuf],
        mode: LockMode,
        holding: &crate::api::held_lock::LockHolding,
    ) -> Result<Option<Self::LockGuard>, ApfsStorageError> {
        acquire_image_locks(
            &self.config.store_root,
            images,
            mode,
            &crate::held_lock::ImageLockTaker {
                holding,
                census: &self.census,
            },
        )
        .map_err(Into::into)
    }

    fn lock_existing_images(
        &self,
        images: &[PathBuf],
        mode: LockMode,
        holding: &crate::api::held_lock::LockHolding,
    ) -> Result<ExistingLocks<Self::LockGuard>, ApfsStorageError> {
        acquire_existing_image_locks(
            &self.config.store_root,
            images,
            mode,
            &crate::held_lock::ImageLockTaker {
                holding,
                census: &self.census,
            },
        )
        .map_err(Into::into)
    }

    fn observe(&self, expected: &[LifecycleFact]) -> Result<Vec<LifecycleFact>, ApfsStorageError> {
        let observed =
            |metadata: &DetachedWorkspaceMetadata, topology_revision| LifecycleFact::Exists {
                repo: metadata.repo_id.clone(),
                name: metadata.workspace.clone(),
                incarnation: metadata.workspace_incarnation.clone(),
                revision: Revision::new(metadata.grants.revision),
                topology_revision,
                retired: false,
            };
        expected
            .iter()
            .map(|fact| match fact {
                LifecycleFact::Exists {
                    repo,
                    name,
                    topology_revision,
                    ..
                } => self
                    .find_canonical_image(repo, name)?
                    .map(|(_, metadata)| observed(&metadata, *topology_revision))
                    .ok_or(ApfsStorageError::Host(format!(
                        "published workspace is missing: {repo}/{name}"
                    ))),
                LifecycleFact::Absent {
                    repo,
                    name,
                    topology_revision,
                } => match self.find_canonical_image(repo, name)? {
                    // A pending fence is invisible to enumeration and owned by its lifecycle
                    // intent: the planned verb reaches apply, where it resumes.
                    Some((_, metadata))
                        if metadata.publication_state == PublicationState::PendingFence =>
                    {
                        Ok(LifecycleFact::Absent {
                            repo: repo.clone(),
                            name: name.clone(),
                            topology_revision: *topology_revision,
                        })
                    }
                    Some((_, metadata)) => Ok(observed(&metadata, *topology_revision)),
                    None => Ok(LifecycleFact::Absent {
                        repo: repo.clone(),
                        name: name.clone(),
                        topology_revision: *topology_revision,
                    }),
                },
            })
            .collect()
    }

    /// A new empty payload at `image`, bound to `mount_point`. A directory payload has no
    /// capacity: it grows within its filesystem, so `capacity` caps only a dataset payload.
    fn create_attached(
        &self,
        capacity: ImageCapacity,
        image: &Path,
        mount_point: &Path,
    ) -> Result<Self::Attachment, ApfsStorageError> {
        self.require_store_image(image)?;
        self.verify_controller_path(mount_point)?;
        validate_image(image)?;
        if path_exists(image)? {
            return Err(ApfsStorageError::Host(format!(
                "canonical payload already exists: {}",
                image.display()
            )));
        }
        ensure_parent(image)?;
        self.create_payload(image, capacity)?;
        sync_parent_path(image)?;
        let attachment = DirectoryAttachment::new(image.to_owned());
        self.mount(&attachment, mount_point, MountAccess::ReadWrite, false)?;
        Ok(attachment)
    }

    /// The payload never moves while bound, so the source's tree is `source` itself whether or
    /// not it is mounted; `source_mount` names nothing a directory clone needs.
    fn clone_image(
        &self,
        source: &Path,
        _source_mount: Option<&Path>,
        destination: &Path,
    ) -> Result<(), ApfsStorageError> {
        self.require_store_image(source)?;
        self.require_store_image(destination)?;
        read_metadata(source)?;
        validate_image(source)?;
        validate_image(destination)?;
        self.clone_tree(source, destination)
    }

    fn require_forkable_image(
        &self,
        _image: &Path,
        _mount: Option<&Path>,
    ) -> Result<(), ApfsStorageError> {
        Err(self.unsupported(SubstrateOperation::ExtentBudget))
    }

    fn validate_pending_clone(
        &self,
        image: &Path,
        expected: &DetachedWorkspaceMetadata,
    ) -> Result<(), ApfsStorageError> {
        self.require_store_image(image)?;
        validate_image(image)?;
        let actual = read_metadata(image)?;
        if actual != *expected || !path_exists(image)? {
            return Err(ApfsStorageError::MarkerMismatch(format!(
                "pending clone changed before retirement: {}",
                image.display()
            )));
        }
        Ok(())
    }

    fn resumable_clone(
        &self,
        config: &ApfsSubstrateConfig,
        source: &LifecycleWorkspace,
        destination: &WorkspaceName,
        destination_topology: Revision,
        requested_identity: &OperationIdentity,
    ) -> Result<Option<ResumableClone>, ApfsStorageError> {
        let image = layout(config, source.repo())?
            .session_image(destination)?
            .image()
            .to_owned();
        if !path_exists(&sidecar_path(&image))? {
            return Ok(None);
        }
        let metadata = read_metadata(&image)?;
        if metadata.publication_state != PublicationState::PendingFence {
            return Ok(None);
        }
        if !path_exists(&image)? {
            return Err(ApfsStorageError::MarkerMismatch(format!(
                "pending clone metadata has no canonical payload: {}",
                image.display()
            )));
        }
        let expected_revision = Revision::new(source.revision().get() + 1);
        let workspace = LifecycleWorkspace::new(
            metadata.repo_id.clone(),
            metadata.workspace.clone(),
            metadata.workspace_incarnation.clone(),
            expected_revision,
            Revision::new(destination_topology.get() + 1),
            WorkspaceRole::Workspace,
        )
        .map_err(|_| {
            ApfsStorageError::MarkerMismatch(format!(
                "pending clone carries an invalid lifecycle identity: {}",
                image.display()
            ))
        })?;
        let info = &metadata.info_snapshot;
        // Base commit is provenance, not identity: a workspace forked from an older main resumes.
        if workspace.repo() != source.repo()
            || workspace.name() != destination
            || metadata.grants.revision != expected_revision.get()
            || info.project_root != requested_identity.project_root
            || info.branch != requested_identity.branch
            || info.forked_from != requested_identity.forked_from
            || info.git_worktree != requested_identity.git_worktree
        {
            return Err(ApfsStorageError::MarkerMismatch(format!(
                "pending clone does not match resumed operation: {}",
                image.display()
            )));
        }
        let identity = OperationIdentity {
            project_root: info.project_root.clone(),
            base_commit: info.base_commit.clone(),
            created_at: info.created_at.clone(),
            branch: info.branch.clone(),
            forked_from: info.forked_from.clone(),
            created_trace: requested_identity.created_trace.clone(),
            grants: metadata.grants.clone(),
            git_worktree: info.git_worktree,
        };
        Ok(Some(ResumableClone {
            workspace,
            identity,
            image,
        }))
    }

    fn pending_adoption(
        &self,
        config: &ApfsSubstrateConfig,
        repo: &RepoId,
    ) -> Result<Option<PendingAdoption>, ApfsStorageError> {
        let image = layout(config, repo)?.main_image()?.image().to_owned();
        let image_exists = path_exists(&image)?;
        if !path_exists(&sidecar_path(&image))? {
            return if image_exists {
                Err(ApfsStorageError::MarkerMismatch(format!(
                    "canonical main payload has no metadata: {}",
                    image.display()
                )))
            } else {
                Ok(None)
            };
        }
        let metadata = read_metadata(&image)?;
        if metadata.publication_state != PublicationState::PendingFence {
            return Err(ApfsStorageError::InvalidPlan("main is already published"));
        }
        if !image_exists {
            return Err(ApfsStorageError::MarkerMismatch(format!(
                "pending adoption metadata has no canonical payload: {}",
                image.display()
            )));
        }
        if metadata.repo_id != *repo
            || !metadata.workspace.is_main()
            || metadata.info_snapshot.role != WorkspaceRole::Main
            || metadata.grants.revision != 1
        {
            return Err(ApfsStorageError::MarkerMismatch(format!(
                "pending main does not record an adoption of {repo}: {}",
                image.display()
            )));
        }
        Ok(Some(PendingAdoption {
            incarnation: metadata.workspace_incarnation,
            image,
            info: metadata.info_snapshot,
            grants: metadata.grants,
        }))
    }

    /// Unmount the unpublished payload from wherever it is mounted (its adoption's staging
    /// mountpoint, or the checkout), then reclaim it.
    fn discard_pending(&self, image: &Path) -> Result<(), ApfsStorageError> {
        self.require_store_image(image)?;
        if path_exists(image)? {
            release_mount(&self.payloads, &self.census, image, DetachIntent::Release)?;
        }
        self.reclaim_image(image)
    }

    fn unmount_attachment(&self, attachment: &Self::Attachment) -> Result<(), ApfsStorageError> {
        if let Some(mount_point) = attachment.bound() {
            unbind(
                &self.payloads,
                &self.census,
                &attachment.image,
                &mount_point,
                DetachIntent::Release,
            )?;
            attachment.set_bound(None);
        }
        Ok(())
    }

    fn copy_tree(&self, source: &Path, destination: &Path) -> Result<(), ApfsStorageError> {
        self.verify_controller_path(destination)?;
        crate::copy::copy_and_verify_blocking(source, destination)
            .map(|report| {
                cowshed_os::eprintln!("cowshed: verified copy {} -> {}; regular-file allocated bytes: source {}, copied {}; content {}",
                source.display(),
                destination.display(),
                report.source_allocated_bytes,
                report.copied_allocated_bytes,
                report.digest.to_hex());
            })
            .map_err(host_error)
    }

    /// Hold the payload `image`: a directory inside the store, at its image path or mounted,
    /// with readable metadata. A pending fence outside staging is a publication nobody may open.
    fn attach_verified(&self, image: &Path) -> Result<Self::Attachment, ApfsStorageError> {
        self.require_store_image(image)?;
        let metadata = read_metadata(image)?;
        if metadata.publication_state == PublicationState::PendingFence
            && !image
                .components()
                .any(|component| component.as_os_str() == super::recovery::STAGING_NAMESPACE)
        {
            return Err(ApfsStorageError::PendingPublication(image.to_owned()));
        }
        payload_root(&self.payloads, image)?;
        Ok(DirectoryAttachment::new(image.to_owned()))
    }

    fn attach_mounted(
        &self,
        image: &Path,
        mount_point: &Path,
        access: MountAccess,
        browse: bool,
    ) -> Result<Self::Attachment, ApfsStorageError> {
        let attachment = self.attach_verified(image)?;
        self.mount(&attachment, mount_point, access, browse)?;
        Ok(attachment)
    }

    /// Mount the attachment's payload at `mount_point` by moving it there. A directory cannot be
    /// mounted read-only: whoever reaches the tree can write it, so a read-only mount is refused
    /// rather than promised. `browse` is a Finder presentation flag with no meaning here.
    fn mount(
        &self,
        attachment: &Self::Attachment,
        mount_point: &Path,
        access: MountAccess,
        _browse: bool,
    ) -> Result<(), ApfsStorageError> {
        if access == MountAccess::ReadOnly {
            return Err(self.unsupported(SubstrateOperation::ReadOnlyMount));
        }
        self.verify_controller_path(mount_point)?;
        if let Some(bound) = attachment.bound()
            && bound != mount_point
        {
            return Err(ApfsStorageError::Host(format!(
                "{} is already mounted at {}",
                attachment.image.display(),
                bound.display()
            )));
        }
        bind(&self.payloads, &attachment.image, mount_point)?;
        attachment.set_bound(Some(mount_point.to_owned()));
        Ok(())
    }

    /// Reuse a surviving mount of `image` at `mount_point`, or mount it there.
    fn attach_and_mount_resumable(
        &self,
        image: &Path,
        mount_point: &Path,
        _workspace: &LifecycleWorkspace,
    ) -> Result<ResumedMount<Self::Attachment>, ApfsStorageError> {
        self.require_store_image(image)?;
        self.verify_controller_path(mount_point)?;
        // A directory payload is either home or bound: there is no attached-but-unmounted state.
        let found = match settle(&self.payloads, image)? {
            Payload::Mounted(current) if current == mount_point => FoundMount::Mounted,
            Payload::Mounted(_) | Payload::Home => FoundMount::Detached,
        };
        bind(&self.payloads, image, mount_point)?;
        let attachment = DirectoryAttachment::new(image.to_owned());
        attachment.set_bound(Some(mount_point.to_owned()));
        Ok(ResumedMount {
            attachment,
            found,
            attach_mount_work: None,
        })
    }

    fn rename_volume(
        &self,
        _attachment: &Self::Attachment,
        _mount_point: &Path,
        _volume_name: &str,
    ) -> Result<(), ApfsStorageError> {
        Err(self.unsupported(SubstrateOperation::VolumeLabel))
    }

    fn mint_workspace_credentials(
        &self,
        workspace: &LifecycleWorkspace,
        image_path: &Path,
        mount_point: &Path,
        private_key_path: &Path,
    ) -> Result<(), ApfsStorageError> {
        self.verify_controller_path(image_path)?;
        self.verify_controller_path(mount_point)?;
        self.verify_controller_path(private_key_path)?;
        let metadata = read_metadata(image_path)?;
        if metadata.repo_id != *workspace.repo()
            || metadata.workspace != *workspace.name()
            || metadata.workspace_incarnation != *workspace.incarnation()
        {
            return Err(ApfsStorageError::MarkerMismatch(format!(
                "credential environment metadata disagrees with workspace: {}",
                image_path.display()
            )));
        }
        mint_workspace_credentials(
            workspace,
            mount_point,
            metadata.platform,
            metadata.grants.port_block,
            private_key_path,
        )
        .map_err(host_error)
    }

    fn write_marker(
        &self,
        mount_point: &Path,
        workspace: &LifecycleWorkspace,
        forked_from: Option<&WorkspaceName>,
        identity: &OperationIdentity,
    ) -> Result<(), ApfsStorageError> {
        self.verify_controller_path(mount_point)?;
        let marker_path = mount_point.join(WORKSPACE_MARKER_PATH);
        if let Ok(existing) = WorkspaceMarker::read_from(&marker_path)
            && existing.repo_id == *workspace.repo()
            && existing.project_root == identity.project_root
            && existing.workspace == *workspace.name()
            && existing.workspace_incarnation == *workspace.incarnation()
            && existing.role == workspace.role()
            && existing.base_commit == identity.base_commit
            && existing.created_at == identity.created_at
            && existing.forked_from.as_ref() == forked_from
        {
            existing
                .validate()
                .map_err(|error| ApfsStorageError::MarkerMismatch(error.to_string()))?;
            return validate_public_workspace_assets(
                &OwnedRepoIds::sole(workspace.repo().clone()),
                workspace.name(),
                workspace.incarnation(),
                mount_point,
            )
            .map_err(|error| ApfsStorageError::MarkerMismatch(error.to_string()));
        }
        // A clone arrives with its source's marker in place: that marker is the lineage.
        let lineage = clone_lineage_from(&marker_path, workspace.repo());
        // Preserve a restored tree's revision; a newly minted tree already has its owned links.
        let copied = match WorkspaceMarker::read_from(&marker_path) {
            Ok(old) => Some(old).filter(|old| {
                forked_from.is_none()
                    && old.repo_id == *workspace.repo()
                    && old.workspace == *workspace.name()
            }),
            Err(crate::metadata::MetadataError::Io { source, .. })
                if source.kind() == io::ErrorKind::NotFound =>
            {
                None
            }
            Err(error) => return Err(ApfsStorageError::MarkerMismatch(error.to_string())),
        };
        let owned_links_revision = copied.map_or(crate::metadata::OWNED_LINKS_REVISION, |old| {
            old.owned_links_revision
        });
        let marker = WorkspaceMarker {
            version: MARKER_VERSION,
            repo_id: workspace.repo().clone(),
            project_root: identity.project_root.clone(),
            workspace: workspace.name().clone(),
            workspace_incarnation: workspace.incarnation().clone(),
            role: workspace.role(),
            base_commit: identity.base_commit.clone(),
            created_at: identity.created_at.clone(),
            forked_from: forked_from.cloned(),
            created_trace: identity.created_trace.clone(),
            lineage: Some(lineage),
            owned_links_revision,
        };
        marker.validate().map_err(host_error)?;
        let parent = marker_path.parent().ok_or(ApfsStorageError::InvalidPlan(
            "workspace marker has no parent",
        ))?;
        fs::create_dir_all(parent)
            .map_err(|error| io_error("create marker directory", parent, error))?;
        crate::metadata::write_json(&marker_path, &marker).map_err(host_error)
    }

    fn validate_marker(
        &self,
        mount_point: &Path,
        expected: &MarkerExpectation,
    ) -> Result<(), ApfsStorageError> {
        let marker_path = mount_point.join(WORKSPACE_MARKER_PATH);
        let marker = WorkspaceMarker::read_from(&marker_path)
            .map_err(|error| ApfsStorageError::MarkerMismatch(error.to_string()))?;
        if expected.repos.accepts(&marker.repo_id)
            && marker.workspace == expected.workspace
            && marker.workspace_incarnation == expected.incarnation
        {
            validate_public_workspace_assets(
                &expected.repos,
                &marker.workspace,
                &marker.workspace_incarnation,
                mount_point,
            )
            .map_err(|error| ApfsStorageError::MarkerMismatch(error.to_string()))
        } else {
            Err(ApfsStorageError::MarkerMismatch(format!(
                "{} does not match {}/{}",
                marker_path.display(),
                expected.repos,
                expected.workspace,
            )))
        }
    }

    fn validate_staged_companion(&self, path: &Path) -> Result<(), ApfsStorageError> {
        self.verify_controller_path(path)?;
        validate_private_key(path).map_err(host_error)
    }

    /// Release the attachment: move its payload home from where this handle mounted it. A
    /// `WhenIdle` release refuses while any process holds anything in the tree.
    fn detach(
        &self,
        attachment: Self::Attachment,
        intent: DetachIntent,
    ) -> Result<(), ApfsStorageError> {
        if let Some(mount_point) = attachment.bound() {
            unbind(
                &self.payloads,
                &self.census,
                &attachment.image,
                &mount_point,
                intent,
            )?;
        }
        Ok(())
    }

    /// A mounted workspace must be mounted at its own mountpoint and carry its own marker;
    /// there are no mount flags to heal. A dataset whose record stands while its mount is lost
    /// ([`Self::lost_mount`]) is first mounted again from its own `mountpoint`, so the tree that
    /// is judged is the workspace's and never the empty directory an unmounted mountpoint is.
    fn heal_mount(
        &self,
        workspace: &LifecycleWorkspace,
        mount_point: &Path,
    ) -> Result<bool, ApfsStorageError> {
        let canonical = layout(&self.config, workspace.repo())?
            .canonical_image(workspace.name())?
            .image()
            .to_owned();
        let mut mounted_here = false;
        if let Payloads::Datasets(datasets) = &self.payloads
            && recorded_mount(&canonical)?.is_some()
        {
            datasets.settle(&canonical, &mut || {
                // The dataset is about to be mounted again: that mount is this workspace's attach.
                let published = crate::storage::apfs::published_now(self, workspace)?;
                crate::storage::apfs::advance_revision(self, &canonical, &published)?;
                mounted_here = true;
                Ok(())
            })?;
        }
        let Some(current) = observed_mount(&canonical)? else {
            return Ok(mounted_here);
        };
        if current != mount_point
            || !self.marker_names(
                &current,
                workspace.repo(),
                workspace.name(),
                workspace.incarnation(),
            )
        {
            return Err(ApfsStorageError::Host(format!(
                "cannot use the mount of {} at {}: {} is its mountpoint, and the tree there must carry the {}/{} marker for incarnation {}",
                canonical.display(),
                current.display(),
                mount_point.display(),
                workspace.repo(),
                workspace.name(),
                workspace.incarnation()
            )));
        }
        Ok(mounted_here)
    }

    fn mount_settled(
        &self,
        workspace: &LifecycleWorkspace,
        mount_point: &Path,
    ) -> Result<bool, ApfsStorageError> {
        let storage = layout(&self.config, workspace.repo())?;
        let canonical = storage
            .canonical_image(workspace.name())?
            .image()
            .to_owned();
        if observed_mount(&canonical)?.as_deref() != Some(mount_point)
            || !self.marker_names(
                mount_point,
                workspace.repo(),
                workspace.name(),
                workspace.incarnation(),
            )
            // The mount is proven by incarnation, the volume's identity: a grant revision the
            // record advanced since the caller read it is the same settled volume (07_api.md), and
            // which revision a supervisor serves is its own reread.
            || !matches!(
                self.workspace_snapshot(workspace.repo(), workspace.name())?,
                Some((derived, _)) if derived.workspace.incarnation() == workspace.incarnation()
                    && matches!(derived.mount_state, MountState::Mounted { .. })
            )
        {
            return Ok(false);
        }
        let Some(target) = crate::build_volume::link::linked(mount_point).map_err(host_error)?
        else {
            return Ok(true);
        };
        let build = crate::build_volume::BuildVolumeLayout::new(storage.project())?;
        let Some(id) = build.volume_at(&target) else {
            return Ok(false);
        };
        Ok(matches!(
            build
                .resolve_link(workspace.name(), &id)
                .map_err(host_error)?,
            crate::build_volume::LinkResolution::Keep
        ) && observed_mount(&build.image(&id))?.as_deref() == Some(build.mount(&id).as_path())
            && self.mount_stands(&build.mount(&id))?)
    }

    /// A directory payload is no kernel mount, so nothing it holds can lose one. A dataset is
    /// one: the answer is the dataset that the workspace's mount record, or the record of the
    /// build volume its checkout links, places at a mountpoint where the kernel has nothing of
    /// the store's root mounted, as a pool import that mounted nothing or a `zfs unmount`
    /// cowshed did not make leaves it. Read from the records, the kernel and `zfs list` alone;
    /// [`Self::heal_mount`] and the build link's settle are what mount it again.
    fn lost_mount(
        &self,
        workspace: &LifecycleWorkspace,
        mount_point: &Path,
    ) -> Result<Option<String>, ApfsStorageError> {
        let Payloads::Datasets(datasets) = &self.payloads else {
            return Ok(None);
        };
        let storage = layout(&self.config, workspace.repo())?;
        let canonical = storage
            .canonical_image(workspace.name())?
            .image()
            .to_owned();
        // A workspace at home is detached: it holds no mount to lose.
        let Some(recorded) = recorded_mount(&canonical)? else {
            return Ok(None);
        };
        if let Some(dataset) = datasets.lost_at(&recorded)? {
            return Ok(Some(dataset));
        }
        let Some(target) = crate::build_volume::link::linked(mount_point).map_err(host_error)?
        else {
            return Ok(None);
        };
        let build = crate::build_volume::BuildVolumeLayout::new(storage.project())?;
        let Some(id) = build.volume_at(&target) else {
            return Ok(None);
        };
        match recorded_mount(&build.image(&id))? {
            Some(recorded) => datasets.lost_at(&recorded),
            None => Ok(None),
        }
    }

    /// The workspace's mount, kept: the canonical payload must be mounted, through this handle,
    /// at the workspace's mountpoint. The mount id is the mount record's inode.
    fn retain_mounted(
        &self,
        workspace: &LifecycleWorkspace,
        attachment: Self::Attachment,
    ) -> Result<u64, ApfsStorageError> {
        let expected = main_aware_mount_point(&self.config, workspace.repo(), workspace.name())?;
        let canonical = layout(&self.config, workspace.repo())?
            .canonical_image(workspace.name())?
            .image()
            .to_owned();
        if attachment.image != canonical
            || attachment.bound().as_deref() != Some(expected.as_path())
            || settle(&self.payloads, &canonical)? != Payload::Mounted(expected.clone())
        {
            return Err(ApfsStorageError::Host(format!(
                "retained attachment of {} is not mounted at {}'s mountpoint {}",
                attachment.image.display(),
                workspace.name(),
                expected.display()
            )));
        }
        binding_id(&canonical)
    }

    fn detach_mounted(
        &self,
        workspace: &LifecycleWorkspace,
        intent: DetachIntent,
    ) -> Result<(), ApfsStorageError> {
        let canonical = layout(&self.config, workspace.repo())?
            .canonical_image(workspace.name())?
            .image()
            .to_owned();
        if !path_exists(&canonical)? {
            return Ok(());
        }
        let mount_point = main_aware_mount_point(&self.config, workspace.repo(), workspace.name())?;
        unbind(
            &self.payloads,
            &self.census,
            &canonical,
            &mount_point,
            intent,
        )
    }

    fn ensure_linked_build_volume(
        &self,
        workspace: &LifecycleWorkspace,
        checkout: &Path,
    ) -> Result<(), ApfsStorageError> {
        let Some(target) = crate::build_volume::link::linked(checkout).map_err(host_error)? else {
            return Ok(());
        };
        let build = crate::build_volume::BuildVolumeLayout::new(
            layout(&self.config, workspace.repo())?.project(),
        )?;
        let id = build.volume_at(&target).ok_or_else(|| {
            ApfsStorageError::Host(format!(
                "{} names {}, which is not one of this project's build volumes",
                checkout.join(crate::build_volume::BUILD_LINK).display(),
                target.display()
            ))
        })?;
        self.settle_build_link(
            &build,
            workspace.name(),
            workspace.incarnation(),
            checkout,
            &id,
        )
    }

    /// A dataset project's containers go with it; a directory project has none.
    fn release_project_containers(&self, repo: &RepoId) -> Result<(), ApfsStorageError> {
        match &self.payloads {
            Payloads::Datasets(datasets) => {
                let main = layout(&self.config, repo)?.main_image()?;
                datasets.destroy_project_containers(main.image())
            }
            Payloads::Directories => Ok(()),
        }
    }
    /// A directory build volume is a directory: nothing is attached to detach.
    fn detach_owned_build_volumes(&self, _: &LifecycleWorkspace) -> Result<(), ApfsStorageError> {
        Ok(())
    }

    /// Raise the workspace's cap, its dataset's `refquota`, in place: nothing is unmounted. A
    /// plain directory has no cap to raise.
    fn resize(
        &self,
        _workspace: &LifecycleWorkspace,
        image: &Path,
        _mount_point: &Path,
        capacity: ImageCapacity,
    ) -> Result<ResizeOutcome, ApfsStorageError> {
        self.grow_payload(image, capacity, SubstrateOperation::ResizeWorkspace)
    }

    fn defragment(
        &self,
        _workspace: &LifecycleWorkspace,
        _image: &Path,
        _mount_point: &Path,
    ) -> Result<DefragmentOutcome, ApfsStorageError> {
        Err(self.unsupported(SubstrateOperation::DefragmentWorkspace))
    }

    fn restore_adopted_checkout(
        &self,
        workspace: &LifecycleWorkspace,
        source_checkout: &Path,
        pre_cowshed_checkout: &Path,
    ) -> Result<(), ApfsStorageError> {
        if !workspace.name().is_main()
            || source_checkout != self.config.checkout_path
            || pre_cowshed_checkout != pre_cowshed_path(source_checkout)
        {
            return Err(ApfsStorageError::InvalidPlan(
                "adoption rollback does not target this host's canonical main",
            ));
        }
        self.detach_mounted(workspace, DetachIntent::WhenIdle)?;
        restore_adopted_checkout_paths(source_checkout, pre_cowshed_checkout)
    }

    fn vacate_adopted_checkout(
        &self,
        source_checkout: &Path,
        pre_cowshed_checkout: &Path,
    ) -> Result<(), PublicationError> {
        if !source_checkout.is_absolute()
            || pre_cowshed_checkout != pre_cowshed_path(source_checkout)
        {
            return Err(PublicationError::rolled_back(
                ApfsStorageError::InvalidPlan("invalid adopt checkout or pre-cowshed handoff"),
            ));
        }
        self.vacate_checkout_to(source_checkout, pre_cowshed_checkout)
    }

    fn vacate_plain_checkout(
        &self,
        checkout: &Path,
        preserved: &Path,
    ) -> Result<(), PublicationError> {
        if !checkout.is_absolute()
            || !preserved.is_absolute()
            || preserved == checkout
            || preserved == pre_cowshed_path(checkout)
            || preserved.parent() != checkout.parent()
        {
            return Err(PublicationError::rolled_back(
                ApfsStorageError::InvalidPlan("invalid plain checkout or preserved handoff"),
            ));
        }
        self.vacate_checkout_to(checkout, preserved)
    }

    fn require_vacant_checkout(&self, checkout: &Path) -> Result<(), ApfsStorageError> {
        if !checkout.is_absolute() || checkout != self.config.checkout_path {
            return Err(ApfsStorageError::InvalidPlan(
                "a replacement mounts only at this host's canonical checkout",
            ));
        }
        if self.mounted_payload_at(checkout)? {
            return Err(ApfsStorageError::InvalidPlan(
                "a payload is still mounted at the checkout a replacement mounts on",
            ));
        }
        match mount_point_state(checkout)? {
            MountPointState::Vacant => Ok(()),
            MountPointState::Absent | MountPointState::Link | MountPointState::Occupied => {
                Err(ApfsStorageError::InvalidPlan(
                    "the checkout a replacement mounts on is not an empty directory",
                ))
            }
        }
    }

    fn publish_metadata(
        &self,
        image: &Path,
        workspace: &LifecycleWorkspace,
        revision: Revision,
        policy: MetadataPolicy,
        identity: Option<&OperationIdentity>,
        source_image: Option<&Path>,
    ) -> Result<(), ApfsStorageError> {
        self.verify_controller_path(image)?;
        validate_image(image)?;
        ensure_parent(image)?;
        let preserved = match (policy, source_image) {
            (MetadataPolicy::Preserve | MetadataPolicy::PendingFence, Some(source)) => {
                Some(read_metadata(source)?)
            }
            (MetadataPolicy::Preserve | MetadataPolicy::PendingFence, None) => {
                return Err(ApfsStorageError::InvalidPlan(
                    "preserved metadata requires a source image",
                ));
            }
            (MetadataPolicy::Fresh | MetadataPolicy::FreshPendingFence, _) => None,
        };
        let fresh_identity = || {
            identity.ok_or(ApfsStorageError::InvalidPlan(
                "fresh metadata requires operation identity",
            ))
        };
        let mut grants = match &preserved {
            Some(metadata) => metadata.grants.clone(),
            None => fresh_identity()?.grants.clone(),
        };
        grants.revision = revision.get();
        let updated_at = identity.map_or_else(
            || {
                preserved
                    .as_ref()
                    .map(|metadata| metadata.updated_at.clone())
                    .unwrap_or_default()
            },
            |identity| identity.created_at.clone(),
        );
        let info_snapshot = match &preserved {
            None => {
                let identity = fresh_identity()?;
                WorkspaceInfoSnapshot {
                    project_root: identity.project_root.clone(),
                    role: workspace.role(),
                    base_commit: identity.base_commit.clone(),
                    branch: identity.branch.clone(),
                    created_at: identity.created_at.clone(),
                    forked_from: identity.forked_from.clone(),
                    captured_at: identity.created_at.clone(),
                    stale: false,
                    git_worktree: identity.git_worktree,
                }
            }
            Some(metadata) => {
                let mut info = metadata.info_snapshot.clone();
                info.role = workspace.role();
                if let Some(identity) = identity {
                    info.captured_at.clone_from(&identity.created_at);
                    info.stale = false;
                }
                info
            }
        };
        DetachedWorkspaceMetadata {
            version: SIDECAR_VERSION,
            repo_id: workspace.repo().clone(),
            workspace: workspace.name().clone(),
            workspace_incarnation: workspace.incarnation().clone(),
            platform: host_platform(),
            publication_state: match policy {
                MetadataPolicy::FreshPendingFence | MetadataPolicy::PendingFence => {
                    PublicationState::PendingFence
                }
                MetadataPolicy::Fresh | MetadataPolicy::Preserve => PublicationState::Active,
            },
            updated_at,
            grants,
            info_snapshot,
        }
        .write_for_image(image)
        .map_err(host_error)
    }

    fn activate_pending(
        &self,
        image: &Path,
        workspace: &LifecycleWorkspace,
    ) -> Result<(), ApfsStorageError> {
        self.verify_controller_path(image)?;
        let mut metadata = read_metadata(image)?;
        if metadata.repo_id != *workspace.repo()
            || metadata.workspace != *workspace.name()
            || metadata.workspace_incarnation != *workspace.incarnation()
            || metadata.grants.revision != workspace.revision().get()
            || metadata.publication_state != PublicationState::PendingFence
        {
            return Err(ApfsStorageError::MarkerMismatch(format!(
                "pending metadata disagrees with activation target: {}",
                image.display()
            )));
        }
        metadata.publication_state = PublicationState::Active;
        metadata.write_for_image(image).map_err(host_error)
    }

    fn retire_image(&self, canonical: &Path, trash: &Path) -> Result<(), ApfsStorageError> {
        self.require_store_image(canonical)?;
        self.require_store_image(trash)?;
        // Retirement moves the payload, never its mounted binding record.
        require_home(&self.payloads, canonical)?;
        if let Payloads::Datasets(datasets) = &self.payloads {
            // Refused before anything moves: a retired workspace must be destroyable.
            let forks = datasets.dependents(canonical)?;
            if !forks.is_empty() {
                return Err(ApfsStorageError::DependentForks {
                    payload: canonical.to_owned(),
                    forks,
                });
            }
        }
        ensure_parent(trash)?;
        self.validate_staged_companion(&companion_path(canonical))?;
        retire_payload(canonical, trash, |from, to| self.rename_payload(from, to))
    }

    fn release_workspace(
        &self,
        config: &ApfsSubstrateConfig,
        retired: &RetiredRef,
    ) -> Result<(), ApfsStorageError> {
        self.release_canonical_workspace(config, retired)
    }

    fn reclaim_image(&self, image: &Path) -> Result<(), ApfsStorageError> {
        use super::deletion_log::{self, DeletionKind, DeletionOp};
        if self.delete_payload(image)? {
            deletion_log::log_deletion_for_image(
                image,
                DeletionOp::ReclaimImage,
                DeletionKind::Image,
                image,
            );
            sync_parent_path(image)?;
        }
        Self::remove_companion(image)?;
        Self::remove_sidecar(image)?;
        sync_parent_path(image)
    }

    fn reclaim_retired(
        &self,
        config: &ApfsSubstrateConfig,
        retired: &RetiredRef,
    ) -> Result<(), ApfsStorageError> {
        self.reclaim_retired_record(config, retired)
    }

    fn list(&self, repo: &RepoId) -> Result<Vec<StorageFact>, ApfsStorageError> {
        self.published_facts(repo)
    }

    fn published_workspace(
        &self,
        repo: &RepoId,
        name: &WorkspaceName,
    ) -> Result<Option<LifecycleWorkspace>, ApfsStorageError> {
        self.canonical_metadata(repo, name)?
            .filter(|metadata| metadata.publication_state == PublicationState::Active)
            .map(|metadata| metadata_workspace_ref(&metadata))
            .transpose()
    }

    fn workspace_mount_state(
        &self,
        workspace: &LifecycleWorkspace,
    ) -> Result<MountState, ApfsStorageError> {
        match self.workspace_snapshot(workspace.repo(), workspace.name())? {
            Some((derived, _)) if derived.workspace == *workspace => Ok(derived.mount_state),
            _ => Err(ApfsStorageError::InvalidPlan("workspace is not published")),
        }
    }

    /// Every published workspace's payload binding, joined when it is bound at the workspace's
    /// own mountpoint and the tree there carries its marker, refused otherwise, workspace by
    /// workspace.
    fn mounts(&self, repo: &RepoId) -> Result<Vec<MountJoin>, ApfsStorageError> {
        let storage = layout(&self.config, repo)?;
        let mut mounts = Vec::new();
        for fact in self.published_facts(repo)? {
            let canonical = storage
                .canonical_image(fact.workspace.name())?
                .image()
                .to_owned();
            let Some(current) = observed_mount(&canonical)? else {
                continue;
            };
            let mount_point =
                main_aware_mount_point(&self.config, fact.workspace.repo(), fact.workspace.name())?;
            mounts.push(self.join_payload(
                &canonical,
                current,
                mount_point,
                &fact.workspace,
                fact.volume_key,
            )?);
        }
        Ok(mounts)
    }

    fn recover_pending(
        &self,
        config: &ApfsSubstrateConfig,
        held_locks: &[PathBuf],
    ) -> Result<(), ApfsStorageError> {
        self.recover_store(config, held_locks)
    }

    /// The bytes the workspace's tree allocates, walked, never estimated: a directory has no
    /// volume statistics to read.
    fn stats(
        &self,
        workspace: &LifecycleWorkspace,
        image: &Path,
    ) -> Result<SubstrateStats, ApfsStorageError> {
        validate_image(image)?;
        let detached = read_metadata(image)?;
        if detached.publication_state == PublicationState::PendingFence {
            return Err(ApfsStorageError::PendingPublication(image.to_owned()));
        }
        if detached.repo_id != *workspace.repo()
            || detached.workspace != *workspace.name()
            || detached.workspace_incarnation != *workspace.incarnation()
        {
            return Err(ApfsStorageError::MarkerMismatch(format!(
                "detached metadata disagrees with active payload {}",
                image.display()
            )));
        }
        let root = observed_payload_root(image)?;
        let usage = tree_usage(&root).map_err(|error| io_error("measure payload", &root, error))?;
        Ok(SubstrateStats {
            logical_bytes: usage.logical,
            allocated_bytes: usage.allocated,
        })
    }

    fn preview_gc(
        &self,
        config: &ApfsSubstrateConfig,
        repo: &RepoId,
        options: StorageGcOptions,
    ) -> Result<StorageGcPlan, ApfsStorageError> {
        if config.store_root != self.config.store_root {
            return Err(ApfsStorageError::InvalidPlan(
                "GC config differs from host storage root",
            ));
        }
        let project = layout(config, repo)?.project().project_root.clone();
        self.preview_gc_project(&project, repo, std::time::SystemTime::now(), &[], options)
            .map(|(plan, _)| plan)
    }

    fn execute_gc(
        &self,
        config: &ApfsSubstrateConfig,
        plan: StorageGcPlan,
    ) -> Result<StorageGcReport, ApfsStorageError> {
        if config.store_root != self.config.store_root {
            return Err(ApfsStorageError::InvalidPlan(
                "GC config differs from host storage root",
            ));
        }
        let project = layout(config, plan.repo())?.project().project_root.clone();
        self.execute_gc_plan(&project, plan)
    }
}

impl DirectoryExecutionHost {
    /// The refusal of a physical-volume operation this store's substrate does not have.
    pub(super) fn unsupported(&self, operation: SubstrateOperation) -> ApfsStorageError {
        ApfsStorageError::Unsupported {
            substrate: self.substrate(),
            operation,
        }
    }

    /// The payload `image` as a capped dataset: its datasets, the directory it is mounted at now
    /// and its `refquota`. A plain directory has no cap, so `operation` is refused there; a
    /// dataset an operator left uncapped has none to read or raise.
    fn capped_payload(
        &self,
        image: &Path,
        operation: SubstrateOperation,
    ) -> Result<(&zfs::ZfsPayloads, PathBuf, ImageCapacity), ApfsStorageError> {
        let Payloads::Datasets(datasets) = &self.payloads else {
            return Err(self.unsupported(operation));
        };
        let directory = match settle(&self.payloads, image)? {
            Payload::Home => image.to_owned(),
            Payload::Mounted(mount_point) => mount_point,
        };
        let capacity = datasets.capacity(&directory)?.ok_or_else(|| {
            host_error(format_args!(
                "the dataset of {} has no refquota: it is uncapped, so it has no capacity",
                image.display()
            ))
        })?;
        Ok((datasets, directory, ImageCapacity::from_bytes(capacity)))
    }

    /// The cap of the payload `image`.
    pub(super) fn payload_capacity(
        &self,
        image: &Path,
        operation: SubstrateOperation,
    ) -> Result<ImageCapacity, ApfsStorageError> {
        self.capped_payload(image, operation)
            .map(|(_, _, capacity)| capacity)
    }

    /// Raise the cap of the payload `image` to `capacity`, read back from the dataset. Like an
    /// image's resize it only ever grows: a request that does not exceed the cap is refused
    /// before anything is set.
    pub(super) fn grow_payload(
        &self,
        image: &Path,
        capacity: ImageCapacity,
        operation: SubstrateOperation,
    ) -> Result<ResizeOutcome, ApfsStorageError> {
        let (datasets, directory, previous) = self.capped_payload(image, operation)?;
        if capacity <= previous {
            return Err(ApfsStorageError::CapacityNotGrowing {
                current: previous,
                requested: capacity,
            });
        }
        datasets.set_capacity(&directory, capacity.bytes())?;
        let observed = datasets
            .capacity(&directory)?
            .map_or(ImageCapacity::from_bytes(0), ImageCapacity::from_bytes);
        if observed < capacity {
            return Err(ApfsStorageError::ResizeNotObserved {
                requested: capacity,
                observed,
            });
        }
        Ok(ResizeOutcome {
            previous,
            capacity: observed,
        })
    }

    /// The CA companion beside `image`, which recovery requires to be a private regular file.
    fn recovery_companion(
        &self,
        image: &Path,
        layout_name: &'static str,
    ) -> Result<PathBuf, ApfsStorageError> {
        use std::os::unix::fs::PermissionsExt;
        let companion = companion_path(image);
        self.verify_controller_path(&companion)?;
        let missing = || ApfsStorageError::MissingCaCompanion {
            layout: layout_name,
            image: image.to_owned(),
            companion: companion.clone(),
        };
        match fs::symlink_metadata(&companion) {
            Ok(metadata)
                if metadata.file_type().is_file()
                    && metadata.permissions().mode() & 0o777 == 0o600 =>
            {
                Ok(companion.clone())
            }
            Ok(_) => Err(missing()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Err(missing()),
            Err(error) => Err(io_error("inspect recovery CA companion", &companion, error)),
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
#[cfg(test)]
mod zfs_tests;
