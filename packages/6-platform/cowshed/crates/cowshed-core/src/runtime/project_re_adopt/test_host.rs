//! Directory-backed `RuntimeStorageHost` implementing the re-adoption substrate hooks
//! (`re_adopt_volume_holders`, `retain_re_adopt_source`, `mount_re_adopt_sources`,
//! `release_re_adopt_sources`, `copy_re_adopt_build`, `require_sparse_replacement`,
//! `publish_re_adopt_build`) over ordinary directories so `runtime::project_re_adopt` tests prove
//! the full production `StorageProjectRuntimeHost::re_adopt_main` / `record_missing_main` /
//! `resume_re_adopt` / `rerecord_missing_main_git` orchestration in milliseconds without real
//! macOS `.dmg` attach/mount cycles.

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime};

use cowshed_apfs::image::ImageCapacity;
use cowshed_apfs::store_lock::{ExistingLocks, LockMode};
use cowshed_apfs::{DetachIntent, MountAccess};
use cowshed_os::process::Holder;

use crate::api::dto::{StoreSubstrate, SubstrateOperation};
use crate::api::held_lock::LockHolding;
use crate::build_volume::{
    BuildVolumeId, BuildVolumeLayout, BuildVolumeRecord, BuildVolumeRole, BuildVolumeState,
    CapturedBuildVolume, Registrant, Registration, ReleaseClaim,
};
use crate::capabilities::BuildStatePath;
use crate::metadata::{
    DetachedWorkspaceMetadata, Platform, WorkspaceName, append_suffix, sidecar_path,
};
use crate::repository::RepoId;
use crate::runtime::build_volumes::{HeldVolume, Quiet};
use crate::runtime::storage_host::RuntimeStorageHost;
use crate::storage::apfs::native::{
    BuildVolumeClaim, BuildVolumeRefusal, BuildVolumeRelease, CompactedSeed, CompactionSource,
    SeedCatchUp, SeedCompaction,
};
use crate::storage::apfs::{
    ApfsExecutionHost, ApfsStorageError, ApfsSubstrateConfig, COMPANION_SUFFIX, Labelled,
    MarkerExpectation, MetadataPolicy, PendingAdoption, PublicationError, ResumableClone,
    ResumedMount,
};
use crate::storage::directory::DirectoryExecutionHost;
use crate::storage::lifecycle::{
    DefragmentOutcome, DerivedWorkspace, LifecycleFact, LifecycleWorkspace, MountJoin, MountState,
    OperationIdentity, ResizeOutcome, RetiredRef, Revision, StorageFact, StorageGcOptions,
    StorageGcPlan, StorageGcReport, SubstrateStats,
};
use crate::storage::recovery::re_adopt_plan::{
    EmptySlotPlan, MainKind, MissingBuildKind, PublishPlan, RecordState, SwapPlan, build_swap_plan,
    empty_build_slot_plan, retained_build_publication_plan,
};
use crate::storage::recovery::{
    MissingMainBuild, ReAdoptBuild, ReAdoptEmptyBuild, ReAdoptMain, ReAdoptSource,
};

#[derive(Default)]
pub(super) struct ReAdoptFaults {
    /// Simulated process holders keyed by mount point path.
    pub holders: BTreeMap<PathBuf, Vec<Holder>>,
    /// When set, `retain_re_adopt_source` writes this file into `source.checkout` right after
    /// vacating it, simulating an underlay file blocking `require_vacant_checkout` at the
    /// prepublication boundary (after `copy_re_adopt_build` has staged the replacement build).
    pub plant_publication_blocker: Option<(String, Vec<u8>)>,
    /// When set, the next `copy_tree` call refuses once with this message.
    pub refuse_next_copy_tree: Option<String>,
    /// Capacity reported by `attached_capacity_bytes` (defaults to 1 GiB).
    pub capacity_bytes: Option<u64>,
}

fn fault_registry() -> &'static Mutex<BTreeMap<PathBuf, Arc<Mutex<ReAdoptFaults>>>> {
    static REGISTRY: OnceLock<Mutex<BTreeMap<PathBuf, Arc<Mutex<ReAdoptFaults>>>>> =
        OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(BTreeMap::new()))
}

pub(super) fn register_faults(store_root: &Path, faults: Arc<Mutex<ReAdoptFaults>>) {
    fault_registry()
        .lock()
        .expect("fault registry lock")
        .insert(store_root.to_owned(), faults);
}

pub(super) fn unregister_faults(store_root: &Path) {
    fault_registry()
        .lock()
        .expect("fault registry lock")
        .remove(store_root);
}

pub(super) struct ReAdoptDirectoryHost {
    inner: DirectoryExecutionHost,
    faults: Arc<Mutex<ReAdoptFaults>>,
}

impl ReAdoptDirectoryHost {
    pub(super) fn open_registered(
        config: ApfsSubstrateConfig,
        _repo: &RepoId,
        _adopting: Option<StoreSubstrate>,
    ) -> Result<Self, ApfsStorageError> {
        let faults = fault_registry()
            .lock()
            .expect("fault registry lock")
            .get(&config.store_root)
            .cloned()
            .unwrap_or_else(|| Arc::new(Mutex::new(ReAdoptFaults::default())));
        Ok(Self {
            inner: DirectoryExecutionHost::new(config)?,
            faults,
        })
    }

    fn path_exists(path: &Path) -> Result<bool, ApfsStorageError> {
        match fs::symlink_metadata(path) {
            Ok(_) => Ok(true),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(ApfsStorageError::Host(format!(
                "inspect {}: {error}",
                path.display()
            ))),
        }
    }

    /// Move a mounted `DirectoryExecutionHost` payload (symlink `image -> mount_point`) back home
    /// to `image`, leaving `mount_point` as an empty directory.
    fn detach_directory_image(image: &Path) -> Result<(), ApfsStorageError> {
        let meta = match fs::symlink_metadata(image) {
            Ok(meta) => meta,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => {
                return Err(ApfsStorageError::Host(format!(
                    "inspect {}: {error}",
                    image.display()
                )));
            }
        };
        if !meta.file_type().is_symlink() {
            return Ok(());
        }
        let mount_point = fs::read_link(image).map_err(|error| {
            ApfsStorageError::Host(format!("read mount link {}: {error}", image.display()))
        })?;
        fs::remove_file(image).map_err(|error| {
            ApfsStorageError::Host(format!("remove mount link {}: {error}", image.display()))
        })?;
        fs::rename(&mount_point, image).map_err(|error| {
            ApfsStorageError::Host(format!(
                "move payload {} -> {}: {error}",
                mount_point.display(),
                image.display()
            ))
        })?;
        fs::create_dir(&mount_point).map_err(|error| {
            ApfsStorageError::Host(format!(
                "restore empty mountpoint {}: {error}",
                mount_point.display()
            ))
        })
    }

    fn move_if_present(from: &Path, to: &Path) -> Result<(), ApfsStorageError> {
        if !Self::path_exists(from)? {
            return Ok(());
        }
        if let Some(parent) = to.parent() {
            fs::create_dir_all(parent).map_err(|error| {
                ApfsStorageError::Host(format!("create {}: {error}", parent.display()))
            })?;
        }
        if Self::path_exists(to)? {
            return Ok(());
        }
        fs::rename(from, to).map_err(|error| {
            ApfsStorageError::Host(format!(
                "rename {} -> {}: {error}",
                from.display(),
                to.display()
            ))
        })
    }

    fn copy_dir_tree(source: &Path, destination: &Path) -> Result<(), ApfsStorageError> {
        if let Some(parent) = destination.parent() {
            fs::create_dir_all(parent).map_err(|error| {
                ApfsStorageError::Host(format!("create {}: {error}", parent.display()))
            })?;
        }
        if !Self::path_exists(destination)? {
            fs::create_dir(destination).map_err(|error| {
                ApfsStorageError::Host(format!("create {}: {error}", destination.display()))
            })?;
        }
        crate::copy::copy_and_verify_blocking(source, destination)
            .map(drop)
            .map_err(|error| ApfsStorageError::Host(error.to_string()))
    }

    fn remove_if_present(path: &Path) -> Result<(), ApfsStorageError> {
        match fs::symlink_metadata(path) {
            Ok(metadata) => if metadata.is_dir() {
                cowshed_os::fsio::remove_owned_tree(path)
            } else {
                fs::remove_file(path)
            }
            .map_err(|error| ApfsStorageError::Host(format!("remove {}: {error}", path.display()))),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(ApfsStorageError::Host(format!(
                "inspect {}: {error}",
                path.display()
            ))),
        }
    }

    fn build_record_path(image: &Path) -> PathBuf {
        append_suffix(image, ".json")
    }

    fn replacement_published(
        layout: &BuildVolumeLayout,
        build: &ReAdoptBuild,
    ) -> Result<bool, ApfsStorageError> {
        let image = layout.image(&build.id);
        let record = layout
            .read_record_present(&build.id)
            .map_err(|error| ApfsStorageError::Host(error.to_string()))?;
        Ok(Self::path_exists(&image)? && record.as_ref() == Some(&build.owner_record))
    }

    #[allow(clippy::too_many_arguments)]
    fn seed_replacement(
        &self,
        layout: &BuildVolumeLayout,
        source: &ReAdoptSource,
        claim_id: &BuildVolumeId,
        borrowed: Option<&ReleaseClaim>,
        owner: &BuildVolumeRecord,
        mbx: Option<&Path>,
        retention: &[BuildStatePath],
    ) -> Result<(), ApfsStorageError> {
        let acquired;
        let claim = match borrowed {
            Some(claim) => claim,
            None => {
                acquired = match self.claim_build_volume(layout, claim_id)? {
                    BuildVolumeClaim::Claimed(claim) => claim,
                    BuildVolumeClaim::Held { .. } => {
                        return Err(ApfsStorageError::InvalidPlan(
                            "re-adoption capture source build volume is held",
                        ));
                    }
                };
                &acquired
            }
        };
        if layout
            .seed_of(&WorkspaceName::main(), &source.replacement)
            .map_err(|error| ApfsStorageError::Host(error.to_string()))?
            .is_some()
        {
            self.mount_build_volume(layout, claim.id())?;
            return Ok(());
        }
        let registration = Registration::new(
            BuildVolumeRecord::new(
                owner.tree.clone(),
                BuildVolumeRole::Seed {
                    target: WorkspaceName::main(),
                    incarnation: source.replacement.clone(),
                },
            ),
            Registrant::Intent,
        );
        if let Some(mbx) = mbx {
            let (mount, _) = self.mount_build_volume(layout, claim.id())?;
            let mut state = BuildVolumeState::read(&mount)
                .map_err(|error| ApfsStorageError::Host(error.to_string()))?
                .with_seed_retention(retention);
            state.mbx = Some(mbx.to_owned());
            crate::runtime::build_volumes::mint_retained_seed(
                self,
                layout,
                crate::runtime::build_volumes::SeedCapture::Claimed(claim),
                &state,
                &registration,
            )
            .map_err(|error| ApfsStorageError::Host(error.to_string()))?;
        } else {
            let destination = BuildVolumeId::mint();
            self.clone_claimed_build_volume(layout, claim, &destination, &registration)?;
            self.mount_build_volume(layout, claim.id())?;
        }
        Ok(())
    }

    fn publish_empty_build(
        &self,
        layout: &BuildVolumeLayout,
        source: &ReAdoptSource,
        build: &ReAdoptEmptyBuild,
        borrowed: Option<&ReleaseClaim>,
        mbx: Option<&Path>,
        retention: &[BuildStatePath],
    ) -> Result<(), ApfsStorageError> {
        let image = layout.image(&build.id);
        let registration = Registration::new(build.record.clone(), Registrant::Intent);
        let recorded = layout
            .read_record_present(&build.id)
            .map_err(|error| ApfsStorageError::Host(error.to_string()))?;
        let record_state = match recorded {
            None => RecordState::Absent,
            Some(found) if found == *registration.registered() => RecordState::RegisteredOurs,
            Some(found) if found == registration.published() => RecordState::PublishedOurs,
            Some(_) => RecordState::Foreign,
        };
        let created = match empty_build_slot_plan(Self::path_exists(&image)?, record_state) {
            EmptySlotPlan::CreateEmpty => match borrowed {
                Some(claim) => {
                    self.create_claimed_build_volume(
                        layout,
                        claim,
                        ImageCapacity::from_bytes(build.capacity_bytes),
                        &registration,
                    )?;
                    None
                }
                None => {
                    let (_, creating) = self.create_build_volume(
                        layout,
                        &build.id,
                        ImageCapacity::from_bytes(build.capacity_bytes),
                        &registration,
                    )?;
                    Some(creating)
                }
            },
            EmptySlotPlan::MountExisting => {
                self.mount_build_volume(layout, &build.id)?;
                None
            }
            EmptySlotPlan::RefuseUnownedImage => {
                return Err(ApfsStorageError::InvalidPlan(
                    "main's build volume image has no owner record; refusing to publish over it",
                ));
            }
            EmptySlotPlan::RefuseForeignRecord => {
                return Err(ApfsStorageError::InvalidPlan(
                    "main's build volume image holds another owner record; refusing to publish over it",
                ));
            }
            EmptySlotPlan::RefuseMissingImage => {
                return Err(ApfsStorageError::InvalidPlan(
                    "main's build volume record names a missing image; refusing to publish over it",
                ));
            }
        };
        layout
            .publish(&build.id, &registration)
            .map_err(|error| ApfsStorageError::Host(error.to_string()))?;
        let claim = created.as_ref().or(borrowed);
        self.seed_replacement(
            layout,
            source,
            &build.id,
            claim,
            &build.record,
            mbx,
            retention,
        )
    }

    fn publish_build_replacement(
        &self,
        layout: &BuildVolumeLayout,
        build: &ReAdoptBuild,
    ) -> Result<(), ApfsStorageError> {
        let published = layout.image(&build.id);
        let registration = Registration::new(build.owner_record.clone(), Registrant::Intent);
        match build_swap_plan(
            Self::path_exists(&build.replacement_image)?,
            Self::path_exists(&published)?,
        ) {
            SwapPlan::AlreadyPublished => {
                layout
                    .publish(&build.id, &registration)
                    .map_err(|error| ApfsStorageError::Host(error.to_string()))?;
            }
            SwapPlan::Publish => {
                layout
                    .write_record(&build.id, registration.registered())
                    .map_err(|error| ApfsStorageError::Host(error.to_string()))?;
                fs::rename(&build.replacement_image, &published).map_err(|error| {
                    ApfsStorageError::Host(format!(
                        "publish {} -> {}: {error}",
                        build.replacement_image.display(),
                        published.display()
                    ))
                })?;
                layout
                    .publish(&build.id, &registration)
                    .map_err(|error| ApfsStorageError::Host(error.to_string()))?;
            }
            SwapPlan::RefuseMissing => {
                return Err(ApfsStorageError::InvalidPlan(
                    "staged build replacement is missing before publication",
                ));
            }
            SwapPlan::RefuseOccupied => {
                return Err(ApfsStorageError::InvalidPlan(
                    "published build image already occupies destination",
                ));
            }
        }
        Ok(())
    }
}

impl ApfsExecutionHost for ReAdoptDirectoryHost {
    fn has_physical_volumes(&self) -> bool {
        false
    }

    fn substrate(&self) -> StoreSubstrate {
        self.inner.substrate()
    }

    type LockGuard = <DirectoryExecutionHost as ApfsExecutionHost>::LockGuard;
    type Attachment = <DirectoryExecutionHost as ApfsExecutionHost>::Attachment;

    fn census(&self) -> &crate::census::CensusScope {
        self.inner.census()
    }

    fn lock_images(
        &self,
        images: &[PathBuf],
        mode: LockMode,
        holding: &LockHolding,
    ) -> Result<Option<Self::LockGuard>, ApfsStorageError> {
        self.inner.lock_images(images, mode, holding)
    }

    fn lock_existing_images(
        &self,
        images: &[PathBuf],
        mode: LockMode,
        holding: &LockHolding,
    ) -> Result<ExistingLocks<Self::LockGuard>, ApfsStorageError> {
        self.inner.lock_existing_images(images, mode, holding)
    }

    fn observe(&self, expected: &[LifecycleFact]) -> Result<Vec<LifecycleFact>, ApfsStorageError> {
        self.inner.observe(expected)
    }

    fn create_attached(
        &self,
        capacity: ImageCapacity,
        image: &Path,
        mount_point: &Path,
    ) -> Result<Self::Attachment, ApfsStorageError> {
        self.inner.create_attached(capacity, image, mount_point)
    }

    fn clone_image(
        &self,
        source: &Path,
        source_mount: Option<&Path>,
        destination: &Path,
    ) -> Result<(), ApfsStorageError> {
        self.inner.clone_image(source, source_mount, destination)
    }

    fn require_forkable_image(
        &self,
        image: &Path,
        mount: Option<&Path>,
    ) -> Result<(), ApfsStorageError> {
        self.inner.require_forkable_image(image, mount)
    }

    fn resumable_clone(
        &self,
        config: &ApfsSubstrateConfig,
        source: &LifecycleWorkspace,
        destination: &WorkspaceName,
        destination_topology: Revision,
        identity: &OperationIdentity,
    ) -> Result<Option<ResumableClone>, ApfsStorageError> {
        self.inner
            .resumable_clone(config, source, destination, destination_topology, identity)
    }

    fn validate_pending_clone(
        &self,
        image: &Path,
        expected: &DetachedWorkspaceMetadata,
    ) -> Result<(), ApfsStorageError> {
        self.inner.validate_pending_clone(image, expected)
    }

    fn pending_adoption(
        &self,
        config: &ApfsSubstrateConfig,
        repo: &RepoId,
    ) -> Result<Option<PendingAdoption>, ApfsStorageError> {
        self.inner.pending_adoption(config, repo)
    }

    fn resume_pending_adopt(
        &self,
        image: &Path,
        mount_point: &Path,
        workspace: &LifecycleWorkspace,
    ) -> Result<Option<Self::Attachment>, ApfsStorageError> {
        self.inner
            .resume_pending_adopt(image, mount_point, workspace)
    }

    fn discard_pending(&self, image: &Path) -> Result<(), ApfsStorageError> {
        self.inner.discard_pending(image)
    }

    fn unmount_attachment(&self, attachment: &Self::Attachment) -> Result<(), ApfsStorageError> {
        self.inner.unmount_attachment(attachment)
    }

    fn copy_tree(&self, source: &Path, destination: &Path) -> Result<(), ApfsStorageError> {
        if let Some(message) = self
            .faults
            .lock()
            .expect("faults lock")
            .refuse_next_copy_tree
            .take()
        {
            return Err(ApfsStorageError::Host(message));
        }
        self.inner.copy_tree(source, destination)
    }

    fn attach_verified(&self, image: &Path) -> Result<Self::Attachment, ApfsStorageError> {
        self.inner.attach_verified(image)
    }

    fn attach_mounted(
        &self,
        image: &Path,
        mount_point: &Path,
        access: MountAccess,
        browse: bool,
    ) -> Result<Self::Attachment, ApfsStorageError> {
        self.inner
            .attach_mounted(image, mount_point, access, browse)
    }

    fn mount(
        &self,
        attachment: &Self::Attachment,
        mount_point: &Path,
        access: MountAccess,
        browse: bool,
    ) -> Result<(), ApfsStorageError> {
        self.inner.mount(attachment, mount_point, access, browse)
    }

    fn attach_and_mount_resumable(
        &self,
        image: &Path,
        mount_point: &Path,
        workspace: &LifecycleWorkspace,
    ) -> Result<ResumedMount<Self::Attachment>, ApfsStorageError> {
        self.inner
            .attach_and_mount_resumable(image, mount_point, workspace)
    }

    fn rename_volume(
        &self,
        attachment: &Self::Attachment,
        mount_point: &Path,
        volume_name: &str,
    ) -> Result<(), ApfsStorageError> {
        self.inner
            .rename_volume(attachment, mount_point, volume_name)
    }

    fn mint_workspace_credentials(
        &self,
        workspace: &LifecycleWorkspace,
        image_path: &Path,
        mount_point: &Path,
        private_key_path: &Path,
    ) -> Result<(), ApfsStorageError> {
        self.inner
            .mint_workspace_credentials(workspace, image_path, mount_point, private_key_path)
    }

    fn write_marker(
        &self,
        mount_point: &Path,
        workspace: &LifecycleWorkspace,
        forked_from: Option<&WorkspaceName>,
        identity: &OperationIdentity,
    ) -> Result<(), ApfsStorageError> {
        self.inner
            .write_marker(mount_point, workspace, forked_from, identity)
    }

    fn validate_marker(
        &self,
        mount_point: &Path,
        expected: &MarkerExpectation,
    ) -> Result<(), ApfsStorageError> {
        self.inner.validate_marker(mount_point, expected)
    }

    fn validate_staged_companion(&self, path: &Path) -> Result<(), ApfsStorageError> {
        self.inner.validate_staged_companion(path)
    }

    fn detach(
        &self,
        attachment: Self::Attachment,
        intent: DetachIntent,
    ) -> Result<(), ApfsStorageError> {
        self.inner.detach(attachment, intent)
    }

    fn heal_mount(
        &self,
        workspace: &LifecycleWorkspace,
        mount_point: &Path,
    ) -> Result<bool, ApfsStorageError> {
        self.inner.heal_mount(workspace, mount_point)
    }

    fn mount_settled(
        &self,
        workspace: &LifecycleWorkspace,
        mount_point: &Path,
    ) -> Result<bool, ApfsStorageError> {
        self.inner.mount_settled(workspace, mount_point)
    }

    fn lost_mount(
        &self,
        workspace: &LifecycleWorkspace,
        mount_point: &Path,
    ) -> Result<Option<String>, ApfsStorageError> {
        self.inner.lost_mount(workspace, mount_point)
    }

    fn retain_mounted(
        &self,
        workspace: &LifecycleWorkspace,
        attachment: Self::Attachment,
    ) -> Result<u64, ApfsStorageError> {
        self.inner.retain_mounted(workspace, attachment)
    }

    fn detach_mounted(
        &self,
        workspace: &LifecycleWorkspace,
        intent: DetachIntent,
    ) -> Result<(), ApfsStorageError> {
        self.inner.detach_mounted(workspace, intent)
    }

    fn ensure_linked_build_volume(
        &self,
        workspace: &LifecycleWorkspace,
        checkout: &Path,
    ) -> Result<(), ApfsStorageError> {
        self.inner.ensure_linked_build_volume(workspace, checkout)
    }

    fn release_project_containers(&self, repo: &RepoId) -> Result<(), ApfsStorageError> {
        self.inner.release_project_containers(repo)
    }

    fn detach_owned_build_volumes(
        &self,
        workspace: &LifecycleWorkspace,
    ) -> Result<(), ApfsStorageError> {
        self.inner.detach_owned_build_volumes(workspace)
    }

    fn resize(
        &self,
        workspace: &LifecycleWorkspace,
        image: &Path,
        mount_point: &Path,
        capacity: ImageCapacity,
    ) -> Result<ResizeOutcome, ApfsStorageError> {
        self.inner.resize(workspace, image, mount_point, capacity)
    }

    fn defragment(
        &self,
        workspace: &LifecycleWorkspace,
        image: &Path,
        mount_point: &Path,
    ) -> Result<DefragmentOutcome, ApfsStorageError> {
        self.inner.defragment(workspace, image, mount_point)
    }

    fn restore_adopted_checkout(
        &self,
        workspace: &LifecycleWorkspace,
        source_checkout: &Path,
        pre_cowshed_checkout: &Path,
    ) -> Result<(), ApfsStorageError> {
        self.inner
            .restore_adopted_checkout(workspace, source_checkout, pre_cowshed_checkout)
    }

    fn vacate_adopted_checkout(
        &self,
        source_checkout: &Path,
        pre_cowshed_checkout: &Path,
    ) -> Result<(), PublicationError> {
        self.inner
            .vacate_adopted_checkout(source_checkout, pre_cowshed_checkout)
    }

    fn vacate_plain_checkout(
        &self,
        checkout: &Path,
        preserved: &Path,
    ) -> Result<(), PublicationError> {
        self.inner.vacate_plain_checkout(checkout, preserved)
    }

    fn require_vacant_checkout(&self, checkout: &Path) -> Result<(), ApfsStorageError> {
        self.inner.require_vacant_checkout(checkout)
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
        self.inner
            .publish_metadata(image, workspace, revision, policy, identity, source_image)
    }

    fn activate_pending(
        &self,
        image: &Path,
        workspace: &LifecycleWorkspace,
    ) -> Result<(), ApfsStorageError> {
        self.inner.activate_pending(image, workspace)
    }

    fn retire_image(&self, canonical: &Path, trash: &Path) -> Result<(), ApfsStorageError> {
        self.inner.retire_image(canonical, trash)
    }

    fn release_workspace(
        &self,
        config: &ApfsSubstrateConfig,
        retired: &RetiredRef,
    ) -> Result<(), ApfsStorageError> {
        self.inner.release_workspace(config, retired)
    }

    fn reclaim_image(&self, image: &Path) -> Result<(), ApfsStorageError> {
        self.inner.reclaim_image(image)
    }

    fn reclaim_retired(
        &self,
        config: &ApfsSubstrateConfig,
        retired: &RetiredRef,
    ) -> Result<(), ApfsStorageError> {
        self.inner.reclaim_retired(config, retired)
    }

    fn list(&self, repo: &RepoId) -> Result<Vec<StorageFact>, ApfsStorageError> {
        self.inner.list(repo)
    }

    fn published_workspace(
        &self,
        repo: &RepoId,
        name: &WorkspaceName,
    ) -> Result<Option<LifecycleWorkspace>, ApfsStorageError> {
        self.inner.published_workspace(repo, name)
    }

    fn workspace_mount_state(
        &self,
        workspace: &LifecycleWorkspace,
    ) -> Result<MountState, ApfsStorageError> {
        self.inner.workspace_mount_state(workspace)
    }

    fn mounts(&self, repo: &RepoId) -> Result<Vec<MountJoin>, ApfsStorageError> {
        self.inner.mounts(repo)
    }

    fn recover_pending(
        &self,
        config: &ApfsSubstrateConfig,
        held_locks: &[PathBuf],
    ) -> Result<(), ApfsStorageError> {
        self.inner.recover_pending(config, held_locks)
    }

    fn stats(
        &self,
        workspace: &LifecycleWorkspace,
        image: &Path,
    ) -> Result<SubstrateStats, ApfsStorageError> {
        self.inner.stats(workspace, image)
    }

    fn preview_gc(
        &self,
        config: &ApfsSubstrateConfig,
        repo: &RepoId,
        options: StorageGcOptions,
    ) -> Result<StorageGcPlan, ApfsStorageError> {
        self.inner.preview_gc(config, repo, options)
    }

    fn execute_gc(
        &self,
        config: &ApfsSubstrateConfig,
        plan: StorageGcPlan,
    ) -> Result<StorageGcReport, ApfsStorageError> {
        self.inner.execute_gc(config, plan)
    }
}

impl RuntimeStorageHost for ReAdoptDirectoryHost {
    fn sidecar_platform(&self) -> Platform {
        RuntimeStorageHost::sidecar_platform(&self.inner)
    }

    fn canonical_metadata(
        &self,
        repo: &RepoId,
        workspace: &WorkspaceName,
    ) -> Result<Option<DetachedWorkspaceMetadata>, ApfsStorageError> {
        RuntimeStorageHost::canonical_metadata(&self.inner, repo, workspace)
    }

    fn workspace_snapshot(
        &self,
        repo: &RepoId,
        workspace: &WorkspaceName,
    ) -> Result<Option<(DerivedWorkspace, DetachedWorkspaceMetadata)>, ApfsStorageError> {
        RuntimeStorageHost::workspace_snapshot(&self.inner, repo, workspace)
    }

    fn label_image_volume(&self, image: &Path, label: &str) -> Result<Labelled, ApfsStorageError> {
        RuntimeStorageHost::label_image_volume(&self.inner, image, label)
    }

    fn create_build_volume(
        &self,
        layout: &BuildVolumeLayout,
        id: &BuildVolumeId,
        capacity: ImageCapacity,
        registration: &Registration,
    ) -> Result<(PathBuf, ReleaseClaim), ApfsStorageError> {
        RuntimeStorageHost::create_build_volume(&self.inner, layout, id, capacity, registration)
    }

    fn create_claimed_build_volume(
        &self,
        layout: &BuildVolumeLayout,
        claim: &ReleaseClaim,
        capacity: ImageCapacity,
        registration: &Registration,
    ) -> Result<PathBuf, ApfsStorageError> {
        RuntimeStorageHost::create_claimed_build_volume(
            &self.inner,
            layout,
            claim,
            capacity,
            registration,
        )
    }

    fn clone_build_volume(
        &self,
        layout: &BuildVolumeLayout,
        source: &BuildVolumeId,
        destination: &BuildVolumeId,
        registration: &Registration,
    ) -> Result<Option<Duration>, ApfsStorageError> {
        RuntimeStorageHost::clone_build_volume(
            &self.inner,
            layout,
            source,
            destination,
            registration,
        )
    }

    fn clone_shared_build_volume(
        &self,
        layout: &BuildVolumeLayout,
        source: &HeldVolume,
        destination: &BuildVolumeId,
        registration: &Registration,
    ) -> Result<Option<Duration>, ApfsStorageError> {
        RuntimeStorageHost::clone_shared_build_volume(
            &self.inner,
            layout,
            source,
            destination,
            registration,
        )
    }

    fn clone_quiet_build_volume(
        &self,
        layout: &BuildVolumeLayout,
        quiet: &Quiet,
        destination: &BuildVolumeId,
        registration: &Registration,
    ) -> Result<Option<Duration>, ApfsStorageError> {
        RuntimeStorageHost::clone_quiet_build_volume(
            &self.inner,
            layout,
            quiet,
            destination,
            registration,
        )
    }

    fn clone_claimed_build_volume(
        &self,
        layout: &BuildVolumeLayout,
        claim: &ReleaseClaim,
        destination: &BuildVolumeId,
        registration: &Registration,
    ) -> Result<Option<Duration>, ApfsStorageError> {
        RuntimeStorageHost::clone_claimed_build_volume(
            &self.inner,
            layout,
            claim,
            destination,
            registration,
        )
    }

    fn build_volume_written(
        &self,
        layout: &BuildVolumeLayout,
        id: &BuildVolumeId,
    ) -> Result<SystemTime, ApfsStorageError> {
        RuntimeStorageHost::build_volume_written(&self.inner, layout, id)
    }

    fn capture_fork_build_volume(
        &self,
        layout: &BuildVolumeLayout,
        seed: &BuildVolumeId,
        registration: &Registration,
    ) -> Result<CapturedBuildVolume, ApfsStorageError> {
        RuntimeStorageHost::capture_fork_build_volume(&self.inner, layout, seed, registration)
    }

    fn ready_fork_build_volume(
        &self,
        layout: &BuildVolumeLayout,
        captured: CapturedBuildVolume,
        own_seed: Option<(&BuildVolumeId, &Registration)>,
    ) -> Result<(BuildVolumeId, PathBuf, Option<Duration>), ApfsStorageError> {
        RuntimeStorageHost::ready_fork_build_volume(&self.inner, layout, captured, own_seed)
    }

    fn abandon_captured_build_volume(
        &self,
        layout: &BuildVolumeLayout,
        captured: CapturedBuildVolume,
    ) -> Result<BuildVolumeRelease, ApfsStorageError> {
        RuntimeStorageHost::abandon_captured_build_volume(&self.inner, layout, captured)
    }

    fn mount_build_volume(
        &self,
        layout: &BuildVolumeLayout,
        id: &BuildVolumeId,
    ) -> Result<(PathBuf, Option<Duration>), ApfsStorageError> {
        RuntimeStorageHost::mount_build_volume(&self.inner, layout, id)
    }

    fn release_build_volume(
        &self,
        layout: &BuildVolumeLayout,
        id: &BuildVolumeId,
    ) -> Result<BuildVolumeRelease, ApfsStorageError> {
        RuntimeStorageHost::release_build_volume(&self.inner, layout, id)
    }

    fn claim_build_volume(
        &self,
        layout: &BuildVolumeLayout,
        id: &BuildVolumeId,
    ) -> Result<BuildVolumeClaim, ApfsStorageError> {
        RuntimeStorageHost::claim_build_volume(&self.inner, layout, id)
    }

    fn try_claim_build_volume(
        &self,
        layout: &BuildVolumeLayout,
        id: &BuildVolumeId,
    ) -> Result<Option<ReleaseClaim>, ApfsStorageError> {
        RuntimeStorageHost::try_claim_build_volume(&self.inner, layout, id)
    }

    fn detach_claimed_build_volume(
        &self,
        layout: &BuildVolumeLayout,
        claim: &ReleaseClaim,
    ) -> Result<(), ApfsStorageError> {
        RuntimeStorageHost::detach_claimed_build_volume(&self.inner, layout, claim)
    }

    fn release_claimed(
        &self,
        layout: &BuildVolumeLayout,
        claim: ReleaseClaim,
    ) -> Result<Option<BuildVolumeRefusal>, ApfsStorageError> {
        RuntimeStorageHost::release_claimed(&self.inner, layout, claim)
    }

    fn build_volume_capacity(
        &self,
        layout: &BuildVolumeLayout,
        id: &BuildVolumeId,
    ) -> Result<ImageCapacity, ApfsStorageError> {
        RuntimeStorageHost::build_volume_capacity(&self.inner, layout, id)
    }

    fn resize_build_volume(
        &self,
        layout: &BuildVolumeLayout,
        id: &BuildVolumeId,
        capacity: ImageCapacity,
    ) -> Result<ResizeOutcome, ApfsStorageError> {
        RuntimeStorageHost::resize_build_volume(&self.inner, layout, id, capacity)
    }

    fn re_adopt_volume_holders(
        &self,
        _image: &Path,
        mount: &Path,
    ) -> Result<Vec<Holder>, ApfsStorageError> {
        let faults = self.faults.lock().expect("faults lock");
        Ok(faults.holders.get(mount).cloned().unwrap_or_default())
    }

    fn retain_re_adopt_source(&self, source: &ReAdoptSource) -> Result<(), ApfsStorageError> {
        if let ReAdoptMain::Retained(main) = &source.main {
            if Self::path_exists(&main.original)? {
                Self::detach_directory_image(&main.original)?;
                Self::move_if_present(&main.original, &main.retained)?;
                Self::move_if_present(
                    &sidecar_path(&main.original),
                    &sidecar_path(&main.retained),
                )?;
                Self::move_if_present(
                    &append_suffix(&main.original, COMPANION_SUFFIX),
                    &append_suffix(&main.retained, COMPANION_SUFFIX),
                )?;
            }
            if let Some((name, bytes)) = self
                .faults
                .lock()
                .expect("faults lock")
                .plant_publication_blocker
                .take()
            {
                fs::create_dir_all(&source.checkout).map_err(|error| {
                    ApfsStorageError::Host(format!(
                        "create checkout {}: {error}",
                        source.checkout.display()
                    ))
                })?;
                fs::write(source.checkout.join(name), bytes).map_err(|error| {
                    ApfsStorageError::Host(format!("plant publication blocker: {error}"))
                })?;
            }
        }
        if let Some(build) = &source.build
            && Self::path_exists(&build.image.original)?
        {
            Self::detach_directory_image(&build.image.original)?;
            Self::move_if_present(&build.image.original, &build.image.retained)?;
            Self::move_if_present(
                &Self::build_record_path(&build.image.original),
                &Self::build_record_path(&build.image.retained),
            )?;
        }
        for seed in &source.old_seeds {
            if Self::path_exists(&seed.original)? {
                Self::detach_directory_image(&seed.original)?;
                Self::move_if_present(&seed.original, &seed.retained)?;
                Self::move_if_present(
                    &Self::build_record_path(&seed.original),
                    &Self::build_record_path(&seed.retained),
                )?;
            }
        }
        Ok(())
    }

    fn attached_capacity_bytes(&self, _image: &Path) -> Result<u64, ApfsStorageError> {
        Ok(self
            .faults
            .lock()
            .expect("faults lock")
            .capacity_bytes
            .unwrap_or_else(|| ImageCapacity::from_gibibytes(1).bytes()))
    }

    fn retained_re_adopt_main_is_mounted(
        &self,
        source: &ReAdoptSource,
    ) -> Result<bool, ApfsStorageError> {
        match &source.main {
            ReAdoptMain::Retained(main) => Self::path_exists(&main.source_mount),
            ReAdoptMain::Missing(_) => Ok(false),
        }
    }

    fn mount_re_adopt_sources(&self, source: &ReAdoptSource) -> Result<(), ApfsStorageError> {
        if let ReAdoptMain::Retained(main) = &source.main
            && Self::path_exists(&main.retained)?
            && !Self::path_exists(&main.source_mount)?
        {
            Self::copy_dir_tree(&main.retained, &main.source_mount)?;
        }
        if let Some(build) = &source.build
            && Self::path_exists(&build.image.retained)?
            && !Self::path_exists(&build.image.source_mount)?
        {
            Self::copy_dir_tree(&build.image.retained, &build.image.source_mount)?;
        }
        Ok(())
    }

    fn release_re_adopt_sources(&self, source: &ReAdoptSource) -> Result<(), ApfsStorageError> {
        if let ReAdoptMain::Retained(main) = &source.main {
            Self::remove_if_present(&main.source_mount)?;
        }
        if let Some(build) = &source.build {
            Self::remove_if_present(&build.image.source_mount)?;
        }
        Ok(())
    }

    fn copy_re_adopt_build(&self, source: &ReAdoptSource) -> Result<(), ApfsStorageError> {
        let Some(build) = &source.build else {
            return Ok(());
        };
        if Self::path_exists(&build.replacement_image)? {
            return Ok(());
        }
        if !Self::path_exists(&build.image.retained)? {
            return Ok(());
        }
        Self::copy_dir_tree(&build.image.source_mount, &build.replacement_image)
    }

    fn require_sparse_replacement(
        &self,
        _replacement: &Path,
        _retained: &Path,
        _capacity_bytes: u64,
    ) -> Result<(u64, u64), ApfsStorageError> {
        Ok((4096, 8192))
    }

    fn publish_re_adopt_build(
        &self,
        layout: &BuildVolumeLayout,
        source: &ReAdoptSource,
        build_claim: Option<&ReleaseClaim>,
        mbx: Option<&Path>,
        retention: &[BuildStatePath],
    ) -> Result<(), ApfsStorageError> {
        let (main_kind, missing_build_kind) = match &source.main {
            ReAdoptMain::Retained(_) => (MainKind::Retained, MissingBuildKind::None),
            ReAdoptMain::Missing(missing) => (
                MainKind::Missing,
                match &missing.build {
                    None => MissingBuildKind::None,
                    Some(MissingMainBuild::Empty(_)) => MissingBuildKind::Empty,
                    Some(MissingMainBuild::Kept(_)) => MissingBuildKind::Kept,
                },
            ),
        };
        let claim_matches = match (&source.build, build_claim) {
            (Some(build), Some(claim)) => claim.id() == &build.id,
            _ => false,
        };
        let (retained_present, published) = match (&source.main, &source.build, claim_matches) {
            (ReAdoptMain::Retained(_), Some(build), true) => (
                Self::path_exists(&build.image.retained)?,
                Self::replacement_published(layout, build)?,
            ),
            _ => (false, false),
        };
        match retained_build_publication_plan(
            main_kind,
            missing_build_kind,
            source.build.is_some(),
            build_claim.is_some(),
            claim_matches,
            retained_present,
            published,
        ) {
            PublishPlan::NothingToPublish => Ok(()),
            PublishPlan::PublishMissingEmpty => {
                let ReAdoptMain::Missing(missing) = &source.main else {
                    unreachable!("PublishMissingEmpty requires Missing main");
                };
                let Some(MissingMainBuild::Empty(build)) = &missing.build else {
                    unreachable!("PublishMissingEmpty requires Empty build");
                };
                self.publish_empty_build(layout, source, build, None, mbx, retention)
            }
            PublishPlan::SeedMissingKept => {
                let ReAdoptMain::Missing(missing) = &source.main else {
                    unreachable!("SeedMissingKept requires Missing main");
                };
                let Some(MissingMainBuild::Kept(build)) = &missing.build else {
                    unreachable!("SeedMissingKept requires Kept build");
                };
                self.seed_replacement(
                    layout,
                    source,
                    &build.kept,
                    None,
                    &build.record,
                    mbx,
                    retention,
                )
            }
            PublishPlan::PublishReplacement => {
                let (Some(build), Some(claim)) = (&source.build, build_claim) else {
                    unreachable!("PublishReplacement requires build and matching claim");
                };
                self.publish_build_replacement(layout, build)?;
                self.seed_replacement(
                    layout,
                    source,
                    &build.id,
                    Some(claim),
                    &build.owner_record,
                    mbx,
                    retention,
                )
            }
            PublishPlan::DiscardAndPublishEmpty => {
                let (Some(build), Some(claim)) = (&source.build, build_claim) else {
                    unreachable!("DiscardAndPublishEmpty requires build and matching claim");
                };
                Self::remove_if_present(&build.replacement_image)?;
                let lost = ReAdoptEmptyBuild {
                    id: build.id.clone(),
                    record: BuildVolumeRecord {
                        tree: None,
                        ..build.owner_record.clone()
                    },
                    capacity_bytes: build.image.capacity_bytes,
                };
                self.publish_empty_build(layout, source, &lost, Some(claim), mbx, retention)
            }
            PublishPlan::RefuseClaimMismatch => Err(ApfsStorageError::InvalidPlan(
                "the build claim does not hold the recorded build volume",
            )),
        }
    }

    fn defragment_build_volume(
        &self,
        layout: &BuildVolumeLayout,
        claim: &ReleaseClaim,
    ) -> Result<DefragmentOutcome, ApfsStorageError> {
        RuntimeStorageHost::defragment_build_volume(&self.inner, layout, claim)
    }

    fn release_seed_compaction_leftovers(
        &self,
        layout: &BuildVolumeLayout,
    ) -> Result<(), ApfsStorageError> {
        RuntimeStorageHost::release_seed_compaction_leftovers(&self.inner, layout)
    }

    fn stage_seed_compaction(
        &self,
        layout: &BuildVolumeLayout,
        seed: &BuildVolumeId,
    ) -> Result<CompactionSource, ApfsStorageError> {
        RuntimeStorageHost::stage_seed_compaction(&self.inner, layout, seed)
    }

    fn copy_seed_compaction(
        &self,
        source: CompactionSource,
        minimum_extents: u64,
        keep_going: &mut dyn FnMut(u64) -> std::ops::ControlFlow<String>,
    ) -> Result<SeedCompaction, ApfsStorageError> {
        RuntimeStorageHost::copy_seed_compaction(&self.inner, source, minimum_extents, keep_going)
    }

    fn publish_seed_compaction(
        &self,
        layout: &BuildVolumeLayout,
        compacted: CompactedSeed,
        destination: &BuildVolumeId,
        registration: Registration,
    ) -> Result<(), ApfsStorageError> {
        RuntimeStorageHost::publish_seed_compaction(
            &self.inner,
            layout,
            compacted,
            destination,
            registration,
        )
    }

    fn catch_up_seed_compaction(
        &self,
        compacted: CompactedSeed,
        next: CompactionSource,
        keep_going: &mut dyn FnMut(u64) -> std::ops::ControlFlow<String>,
    ) -> Result<SeedCatchUp, ApfsStorageError> {
        let _ = SubstrateOperation::CompactSeed;
        RuntimeStorageHost::catch_up_seed_compaction(&self.inner, compacted, next, keep_going)
    }
}
