//! Directory-backed `RuntimeStorageHost` with in-memory build-volume capacity tracking, used by
//! `runtime::build_volumes` tests to prove resize/seed-inheritance and adoption-capacity
//! orchestration in milliseconds without real macOS `.dmg` attach/mount cycles.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, SystemTime};

use cowshed_apfs::image::ImageCapacity;
use cowshed_apfs::store_lock::{ExistingLocks, LockMode};
use cowshed_apfs::{DetachIntent, MountAccess};

use super::{HeldVolume, Quiet};
use crate::api::dto::{StoreSubstrate, SubstrateOperation};
use crate::api::held_lock::LockHolding;
use crate::build_volume::{
    BuildVolumeId, BuildVolumeLayout, CapturedBuildVolume, Registration, ReleaseClaim,
};
use crate::metadata::{DetachedWorkspaceMetadata, Platform, WorkspaceName};
use crate::repository::RepoId;
use crate::runtime::storage_host::RuntimeStorageHost;
use crate::storage::apfs::native::{
    BuildVolumeClaim, BuildVolumeRefusal, BuildVolumeRelease, CompactedSeed, CompactionSource,
    SeedCatchUp, SeedCompaction,
};
use crate::storage::apfs::{
    ApfsExecutionHost, ApfsStorageError, ApfsSubstrateConfig, Labelled, MarkerExpectation,
    MetadataPolicy, PendingAdoption, PublicationError, ResumableClone, ResumedMount,
};
use crate::storage::directory::DirectoryExecutionHost;
use crate::storage::lifecycle::{
    DefragmentOutcome, DerivedWorkspace, LifecycleFact, LifecycleWorkspace, MountJoin, MountState,
    OperationIdentity, ResizeOutcome, RetiredRef, Revision, StorageFact, StorageGcOptions,
    StorageGcPlan, StorageGcReport, SubstrateStats,
};
use crate::storage::recovery::ReAdoptSource;

pub(super) struct CapacityDirectoryHost {
    inner: DirectoryExecutionHost,
    capacities: Mutex<BTreeMap<BuildVolumeId, ImageCapacity>>,
    busy: Mutex<BTreeSet<BuildVolumeId>>,
}

impl CapacityDirectoryHost {
    pub(super) fn new(config: ApfsSubstrateConfig) -> Result<Self, ApfsStorageError> {
        Ok(Self {
            inner: DirectoryExecutionHost::new(config)?,
            capacities: Mutex::new(BTreeMap::new()),
            busy: Mutex::new(BTreeSet::new()),
        })
    }

    pub(super) fn set_busy(&self, id: &BuildVolumeId, busy: bool) {
        let mut set = self.busy.lock().expect("busy lock");
        if busy {
            set.insert(id.clone());
        } else {
            set.remove(id);
        }
    }

    fn record_capacity(&self, id: &BuildVolumeId, capacity: ImageCapacity) {
        self.capacities
            .lock()
            .expect("capacities lock")
            .insert(id.clone(), capacity);
    }

    fn copy_capacity(&self, source: &BuildVolumeId, destination: &BuildVolumeId) {
        let mut map = self.capacities.lock().expect("capacities lock");
        if let Some(&capacity) = map.get(source) {
            map.insert(destination.clone(), capacity);
        }
    }

    fn capacity_of(&self, id: &BuildVolumeId) -> ImageCapacity {
        self.capacities
            .lock()
            .expect("capacities lock")
            .get(id)
            .copied()
            .unwrap_or_else(|| ImageCapacity::from_gibibytes(1))
    }
}

impl ApfsExecutionHost for CapacityDirectoryHost {
    fn has_physical_volumes(&self) -> bool {
        false
    }

    fn substrate(&self) -> StoreSubstrate {
        StoreSubstrate::Apfs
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

impl RuntimeStorageHost for CapacityDirectoryHost {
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
        let result = RuntimeStorageHost::create_build_volume(
            &self.inner,
            layout,
            id,
            capacity,
            registration,
        )?;
        self.record_capacity(id, capacity);
        Ok(result)
    }

    fn create_claimed_build_volume(
        &self,
        layout: &BuildVolumeLayout,
        claim: &ReleaseClaim,
        capacity: ImageCapacity,
        registration: &Registration,
    ) -> Result<PathBuf, ApfsStorageError> {
        let result = RuntimeStorageHost::create_claimed_build_volume(
            &self.inner,
            layout,
            claim,
            capacity,
            registration,
        )?;
        self.record_capacity(claim.id(), capacity);
        Ok(result)
    }

    fn clone_build_volume(
        &self,
        layout: &BuildVolumeLayout,
        source: &BuildVolumeId,
        destination: &BuildVolumeId,
        registration: &Registration,
    ) -> Result<Option<Duration>, ApfsStorageError> {
        let result = RuntimeStorageHost::clone_build_volume(
            &self.inner,
            layout,
            source,
            destination,
            registration,
        )?;
        self.copy_capacity(source, destination);
        Ok(result)
    }

    fn clone_shared_build_volume(
        &self,
        layout: &BuildVolumeLayout,
        source: &HeldVolume,
        destination: &BuildVolumeId,
        registration: &Registration,
    ) -> Result<Option<Duration>, ApfsStorageError> {
        let result = RuntimeStorageHost::clone_shared_build_volume(
            &self.inner,
            layout,
            source,
            destination,
            registration,
        )?;
        self.copy_capacity(&source.id, destination);
        Ok(result)
    }

    fn clone_quiet_build_volume(
        &self,
        layout: &BuildVolumeLayout,
        quiet: &Quiet,
        destination: &BuildVolumeId,
        registration: &Registration,
    ) -> Result<Option<Duration>, ApfsStorageError> {
        let result = RuntimeStorageHost::clone_quiet_build_volume(
            &self.inner,
            layout,
            quiet,
            destination,
            registration,
        )?;
        self.copy_capacity(quiet.id(), destination);
        Ok(result)
    }

    fn clone_claimed_build_volume(
        &self,
        layout: &BuildVolumeLayout,
        claim: &ReleaseClaim,
        destination: &BuildVolumeId,
        registration: &Registration,
    ) -> Result<Option<Duration>, ApfsStorageError> {
        let result = RuntimeStorageHost::clone_claimed_build_volume(
            &self.inner,
            layout,
            claim,
            destination,
            registration,
        )?;
        self.copy_capacity(claim.id(), destination);
        Ok(result)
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
        let captured =
            RuntimeStorageHost::capture_fork_build_volume(&self.inner, layout, seed, registration)?;
        self.copy_capacity(seed, &captured.id);
        Ok(captured)
    }

    fn ready_fork_build_volume(
        &self,
        layout: &BuildVolumeLayout,
        captured: CapturedBuildVolume,
        own_seed: Option<(&BuildVolumeId, &Registration)>,
    ) -> Result<(BuildVolumeId, PathBuf, Option<Duration>), ApfsStorageError> {
        let captured_id = captured.id.clone();
        let seed_id = own_seed.map(|(id, _)| id.clone());
        let result =
            RuntimeStorageHost::ready_fork_build_volume(&self.inner, layout, captured, own_seed)?;
        if let Some(seed_id) = seed_id {
            self.copy_capacity(&captured_id, &seed_id);
        }
        Ok(result)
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
        _layout: &BuildVolumeLayout,
        id: &BuildVolumeId,
    ) -> Result<ImageCapacity, ApfsStorageError> {
        Ok(self.capacity_of(id))
    }

    fn resize_build_volume(
        &self,
        layout: &BuildVolumeLayout,
        id: &BuildVolumeId,
        capacity: ImageCapacity,
    ) -> Result<ResizeOutcome, ApfsStorageError> {
        let current = self.capacity_of(id);
        if capacity.bytes() <= current.bytes() {
            return Err(ApfsStorageError::CapacityNotGrowing {
                current,
                requested: capacity,
            });
        }
        if self.busy.lock().expect("busy lock").contains(id) {
            return Err(ApfsStorageError::Apfs(
                cowshed_apfs::ApfsError::UnmountFailed {
                    image: layout.image(id),
                    volume_device: "/dev/disk99s1".to_owned(),
                    mode: cowshed_apfs::mounts::UnmountMode::Normal,
                    source: cowshed_apfs::mounts::NativeUnmountError::Busy(
                        std::io::Error::from_raw_os_error(libc::EBUSY),
                    ),
                },
            ));
        }
        self.record_capacity(id, capacity);
        Ok(ResizeOutcome {
            previous: current,
            capacity,
        })
    }

    fn re_adopt_volume_holders(
        &self,
        image: &Path,
        mount: &Path,
    ) -> Result<Vec<cowshed_os::process::Holder>, ApfsStorageError> {
        RuntimeStorageHost::re_adopt_volume_holders(&self.inner, image, mount)
    }

    fn retain_re_adopt_source(&self, source: &ReAdoptSource) -> Result<(), ApfsStorageError> {
        RuntimeStorageHost::retain_re_adopt_source(&self.inner, source)
    }

    fn attached_capacity_bytes(&self, image: &Path) -> Result<u64, ApfsStorageError> {
        RuntimeStorageHost::attached_capacity_bytes(&self.inner, image)
    }

    fn retained_re_adopt_main_is_mounted(
        &self,
        source: &ReAdoptSource,
    ) -> Result<bool, ApfsStorageError> {
        RuntimeStorageHost::retained_re_adopt_main_is_mounted(&self.inner, source)
    }

    fn mount_re_adopt_sources(&self, source: &ReAdoptSource) -> Result<(), ApfsStorageError> {
        RuntimeStorageHost::mount_re_adopt_sources(&self.inner, source)
    }

    fn release_re_adopt_sources(&self, source: &ReAdoptSource) -> Result<(), ApfsStorageError> {
        RuntimeStorageHost::release_re_adopt_sources(&self.inner, source)
    }

    fn copy_re_adopt_build(&self, source: &ReAdoptSource) -> Result<(), ApfsStorageError> {
        RuntimeStorageHost::copy_re_adopt_build(&self.inner, source)
    }

    fn require_sparse_replacement(
        &self,
        replacement: &Path,
        retained: &Path,
        capacity_bytes: u64,
    ) -> Result<(u64, u64), ApfsStorageError> {
        RuntimeStorageHost::require_sparse_replacement(
            &self.inner,
            replacement,
            retained,
            capacity_bytes,
        )
    }

    fn publish_re_adopt_build(
        &self,
        layout: &BuildVolumeLayout,
        source: &ReAdoptSource,
        build_claim: Option<&ReleaseClaim>,
        mbx: Option<&Path>,
        retention: &[crate::capabilities::BuildStatePath],
    ) -> Result<(), ApfsStorageError> {
        RuntimeStorageHost::publish_re_adopt_build(
            &self.inner,
            layout,
            source,
            build_claim,
            mbx,
            retention,
        )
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
