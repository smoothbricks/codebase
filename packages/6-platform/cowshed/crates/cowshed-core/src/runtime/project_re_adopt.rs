//! `cowshed adopt <checkout> --re-adopt` (02_workspaces.md, "Re-adoption: space reclamation"):
//! replace an adopted main through the same staged copy, verification,
//! publication fence and checkout handoff as adopt, from its retained image, keeping its build
//! volume's identity.
//!
//! Every input the transaction needs is recorded in the `ReAdopt` lifecycle intent before its
//! first mutation, in the same journal update that marks it mutating, so a replay never reads the
//! checkout (which is an empty mountpoint for most of the transaction) and never re-derives a
//! path: it converges from the recorded paths and what is on disk and in the kernel.

use std::path::{Path, PathBuf};

use super::{
    CheckoutNxCheck, StorageProjectRuntimeHost, check_checkout_nx, main_name,
    native_integrity_error,
};
use super::{WorkspaceSnapshot, native_staged_error, native_storage_error};
use crate::api::dto::AdoptOptions;
use crate::api::operations::ReAdoption;
use crate::build_volume::BuildVolumeId;
use crate::error::{CowshedError, ErrorCode, Result};
use crate::metadata::WorkspaceName;
use crate::runtime::storage_host::RuntimeStorageHost;
use crate::storage::apfs::COMPANION_SUFFIX;
use crate::storage::lifecycle::AdoptHandoff;
use crate::storage::recovery::{
    LifecycleIntent, LifecycleIntentCompletion, MissingMainBuild, RETAINED_NAMESPACE, ReAdoptBuild,
    ReAdoptEmptyBuild, ReAdoptImage, ReAdoptKeptBuild, ReAdoptMain, ReAdoptMissingMain,
    ReAdoptRetained, ReAdoptSource, STAGING_NAMESPACE,
};
use cowshed_apfs::image::IMAGE_EXTENSION;

impl<H: RuntimeStorageHost> StorageProjectRuntimeHost<H> {
    /// Re-adopt main: gate, record, then run the replacement (step 1 of the spec, then 2-5).
    pub(super) async fn re_adopt_main(
        &mut self,
        options: AdoptOptions,
    ) -> Result<(WorkspaceSnapshot, ReAdoption)> {
        let main = main_name();
        // A re-adoption already under way resumes from its record, whatever this call asked. A
        // completed one is not resumed: a further `--re-adopt` is a new explicit reclaim, and its
        // retained paths carry the new incarnation, so it never replaces the earlier evidence.
        use crate::storage::recovery::re_adopt_plan::{EntryAction, IntentState, re_adopt_entry};
        let intent_state = match self.lifecycle_intents.get(&main) {
            None => IntentState::None,
            Some(record) => match (&record.operation, &record.completion) {
                (LifecycleIntent::ReAdopt { .. }, None) => IntentState::UnfinishedReAdopt,
                (LifecycleIntent::ReAdopt { .. }, Some(_)) => IntentState::CompletedReAdopt,
                _ => IntentState::Other,
            },
        };
        if re_adopt_entry(intent_state) == EntryAction::ResumeRecorded
            && let Some(record) = self.lifecycle_intents.get(&main)
            && let LifecycleIntent::ReAdopt { source, .. } = &record.operation
        {
            let source = source.as_ref().clone();
            return self.resume_re_adopt(source).await;
        }
        self.validate_binding().await?;
        let checkout = self.descriptor.git_root.to_path_buf();
        // Step 1: the caller is outside the checkout, the source has no holders, and nothing is
        // ended to make it so.
        require_outside(&checkout)?;
        let Some(replaced) = self.replaced_main().await? else {
            // Main's image is missing: its plain checkout is the copy input.
            let source = self.record_missing_main(&options, &checkout).await?;
            return self.begin_re_adopt(options, source, None).await;
        };
        // Admission closes only if main runs no job; a running job refuses, and nothing ends it.
        // The retired supervisor's socket lease is held until the re-adoption is recorded, so no
        // replacement supervisor starts on the source while it is measured.
        let supervisor =
            self.stop_supervisor_if_idle(&main)
                .await
                .map_err(|error| match error.code {
                    ErrorCode::Conflict => CowshedError::conflict(
                        "main cannot be re-adopted while it runs jobs",
                        "let main's jobs finish, then retry",
                    ),
                    _ => error,
                })?;
        if let Err(busy) = check_checkout_nx(
            self.descriptor.storage.census(),
            &main,
            &checkout,
            CheckoutNxCheck::CloseRecorded,
        )
        .await?
        {
            return Err(CowshedError::conflict(
                format!("main cannot be re-adopted while its Nx state is in use: {busy}"),
                "stop those processes, then retry",
            ));
        }
        let volumes = self.build_volumes()?;
        let build = volumes.layout.linked(&checkout)?;
        self.refuse_re_adopt_volume_held(&replaced.image, &checkout)
            .await?;
        let source = self
            .record_re_adopt_source(&replaced, &checkout, build.as_ref())
            .await?;
        self.begin_re_adopt(options, source, Some(supervisor)).await
    }

    /// A mounted source's census runs in the storage host under its image lease: a started
    /// cosmetic rename can outlive supervisor retirement, but must close its mount descriptor
    /// before this gate. Every remaining holder, including this process, still refuses.
    async fn refuse_re_adopt_volume_held(&self, image: &Path, mount: &Path) -> Result<()> {
        let host = self.substrate.shared_host();
        let image = image.to_owned();
        let held_mount = mount.to_owned();
        let holders = crate::storage::lifecycle::dispatch_blocking(move || {
            host.re_adopt_volume_holders(&image, &held_mount)
        })
        .await
        .map_err(|error| CowshedError::internal(error.to_string()))?
        .map_err(native_storage_error)?;
        refuse_held(mount, &holders)
    }

    /// Record `source` and mark it mutating in one journal update, then run it. `supervisor` is
    /// the retired supervisor's socket lease, held until the re-adoption is recorded so no
    /// replacement supervisor starts on the source while it is measured.
    async fn begin_re_adopt(
        &mut self,
        options: AdoptOptions,
        source: ReAdoptSource,
        supervisor: Option<super::super::supervisor_socket::BoundSocket>,
    ) -> Result<(WorkspaceSnapshot, ReAdoption)> {
        let main = main_name();
        let checkout = source.checkout.clone();
        let intent = LifecycleIntent::ReAdopt {
            options,
            source: Box::new(source.clone()),
        };
        // Recorded and marked mutating in one journal update: the record exists before the
        // first effect, and there is never a prepared-but-unrecorded re-adoption to discard.
        if !self.claim_intent_lease(&main)? {
            return Err(super::another_process_is_running(&main));
        }
        // Recovery can locate this exact project after the source and its sidecar leave the
        // canonical names, before a PendingFence replacement exists or Git is mounted.
        let recorded_layout = self.layout.clone();
        crate::storage::lifecycle::dispatch_blocking(move || {
            recorded_layout.record_checkout_root(&checkout)
        })
        .await
        .map_err(|error| CowshedError::internal(error.to_string()))?
        .map_err(native_integrity_error)?;
        self.update_lifecycle_intents(move |journal| {
            journal.begin(intent);
            journal.mark_mutating(&main_name())
        })
        .await?;
        // Recorded: the replacement retires main's supervisor again under its own lease, as a
        // replay does, so the gate's lease ends here.
        drop(supervisor);
        self.resume_re_adopt(source).await
    }

    /// Everything a missing main's re-adoption records before its first mutation
    /// (02_workspaces.md, "Missing main image"). The plain checkout at main's path is the copy
    /// input; main's completed re-adoption journal is the only authority left for main's
    /// metadata and its build volume, whose image is gone with main's.
    async fn record_missing_main(
        &self,
        options: &AdoptOptions,
        checkout: &Path,
    ) -> Result<ReAdoptSource> {
        let main = main_name();
        let inspect = |path: &Path, error: std::io::Error| {
            CowshedError::environment_missing(
                format!("cannot inspect {}: {error}", path.display()),
                "cowshed doctor --json",
            )
        };
        if super::is_mount_point(checkout).map_err(|error| inspect(checkout, error))? {
            return Err(CowshedError::conflict(
                format!(
                    "main's image is missing, but a volume is mounted at {}",
                    checkout.display()
                ),
                "unmount it, leaving main's plain Git checkout at that path, then retry",
            ));
        }
        let git = crate::git::GitRepository::discover(self.git.store_root(), checkout).await?;
        let root = std::fs::canonicalize(git.root()).map_err(|error| inspect(git.root(), error))?;
        let named = std::fs::canonicalize(checkout).map_err(|error| inspect(checkout, error))?;
        require_checkout_of(
            &root,
            &named,
            &git.remotes().await?,
            &self.descriptor.repo_id,
        )?;
        let canonical = self
            .layout
            .canonical_image(&main)
            .map_err(native_integrity_error)?
            .image()
            .to_owned();
        for path in [
            canonical.clone(),
            crate::metadata::sidecar_path(&canonical),
            crate::metadata::append_suffix(&canonical, COMPANION_SUFFIX),
        ] {
            if present(&path)? {
                return Err(CowshedError::integrity(
                    format!("main's image is missing, but {} remains", path.display()),
                    "cowshed doctor --json",
                ));
            }
        }
        let authority = self.lifecycle_intents.get(&main).and_then(|record| {
            match (&record.operation, &record.completion) {
                (
                    LifecycleIntent::ReAdopt { source, .. },
                    Some(LifecycleIntentCompletion::Workspace(published)),
                ) if *published == source.replacement && source.checkout == checkout => {
                    Some(source.as_ref())
                }
                _ => None,
            }
        });
        let Some(completed) = authority else {
            return Err(CowshedError::integrity(
                format!(
                    "main's image is missing, and no completed re-adoption of main at {} records \
                     its metadata and build volume",
                    checkout.display()
                ),
                "cowshed doctor --json",
            ));
        };
        completed.validate()?;
        // The lost main is the incarnation that completed re-adoption published.
        let mut metadata = completed.metadata.clone();
        metadata.workspace_incarnation = completed.replacement.clone();
        let layout = self.build_volume_layout()?;
        // Main's build volume is the project's one build record owned by `Linked main`, whatever
        // its id: an image of its own, it outlives main's image, and every land gives main a new
        // one. Only when none survives is one published empty under the recorded id.
        use crate::storage::recovery::re_adopt_plan::{
            LinkedCount, MissingBuildPlan, missing_main_build_plan,
        };
        let linked = linked_main_volumes(&layout)?;
        let recorded = published_build(completed);
        let lingering_path = if linked.is_empty()
            && let Some((id, _, _)) = &recorded
        {
            let mut found = None;
            for path in [layout.image(id), layout.record(id)] {
                if present(&path)? {
                    found = Some(path);
                    break;
                }
            }
            found
        } else {
            None
        };
        let build = match missing_main_build_plan(
            LinkedCount::of(linked.len()),
            recorded.is_some(),
            lingering_path.is_some(),
        ) {
            MissingBuildPlan::NoBuild => None,
            MissingBuildPlan::RefuseConflict => {
                let (id, _, _) = recorded.expect("conflict requires a recorded build");
                let path = lingering_path.expect("conflict requires a lingering path");
                return Err(CowshedError::conflict(
                    format!(
                        "main's build volume {} is not missing: {} remains; a missing \
                         main's re-adoption publishes only a missing build volume",
                        id.as_str(),
                        path.display()
                    ),
                    "cowshed doctor --json",
                ));
            }
            MissingBuildPlan::PublishEmpty => {
                let (id, record, capacity_bytes) =
                    recorded.expect("empty publication requires a recorded build");
                Some(MissingMainBuild::Empty(ReAdoptEmptyBuild {
                    id,
                    record: crate::build_volume::BuildVolumeRecord {
                        tree: None,
                        ..record
                    },
                    capacity_bytes,
                }))
            }
            MissingBuildPlan::KeepSurviving => {
                let [(kept, record)] = linked.as_slice() else {
                    unreachable!("KeepSurviving requires exactly one linked main volume");
                };
                // A volume census of a directory that is no mount point would name every
                // process on the volume holding it, so only a mounted volume is censused.
                let mount = layout.mount(kept);
                if super::is_mount_point(&mount).map_err(|error| inspect(&mount, error))? {
                    self.refuse_re_adopt_volume_held(&layout.image(kept), &mount)
                        .await?;
                }
                Some(MissingMainBuild::Kept(ReAdoptKeptBuild {
                    kept: kept.clone(),
                    record: record.clone(),
                }))
            }
            MissingBuildPlan::RefuseIntegrity => {
                return Err(CowshedError::integrity(
                    format!(
                        "main's image is missing, and build volumes {} each record `Linked main`; \
                         main has one build volume",
                        linked
                            .iter()
                            .map(|(id, _)| id.as_str())
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                    "cowshed doctor --json",
                ));
            }
        };
        if let Some(build) = &build
            && let Some(linked) = layout.linked(checkout)?
            && &linked != build.id()
        {
            return Err(CowshedError::conflict(
                format!(
                    "{} links build volume {}, not main's {}",
                    checkout.display(),
                    linked.as_str(),
                    build.id().as_str()
                ),
                "remove that build link, then retry",
            ));
        }
        let capacity_bytes = match options.capacity.as_deref() {
            Some(requested) => super::parse_capacity(requested)?.bytes(),
            None => main_capacity(completed),
        };
        let replacement = {
            use crate::storage::apfs::IncarnationSource as _;
            crate::storage::apfs::UuidIncarnationSource
                .mint()
                .map_err(native_storage_error)?
        };
        let preserved = crate::storage::recovery::preserved_checkout(checkout, &replacement)
            .ok_or_else(|| {
                CowshedError::usage(
                    format!("checkout {} has no name", checkout.display()),
                    "re-adopt main at its named checkout",
                )
            })?;
        let retained = self.layout.project().project_root.join(RETAINED_NAMESPACE);
        let old_seeds = old_seeds(
            build_inputs(layout.images())?,
            &metadata.workspace_incarnation,
            &retained,
        )?;
        // Step 1: the plain checkout is the copy source, so nothing may hold it while its state
        // is recorded and copied; nothing is ended to make it so.
        refuse_tree_held(&self.descriptor.storage.census(), checkout)?;
        // Main's volume root holds cowshed's runtime state and macOS's bookkeeping, which main's
        // excludes hide. The checkout takes them now, so its Git state verifies against its copy.
        git.ensure_cowshed_excludes().await?;
        // The plain checkout links main's build volume before its Git state is recorded, so its
        // copy carries that link and main's first touch keeps the id. A kept volume is main's
        // already; an empty one is published under the recorded id once main is.
        if let Some(build) = &build {
            let (linked, mount) = (checkout.to_owned(), layout.mount(build.id()));
            crate::storage::lifecycle::dispatch_blocking(move || {
                crate::build_volume::link::point(&linked, &mount)
            })
            .await
            .map_err(|error| CowshedError::internal(error.to_string()))??;
        }
        Ok(ReAdoptSource {
            checkout: checkout.to_owned(),
            main: ReAdoptMain::Missing(ReAdoptMissingMain {
                canonical,
                preserved,
                capacity_bytes,
                build,
            }),
            metadata,
            replacement,
            git_before: capture_git(checkout).await?,
            build: None,
            old_seeds,
        })
    }

    /// Everything step 1 records: exact paths, kernel capacities, the Git state and the build
    /// volume's identity and owner record, all while the source is quiet.
    async fn record_re_adopt_source(
        &self,
        replaced: &ReplacedMain,
        checkout: &Path,
        build: Option<&BuildVolumeId>,
    ) -> Result<ReAdoptSource> {
        let old = replaced.metadata.workspace_incarnation.clone();
        let replacement = {
            use crate::storage::apfs::IncarnationSource as _;
            crate::storage::apfs::UuidIncarnationSource
                .mint()
                .map_err(native_storage_error)?
        };
        let project = self.layout.project().project_root.clone();
        let retained = project.join(RETAINED_NAMESPACE);
        let staging = self.layout.project().mount_root.join(STAGING_NAMESPACE);
        let images = self.build_volume_layout()?;
        let main_image = replaced.image.clone();
        let host = self.substrate.shared_host();
        let capacity_of = {
            let host = host.clone();
            move |image: PathBuf| -> Result<u64> {
                host.attached_capacity_bytes(&image)
                    .map_err(native_storage_error)
            }
        };
        let main_capacity = crate::storage::lifecycle::dispatch_blocking({
            let capacity_of = capacity_of.clone();
            let image = main_image.clone();
            move || capacity_of(image)
        })
        .await
        .map_err(|error| CowshedError::internal(error.to_string()))??;
        // The build images as they are on disk.
        let inputs = build_inputs(images.images())?;
        let build = match build {
            Some(id) => {
                let Some((_, image)) = inputs.iter().find(|(input, _)| input == id) else {
                    return Err(CowshedError::integrity(
                        format!(
                            "main's build link names volume {} with no image in {}",
                            id.as_str(),
                            images.images().display()
                        ),
                        "cowshed doctor --json",
                    ));
                };
                self.refuse_re_adopt_volume_held(image, &images.mount(id))
                    .await?;
                let image = image.clone();
                let capacity_bytes = crate::storage::lifecycle::dispatch_blocking({
                    let capacity_of = capacity_of.clone();
                    let image = image.clone();
                    move || capacity_of(image)
                })
                .await
                .map_err(|error| CowshedError::internal(error.to_string()))??;
                Some(ReAdoptBuild {
                    id: id.clone(),
                    owner_record: read_build_record(&image)?,
                    replacement_image: project
                        .join(STAGING_NAMESPACE)
                        .join(crate::storage::store_inventory::readopt_build_stem(
                            &replacement,
                        ))
                        .with_extension(IMAGE_EXTENSION),
                    replacement_mount: staging.join(
                        crate::storage::store_inventory::readopt_build_stem(&replacement),
                    ),
                    image: ReAdoptImage {
                        retained: retained_image(&retained, &format!("build-{}", id.as_str())),
                        original: image,
                        source_mount: staging
                            .join(crate::storage::store_inventory::readopt_build_stem(&old)),
                        capacity_bytes,
                    },
                })
            }
            None => None,
        };
        let old_seeds = old_seeds(inputs, &old, &retained)?;
        let git_before = capture_git(checkout).await?;
        Ok(ReAdoptSource {
            checkout: checkout.to_owned(),
            main: ReAdoptMain::Retained(ReAdoptImage {
                retained: retained_image(&retained, &format!("main-{}", old.as_str())),
                original: main_image,
                source_mount: staging.join(format!("readopt-{}-main", old.as_str())),
                capacity_bytes: main_capacity,
            }),
            metadata: replaced.metadata.clone(),
            replacement,
            git_before,
            build,
            old_seeds,
        })
    }

    /// Steps 2-5 from the record, converging from whatever a crash left: the replacement, and what
    /// it kept of what it replaced.
    pub(super) async fn resume_re_adopt(
        &mut self,
        source: ReAdoptSource,
    ) -> Result<(WorkspaceSnapshot, ReAdoption)> {
        let source = std::sync::Arc::new(source);
        let main = main_name();
        let lock = self
            .layout
            .canonical_image(&main)
            .map_err(native_integrity_error)?
            .lock()
            .to_owned();
        let layout = self.build_volume_layout()?;
        // This is the build volume's job-admission resource claim, not a metadata mutex. It holds
        // the recorded old image's exact hold from here until the build publication below, across
        // `replace_main` and `finish_adoption`.
        let build_claim = if let Some(build) = &source.build {
            let held_layout = layout.clone();
            let id = build.id.clone();
            let observed_hold = layout.hold_path(&build.id);
            self.substrate
                .dispatch_with_image_lock(
                    lock.clone(),
                    crate::api::held_lock::LockHolding::of(
                        crate::api::held_lock::LockOperation::ReAdopt,
                        &WorkspaceName::main(),
                    ),
                    move || held_layout.claim_release(&id),
                )
                .await
                .map_err(native_storage_error)?
                .map_err(|error| {
                    CowshedError::storage_failure(
                        format!(
                            "cannot claim source build hold {}: {error}",
                            observed_hold.display()
                        ),
                        &error,
                        "repair the recorded build hold and retry re-adoption",
                    )
                })?
                .ok_or_else(|| {
                    CowshedError::conflict(
                        format!(
                            "source build hold {} is still owned by a job",
                            observed_hold.display()
                        ),
                        "let that job finish, then retry re-adoption",
                    )
                })
                .map(Some)?
        } else {
            None
        };
        // Published already: only the build publication, verification and conclusion remain.
        let published = match self.current(&main).await {
            Ok(current) if current.derived.workspace.incarnation() == &source.replacement => {
                Some(current)
            }
            Ok(_) => None,
            Err(error) if error.code == ErrorCode::NotFound => None,
            Err(error) => return Err(error),
        };
        // Until the handoff swaps it aside, a missing main's copy source is the user's live
        // checkout. A commit or a fetch made after an earlier attempt refused must not wedge
        // every replay against the Git state that attempt recorded, so an unpublished replay
        // proves the checkout unheld and records its state again before copying it.
        let rerecord = published.is_none()
            && match &source.main {
                ReAdoptMain::Missing(missing) => !present(&missing.preserved)?,
                ReAdoptMain::Retained(_) => false,
            };
        let source = if rerecord {
            std::sync::Arc::new(self.rerecord_missing_main_git(&source).await?)
        } else {
            source
        };
        let workspace = match published {
            Some(current) => {
                self.substrate
                    .finish_adoption(&current.derived.workspace, &handoff(&source))
                    .await
                    .map_err(native_storage_error)?;
                current.derived.workspace
            }
            None => {
                self.replace_main(std::sync::Arc::clone(&source), lock.clone())
                    .await?
            }
        };
        // The replacement checkout now exists, so use the same Cargo convention, installed mbx
        // and generated-shim authority as job admission, not historical build-state metadata.
        let mbx = crate::capabilities::mbx::checkout_verdict(
            &source.checkout,
            &self.home,
            crate::storage::bootstrap::native::provisioned_build_cache().as_deref(),
        )?
        .map(|(executable, _)| executable);
        let retention = if mbx.is_some() {
            crate::capabilities::seed_retention_paths(
                &source.checkout,
                &self.home,
                &self.program_directories,
            )?
        } else {
            Vec::new()
        };
        // The replacement's build volume takes main's build identity, under main's lock. The
        // build claim moves into that publication and is released when its closure returns,
        // still under main's image lock: until then it keeps every new job hold on the recorded
        // old build volume out, and the lock is released only after the claim is gone. A missing
        // main records no source build and so holds no claim; its recorded build volume is
        // published empty.
        {
            let source = source.clone();
            self.substrate
                .dispatch_on_host_with_image_lock(
                    lock.clone(),
                    crate::api::held_lock::LockHolding::of(
                        crate::api::held_lock::LockOperation::ReAdopt,
                        &WorkspaceName::main(),
                    ),
                    move |host| {
                        host.publish_re_adopt_build(
                            &layout,
                            &source,
                            build_claim.as_ref(),
                            mbx.as_deref(),
                            &retention,
                        )
                    },
                )
                .await
                .map_err(native_storage_error)?;
        }
        // Step 5: the mounted replacement holds exactly the recorded Git state.
        // A published replay may begin after an earlier run released its staging mounts.
        // Reattach only the intent's retained inputs read-only before comparing the copy.
        {
            let retained = std::sync::Arc::clone(&source);
            self.substrate
                .dispatch_on_host_with_image_lock(
                    lock.clone(),
                    crate::api::held_lock::LockHolding::of(
                        crate::api::held_lock::LockOperation::ReAdopt,
                        &WorkspaceName::main(),
                    ),
                    move |host| host.mount_re_adopt_sources(&retained),
                )
                .await
                .map_err(native_storage_error)?;
        }
        {
            let source = std::sync::Arc::clone(&source);
            crate::storage::lifecycle::dispatch_blocking(move || {
                crate::git_preservation::verify_copy(
                    &source.checkout,
                    &source.checkout,
                    &source.git_before,
                    published_source(&source),
                )
            })
            .await
            .map_err(|error| CowshedError::internal(error.to_string()))??;
        }
        {
            let source = source.clone();
            self.substrate
                .dispatch_on_host_with_image_lock(
                    lock,
                    crate::api::held_lock::LockHolding::of(
                        crate::api::held_lock::LockOperation::ReAdopt,
                        &WorkspaceName::main(),
                    ),
                    move |host| host.release_re_adopt_sources(&source),
                )
                .await
                .map_err(native_storage_error)?;
        }
        // Read before the conclusion, so a retained path that cannot be inspected refuses while
        // the intent is still open and a replay reports it again.
        let retained = retained_paths(&source)?;
        let snapshot = self
            .conclude_adoption(&workspace, super::super::build_volumes::FirstMint::Nothing)
            .await?;
        Ok((
            snapshot,
            ReAdoption {
                replacement: source.replacement.clone(),
                retained,
            },
        ))
    }

    /// The recorded missing-main re-adoption `source`, its plain checkout first proved unheld and
    /// its Git state captured again (02_workspaces.md, "Missing main image"). An unchanged state
    /// writes nothing; a changed one replaces only the recorded `git_before`, under the journal's
    /// lock and only while the record is still exactly `source`.
    async fn rerecord_missing_main_git(&mut self, source: &ReAdoptSource) -> Result<ReAdoptSource> {
        refuse_tree_held(&self.descriptor.storage.census(), &source.checkout)?;
        let git_before = capture_git(&source.checkout).await?;
        if git_before == source.git_before {
            return Ok(source.clone());
        }
        let expected = source.clone();
        self.update_lifecycle_intents(move |journal| {
            journal.rerecord_missing_main_git(&expected, git_before)
        })
        .await
    }

    /// Steps 2-4: retain the replaced inputs under main's lock, copy the build volume, then run
    /// the staged adopt from the retained main's read-only mount.
    async fn replace_main(
        &mut self,
        source: std::sync::Arc<ReAdoptSource>,
        lock: PathBuf,
    ) -> Result<crate::storage::lifecycle::LifecycleWorkspace> {
        use crate::storage::lifecycle::LifecyclePlanner;
        let main = main_name();
        // Main's own supervisor is retired again here, as on a replay. A missing main has none.
        let _supervisor = match &source.main {
            ReAdoptMain::Retained(_) => Some(self.stop_supervisor(&main).await?),
            ReAdoptMain::Missing(_) => None,
        };
        {
            let source = source.clone();
            self.substrate
                .dispatch_on_host_with_image_lock(
                    lock.clone(),
                    crate::api::held_lock::LockHolding::of(
                        crate::api::held_lock::LockOperation::ReAdopt,
                        &WorkspaceName::main(),
                    ),
                    move |host| {
                        host.retain_re_adopt_source(&source)?;
                        host.mount_re_adopt_sources(&source)?;
                        host.copy_re_adopt_build(&source)
                    },
                )
                .await
                .map_err(native_storage_error)?;
        }
        let info = &source.metadata.info_snapshot;
        let identity = crate::storage::lifecycle::OperationIdentity {
            project_root: source.checkout.clone(),
            base_commit: source.git_before.head().as_str().to_owned(),
            created_at: info.created_at.clone(),
            branch: info.branch.clone(),
            forked_from: None,
            created_trace: source.replacement.as_str().to_owned(),
            grants: source.metadata.grants.clone(),
            git_worktree: false,
        };
        let plan = self
            .substrate
            .plan_adopt(crate::storage::lifecycle::AdoptRequest {
                repo: self.descriptor.repo_id.clone(),
                capacity: cowshed_apfs::image::ImageCapacity::from_bytes(main_capacity(&source)),
                topology_revision: crate::storage::lifecycle::Revision::new(0),
                source_checkout: source.checkout.clone(),
                handoff: handoff(&source),
                identity,
            })
            .map_err(native_integrity_error)?;
        let evidence = std::sync::Arc::clone(&source);
        let host = self.substrate.shared_host();
        let replacement = self
            .layout
            .canonical_image(&main)
            .map_err(native_integrity_error)?
            .image()
            .to_owned();
        // Per-file hole preservation is proved by the copy verifier inside the staged copy.
        let (receipt, ()) = self
            .substrate
            .execute_adopt_staged(
                plan,
                crate::storage::apfs::Alongside::none(),
                // Step 4, before anything is published: the staged copy holds exactly the
                // recorded Git state, and its image holds its entries' blocks, not its capacity.
                move |stage| async move {
                    crate::storage::lifecycle::dispatch_blocking(move || {
                        crate::git_preservation::verify_copy(
                            &stage.mount_point,
                            &evidence.checkout,
                            &evidence.git_before,
                            staged_source(&evidence),
                        )?;
                        if let ReAdoptMain::Retained(image) = &evidence.main {
                            let (new, old) = host
                                .require_sparse_replacement(
                                    &replacement,
                                    &image.retained,
                                    image.capacity_bytes,
                                )
                                .map_err(native_storage_error)?;
                            cowshed_os::eprintln!(
                                "cowshed: re-adoption replacement allocates {new} bytes; the \
                             retained image {old}"
                            );
                        }
                        Ok::<(), CowshedError>(())
                    })
                    .await
                    .map_err(|error| CowshedError::internal(error.to_string()))?
                },
            )
            .await
            .map_err(native_staged_error)?;
        Ok(receipt.workspace)
    }

    /// The main a re-adoption replaces, the RAW main the store enumerates; it must be mounted at
    /// the checkout. `None` when main has no image at all.
    async fn replaced_main(&self) -> Result<Option<ReplacedMain>> {
        let replaced = match self.current(&main_name()).await {
            Ok(current) => ReplacedMain {
                mounted: matches!(
                    current.derived.mount_state,
                    crate::storage::lifecycle::MountState::Mounted { .. }
                ),
                image: current.image,
                metadata: current.metadata,
            },
            Err(missing) if missing.code == ErrorCode::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        if !replaced.mounted {
            return Err(CowshedError::conflict(
                "main must be mounted at its checkout to be re-adopted",
                "mount main at its checkout, then retry",
            ));
        }
        Ok(Some(replaced))
    }
}

/// The main a re-adoption replaces, as [`StorageProjectRuntimeHost::replaced_main`] found it.
struct ReplacedMain {
    image: PathBuf,
    metadata: crate::metadata::DetachedWorkspaceMetadata,
    mounted: bool,
}

/// Every path this re-adoption retained, companions included, and nothing else: what the user
/// may remove once the replacement is checked. A lost build input retained only its record, or
/// nothing, so only what is there is named; a path that cannot be inspected is an error, never
/// silently left out of the report.
fn retained_paths(source: &ReAdoptSource) -> Result<Vec<PathBuf>> {
    use crate::metadata::append_suffix;
    let mut paths = match &source.main {
        ReAdoptMain::Retained(image) => vec![
            image.retained.clone(),
            append_suffix(&image.retained, crate::metadata::GRANTS_SIDECAR_SUFFIX),
            append_suffix(&image.retained, COMPANION_SUFFIX),
        ],
        ReAdoptMain::Missing(missing) => vec![missing.preserved.clone()],
    };
    let built = source
        .build
        .iter()
        .map(|build| &build.image.retained)
        .chain(source.old_seeds.iter().map(|seed| &seed.retained));
    for image in built {
        paths.push(image.clone());
        paths.push(append_suffix(image, crate::build_volume::RECORD_SUFFIX));
    }
    let mut present = Vec::with_capacity(paths.len());
    for path in paths {
        match path.symlink_metadata() {
            Ok(_) => present.push(path),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(CowshedError::environment_missing(
                    format!("cannot inspect retained {}: {error}", path.display()),
                    "cowshed doctor --json",
                ));
            }
        }
    }
    Ok(present)
}

/// Refuse outright when this shell's working directory is inside `checkout`, which the
/// re-adoption replaces (02_workspaces.md, "Re-adoption" step 1).
fn require_outside(checkout: &Path) -> Result<()> {
    let cwd = std::env::current_dir().map_err(|error| {
        CowshedError::environment_missing(
            format!("cannot read the working directory: {error}"),
            "retry from an existing directory",
        )
    })?;
    if cwd.starts_with(checkout) {
        return Err(CowshedError::usage(
            format!(
                "re-adoption replaces the volume at {}, which this shell's working directory is inside",
                checkout.display()
            ),
            format!("cd out of {} and retry", checkout.display()),
        ));
    }
    Ok(())
}

/// Refuse a plain checkout unless `root`, its repository's root, is `checkout` itself and one
/// of its remotes names `repo`: a missing main is re-adopted only from a checkout of its own
/// repository (02_workspaces.md, "Missing main image"). Both paths arrive canonical.
/// Refuse when anything holds `path`, naming each holder by PID and command (02_workspaces.md,
/// "Re-adoption" step 1). Nothing is stopped, killed or forced.
fn refuse_held(path: &Path, holders: &[cowshed_os::process::Holder]) -> Result<()> {
    if holders.is_empty() {
        return Ok(());
    }
    let named = holders
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    Err(CowshedError::conflict(
        format!(
            "{} is in use by {named}; no running job or user process was stopped and nothing was \
             forced",
            path.display()
        ),
        "close those processes, then retry",
    ))
}

/// Refuse when anything holds a file, a working directory or an executable inside the plain
/// checkout tree at `checkout`, a missing main's copy source.
fn refuse_tree_held(census: &crate::census::CensusScope, checkout: &Path) -> Result<()> {
    let holders = crate::build_volume::nx::tree_holders(census, checkout).map_err(|error| {
        CowshedError::environment_missing(
            format!("cannot list what holds {}: {error}", checkout.display()),
            "cowshed doctor --json",
        )
    })?;
    refuse_held(checkout, &holders)
}

/// Every published build volume whose record names `Linked main`, with that record: main's
/// build volume, whatever its id (02_workspaces.md, "Missing main image").
fn linked_main_volumes(
    layout: &crate::build_volume::BuildVolumeLayout,
) -> Result<Vec<(BuildVolumeId, crate::build_volume::BuildVolumeRecord)>> {
    let mut found = Vec::new();
    for id in layout.list()? {
        if let Some(record) = layout.read_record_present(&id)?
            && matches!(
                &record.role,
                crate::build_volume::BuildVolumeRole::Linked { checkout } if checkout.is_main()
            )
        {
            found.push((id, record));
        }
    }
    Ok(found)
}

fn require_checkout_of(
    root: &Path,
    checkout: &Path,
    remotes: &[crate::git::RemoteUrl],
    repo: &crate::repository::RepoId,
) -> Result<()> {
    if root != checkout {
        return Err(CowshedError::conflict(
            format!(
                "{} is not the root of a Git checkout; its repository root is {}",
                checkout.display(),
                root.display()
            ),
            "restore main's plain Git checkout at that path, then retry",
        ));
    }
    let names_repo = remotes.iter().any(|remote| {
        matches!(
            remote.url.to_str().map(crate::repository::normalize_remote_url),
            Some(Ok(derived)) if derived == *repo
        )
    });
    if !names_repo {
        return Err(CowshedError::conflict(
            format!(
                "no remote of {} names {repo}; a missing main is re-adopted only from a checkout \
                 of its own repository",
                checkout.display()
            ),
            "re-adopt from a checkout of that repository",
        ));
    }
    Ok(())
}

/// Whether anything is at `path`, read without following a link.
fn present(path: &Path) -> Result<bool> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(CowshedError::environment_missing(
            format!("cannot inspect {}: {error}", path.display()),
            "check controller storage permissions and retry",
        )),
    }
}

/// The Git state of `checkout` while it is quiet. A source whose own repository fails fsck has
/// nothing a verified copy could preserve: refuse before anything is recorded or detached.
async fn capture_git(checkout: &Path) -> Result<crate::git_preservation::GitPreservationSnapshot> {
    let captured = {
        let checkout = checkout.to_owned();
        crate::storage::lifecycle::dispatch_blocking(move || {
            crate::git_preservation::capture(&checkout, &checkout)
        })
        .await
        .map_err(|error| CowshedError::internal(error.to_string()))??
    };
    if !captured.fsck_succeeded() {
        return Err(CowshedError::integrity(
            format!(
                "git fsck fails in {}; re-adoption copies a repository only as it verifies",
                checkout.display()
            ),
            "repair the repository, then retry",
        ));
    }
    Ok(captured)
}

/// Every image in `inputs` recorded as a seed of main's `old` incarnation, with the retained
/// path it moves to. An image with no record yet is an interrupted creation, never a seed.
fn old_seeds(
    inputs: Vec<(BuildVolumeId, PathBuf)>,
    old: &crate::metadata::WorkspaceIncarnation,
    retained: &Path,
) -> Result<Vec<ReAdoptRetained>> {
    let mut seeds = Vec::new();
    for (id, original) in inputs {
        if read_build_record_present(&original)?
            .is_some_and(|record| record.is_seed_of(&WorkspaceName::main(), old))
        {
            seeds.push(ReAdoptRetained {
                retained: retained_image(retained, &format!("seed-{}", id.as_str())),
                original,
            });
        }
    }
    Ok(seeds)
}

/// Main's image capacity as `source` records it.
fn main_capacity(source: &ReAdoptSource) -> u64 {
    match &source.main {
        ReAdoptMain::Retained(image) => image.capacity_bytes,
        ReAdoptMain::Missing(missing) => missing.capacity_bytes,
    }
}

/// Main's build volume as `source` publishes it: its id, owner record and capacity.
fn published_build(
    source: &ReAdoptSource,
) -> Option<(BuildVolumeId, crate::build_volume::BuildVolumeRecord, u64)> {
    match &source.main {
        ReAdoptMain::Retained(_) => source.build.as_ref().map(|build| {
            (
                build.id.clone(),
                build.owner_record.clone(),
                build.image.capacity_bytes,
            )
        }),
        ReAdoptMain::Missing(missing) => missing.build.as_ref().map(|build| match build {
            MissingMainBuild::Empty(build) => {
                (build.id.clone(), build.record.clone(), build.capacity_bytes)
            }
            // A kept volume's capacity was never recorded: it was not minted here. Should it be
            // lost too, its replacement takes a fresh build volume's default capacity.
            MissingMainBuild::Kept(build) => (
                build.kept.clone(),
                build.record.clone(),
                crate::build_volume::DEFAULT_BUILD_VOLUME_CAPACITY.bytes(),
            ),
        }),
    }
}

/// The handoff a re-adoption publishes through: a retained main's copy comes from its staging
/// mount onto the emptied checkout; a missing main's plain checkout moves to its preserved
/// sibling.
fn handoff(source: &ReAdoptSource) -> AdoptHandoff {
    match &source.main {
        ReAdoptMain::Retained(image) => AdoptHandoff::Replacement {
            copy_source: image.source_mount.clone(),
            incarnation: source.replacement.clone(),
        },
        ReAdoptMain::Missing(missing) => AdoptHandoff::PlainReplacement {
            preserved: missing.preserved.clone(),
            incarnation: source.replacement.clone(),
        },
    }
}

/// The tree the staged copy is read from and verified against before publication.
fn staged_source(source: &ReAdoptSource) -> &Path {
    match &source.main {
        ReAdoptMain::Retained(image) => &image.source_mount,
        ReAdoptMain::Missing(_) => &source.checkout,
    }
}

/// The tree the published replacement is verified against after its handoff.
fn published_source(source: &ReAdoptSource) -> &Path {
    match &source.main {
        ReAdoptMain::Retained(image) => &image.source_mount,
        ReAdoptMain::Missing(missing) => &missing.preserved,
    }
}

/// Every build volume image in `images`, with the identity its file name spells.
fn build_inputs(images: &Path) -> Result<Vec<(BuildVolumeId, PathBuf)>> {
    let unreadable = |error: std::io::Error| {
        CowshedError::environment_missing(
            format!(
                "cannot list build volume images in {}: {error}",
                images.display()
            ),
            "check controller storage permissions and retry",
        )
    };
    let entries = match std::fs::read_dir(images) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(unreadable(error)),
    };
    let mut inputs = Vec::new();
    for entry in entries {
        let path = entry.map_err(unreadable)?.path();
        let known = cowshed_apfs::image::is_image_path(&path);
        let id = path
            .file_stem()
            .and_then(|stem| stem.to_str())
            .and_then(BuildVolumeId::parse);
        if let (true, Some(id)) = (known, id) {
            inputs.push((id, path));
        }
    }
    inputs.sort();
    Ok(inputs)
}

/// The record beside build volume image `image` (`<image>.json`), or `None` if it has none.
fn read_build_record_present(
    image: &Path,
) -> Result<Option<crate::build_volume::BuildVolumeRecord>> {
    let record = crate::metadata::append_suffix(image, crate::build_volume::RECORD_SUFFIX);
    match crate::metadata::read_json::<crate::build_volume::BuildVolumeRecord>(&record) {
        Ok(read) if read.version == crate::build_volume::RECORD_VERSION => Ok(Some(read)),
        Ok(read) => Err(CowshedError::integrity(
            format!(
                "build volume record {} has version {}, not {}",
                record.display(),
                read.version,
                crate::build_volume::RECORD_VERSION
            ),
            "cowshed doctor --json",
        )),
        Err(crate::metadata::MetadataError::Io { source, .. })
            if source.kind() == std::io::ErrorKind::NotFound =>
        {
            Ok(None)
        }
        Err(error) => Err(native_integrity_error(error)),
    }
}

/// The record beside build volume image `image`, which must have one: its owner record is
/// carried verbatim to the replacement, and nothing stands in for a missing one.
fn read_build_record(image: &Path) -> Result<crate::build_volume::BuildVolumeRecord> {
    read_build_record_present(image)?.ok_or_else(|| {
        CowshedError::integrity(
            format!("build volume image {} has no record", image.display()),
            "cowshed doctor --json",
        )
    })
}

/// `<retained>/<stem>.dmg`: where re-adoption retains the RAW image it replaced.
fn retained_image(retained: &Path, stem: &str) -> PathBuf {
    retained.join(stem).with_extension(IMAGE_EXTENSION)
}

#[cfg(test)]
#[path = "project_re_adopt/test_host.rs"]
mod test_host;

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use cowshed_gateway_types::{DaemonStatus, WorkspaceSession};
    use cowshed_os::namespace::TestNamespace;
    use cowshed_os::process::Holder;
    use cowshed_os::test_backstop::CommandBackstop as _;

    use super::require_checkout_of;
    use super::test_host::{
        ReAdoptDirectoryHost, ReAdoptFaults, register_faults, unregister_faults,
    };
    use crate::api::dto::{AdoptOptions, GitOid, LandTurnQueue};
    use crate::build_volume::BuildVolumeLayout;
    use crate::error::ErrorCode;
    use crate::gateway_inventory::{
        GatewayStoreBackend, NativeGatewayInventory, forming_re_adoption_checkout,
    };
    use crate::gateway_sessions::{ControlRefusal, GatewayControl, GatewayStatusError};
    use crate::git::RemoteUrl;
    use crate::metadata::{DetachedWorkspaceMetadata, WorkspaceName, append_suffix, sidecar_path};
    use crate::repository::RepoId;
    use crate::runtime::project::{
        BindingRemoteValidation, ProjectRuntimeHost, RecoveryScope, RuntimeServices,
        StorageProjectRuntimeHost, continuity_from_environment,
    };
    use crate::runtime::verb_spans::VerbNotes;
    use crate::storage::StorageLayout;
    use crate::storage::apfs::COMPANION_SUFFIX;
    use crate::storage::bootstrap::native::NativeBootstrapMode;
    use crate::storage::bootstrap::{CanonicalRoots, ValidatedHostStorage};
    use crate::storage::recovery::{
        LifecycleIntent, LifecycleIntentCompletion, LifecycleIntentJournal, ReAdoptMain,
    };

    const REMOTE: &str = "https://github.com/fixture/dispatch.git";
    const DECLARED_STATE: &str = "third_party/tool";

    struct AbsentGateway;

    #[async_trait]
    impl GatewayControl for AbsentGateway {
        async fn status(&self) -> std::result::Result<DaemonStatus, GatewayStatusError> {
            Err(GatewayStatusError::Absent)
        }
        async fn install(
            &self,
            _session: &WorkspaceSession,
        ) -> std::result::Result<(), ControlRefusal> {
            Ok(())
        }
        async fn remove(
            &self,
            _workspace_id: &str,
            _expected_revision: u64,
        ) -> std::result::Result<(), ControlRefusal> {
            Ok(())
        }
        async fn land_turns(&self) -> std::result::Result<Vec<LandTurnQueue>, GatewayStatusError> {
            Err(GatewayStatusError::Absent)
        }
        async fn session_current(
            &self,
            _workspace_id: &str,
            _revision: u64,
        ) -> crate::Result<bool> {
            Ok(false)
        }
    }

    fn absent_gateway(_: &ValidatedHostStorage) -> crate::Result<Box<dyn GatewayControl>> {
        Ok(Box::new(AbsentGateway))
    }

    fn git(dir: &Path, args: &[&str]) -> String {
        let output = crate::git::git_command_at(dir)
            .args(args)
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .output_bounded()
            .expect("run git");
        assert!(
            output.status.success(),
            "git {args:?} in {} failed: {}",
            dir.display(),
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout)
            .expect("utf8 git stdout")
            .trim()
            .to_owned()
    }

    struct ReAdoptFixture {
        root: crate::scratch_directory::ScratchRoot,
        checkout: PathBuf,
        storage: ValidatedHostStorage,
        repo: RepoId,
        faults: Arc<Mutex<ReAdoptFaults>>,
    }

    impl ReAdoptFixture {
        fn new(label: &str) -> Self {
            let root =
                crate::scratch_directory::ScratchRoot::new(label).expect("scratch directory root");
            let checkout = root.path().join("checkout");
            let store = root.path().join("store");
            let home = root.path().join("home");
            for dir in [&checkout, &store, &home] {
                fs::create_dir_all(dir).expect("create fixture dir");
            }
            fs::write(
                checkout.join(".cowshed.toml"),
                format!("[build]\ncapacity = \"1g\"\nstate = [\"{DECLARED_STATE}\"]\n"),
            )
            .expect("write .cowshed.toml");
            fs::write(checkout.join("tracked"), b"initial\n").expect("write tracked");
            git(&checkout, &["init", "-q", "-b", "main"]);
            git(&checkout, &["remote", "add", "origin", REMOTE]);
            git(&checkout, &["add", "."]);
            git(&checkout, &["commit", "-q", "-m", "initial"]);

            let faults = Arc::new(Mutex::new(ReAdoptFaults::default()));
            register_faults(&store, Arc::clone(&faults));
            let namespace = TestNamespace::mint().expect("test namespace");
            let storage = ValidatedHostStorage::new(
                home,
                Vec::new(),
                CanonicalRoots::fixture(namespace, store, crate::calm_pressure::calm()),
            );
            Self {
                root,
                checkout,
                storage,
                repo: RepoId::parse("fixture/dispatch").expect("repo id"),
                faults,
            }
        }

        fn storage_layout(&self) -> StorageLayout {
            StorageLayout::new(self.storage.store(), &self.repo).expect("storage layout")
        }

        fn build_layout(&self) -> BuildVolumeLayout {
            BuildVolumeLayout::new(self.storage_layout().project()).expect("build layout")
        }

        fn main_image(&self) -> PathBuf {
            self.storage_layout()
                .project()
                .project_root
                .join("main.dmg")
        }

        fn journal_path(&self) -> PathBuf {
            self.storage_layout()
                .project()
                .project_root
                .join("lifecycle-intents.json")
        }

        fn pre_cowshed(&self) -> PathBuf {
            PathBuf::from(format!("{}.pre-cowshed", self.checkout.display()))
        }

        async fn open_raw(&self) -> StorageProjectRuntimeHost<ReAdoptDirectoryHost> {
            crate::sandbox::tests::name_launcher();
            StorageProjectRuntimeHost::open(
                &self.checkout,
                NativeBootstrapMode::Provision,
                Some(&self.repo),
                RuntimeServices {
                    continuity: continuity_from_environment().expect("continuity"),
                    gateway_factory: absent_gateway,
                    notes: VerbNotes::default(),
                },
                BindingRemoteValidation::Strict,
                RecoveryScope::Workspaces([WorkspaceName::main()].into()),
                Some(self.storage.clone()),
                GatewayStoreBackend::Directory,
                None,
                ReAdoptDirectoryHost::open_registered,
            )
            .await
            .expect("open re-adopt runtime host")
        }

        async fn open(&self) -> StorageProjectRuntimeHost<ReAdoptDirectoryHost> {
            let mut host = self.open_raw().await;
            host.recover().await.expect("recover runtime host");
            host
        }
    }

    impl Drop for ReAdoptFixture {
        fn drop(&mut self) {
            unregister_faults(self.storage.store());
        }
    }

    fn remote(name: &str, url: &str) -> RemoteUrl {
        RemoteUrl {
            name: name.to_owned(),
            url: PathBuf::from(url),
        }
    }

    /// 02_workspaces.md, "Missing main image": a missing main is re-adopted only from the root
    /// of a checkout one of whose remotes names the project's repository.
    #[test]
    fn a_missing_main_is_re_adopted_only_from_a_checkout_of_its_own_repository() {
        let repo = RepoId::parse("acme.sc/widget").expect("repository identity");
        let checkout = Path::new("/work/widget");
        let own = [
            remote("github", "https://github.com/former/widget.git"),
            remote("origin", "ssh://git@forge.example:2223/acme.sc/widget.git"),
        ];
        require_checkout_of(checkout, checkout, &own, &repo)
            .expect("a remote names the repository");

        let foreign = [remote("origin", "https://github.com/other/widget.git")];
        let refused = require_checkout_of(checkout, checkout, &foreign, &repo)
            .expect_err("no remote names the repository");
        assert_eq!(refused.code, ErrorCode::Conflict);
        assert!(
            refused.message.contains("acme.sc/widget"),
            "{}",
            refused.message
        );

        let unremoted = require_checkout_of(checkout, checkout, &[], &repo)
            .expect_err("a checkout without remotes names nothing");
        assert_eq!(unremoted.code, ErrorCode::Conflict);

        let nested = require_checkout_of(Path::new("/work"), checkout, &own, &repo)
            .expect_err("a directory inside another repository is not a checkout root");
        assert_eq!(nested.code, ErrorCode::Conflict);
    }

    /// Re-adoption orchestration (`02_workspaces.md`, "Re-adoption: space reclamation"):
    /// replaces main under a new incarnation, preserves tracked/untracked bytes, Git HEAD and
    /// status, build volume identity, owner record, warm build contents, and `.pre-cowshed`,
    /// retains the old main & build artifacts, and converges if build publication is replayed.
    #[tokio::test]
    async fn raw_re_adoption_preserves_build_identity_and_replays_published_build_loss() {
        let fixture = ReAdoptFixture::new("readopt-raw");
        let mut host = fixture.open().await;
        host.adopt(AdoptOptions::default())
            .await
            .expect("initial adoption");

        let layout = fixture.build_layout();
        let main_volume = layout
            .linked(&fixture.checkout)
            .expect("read build link")
            .expect("main links a build volume");
        let mut record = layout
            .read_record(&main_volume)
            .expect("main's build record");
        let warm = fixture.checkout.join(DECLARED_STATE).join("build");
        fs::create_dir_all(&warm).unwrap();
        fs::write(warm.join("build.ninja"), b"warm\n").unwrap();
        fs::write(
            fixture.checkout.join("tracked"),
            b"changed before re-adoption\n",
        )
        .unwrap();
        git(
            &fixture.checkout,
            &["commit", "-q", "-am", "change tracked"],
        );
        fs::write(fixture.checkout.join("notes.txt"), b"untracked notes\n").unwrap();
        let head = git(&fixture.checkout, &["rev-parse", "HEAD"]);
        let pre_cowshed_head =
            fs::read(fixture.pre_cowshed().join(".git/HEAD")).expect("retained tree");
        record.tree = Some(
            GitOid::new(git(&fixture.checkout, &["rev-parse", "HEAD^{tree}"])).expect("tree oid"),
        );
        layout
            .write_record(&main_volume, &record)
            .expect("record warm build tree");
        fs::write(
            layout.mount(&main_volume).join("published-cache"),
            b"cached payload\n",
        )
        .unwrap();
        let status = git(
            &fixture.checkout,
            &["status", "--porcelain", "--untracked-files=all"],
        );
        let old = DetachedWorkspaceMetadata::read_for_image(&fixture.main_image())
            .expect("main sidecar")
            .workspace_incarnation;

        let (_, report) = host
            .re_adopt_main(AdoptOptions::default())
            .await
            .expect("re-adoption succeeds");
        let new = DetachedWorkspaceMetadata::read_for_image(&fixture.main_image())
            .expect("replacement sidecar")
            .workspace_incarnation;
        assert_ne!(new, old, "replacement mints a new incarnation");
        assert_eq!(report.replacement, new);
        assert_eq!(
            fs::read(fixture.checkout.join("tracked")).unwrap(),
            b"changed before re-adoption\n"
        );
        assert_eq!(
            fs::read(fixture.checkout.join("notes.txt")).unwrap(),
            b"untracked notes\n"
        );
        assert_eq!(git(&fixture.checkout, &["rev-parse", "HEAD"]), head);
        assert_eq!(
            git(
                &fixture.checkout,
                &[
                    "--no-optional-locks",
                    "status",
                    "--porcelain",
                    "--untracked-files=all",
                ]
            ),
            status
        );
        assert_eq!(
            layout.linked(&fixture.checkout).unwrap(),
            Some(main_volume.clone()),
            "build volume keeps its identity"
        );
        assert_eq!(
            layout.read_record(&main_volume).unwrap(),
            record,
            "owner record is carried verbatim"
        );
        assert_eq!(
            fs::read(warm.join("build.ninja")).unwrap(),
            b"warm\n",
            "warm build state copied verbatim"
        );
        assert_eq!(
            fs::read(layout.mount(&main_volume).join("published-cache")).unwrap(),
            b"cached payload\n"
        );
        assert_eq!(
            fs::read(fixture.pre_cowshed().join(".git/HEAD")).unwrap(),
            pre_cowshed_head,
            "original .pre-cowshed tree untouched"
        );
        let retained = fixture
            .storage_layout()
            .project()
            .project_root
            .join("retained");
        for kept in [
            retained.join(format!("main-{}.dmg", old.as_str())),
            retained.join(format!("main-{}.dmg.grants.json", old.as_str())),
            retained.join(format!("build-{}.dmg", main_volume.as_str())),
            retained.join(format!("build-{}.dmg.json", main_volume.as_str())),
        ] {
            assert!(kept.exists(), "{} is retained", kept.display());
        }
        assert!(
            layout
                .seed_of(&WorkspaceName::main(), &new)
                .unwrap()
                .is_some(),
            "replacement incarnation gets a seed"
        );

        // Published-build-loss replay: reopen with the journal reverted to unfinished after main
        // is already published, while the published build is already in place; replay converges.
        let journal = LifecycleIntentJournal::load(&fixture.journal_path()).unwrap();
        let entry = journal
            .get(&WorkspaceName::main())
            .expect("recorded re-adopt")
            .operation
            .clone();
        LifecycleIntentJournal::update(&crate::census::this_test(), &fixture.journal_path(), |j| {
            j.begin(entry);
            j.mark_mutating(&WorkspaceName::main())
        })
        .unwrap();
        drop(host);
        // Opening with `recover()` replays and completes the unfinished published-phase intent.
        let _replayed = fixture.open().await;
        assert_eq!(
            DetachedWorkspaceMetadata::read_for_image(&fixture.main_image())
                .unwrap()
                .workspace_incarnation,
            new
        );
        assert_eq!(
            fs::read(layout.mount(&main_volume).join("published-cache")).unwrap(),
            b"cached payload\n"
        );
        assert_eq!(
            LifecycleIntentJournal::load(&fixture.journal_path())
                .unwrap()
                .get(&WorkspaceName::main())
                .unwrap()
                .completion,
            Some(LifecycleIntentCompletion::Workspace(new))
        );
    }

    /// Interrupted re-adoption resumes the recorded replacement without starting a second one,
    /// and `forming_re_adoption_root` / `forming_re_adoption_checkout` strictly identify it.
    #[tokio::test]
    async fn re_adopt_resumes_an_interrupted_replacement_without_a_second_one() {
        let fixture = ReAdoptFixture::new("readopt-resume");
        let mut host = fixture.open().await;
        host.adopt(AdoptOptions::default())
            .await
            .expect("initial adoption");
        let layout = fixture.build_layout();
        let main_volume = layout.linked(&fixture.checkout).unwrap().unwrap();
        let warm = fixture.checkout.join(DECLARED_STATE).join("build");
        fs::create_dir_all(&warm).unwrap();
        fs::write(warm.join("build.ninja"), b"warm\n").unwrap();
        let head = git(&fixture.checkout, &["rev-parse", "HEAD"]);

        // Plant a publication blocker right after main's checkout is vacated so build copy
        // completes and publication refuses at `require_vacant_checkout`.
        fixture.faults.lock().unwrap().plant_publication_blocker = Some((
            "publication-blocker".to_owned(),
            b"operator data\n".to_vec(),
        ));
        let refused = host
            .re_adopt_main(AdoptOptions::default())
            .await
            .expect_err("publication blocker refuses prepublication handoff");
        assert!(
            refused
                .message
                .contains("the checkout a replacement mounts on"),
            "{refused}"
        );
        drop(host);

        let journal = LifecycleIntentJournal::load(&fixture.journal_path()).unwrap();
        let interrupted = journal.get(&WorkspaceName::main()).expect("recorded");
        assert!(interrupted.completion.is_none());
        let LifecycleIntent::ReAdopt { source, .. } = &interrupted.operation else {
            panic!("expected ReAdopt intent");
        };
        let replacement = source.replacement.clone();
        let ReAdoptMain::Retained(source_image) = &source.main else {
            panic!("expected retained main");
        };
        let replacement_build = source.build.as_ref().expect("recorded build");
        assert!(replacement_build.replacement_image.exists());
        assert!(!fixture.main_image().exists());
        assert!(source_image.retained.exists());
        assert!(replacement_build.image.retained.exists());
        assert!(!fixture.checkout.join(".git").exists());
        assert_eq!(
            fs::read(fixture.checkout.join("publication-blocker")).unwrap(),
            b"operator data\n"
        );
        fs::remove_file(fixture.checkout.join("publication-blocker")).unwrap();

        let inventory = NativeGatewayInventory::new(fixture.storage.clone());
        assert_eq!(
            inventory
                .forming_re_adoption_root(&fixture.checkout)
                .await
                .unwrap(),
            Some(fixture.checkout.clone())
        );
        let unrelated = fixture.root.path().join("unrelated-empty");
        fs::create_dir(&unrelated).unwrap();
        assert_eq!(
            inventory
                .forming_re_adoption_root(&unrelated)
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            forming_re_adoption_checkout(
                &fixture.storage_layout(),
                &RepoId::parse("other/dispatch").unwrap(),
                &fixture.checkout,
            )
            .unwrap(),
            None
        );
        let retained_dir = fixture
            .storage_layout()
            .project()
            .project_root
            .join("retained");
        let retained_before: BTreeSet<_> = fs::read_dir(&retained_dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();

        // Resuming via `re_adopt_main` completes the exact same replacement without creating a
        // second retained copy.
        let mut resumed = fixture.open_raw().await;
        let (_, report) = resumed
            .re_adopt_main(AdoptOptions::default())
            .await
            .expect("resumed re-adoption completes");
        assert_eq!(report.replacement, replacement);
        let retained_after: BTreeSet<_> = fs::read_dir(&retained_dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(retained_after, retained_before);
        assert_eq!(git(&fixture.checkout, &["rev-parse", "HEAD"]), head);
        assert_eq!(fs::read(warm.join("build.ninja")).unwrap(), b"warm\n");
        assert_eq!(layout.linked(&fixture.checkout).unwrap(), Some(main_volume));
        let done = LifecycleIntentJournal::load(&fixture.journal_path()).unwrap();
        assert_eq!(
            done.get(&WorkspaceName::main()).unwrap().completion,
            Some(LifecycleIntentCompletion::Workspace(replacement))
        );
    }

    /// Missing main image recovery (`02_workspaces.md`, "Missing main image"):
    /// refuses when a holder holds the build volume; recovers an empty build volume when both
    /// main and its build are gone; preserves a surviving build volume's id/record/warm bytes
    /// when only main is gone; and rerecords live Git commits when a missing-main copy is
    /// refused and later replayed.
    #[tokio::test]
    async fn missing_main_recovers_empty_and_surviving_builds_and_replays_live_work() {
        let fixture = ReAdoptFixture::new("readopt-missing");
        let mut host = fixture.open().await;
        host.adopt(AdoptOptions::default())
            .await
            .expect("initial adoption");
        let layout = fixture.build_layout();
        let main_volume = layout.linked(&fixture.checkout).unwrap().unwrap();
        fs::write(
            layout.mount(&main_volume).join("discarded-cache"),
            b"old cached payload\n",
        )
        .unwrap();

        // Phase A: holder on main's build volume refuses re-adoption as Conflict.
        fixture.faults.lock().unwrap().holders.insert(
            layout.mount(&main_volume),
            vec![Holder {
                pid: 4242,
                command: "cargo".to_owned(),
            }],
        );
        let held_err = host
            .re_adopt_main(AdoptOptions::default())
            .await
            .expect_err("held build volume refuses re-adopt");
        assert_eq!(held_err.code, ErrorCode::Conflict, "{held_err}");
        fixture.faults.lock().unwrap().holders.clear();

        // Establish completed re-adoption journal authority.
        host.re_adopt_main(AdoptOptions::default())
            .await
            .expect("healthy re-adoption");
        let pre_cowshed_head = fs::read(fixture.pre_cowshed().join(".git/HEAD")).unwrap();
        let healthy = LifecycleIntentJournal::load(&fixture.journal_path()).unwrap();
        let LifecycleIntent::ReAdopt {
            source: healthy_source,
            ..
        } = &healthy.get(&WorkspaceName::main()).unwrap().operation
        else {
            panic!("expected ReAdopt");
        };
        let retained_build = healthy_source
            .build
            .as_ref()
            .unwrap()
            .image
            .retained
            .clone();

        // Commit work unique to this checkout, then clone a plain source copy before losing main.
        fs::write(
            fixture.checkout.join("tracked"),
            b"changed before recovery\n",
        )
        .unwrap();
        git(
            &fixture.checkout,
            &["commit", "-q", "-am", "change tracked"],
        );
        let lost_incarnation = DetachedWorkspaceMetadata::read_for_image(&fixture.main_image())
            .unwrap()
            .workspace_incarnation;
        let plain_source = fixture.root.path().join("plain-source");
        git(
            fixture.root.path(),
            &[
                "clone",
                "-q",
                fixture.checkout.to_str().unwrap(),
                plain_source.to_str().unwrap(),
            ],
        );
        drop(host);

        // Phase B: lose main's image+sidecar+key AND build volume+record+retained build.
        let lose_main = || {
            for path in [
                fixture.main_image(),
                sidecar_path(&fixture.main_image()),
                append_suffix(&fixture.main_image(), COMPANION_SUFFIX),
            ] {
                if fs::symlink_metadata(&path).is_ok() {
                    if fs::symlink_metadata(&path).unwrap().is_dir() {
                        cowshed_os::fsio::remove_owned_tree(&path).unwrap();
                    } else {
                        fs::remove_file(&path).unwrap();
                    }
                }
            }
            if fixture.checkout.exists() {
                cowshed_os::fsio::remove_owned_tree(&fixture.checkout).unwrap();
            }
        };
        lose_main();
        for lost_build in [
            layout.image(&main_volume),
            layout.mount(&main_volume),
            layout.record(&main_volume),
            retained_build.clone(),
            append_suffix(&retained_build, ".json"),
        ] {
            if let Ok(meta) = fs::symlink_metadata(&lost_build) {
                if meta.is_dir() {
                    cowshed_os::fsio::remove_owned_tree(&lost_build).unwrap();
                } else {
                    fs::remove_file(&lost_build).unwrap();
                }
            }
        }
        git(
            fixture.root.path(),
            &[
                "clone",
                "-q",
                plain_source.to_str().unwrap(),
                fixture.checkout.to_str().unwrap(),
            ],
        );
        git(&fixture.checkout, &["remote", "set-url", "origin", REMOTE]);
        fs::write(fixture.checkout.join("tracked"), b"unstaged plain work\n").unwrap();
        fs::write(
            fixture.checkout.join("notes.txt"),
            b"untracked plain work\n",
        )
        .unwrap();
        let plain_head = git(&fixture.checkout, &["rev-parse", "HEAD"]);

        let mut recovered = fixture.open().await;
        let (_, report) = recovered
            .re_adopt_main(AdoptOptions::default())
            .await
            .expect("missing main with missing build recovers empty");
        assert_ne!(report.replacement, lost_incarnation);
        assert_eq!(git(&fixture.checkout, &["rev-parse", "HEAD"]), plain_head);
        assert_eq!(
            fs::read(fixture.checkout.join("tracked")).unwrap(),
            b"unstaged plain work\n"
        );
        assert_eq!(
            fs::read(fixture.checkout.join("notes.txt")).unwrap(),
            b"untracked plain work\n"
        );
        assert_eq!(
            layout.linked(&fixture.checkout).unwrap(),
            Some(main_volume.clone())
        );
        assert!(
            !layout.mount(&main_volume).join("discarded-cache").exists(),
            "empty recovery does not resurrect lost cache bytes"
        );
        assert_eq!(
            layout.read_record(&main_volume).unwrap().tree,
            None,
            "empty build record clears tree"
        );
        assert_eq!(
            fs::read(fixture.pre_cowshed().join(".git/HEAD")).unwrap(),
            pre_cowshed_head
        );

        // Phase C: lose main again, keeping the surviving build volume with warm bytes & tree.
        let warm_tree = GitOid::new(git(&fixture.checkout, &["rev-parse", "HEAD^{tree}"])).unwrap();
        let mut surviving_record = layout.read_record(&main_volume).unwrap();
        surviving_record.tree = Some(warm_tree.clone());
        layout
            .write_record(&main_volume, &surviving_record)
            .unwrap();
        fs::write(
            layout.mount(&main_volume).join("surviving-cache"),
            b"kept warm\n",
        )
        .unwrap();
        drop(recovered);
        lose_main();
        git(
            fixture.root.path(),
            &[
                "clone",
                "-q",
                plain_source.to_str().unwrap(),
                fixture.checkout.to_str().unwrap(),
            ],
        );
        git(&fixture.checkout, &["remote", "set-url", "origin", REMOTE]);

        let mut kept_host = fixture.open().await;
        kept_host
            .re_adopt_main(AdoptOptions::default())
            .await
            .expect("missing main with surviving build keeps it");
        assert_eq!(
            layout.linked(&fixture.checkout).unwrap(),
            Some(main_volume.clone())
        );
        assert_eq!(
            layout.read_record(&main_volume).unwrap().tree,
            Some(warm_tree)
        );
        assert_eq!(
            fs::read(layout.mount(&main_volume).join("surviving-cache")).unwrap(),
            b"kept warm\n"
        );

        // Phase D: lose main, inject a copy refusal, commit live work on the plain checkout,
        // then replay — rerecord_missing_main_git updates git_before and succeeds.
        drop(kept_host);
        lose_main();
        git(
            fixture.root.path(),
            &[
                "clone",
                "-q",
                plain_source.to_str().unwrap(),
                fixture.checkout.to_str().unwrap(),
            ],
        );
        git(&fixture.checkout, &["remote", "set-url", "origin", REMOTE]);
        fixture.faults.lock().unwrap().refuse_next_copy_tree =
            Some("injected copy failure".to_owned());
        let mut live_host = fixture.open().await;
        live_host
            .re_adopt_main(AdoptOptions::default())
            .await
            .expect_err("injected copy failure leaves unfinished missing-main intent");
        drop(live_host);

        fs::write(
            fixture.checkout.join("tracked"),
            b"live work after refusal\n",
        )
        .unwrap();
        git(&fixture.checkout, &["commit", "-q", "-am", "live work"]);
        let new_live_head = git(&fixture.checkout, &["rev-parse", "HEAD"]);

        let mut replayed_live = fixture.open_raw().await;
        replayed_live
            .re_adopt_main(AdoptOptions::default())
            .await
            .expect("replay rerecords live git commit and succeeds");
        assert_eq!(
            git(&fixture.checkout, &["rev-parse", "HEAD"]),
            new_live_head
        );
        assert_eq!(
            fs::read(fixture.checkout.join("tracked")).unwrap(),
            b"live work after refusal\n"
        );
    }

    /// A resumed re-adoption whose retained build image was lost before publication discards
    /// its unverifiable staged replacement copy and publishes the build volume empty, capturing
    /// a fresh seed for the replacement incarnation.
    #[tokio::test]
    async fn resumed_re_adopt_whose_retained_build_is_gone_publishes_it_empty() {
        let fixture = ReAdoptFixture::new("readopt-lost-build");
        let mut host = fixture.open().await;
        host.adopt(AdoptOptions::default())
            .await
            .expect("initial adoption");
        let layout = fixture.build_layout();
        let main_volume = layout.linked(&fixture.checkout).unwrap().unwrap();
        fs::write(
            layout.mount(&main_volume).join("lost-cache"),
            b"cached payload\n",
        )
        .unwrap();
        fs::write(fixture.checkout.join("tracked"), b"uncommitted work\n").unwrap();
        let head = git(&fixture.checkout, &["rev-parse", "HEAD"]);
        let status = git(&fixture.checkout, &["status", "--porcelain"]);

        fixture.faults.lock().unwrap().plant_publication_blocker = Some((
            "publication-blocker".to_owned(),
            b"operator data\n".to_vec(),
        ));
        host.re_adopt_main(AdoptOptions::default())
            .await
            .expect_err("underlay blocks publication after build copy");
        drop(host);

        let journal = LifecycleIntentJournal::load(&fixture.journal_path()).unwrap();
        let entry = journal.get(&WorkspaceName::main()).unwrap();
        assert!(entry.completion.is_none());
        let LifecycleIntent::ReAdopt { source, .. } = &entry.operation else {
            panic!("expected ReAdopt");
        };
        let replacement = source.replacement.clone();
        let build = source.build.clone().expect("recorded build");
        assert!(build.replacement_image.exists());

        // Lose the retained build image and old seeds' images while leaving their records.
        cowshed_os::fsio::remove_owned_tree(&build.image.retained).unwrap();
        for seed in &source.old_seeds {
            if seed.retained.exists() {
                cowshed_os::fsio::remove_owned_tree(&seed.retained).unwrap();
            }
        }
        fs::remove_file(fixture.checkout.join("publication-blocker")).unwrap();

        // Opening the project replays the unfinished re-adoption and publishes empty build.
        let _resumed = fixture.open().await;

        let done = LifecycleIntentJournal::load(&fixture.journal_path()).unwrap();
        assert_eq!(
            done.get(&WorkspaceName::main()).unwrap().completion,
            Some(LifecycleIntentCompletion::Workspace(replacement.clone()))
        );
        assert_eq!(
            DetachedWorkspaceMetadata::read_for_image(&fixture.main_image())
                .unwrap()
                .workspace_incarnation,
            replacement
        );
        assert_eq!(git(&fixture.checkout, &["rev-parse", "HEAD"]), head);
        assert_eq!(git(&fixture.checkout, &["status", "--porcelain"]), status);
        assert_eq!(
            layout.linked(&fixture.checkout).unwrap(),
            Some(main_volume.clone())
        );
        assert!(
            !build.replacement_image.exists(),
            "unverifiable staged copy is discarded"
        );
        assert!(
            !layout.mount(&main_volume).join("lost-cache").exists(),
            "build volume is published empty"
        );
        assert_eq!(layout.read_record(&main_volume).unwrap().tree, None);
        assert!(
            layout
                .seed_of(&WorkspaceName::main(), &replacement)
                .unwrap()
                .is_some(),
            "replacement incarnation gets a fresh seed"
        );
    }
}
