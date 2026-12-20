//! Host storage provisioning, repair, and teardown: the `setup` verb.
//!
//! `setup` is the one command a stranded host can always run. It takes no project, because a host
//! whose volumes are absent has no adopted checkout to name, and it dispatches beside `gateway`
//! at the host-service layer rather than through the project runtime bridge
//! (01a_apfs.md, "`cowshed setup` owns this transaction"). What the host's storage is, and what
//! provisioning it needs, is the platform's (`cowshed_core::storage::bootstrap::native`): APFS
//! volumes on macOS, a directory store or the datasets of a ZFS root on Linux. This module sees
//! only the plan and the report.
//!
//! The verb is two phases on purpose. The plan is gathered *before* anything is executed so the
//! authorization announcement required by 06_cli.md rule 3 can be printed before the prompt
//! appears rather than alongside it; a plan with nothing to escalate raises no prompt at all.
//!
//! `--uninstall` runs the same transaction backwards and is deliberately narrower: it removes
//! cowshed's machine presence — the tagged `/etc/fstab` pins, the gateway's service definition,
//! the binaries it ran — and no volume, image, or workspace. Everything it removes is
//! rebuildable; everything that holds data it leaves alone. That asymmetry is why teardown needs
//! a census rather than a confirmation prompt: cowshed has no prompts (06_cli.md), so the refusal
//! is the prompt and `--force` is the answer.

use crate::args::SetupArgs;
use crate::capabilities::mbx::{MbxInstall, ShippedFlake, TargetCollection};
use crate::gateway_service::{
    CliInstall, Downgrade, HELPER_NAME, ServiceBinaryRefresh, canonical_home, effective_uid,
    gateway_launch_agent, output_error, remove_host_stable_executable, remove_launch_agent,
    remove_path_entries,
};
use crate::install_basis::InstallSlot;
use crate::launchd::RemovalOutcome;
use crate::output::Output;
use crate::path_entry::PathEntryOutcome;
use crate::probe::{GitIdentityGap, probe_project};
use async_trait::async_trait;
use cowshed_core::AdoptedProject;
use cowshed_core::api::{SkillInstallReport, SkillInstallStatus};
use cowshed_core::build_volume::BuildStateRefresh;
use cowshed_core::caches_retirement::{
    self, LeftoverReason, Merge, Owner, RetirementError, RetirementLayout, RetirementReport,
};
use cowshed_core::metadata::WorkspaceName;
use cowshed_core::repository::RepoId;
use cowshed_core::runtime::project::{ProjectRuntime, RecoveryScope};
use cowshed_core::storage::bootstrap::{
    CachesVolume, CanonicalRoots, FstabOutcome, HostAction, HostActionOutcome, HostActionResult,
    HostSetupPlan, HostSetupReport, HostUninstallPlan, RETIRED_CACHES_MOUNTPOINT,
    UninstallFstabOutcome, UninstallReport, UninstallServiceOutcome, VOLUME_MARKER_FILE,
    VolumeOutcome, VolumeState, ZfsRootSetup, execute_host_setup, execute_host_uninstall,
    main_cowshed_config, plan_host_setup, plan_host_uninstall,
};
use cowshed_core::storage::{StorageLayout, discover_session_images};
use cowshed_core::{
    CowshedError, ErrorCode, NativeGatewayInventory, Result, UnreachableMain,
    validate_existing_host_storage,
};
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

/// The exact sentence a run that may escalate prints before it escalates.
///
/// Fixed rather than derived: the caller has to be able to recognise "a dialog is about to appear"
/// without reading the action list. The list that follows carries the intent, so this sentence
/// deliberately names only the prompt and points at them.
///
/// "provision" is cowshed's internal word for minting a volume and never appears in output a
/// person reads; the user-facing verb is "create".
const AUTHORIZATION_ANNOUNCEMENT: &str =
    "setup will request administrator authorization once, for the actions below";

/// The teardown counterpart. Removing fstab pins edits a root-owned file, so it escalates for its
/// own reason and says so in its own words.
const UNINSTALL_AUTHORIZATION_ANNOUNCEMENT: &str = "setup --uninstall will request administrator authorization to remove cowshed's /etc/fstab pins";

/// The promise a run can make when its plan mints nothing and removes nothing.
///
/// This is the sentence the common case needs most: a host whose volumes already exist and merely
/// lack boot pins is one authorization dialog away from being fixed, and the dialog itself gives a
/// person no way to tell a mount from a reformat. Printed only when the plan's own actions support
/// it, never as a default reassurance.
const NON_DESTRUCTIVE_PROMISE: &str =
    "no host store/cache volumes will be created or deleted; existing source data is untouched";

/// What the volumes still hold, or why nobody could tell.
///
/// The second case is not a zero. A host whose store is merely unmounted looks empty to every
/// cheap check, and treating "cannot see" as "nothing there" is how a teardown quietly proceeds
/// over work someone still wanted. Both cases are the caller's to override; neither is guessed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WorkspaceCensus {
    Counted {
        store: PathBuf,
        repo_ids: Vec<String>,
        workspaces: usize,
    },
    Unknown {
        reason: String,
    },
}

/// What setup could observe about the always-mounted mains.
///
/// Mirrors [`WorkspaceCensus`] deliberately, including its second case: "nobody could check" is
/// its own answer and must never render as "every main is mounted". Mains are always-mounted
/// (02_workspaces.md), so a host with one missing is not a host setup can call ready — but the
/// verdict itself belongs to `doctor`, so this only ever downgrades a sentence, never the exit
/// code.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MainMounts {
    /// Every adopted project was checked; these are the ones whose main is not mounted.
    Checked(Vec<UnreachableMain>),
    Unknown {
        reason: String,
    },
}

/// One adopted main's shared runtime refresh; a refusing project never hides the later ones.
#[derive(Clone, Debug)]
pub struct ProjectBuildState {
    pub repo_id: RepoId,
    pub result: Result<BuildStateRefresh>,
}

struct RepairReadiness<'a> {
    mains: Option<&'a MainMounts>,
    services: &'a [ServiceBinaryRefresh],
    cli: Option<&'a CliInstall>,
    build_state: &'a [ProjectBuildState],
}

/// What setup could observe about the git identity each adopted checkout's workspaces inherit.
///
/// Mirrors [`MainMounts`], including its second case: "nobody could check" must never render as
/// "no gaps". Observed here because the answer depends only on the host's git configuration and
/// the fixed workspace mount root (02_workspaces.md); `doctor` reports the same finding.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum GitIdentity {
    /// Every adopted project was probed.
    Checked(Vec<ProjectIdentity>),
    Unknown {
        reason: String,
    },
}

/// One adopted project's probe: the config files its checkout includes that a workspace under
/// `mount_root` would not see, or why the probe could not run.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProjectIdentity {
    pub repo_id: RepoId,
    pub mount_root: PathBuf,
    pub gaps: std::result::Result<Vec<GitIdentityGap>, String>,
}

/// One host artifact teardown touched, in the order it was touched.
///
/// Typed rather than stringly, so the prose rendering is an exhaustive match and a new outcome
/// cannot silently render as an old one. The stringly [`UninstallServiceOutcome`] is the wire
/// shape at the edge, produced from this and never the other way round.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HostArtifactRemoval {
    /// What it is, in words: `dev.cowshed.gateway agent`, `installed cowshed binary`. Frozen
    /// vocabulary: it is both the stderr label and the JSON `what`.
    pub what: String,
    pub outcome: RemovalOutcome,
}

impl HostArtifactRemoval {
    pub fn new(what: impl Into<String>, outcome: RemovalOutcome) -> Self {
        Self {
            what: what.into(),
            outcome,
        }
    }

    /// The wire form. `already-absent` is hyphenated to match core's action vocabulary
    /// (`already-current`, `marker-written`) even though the stderr prose reads "already absent".
    fn to_wire(&self) -> UninstallServiceOutcome {
        UninstallServiceOutcome {
            what: self.what.clone(),
            outcome: String::from(match self.outcome {
                RemovalOutcome::Removed => "removed",
                RemovalOutcome::AlreadyAbsent => "already-absent",
            }),
        }
    }
}

/// Everything `setup` does to a host, as the seam this verb is tested through.
///
/// Injectable because the real implementation provisions host storage, escalates to do it, and
/// drives the service manager: the rendering and the refusal logic — which is all this module
/// owns — have to be provable without any of them.
#[async_trait]
pub trait HostSetup: Send {
    async fn plan(&mut self, caches_volume: CachesVolume) -> Result<HostSetupPlan>;
    async fn execute(&mut self, caches_volume: CachesVolume) -> Result<HostSetupReport>;
    async fn plan_uninstall(&mut self) -> Result<HostUninstallPlan>;
    async fn execute_uninstall(&mut self) -> Result<UninstallReport>;
    /// What the volumes hold right now, for the teardown refusal.
    async fn census(&mut self) -> Result<WorkspaceCensus>;
    /// Which adopted projects have no mounted main, for the readiness sentence.
    async fn unmounted_mains(&mut self) -> Result<MainMounts>;
    /// Prove that the installed cowshed's root helper can change the ZFS roots this host serves
    /// ([`crate::zfs_helper::prove`]), writing the root entry that lets it when that is missing
    /// and a terminal can authorize it: the refusal, carrying the one root command that mends
    /// it, when it still cannot. `None` for a host with no such root, and for a test host,
    /// which must never run `sudo`.
    async fn zfs_helper(&mut self) -> Result<Option<CowshedError>> {
        Ok(None)
    }
    /// Probe every adopted checkout's git identity at the workspace mount root.
    async fn git_identity(&mut self) -> Result<GitIdentity>;
    /// Deactivate and delete the host services and the binaries they ran.
    async fn remove_host_services(&mut self) -> Result<Vec<HostArtifactRemoval>>;
    /// Remove what an earlier cowshed installed for sccache, which nothing starts any more
    /// (16_build_volumes.md, "Migration" step 4): its agent, the GC root that kept its binary and
    /// the socket it bound. Default-empty for a test host, which must never touch a real home.
    async fn retire_legacy_sccache(&mut self) -> Result<Vec<HostArtifactRemoval>> {
        Ok(Vec::new())
    }
    /// The mbx flake this build ships (14_nix.md, "mbx"), resolved before setup changes anything:
    /// a build that cannot install its mbx installs nothing, rather than restarting the gateway on
    /// it and installing it as the CLI before failing. `None` for a test host, which must never
    /// build or link into a real home.
    fn mbx_flake(&mut self) -> Result<Option<ShippedFlake>> {
        Ok(None)
    }
    /// Install cowshed's pinned mbx beside the installed cowshed (14_nix.md, "mbx"): build the
    /// shipped `flake`, root it, link the host's `mbx` to it.
    ///
    /// `None` for a test host, which must never build or link into a real home; the native host
    /// answers always.
    async fn install_mbx(&mut self, _flake: &ShippedFlake) -> Result<Option<MbxInstall>> {
        Ok(None)
    }
    /// Name every adopted main in the host mbx's `target.keep` and every shed mount tree in its
    /// `target.evict_first` (03_caches.md, "mbx"), after mbx is installed.
    ///
    /// `None` for a test host, which must never write a real home's mbx settings.
    async fn configure_mbx_targets(&mut self) -> Result<Option<TargetCollection>> {
        Ok(None)
    }
    /// Steps 1–3 of retiring the caches volume (03_caches.md): move everything it holds to its
    /// home in the host HOME, stopping the gateway around the moves it owns. `None` on a host that
    /// has no caches volume. Needs no authorization.
    async fn retire_caches_volume(&mut self) -> Result<Option<RetirementReport>>;
    /// Migrate the store to the layout whose project owners carry a marker
    /// (`bootstrap::mark_project_owners`): the owners it marked, none once the store is current.
    /// Runs right after the volumes are up and before anything enumerates the store, since every
    /// enumeration refuses a store that predates the markers.
    async fn mark_project_owners(&mut self) -> Result<Vec<PathBuf>>;
    /// Enumerate adopted mains before announcing any rebuild-only migration.
    async fn build_state_projects(&mut self) -> Result<Vec<AdoptedProject>>;
    /// Refresh one adopted main through the same runtime path jobs use.
    async fn migrate_build_state(&mut self, project: &AdoptedProject) -> Result<BuildStateRefresh>;
    /// Reconcile installed host-service binaries with the build running this repair.
    ///
    /// Default-empty so test hosts modelling only the volume flows stay valid; the native host
    /// overrides it — a service running a binary from before the invoking build is host drift,
    /// and a repair that leaves it while claiming "everything already set up" lies.
    async fn refresh_host_services(&mut self) -> Result<Vec<ServiceBinaryRefresh>> {
        Ok(Vec::new())
    }
    /// Install the invoking build as the `cowshed` the operator's shell runs, and point the shell's
    /// entry at it (05_gateway.md "The installed cowshed").
    ///
    /// `None` for a test host that models only the volume flows; the native host answers always.
    async fn install_cli(&mut self) -> Result<Option<CliInstall>> {
        Ok(None)
    }
    /// Write the invoking build's agent skill into every harness present under the host's home
    /// (`cowshed skill install`), after this run installed that build.
    ///
    /// `None` for a test host, which must never write into a real home; the native host answers
    /// always.
    async fn install_skill(&mut self) -> Result<Option<SkillInstallReport>> {
        Ok(None)
    }
}

/// The real host, rooted at the canonical home every other host verb resolves and at the
/// canonical roots ([`CanonicalRoots::global`]) whose namespace names its agents and whose store
/// holds its gateway's control socket, and the install slot this setup holds for its whole run.
pub struct NativeHostSetup {
    home: PathBuf,
    roots: CanonicalRoots,
    slot: InstallSlot,
    /// Whether this run may install a build that does not contain the installed cowshed.
    downgrade: Downgrade,
    /// The ZFS root's parent this run was named on the command line (`--zfs-parent`).
    zfs_parent: Option<String>,
}

impl NativeHostSetup {
    pub fn for_canonical_home(slot: InstallSlot, downgrade: Downgrade) -> Result<Self> {
        Ok(Self {
            home: canonical_home()?,
            roots: CanonicalRoots::global(),
            slot,
            downgrade,
            zfs_parent: None,
        })
    }

    /// This setup run, set up for the ZFS root below `parent` when one is named.
    fn zfs_root(&self) -> ZfsRootSetup {
        ZfsRootSetup::Setup {
            parent: self.zfs_parent.clone(),
        }
    }
    pub fn with_zfs_parent(self, parent: Option<String>) -> Self {
        Self {
            zfs_parent: parent,
            ..self
        }
    }
}

#[async_trait]
impl HostSetup for NativeHostSetup {
    async fn plan(&mut self, caches_volume: CachesVolume) -> Result<HostSetupPlan> {
        plan_host_setup(&self.home, caches_volume, &self.zfs_root()).await
    }

    async fn execute(&mut self, caches_volume: CachesVolume) -> Result<HostSetupReport> {
        execute_host_setup(&self.home, caches_volume, &self.zfs_root()).await
    }

    async fn plan_uninstall(&mut self) -> Result<HostUninstallPlan> {
        plan_host_uninstall(&self.home).await
    }

    async fn execute_uninstall(&mut self) -> Result<UninstallReport> {
        execute_host_uninstall(&self.home).await
    }

    async fn refresh_host_services(&mut self) -> Result<Vec<ServiceBinaryRefresh>> {
        Ok(crate::gateway_service::refresh_gateway_binary(
            &self.slot,
            &self.roots,
            &self.home,
            self.downgrade,
        )
        .await?
        .into_iter()
        .collect())
    }

    async fn install_cli(&mut self) -> Result<Option<CliInstall>> {
        let path = std::env::var_os("PATH").unwrap_or_default();
        crate::gateway_service::install_cli(&self.home, self.downgrade, &path)
            .await
            .map(Some)
    }

    async fn zfs_helper(&mut self) -> Result<Option<CowshedError>> {
        use std::io::IsTerminal as _;
        let storage = validate_existing_host_storage(&self.home).await?;
        if !cowshed_core::storage::directory::zfs_installed()
            && let Some(note) = crate::zfs_helper::WITHOUT_ZFS
        {
            cowshed_os::eprintln!("cowshed: {note}");
        }
        if self.zfs_parent.is_none()
            && cowshed_core::storage::directory::zfs_installed()
            && cowshed_core::storage::directory::roots_naming_caller()
                .map_err(|error| {
                    CowshedError::environment_missing(error.to_string(), "cowshed setup")
                })?
                .is_empty()
        {
            cowshed_os::eprintln!("cowshed: {}", crate::zfs_helper::NAME_A_PARENT);
        }
        let setup = crate::gateway_service::running_executable()?;
        let prove =
            || crate::zfs_helper::prove(storage.store(), &self.home, effective_uid(), &setup);
        let Some(unproven) = prove()? else {
            return Ok(None);
        };
        if !crate::zfs_helper::TERMINAL_REMEDY || !std::io::stdin().is_terminal() {
            return Ok(Some(unproven.refusal));
        }
        cowshed_os::eprintln!(
            "cowshed: installing the root helper where no user can replace it, with the sudoers entry that admits it (sudo may ask for your password)"
        );
        match crate::zfs_helper::mend(&unproven.command) {
            Ok(true) => Ok(prove()?.map(|still| still.refusal)),
            Ok(false) | Err(_) => Ok(Some(unproven.refusal)),
        }
    }

    async fn install_skill(&mut self) -> Result<Option<SkillInstallReport>> {
        let planned = crate::skill::plan(&self.home, crate::skill::Scope::Global, &[], &|path| {
            path.exists()
        });
        crate::skill::install(&self.home, &planned)
            .map(Some)
            .map_err(|error| {
                CowshedError::internal(format!(
                    "could not install the cowshed skill into {}: {error}",
                    self.home.display()
                ))
            })
    }

    /// Count what the store holds, or say why it could not be counted.
    ///
    /// Every failure along the way is [`WorkspaceCensus::Unknown`] rather than an error: "I cannot
    /// tell" is the honest answer to the occupancy question and the caller can still override it,
    /// whereas raising here would make an unmounted store an unremovable one.
    async fn census(&mut self) -> Result<WorkspaceCensus> {
        let storage = match validate_existing_host_storage(&self.home).await {
            Ok(storage) => storage,
            Err(error) => {
                return Ok(WorkspaceCensus::Unknown {
                    reason: error.message,
                });
            }
        };
        let inventory = NativeGatewayInventory::new(storage.clone());
        let projects = match inventory.adopted_projects().await {
            Ok(projects) => projects,
            Err(error) => {
                return Ok(WorkspaceCensus::Unknown {
                    reason: format!("could not enumerate adopted projects: {error}"),
                });
            }
        };
        let mut workspaces = 0;
        for project in &projects {
            let layout = match StorageLayout::new(storage.store(), &project.repo_id) {
                Ok(layout) => layout,
                Err(error) => {
                    return Ok(WorkspaceCensus::Unknown {
                        reason: format!(
                            "could not resolve the layout of {}: {error}",
                            project.repo_id
                        ),
                    });
                }
            };
            match count_project_workspaces(&layout) {
                Ok(count) => workspaces += count,
                Err(reason) => {
                    return Ok(WorkspaceCensus::Unknown {
                        reason: format!("{}: {reason}", project.repo_id),
                    });
                }
            }
        }
        Ok(WorkspaceCensus::Counted {
            store: storage.store().to_path_buf(),
            repo_ids: projects
                .iter()
                .map(|project| project.repo_id.to_string())
                .collect(),
            workspaces,
        })
    }

    /// Observe the always-mounted mains, or say why nobody could.
    ///
    /// Never an error, for the same reason the census is not: setup reports the host it found, and
    /// a store that cannot be enumerated must not turn a successful repair into a failed command.
    /// `doctor` is where an unmounted main becomes a verdict.
    async fn unmounted_mains(&mut self) -> Result<MainMounts> {
        let storage = match validate_existing_host_storage(&self.home).await {
            Ok(storage) => storage,
            Err(error) => {
                return Ok(MainMounts::Unknown {
                    reason: error.message,
                });
            }
        };
        match NativeGatewayInventory::new(storage).unmounted_mains().await {
            Ok(mains) => Ok(MainMounts::Checked(mains)),
            Err(error) => Ok(MainMounts::Unknown {
                reason: format!("could not check main workspace mounts: {error}"),
            }),
        }
    }

    /// Probe each adopted checkout, or say why nobody could. Never an error, like the mains: a
    /// checkout whose probe fails is named with its reason and the others are still reported.
    async fn git_identity(&mut self) -> Result<GitIdentity> {
        let storage = match validate_existing_host_storage(&self.home).await {
            Ok(storage) => storage,
            Err(error) => {
                return Ok(GitIdentity::Unknown {
                    reason: error.message,
                });
            }
        };
        let projects = match NativeGatewayInventory::new(storage.clone())
            .adopted_projects()
            .await
        {
            Ok(projects) => projects,
            Err(error) => {
                return Ok(GitIdentity::Unknown {
                    reason: format!("could not enumerate adopted projects: {error}"),
                });
            }
        };
        let mut observed = Vec::with_capacity(projects.len());
        for project in projects {
            let layout = match StorageLayout::new(storage.store(), &project.repo_id) {
                Ok(layout) => layout,
                Err(error) => {
                    return Ok(GitIdentity::Unknown {
                        reason: format!(
                            "could not resolve the layout of {}: {error}",
                            project.repo_id
                        ),
                    });
                }
            };
            observed.push(ProjectIdentity {
                gaps: probe_project(&project.project_root, &layout).map_err(|error| error.message),
                mount_root: layout.project().host_mount_root.clone(),
                repo_id: project.repo_id,
            });
        }
        Ok(GitIdentity::Checked(observed))
    }

    async fn mark_project_owners(&mut self) -> Result<Vec<PathBuf>> {
        let storage = validate_existing_host_storage(&self.home).await?;
        let store = storage.store().to_owned();
        tokio::task::spawn_blocking(move || {
            cowshed_core::storage::bootstrap::mark_project_owners(&store)
        })
        .await
        .map_err(|error| CowshedError::internal(format!("owner marking task failed: {error}")))?
        .map_err(|error| {
            CowshedError::environment_missing(
                format!("could not migrate the store to marked project owners: {error}"),
                "fix the named path, then cowshed setup",
            )
        })
    }

    async fn build_state_projects(&mut self) -> Result<Vec<AdoptedProject>> {
        let storage = validate_existing_host_storage(&self.home).await?;
        NativeGatewayInventory::new(storage)
            .adopted_projects()
            .await
            .map_err(|error| {
                CowshedError::environment_missing(
                    format!("could not enumerate adopted mains for build-state migration: {error}"),
                    "repair the adopted-project records, then cowshed setup",
                )
            })
    }

    async fn migrate_build_state(&mut self, project: &AdoptedProject) -> Result<BuildStateRefresh> {
        let runtime = ProjectRuntime::open_existing(
            &project.project_root,
            RecoveryScope::Workspaces(std::collections::BTreeSet::new()),
            crate::gateway_service::runtime_control,
        )
        .await?;
        let result = runtime.refresh_build_state(&WorkspaceName::main()).await;
        let teardown = runtime.shutdown().await;
        match result {
            Ok(result) => teardown.map(|()| result),
            Err(error) => Err(crate::runtime::merge_primary(error, teardown.err())),
        }
    }

    /// Remove the gateway agent, then the cowshed binary copy, the mbx link and its root, and what
    /// an earlier cowshed installed for sccache.
    ///
    /// Order is load-bearing: the gateway agent is `KeepAlive`, so deleting the binary while its
    /// agent is still loaded leaves the service manager respawning a path that no longer resolves.
    async fn remove_host_services(&mut self) -> Result<Vec<HostArtifactRemoval>> {
        let namespace = self.roots.namespace();
        let (gateway_binary, gateway_agent) = gateway_launch_agent(namespace, &self.home)?;
        let [mbx_link, mbx_root] = crate::capabilities::mbx::uninstall(&self.home)?;
        let mut removals = vec![
            HostArtifactRemoval::new(
                format!("{} agent", gateway_agent.label()),
                remove_launch_agent(&gateway_agent)?,
            ),
            HostArtifactRemoval::new(
                "cowshed on PATH",
                remove_path_entries(gateway_binary.path())?,
            ),
            HostArtifactRemoval::new(
                "installed cowshed binary",
                remove_host_stable_executable(&gateway_binary)?,
            ),
            HostArtifactRemoval::new(
                format!("installed {HELPER_NAME}"),
                remove_host_stable_executable(
                    &crate::launchd::HostStableExecutable::new(&self.home, HELPER_NAME).map_err(
                        |error| CowshedError::internal(format!("{HELPER_NAME}: {error}")),
                    )?,
                )?,
            ),
            HostArtifactRemoval::new("mbx beside the installed cowshed", mbx_link),
            HostArtifactRemoval::new("mbx nix GC root", mbx_root),
        ];
        removals.extend(legacy_sccache_removals(&self.home, &self.roots)?);
        Ok(removals)
    }

    async fn retire_legacy_sccache(&mut self) -> Result<Vec<HostArtifactRemoval>> {
        legacy_sccache_removals(&self.home, &self.roots)
    }

    /// Plan the moves from what the volume and the host hold, quiesce the writers they touch,
    /// move, and restart those writers. Cargo's caches move under cargo's own package-cache
    /// locks, which the executor takes; a cargo process holding them refuses the run.
    async fn retire_caches_volume(&mut self) -> Result<Option<RetirementReport>> {
        let volume = Path::new(RETIRED_CACHES_MOUNTPOINT);
        if fs::symlink_metadata(volume.join(VOLUME_MARKER_FILE)).is_err() {
            return Ok(None);
        }
        let declared = declared_repository_caches(&self.home).await?;
        let layout = RetirementLayout::new(&self.home, volume, &declared);
        let planning = layout.clone();
        let plan = tokio::task::spawn_blocking(move || {
            caches_retirement::observe(&planning)
                .map(|observation| caches_retirement::plan(&planning, &observation))
        })
        .await
        .map_err(|error| CowshedError::internal(format!("caches volume planning failed: {error}")))?
        .map_err(|error| {
            CowshedError::environment_missing(
                format!(
                    "cannot inspect the caches volume {}: {error}",
                    volume.display()
                ),
                "cowshed doctor --json",
            )
        })?;
        let gateway = plan.owners().contains(&Owner::Gateway);
        if gateway {
            crate::gateway_service::stop_for_host_move(&self.slot, &self.roots).await?;
        }
        let executed =
            tokio::task::spawn_blocking(move || caches_retirement::execute(&layout, &plan))
                .await
                .map_err(|error| {
                    CowshedError::internal(format!("caches volume retirement failed: {error}"))
                })?;
        // Restarted whatever the moves did: a writer left stopped is a host setup broke.
        if gateway {
            crate::gateway_service::start_after_host_move(&self.slot, self.downgrade).await?;
        }
        executed.map(Some).map_err(retirement_error)
    }

    /// Nix's build runs on this task: setup's own work, which the operator's interrupt ends.
    fn mbx_flake(&mut self) -> Result<Option<ShippedFlake>> {
        let installed = crate::launchd::HostStableExecutable::new(
            &self.home,
            crate::launchd::COWSHED_BINARY_NAME,
        )
        .map_err(crate::gateway_service::launchd_error)?;
        crate::capabilities::mbx::flake_for_setup(
            &crate::gateway_service::running_executable()?,
            &installed,
        )
    }

    async fn install_mbx(&mut self, flake: &ShippedFlake) -> Result<Option<MbxInstall>> {
        crate::capabilities::mbx::install(&self.home, flake).map(Some)
    }

    async fn configure_mbx_targets(&mut self) -> Result<Option<TargetCollection>> {
        let (mains, shed_trees) = adopted_target_paths(&self.home).await?;
        crate::capabilities::mbx::configure_target_collection(&self.home, &mains, &shed_trees)
    }
}

/// Every adopted project's main checkout and its shed mount tree, for mbx's target lists.
pub(crate) async fn adopted_target_paths(home: &Path) -> Result<(Vec<PathBuf>, Vec<PathBuf>)> {
    let storage = validate_existing_host_storage(home).await?;
    let projects = NativeGatewayInventory::new(storage.clone())
        .adopted_projects()
        .await
        .map_err(|error| {
            CowshedError::environment_missing(
                format!("could not enumerate adopted projects for mbx's target lists: {error}"),
                "cowshed doctor",
            )
        })?;
    let mut mains = Vec::with_capacity(projects.len());
    let mut shed_trees = Vec::with_capacity(projects.len());
    for project in projects {
        let layout = StorageLayout::new(storage.store(), &project.repo_id).map_err(|error| {
            CowshedError::internal(format!(
                "could not resolve the layout of {}: {error}",
                project.repo_id
            ))
        })?;
        shed_trees.push(layout.project().host_mount_root.clone());
        mains.push(project.project_root);
    }
    Ok((mains, shed_trees))
}

/// The `[caches] home` paths every adopted project's main declares, for placing a repository's
/// cache the volume holds. A host whose storage cannot be read declares nothing, and its
/// repository caches stay on the volume as named leftovers.
async fn declared_repository_caches(home: &Path) -> Result<Vec<PathBuf>> {
    let Ok(storage) = validate_existing_host_storage(home).await else {
        return Ok(Vec::new());
    };
    let Ok(projects) = NativeGatewayInventory::new(storage)
        .adopted_projects()
        .await
    else {
        return Ok(Vec::new());
    };
    let mut declared = Vec::new();
    for project in projects {
        declared.extend_from_slice(main_cowshed_config(&project.project_root)?.caches_home());
    }
    declared.sort();
    declared.dedup();
    Ok(declared)
}

fn retirement_error(error: RetirementError) -> CowshedError {
    CowshedError::environment_missing(error.to_string(), "cowshed setup")
}

/// Remove what an earlier cowshed installed for sccache: its KeepAlive agent (deactivated before
/// its definition goes), the nix GC root that kept its binary, which only lets nix collect that
/// store path, and the socket it bound under the store. Each is named whether it was there or not.
fn legacy_sccache_removals(
    home: &Path,
    roots: &CanonicalRoots,
) -> Result<Vec<HostArtifactRemoval>> {
    let agent =
        crate::launchd::LaunchAgentTarget::new(home, &roots.namespace().launchd_label("sccache"))
            .map_err(crate::gateway_service::launchd_error)?;
    let agent_removed = remove_launch_agent(&agent)?;
    let root = cowshed_core::host_dirs::support_directory(home).join("nix/sccache");
    let socket = roots.store().join("sccache.sock");
    let socket_removed = match fs::symlink_metadata(&socket) {
        Ok(metadata) if std::os::unix::fs::FileTypeExt::is_socket(&metadata.file_type()) => {
            fs::remove_file(&socket).map_err(|error| {
                CowshedError::internal(format!("could not remove {}: {error}", socket.display()))
            })?;
            RemovalOutcome::Removed
        }
        _ => RemovalOutcome::AlreadyAbsent,
    };
    Ok(vec![
        HostArtifactRemoval::new(format!("retired {} agent", agent.label()), agent_removed),
        HostArtifactRemoval::new("retired sccache nix GC root", remove_gc_root(&root)?),
        HostArtifactRemoval::new("retired sccache socket", socket_removed),
    ])
}

/// Release an indirect nix GC root cowshed registered.
///
/// Unlinking the symlink is the whole of it: nix keeps indirect roots as symlinks under
/// `/nix/var/nix/gcroots/auto` pointing back at this path, and a root whose target is gone is
/// dropped by the next collection. Nothing under `/nix/store` is touched — that store path may be
/// shared with a profile, another flake, or another user, and deleting it is nix's decision.
///
/// `symlink_metadata`, never `metadata`: a root pointing at an already-collected store path is a
/// dangling symlink, and following it would report the root as absent and leave it behind.
fn remove_gc_root(root: &Path) -> Result<RemovalOutcome> {
    if fs::symlink_metadata(root).is_err() {
        return Ok(RemovalOutcome::AlreadyAbsent);
    }
    fs::remove_file(root).map_err(|error| {
        CowshedError::internal(format!("could not remove {}: {error}", root.display()))
    })?;
    Ok(RemovalOutcome::Removed)
}

/// How many workspaces one project holds: its published session images plus its `main`.
///
/// Reads the store, never the mount table, because an image is a workspace whether or not it is
/// currently attached — a detached workspace is exactly the work a teardown would orphan. A
/// sessions directory that does not exist is a project with no sessions, not a failure.
fn count_project_workspaces(layout: &StorageLayout) -> std::result::Result<usize, String> {
    let sessions = &layout.project().sessions;
    let mut entries = Vec::new();
    match fs::read_dir(sessions) {
        Ok(listing) => {
            for entry in listing {
                entries.push(
                    entry
                        .map_err(|error| format!("could not read {}: {error}", sessions.display()))?
                        .path(),
                );
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(format!("could not read {}: {error}", sessions.display())),
    }
    let mut workspaces = discover_session_images(entries).len();
    if let Ok(image) = layout.main_image()
        && fs::symlink_metadata(image.image()).is_ok()
    {
        workspaces += 1;
    }
    Ok(workspaces)
}

/// Resolve the real host and run the verb against it.
///
/// The whole run holds the install slot (05_gateway.md "The install slot"): a second `setup` or
/// `gateway start` waits for this one, and then judges its build against what this one left
/// installed, because every judgement is made after the slot is taken.
pub async fn dispatch_native<W, E>(
    args: &SetupArgs,
    json: bool,
    output: &mut Output<W, E>,
) -> Result<i32>
where
    W: Write + Send,
    E: Write + Send,
{
    let slot = crate::gateway_service::take_install_slot(&canonical_home()?).await?;
    let mut host = NativeHostSetup::for_canonical_home(
        slot,
        if args.downgrade {
            Downgrade::Allow
        } else {
            Downgrade::Refuse
        },
    )?
    .with_zfs_parent(args.zfs_parent.clone());
    dispatch(&mut host, args, json, output).await
}

pub async fn dispatch<S, W, E>(
    setup: &mut S,
    args: &SetupArgs,
    json: bool,
    output: &mut Output<W, E>,
) -> Result<i32>
where
    S: HostSetup,
    W: Write + Send,
    E: Write + Send,
{
    if args.uninstall {
        return uninstall(setup, args.force, json, output).await;
    }
    repair(setup, args.retire_caches_volume, json, output).await
}

async fn repair<S, W, E>(
    setup: &mut S,
    retire_requested: bool,
    json: bool,
    output: &mut Output<W, E>,
) -> Result<i32>
where
    S: HostSetup,
    W: Write + Send,
    E: Write + Send,
{
    // Before anything changes: a build that cannot install its own mbx installs nothing at all.
    let mbx_flake = setup.mbx_flake()?;
    // Steps 1–3 of the caches retirement run first, while an existing volume is mounted and
    // without authorization, so `--retire-caches-volume` can plan its deletion into the one
    // authorization the rest of setup uses. A volume setup first has to mount is retired after.
    let mut retirement = setup.retire_caches_volume().await?;
    let retire = retire_requested
        && retirement
            .as_ref()
            .is_none_or(|report| report.leftovers.is_empty());
    let caches_volume = if retire {
        CachesVolume::Retire
    } else {
        CachesVolume::Keep
    };
    let plan = setup.plan(caches_volume).await?;
    announce_setup(&plan, output)?;
    let report = setup
        .execute(caches_volume)
        .await
        .map_err(declined_authorization)?;
    // A run that stopped partway is a failure, and core reports it as a *successful report
    // carrying a failure* so the progress is not lost with the error. Both halves have to reach
    // the caller: the per-action rows say what happened, and the taxonomy says it did not work.
    // Exiting 0 here would tell every script the host was set up.
    let failure = report.failure().cloned();
    // The store layout migration comes first among the post-volume steps: every one after it
    // enumerates the store's projects, and that enumeration refuses a store whose owners predate
    // their markers. A run that stopped partway has no store to migrate.
    let marked = match &failure {
        Some(_) => Vec::new(),
        None => setup.mark_project_owners().await?,
    };
    if !marked.is_empty() {
        output
            .guidance(&format!(
                "marked {} project owner(s) so store discovery reads them: {}",
                marked.len(),
                marked
                    .iter()
                    .map(|owner| owner.display().to_string())
                    .collect::<Vec<_>>()
                    .join(", ")
            ))
            .map_err(output_error)?;
    }
    // Observed only on a run that finished. A run that stopped partway has its own headline and its
    // own remedy, and a main-mount observation on top of a failed store mount would aim the reader
    // at the wrong problem.
    let mains = match &failure {
        Some(_) => None,
        None => Some(setup.unmounted_mains().await?),
    };
    // Observed only on a run that finished, like the mains: git identity at the mount root depends
    // on the host's git configuration and that root alone, so the host's repair is where to check
    // it, not every `fork`.
    let identity = match &failure {
        Some(_) => None,
        None => Some(setup.git_identity().await?),
    };
    // Nothing starts an earlier cowshed's sccache any more: what it installed goes.
    let legacy = match &failure {
        Some(_) => Vec::new(),
        None => setup.retire_legacy_sccache().await?,
    };
    // Installed service binaries are host state exactly like the volumes: a gateway still
    // running a build from before this one is drift a repair must end (or at least name).
    let services = match &failure {
        Some(_) => Vec::new(),
        None => setup.refresh_host_services().await?,
    };
    // The same bytes the gateway runs, reachable as the `cowshed` the operator types.
    let cli = match &failure {
        Some(_) => None,
        None => setup.install_cli().await?,
    };
    // Every mutation of a ZFS store goes through the helper this run installed beside cowshed.
    // It is proven able to act as root here, once it is installed: nothing else says so until a
    // daemon with no terminal fails on it.
    let helper = match (&failure, &cli) {
        (None, Some(CliInstall::Installed { .. })) => setup.zfs_helper().await?,
        _ => None,
    };
    // After the cowshed it sits beside: the host's mbx is that build's own pin.
    let mbx = match &failure {
        Some(_) => None,
        None => match &mbx_flake {
            Some(flake) => setup.install_mbx(flake).await?,
            None => None,
        },
    };
    // Once the host's mbx is the installed pin, its target lists name each main and shed tree.
    let mbx_targets = match &mbx {
        Some(MbxInstall::Installed { .. }) => setup.configure_mbx_targets().await?,
        _ => None,
    };
    let build_state = match &failure {
        Some(_) => Vec::new(),
        None => {
            let projects = setup.build_state_projects().await?;
            if !projects.is_empty() {
                output.guidance(
                    "build-state migration discards rebuildable incremental directories and declared caches and keeps [build] keep ones intact in .cowshed/kept; tracked source files are protected and the next build repopulates the volume",
                ).map_err(output_error)?;
            }
            let mut results = Vec::with_capacity(projects.len());
            for project in projects {
                let result = setup.migrate_build_state(&project).await;
                results.push(ProjectBuildState {
                    repo_id: project.repo_id,
                    result,
                });
            }
            results
        }
    };
    // A refused downgrade is a failure of the run exactly as a refusing project is: everything
    // else was repaired, and the install the caller ran this for was not done.
    let build_failure =
        build_state_failure(&build_state).or_else(|| downgrade_failure(&services, cli.as_ref()));
    let readiness = RepairReadiness {
        mains: mains.as_ref(),
        services: &services,
        cli: cli.as_ref(),
        build_state: &build_state,
    };
    if retirement.is_none() && failure.is_none() && !retire {
        retirement = setup.retire_caches_volume().await?;
    }
    let deferred_failure = helper.is_some()
        || mbx.as_ref().and_then(MbxInstall::failure).is_some()
        || (retire_requested
            && !retire
            && retirement
                .as_ref()
                .is_some_and(|report| !report.leftovers.is_empty()));
    if json {
        // The frozen envelope has no partial state, so a failed run answers `ok:false` and the
        // per-action detail goes to stderr — where progress belongs with `--json` anyway. Silently
        // answering `ok:true` over a failure is the one thing this must not do.
        if failure.is_none() && build_failure.is_none() && !deferred_failure {
            // On stderr, so the frozen stdout envelope stays frozen and a conflict a person
            // has to resolve still reaches them in a scripted run. The stdout `ok:true` envelope
            // is written last, once every trailing check has passed.
            emit_legacy_sccache(&legacy, output)?;
            emit_mbx_install(mbx.as_ref(), output)?;
            emit_mbx_targets(mbx_targets.as_ref(), output)?;
            emit_build_state(&build_state, output)?;
        } else {
            render_repair(
                &plan,
                &report,
                &readiness,
                &legacy,
                mbx.as_ref(),
                mbx_targets.as_ref(),
                output,
            )?;
        }
    } else {
        render_repair(
            &plan,
            &report,
            &readiness,
            &legacy,
            mbx.as_ref(),
            mbx_targets.as_ref(),
            output,
        )?;
    }
    let retirement_refused =
        emit_retirement(retirement.as_ref(), retire_requested, retire, output)?;
    if let Some(identity) = &identity {
        emit_git_identity(identity, output)?;
    }
    // The guidance agents read is part of the installed cowshed: an install writes its skill into
    // every harness present, so no harness keeps describing a cowshed that is no longer installed.
    if failure.is_none()
        && matches!(cli, Some(CliInstall::Installed { .. }))
        && let Some(skill) = setup.install_skill().await?
    {
        emit_skill_install(&skill, output)?;
    }
    if let Some(failure) = failure {
        return Err(partial_setup_failure(failure));
    }
    // The gateway's startup pass is what mounts mains, so restarting it is the remedy — and it is
    // the remedy whether or not the volumes needed repairing, which is why this hint is not tied to
    // anything the plan did.
    if matches!(&mains, Some(MainMounts::Checked(unmounted)) if !unmounted.is_empty()) {
        output.hint("cowshed gateway start").map_err(output_error)?;
    }
    if matches!(
        setup.census().await?,
        WorkspaceCensus::Counted { workspaces: 0, .. }
    ) {
        output.hint("cowshed adopt").map_err(output_error)?;
    }
    // Last, after every row and every hint: the operator sees the whole host before the reason
    // this exits non-zero. An mbx build that failed, or a foreign file where its link goes, must not
    // read as installed; the storage transaction succeeded, and that is exactly what the rows say.
    if let Some(refusal) = helper {
        return Err(refusal);
    }
    if let Some(failure) = mbx.as_ref().and_then(MbxInstall::failure) {
        return Err(failure);
    }
    if let Some(failure) = build_failure {
        return Err(failure);
    }
    if retirement_refused {
        return Err(CowshedError::conflict(
            "cowshed setup --retire-caches-volume cannot run until every directory left on the caches volume is placed",
            "place or remove each directory named above, then cowshed setup --retire-caches-volume",
        ));
    }
    if json {
        output.success(report).map_err(output_error)?;
    }
    Ok(0)
}

/// One line per checkout config file a workspace would not inherit, naming the `includeIf`
/// pattern that would cover the mount root, or why a checkout could not be probed.
fn emit_git_identity<W: Write, E: Write>(
    identity: &GitIdentity,
    output: &mut Output<W, E>,
) -> Result<()> {
    let projects = match identity {
        GitIdentity::Checked(projects) => projects,
        GitIdentity::Unknown { reason } => {
            return output
                .guidance(&format!(
                    "git identity at the workspace mount root not checked: {reason}"
                ))
                .map_err(output_error);
        }
    };
    for project in projects {
        match &project.gaps {
            Ok(gaps) => {
                for gap in gaps {
                    output
                        .guidance(&format!(
                            "{}: {}",
                            project.repo_id,
                            gap.message(&project.mount_root)
                        ))
                        .map_err(output_error)?;
                }
            }
            Err(reason) => output
                .guidance(&format!(
                    "{}: git identity at the workspace mount root not checked: {reason}",
                    project.repo_id
                ))
                .map_err(output_error)?,
        }
    }
    Ok(())
}

/// One line per cache the retirement moved, one per directory it left, and the attended next
/// step. Returns whether `--retire-caches-volume` was asked for and refused.
fn emit_retirement<W: Write, E: Write>(
    retirement: Option<&RetirementReport>,
    retire_requested: bool,
    retired: bool,
    output: &mut Output<W, E>,
) -> Result<bool> {
    let Some(report) = retirement else {
        return Ok(false);
    };
    for line in retirement_lines(report) {
        output.guidance(&line).map_err(output_error)?;
    }
    if !report.leftovers.is_empty() {
        output
            .guidance(
                "caches volume: cowshed setup --retire-caches-volume cannot run until each directory above is placed",
            )
            .map_err(output_error)?;
        return Ok(retire_requested);
    }
    if !retired {
        output
            .guidance(&format!(
                "caches volume: {RETIRED_CACHES_MOUNTPOINT} holds nothing but its marker; cowshed setup --retire-caches-volume deletes it"
            ))
            .map_err(output_error)?;
        output
            .hint("cowshed setup --retire-caches-volume")
            .map_err(output_error)?;
    }
    Ok(false)
}

/// The words for one retirement report, in the order setup prints them.
pub fn retirement_lines(report: &RetirementReport) -> Vec<String> {
    let mut lines = Vec::new();
    for cache in &report.caches {
        let placement = &cache.placement;
        let dropped = match placement.merge {
            Merge::ContentAddressed => {
                format!(
                    "{} dropped as duplicates",
                    decimal_size(cache.dropped_bytes)
                )
            }
            Merge::HostWins => format!(
                "{} dropped (the host's copy wins)",
                decimal_size(cache.dropped_bytes)
            ),
            Merge::Preserve => format!(
                "{} dropped as byte-identical duplicates; retained state preserved",
                decimal_size(cache.dropped_bytes)
            ),
        };
        lines.push(format!(
            "caches volume: {} -> {}: {} moved, {dropped}",
            placement.label,
            placement.host.display(),
            decimal_size(cache.moved_bytes)
        ));
    }
    for leftover in &report.leftovers {
        let name = leftover
            .path
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_default();
        let reason = match &leftover.reason {
            LeftoverReason::Undeclared => format!(
                "no detector names it and no adopted project's main declares a [caches] home path named {name}"
            ),
            LeftoverReason::Ambiguous(candidates) => format!(
                "more than one declared [caches] home path is named {name}: {}",
                candidates
                    .iter()
                    .map(|path| path.display().to_string())
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            LeftoverReason::Conflict(reason) => reason.clone(),
        };
        lines.push(format!(
            "caches volume: left {} ({}) in place: {reason}",
            leftover.path.display(),
            decimal_size(leftover.bytes)
        ));
    }
    lines
}

fn build_state_failure(projects: &[ProjectBuildState]) -> Option<CowshedError> {
    let mut failures = projects.iter().filter_map(|project| {
        project
            .result
            .as_ref()
            .err()
            .map(|error| (&project.repo_id, error))
    });
    let (repo_id, first) = failures.next()?;
    let count = 1 + failures.count();
    let mut failure = first.clone();
    failure.message = format!(
        "build-state migration failed for {count} project(s); first refusal in {repo_id}: {}",
        failure.message,
    );
    Some(failure)
}

fn emit_build_state<W: Write, E: Write>(
    projects: &[ProjectBuildState],
    output: &mut Output<W, E>,
) -> Result<()> {
    for project in projects {
        match &project.result {
            Ok(state) => {
                let line = match &state.volume {
                    Some(volume) if state.created => format!(
                        "{}: created empty build volume {volume}; the next build repopulates it",
                        project.repo_id,
                    ),
                    Some(volume) => format!("{}: build volume {volume} is linked", project.repo_id),
                    None => format!("{}: no contributed build-state paths", project.repo_id),
                };
                output.guidance(&line).map_err(output_error)?;
                for path in &state.added {
                    output
                        .guidance(&format!(
                            "{}: linked build-state path {}",
                            project.repo_id,
                            path.display()
                        ))
                        .map_err(output_error)?;
                }
                for finding in &state.discarded {
                    output
                        .error(&format!("{}: {finding}", project.repo_id))
                        .map_err(output_error)?;
                }
                for kept in &state.kept {
                    output
                        .error(&format!("{}: {kept}", project.repo_id))
                        .map_err(output_error)?;
                }
                for finding in &state.findings {
                    output
                        .error(&format!("{}: {finding}", project.repo_id))
                        .map_err(output_error)?;
                }
            }
            Err(error) => {
                output
                    .error(&format!(
                        "{}: build-state migration refused: {}",
                        project.repo_id, error.message
                    ))
                    .map_err(output_error)?;
                output.hint(&error.hint).map_err(output_error)?;
            }
        }
    }
    Ok(())
}

async fn uninstall<S, W, E>(
    setup: &mut S,
    force: bool,
    json: bool,
    output: &mut Output<W, E>,
) -> Result<i32>
where
    S: HostSetup,
    W: Write + Send,
    E: Write + Send,
{
    // The census runs first and refuses first: nothing is removed while the answer to "is this
    // host still in use?" is yes or unknown.
    let census = setup.census().await?;
    if let Some(refusal) = refuse_occupied(&census, force) {
        return Err(refusal);
    }
    let plan = setup.plan_uninstall().await?;
    announce_uninstall(&plan, output)?;
    let removals = setup.remove_host_services().await?;
    let mut report = setup
        .execute_uninstall()
        .await
        .map_err(declined_authorization)?;
    // Core reports the system mount daemon it removed; append the per-user agents and binaries
    // owned by this adapter so both text and JSON describe the complete machine teardown.
    let system_removals = report.services.clone();
    report
        .services
        .extend(removals.iter().map(HostArtifactRemoval::to_wire));
    if json {
        output.success(report).map_err(output_error)?;
    } else {
        render_uninstall(&census, &system_removals, &removals, &report, output)?;
    }
    Ok(0)
}

/// A person who dismissed the dialog denied cowshed a right; that is not a bug and not a
/// half-finished run.
///
/// Said in cowshed's words rather than the platform's, because `Authorization Services status
/// -60006` is not a sentence anyone can act on, and the actionable part — that the host is
/// unchanged — is not in it at all. Only an authoritatively typed denial is rewritten: 06_cli.md
/// permits exit 6 on denial evidence alone and never on scanning text, so every other failure
/// keeps its own taxonomy, message, and hint untouched.
fn declined_authorization(error: CowshedError) -> CowshedError {
    if error.code != ErrorCode::SandboxDenied {
        return error;
    }
    CowshedError::sandbox_denied(
        "administrator authorization was declined, so nothing on this host was changed",
        "cowshed setup",
    )
}

/// The failure that stopped the sequence, as this command's own outcome.
///
/// Core's taxonomy and hint are kept — it knows why the action failed and what fixes it — but a
/// denial noticed mid-sequence must not inherit [`declined_authorization`]'s sentence: earlier
/// actions had already succeeded, so "nothing on this host was changed" would be false. The state
/// of the host is stated once, by the status line above these rows, and never twice with two
/// different answers.
fn partial_setup_failure(failure: CowshedError) -> CowshedError {
    if failure.code != ErrorCode::SandboxDenied {
        return failure;
    }
    CowshedError::sandbox_denied(
        "administrator authorization was declined partway through the sequence above",
        "cowshed setup",
    )
}

/// The refusal that stands in for a confirmation prompt.
///
/// `conflict` rather than `usage`: the command line was well formed and the host said no. The hint
/// is the completed command line, per 06_cli.md's rule for missing confirmation flags.
fn refuse_occupied(census: &WorkspaceCensus, force: bool) -> Option<CowshedError> {
    if force {
        return None;
    }
    match census {
        WorkspaceCensus::Counted { workspaces: 0, .. } => None,
        WorkspaceCensus::Counted {
            store,
            repo_ids,
            workspaces,
        } => Some(CowshedError::conflict(
            format!(
                "{workspaces} {} still {} on {} across {}; \
                 uninstall removes no volume and no image, so they would be left unmanaged",
                plural(*workspaces, "workspace", "workspaces"),
                if *workspaces == 1 { "exists" } else { "exist" },
                store.display(),
                format_repo_ids(repo_ids),
            ),
            "cowshed setup --uninstall --force",
        )),
        WorkspaceCensus::Unknown { reason } => Some(CowshedError::conflict(
            format!("could not establish what the volumes hold: {reason}"),
            "mount first: cowshed setup",
        )),
    }
}

/// Everything the run will do to this host, said before it does any of it.
///
/// The disclosure is one block: the prompt, the safety promise when one can be made, then the
/// exact intent for each volume. When the run escalates, the whole block is unsuppressible — `-q`
/// hiding the list would leave "authorization once, for the actions below" pointing at nothing,
/// and a person cannot answer a dialog they were not told the reason for (06_cli.md rule 3). When
/// nothing escalates there is no dialog to answer, so the list is ordinary guidance.
fn announce_setup<W: Write, E: Write>(
    plan: &HostSetupPlan,
    output: &mut Output<W, E>,
) -> Result<()> {
    if plan.requires_authorization {
        output
            .announce(AUTHORIZATION_ANNOUNCEMENT)
            .map_err(output_error)?;
    }
    // Only worth saying when something is about to happen: on a healthy host there is no list for
    // it to reassure anyone about.
    if plan.non_destructive && !plan.actions.is_empty() {
        emit(plan.requires_authorization, NON_DESTRUCTIVE_PROMISE, output)?;
    }
    for action in &plan.actions {
        emit(plan.requires_authorization, &action_intent(action), output)?;
    }
    Ok(())
}

/// Teardown's disclosure: the prompt, then the exact fstab lines that will go.
fn announce_uninstall<W: Write, E: Write>(
    plan: &HostUninstallPlan,
    output: &mut Output<W, E>,
) -> Result<()> {
    if plan.requires_authorization {
        output
            .announce(UNINSTALL_AUTHORIZATION_ANNOUNCEMENT)
            .map_err(output_error)?;
    }
    for pin in &plan.pins_to_remove {
        emit(
            plan.requires_authorization,
            &format!("/etc/fstab pin will be removed: {pin}"),
            output,
        )?;
    }
    Ok(())
}

/// One disclosure line, unsuppressible exactly when it is explaining a dialog.
fn emit<W: Write, E: Write>(escalating: bool, line: &str, output: &mut Output<W, E>) -> Result<()> {
    if escalating {
        output.announce(line)
    } else {
        output.guidance(line)
    }
    .map_err(output_error)
}

/// The exact intent for one action, in the second person's terms rather than cowshed's.
///
/// Every volume arm names its identity and intended change; mount and repair arms also name the
/// destination because "will be mounted" without a path is not intent a person can consent to. No
/// default branch: an action core adds stops compiling here rather than being silently announced as
/// something it is not — and an unannounced action behind an authorization dialog is precisely the
/// contract violation rule 3 exists to prevent.
fn action_intent(action: &HostAction) -> String {
    match action {
        HostAction::EnsureMountRoot { path, uid, gid } => format!(
            "workspace mount root {} will be checked and, if needed, created or repaired for uid {uid}, gid {gid}, with private 0700 user directories beneath a root:wheel 0755 prefix",
            path.display()
        ),
        HostAction::CreateVolume {
            name,
            container,
            mount_at,
        } => format!(
            "{name} does not exist yet and will be created in container {container}, then mounted at {}",
            mount_at.display()
        ),
        HostAction::MountExisting {
            name,
            uuid,
            size_bytes,
            mount_at,
        } => format!(
            "{name} exists (UUID {uuid}, {}) and will be mounted at {}",
            decimal_size(*size_bytes),
            mount_at.display()
        ),
        HostAction::RepairMounted {
            name,
            uuid,
            size_bytes,
            mounted_at,
            mount_at,
        } => format!(
            "{name} exists (UUID {uuid}, {}) and is mounted at {}; it will be remounted at {}",
            decimal_size(*size_bytes),
            mounted_at.display(),
            mount_at.display()
        ),
        HostAction::EncryptVolume {
            name,
            uuid,
            size_bytes,
        } => format!(
            "{name} exists (UUID {uuid}, {}) and will be FileVault-encrypted in place; passphrase stored in System.keychain",
            decimal_size(*size_bytes)
        ),
        HostAction::PinFstab { uuid, mount_at } => format!(
            "/etc/fstab will pin UUID {uuid} at {} so it mounts at every boot",
            mount_at.display()
        ),
        HostAction::DeleteVolume {
            name,
            uuid,
            mounted_at,
        } => format!(
            "{name} (UUID {uuid}) at {} holds nothing but its marker and will be deleted; its /etc/fstab pin and mount-service entry are rewritten without it",
            mounted_at.display()
        ),
        HostAction::CreateRoot { root, command } => format!(
            "the ZFS root {root} will be created with `{}`, and read back before the root helper is installed for it",
            command.join(" ")
        ),
        HostAction::InstallRootHelper {
            roots,
            helper,
            sha256,
            uid,
        } => format!(
            "the ZFS root helper {} (sha256 {sha256}) will be installed as root's, read-only, in {}, and /etc/sudoers.d will admit exactly those bytes for uid {uid}, for {}",
            helper.display(),
            cowshed_helper::host::SYSTEM_DIRECTORY,
            roots.join(", ")
        ),
        HostAction::InstallMountService { label } => format!(
            "system LaunchDaemon {label} and encrypted-volume discovery credentials will be converged; current service files remain unchanged"
        ),
        // Named, not counted: 01a_apfs.md ("Dedicated store volume") requires reclaimable stubs to
        // be enumerated, because "3 files will be deleted" is not something a person can agree to.
        HostAction::ReclaimStubs { paths } => format!(
            "these leftover placeholder files will be removed: {}",
            paths
                .iter()
                .map(|path| path.display().to_string())
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

/// Volume sizes the way macOS states them: decimal units, one fraction digit.
///
/// Decimal rather than binary because that is what `diskutil` prints and what is printed on the
/// hardware; a person checking cowshed's sentence against Disk Utility has to see the same number.
/// Byte counts under a kilobyte keep no fraction — a fractional byte is not a quantity.
fn decimal_size(bytes: u64) -> String {
    const UNITS: [&str; 6] = ["B", "KB", "MB", "GB", "TB", "PB"];
    const STEP: f64 = 1000.0;
    if bytes < 1000 {
        return format!("{bytes} B");
    }
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= STEP && unit + 1 < UNITS.len() {
        value /= STEP;
        unit += 1;
    }
    // Re-promote when one-decimal rounding lands on the next unit, so 999_999_999_999 reads
    // "1.0 TB" and never "1000.0 GB".
    if (value * 10.0).round() / 10.0 >= STEP && unit + 1 < UNITS.len() {
        value /= STEP;
        unit += 1;
    }
    format!("{value:.1} {}", UNITS[unit])
}

fn render_repair<W: Write, E: Write>(
    plan: &HostSetupPlan,
    report: &HostSetupReport,
    readiness: &RepairReadiness<'_>,
    legacy: &[HostArtifactRemoval],
    mbx: Option<&MbxInstall>,
    mbx_targets: Option<&TargetCollection>,
    output: &mut Output<W, E>,
) -> Result<()> {
    // The per-action outcomes come first and only when there is something to say: they are the
    // answer to "what actually happened to each thing you were told about", and on a run that
    // completed they would only repeat the volume rows below.
    for outcome in &report.action_outcomes {
        if report.failure().is_some() {
            output
                .guidance(&action_outcome_row(outcome))
                .map_err(output_error)?;
        } else if let (HostAction::EnsureMountRoot { path, .. }, HostActionResult::Done) =
            (&outcome.action, &outcome.outcome)
        {
            output
                .guidance(&format!(
                    "workspace mount root is provisioned at {}",
                    path.display()
                ))
                .map_err(output_error)?;
        }
    }
    for volume in &report.volumes {
        output.guidance(&volume_row(volume)).map_err(output_error)?;
        if let Some(guidance) = state_guidance(&volume.state_before) {
            output.guidance(&guidance).map_err(output_error)?;
        }
    }
    output
        .guidance(&fstab_phrase(&report.fstab))
        .map_err(output_error)?;
    // Before the status line, which is the last thing a reader sees and is a claim about the whole
    // host rather than about one file.
    emit_legacy_sccache(legacy, output)?;
    emit_mbx_install(mbx, output)?;
    emit_mbx_targets(mbx_targets, output)?;
    // An exhaustive match, not an `if let`: an outcome this module does not render is an outcome
    // the host silently kept to itself, which is the one thing a repair report must never do.
    for refresh in readiness.services {
        let line = match refresh {
            ServiceBinaryRefresh::Refreshed { service } => Some(format!(
                "{service} had a stale binary or agent definition; refreshed and restarted"
            )),
            ServiceBinaryRefresh::Refused {
                service, reason, ..
            } => Some(format!(
                "{service} still runs its installed binary: {reason}"
            )),
            ServiceBinaryRefresh::Downgrade {
                service, reason, ..
            } => Some(format!(
                "{service} still runs its installed binary: {reason}"
            )),
            // Its remedy is a hint below the status line, where every other next step lives.
            ServiceBinaryRefresh::Stale { .. } => None,
        };
        if let Some(line) = line {
            output.guidance(&line).map_err(output_error)?;
        }
    }
    emit_cli_install(readiness, output)?;
    emit_build_state(readiness.build_state, output)?;
    output
        .guidance(&repair_status(plan, report, readiness))
        .map_err(output_error)?;
    let mut hinted: Vec<&str> = Vec::new();
    let cli_hints = readiness.cli.map(cli_hints).unwrap_or_default();
    for remedy in readiness
        .services
        .iter()
        .filter_map(|refresh| match refresh {
            ServiceBinaryRefresh::Stale { remedy, .. }
            | ServiceBinaryRefresh::Refused { remedy, .. }
            | ServiceBinaryRefresh::Downgrade { remedy, .. } => Some(remedy.as_str()),
            ServiceBinaryRefresh::Refreshed { .. } => None,
        })
        .chain(cli_hints.iter().map(String::as_str))
    {
        // The gateway row and the CLI row of one refusal name the same remedy: say it once.
        if !hinted.contains(&remedy) {
            hinted.push(remedy);
            output.hint(remedy).map_err(output_error)?;
        }
    }
    Ok(())
}

/// What setup did about the `cowshed` the operator types: the install, the entry on their `PATH`,
/// and why either was left alone. Nothing at all when there is nothing to say — an install that
/// was already current, reached by an entry that already named it.
fn emit_cli_install<W: Write, E: Write>(
    readiness: &RepairReadiness<'_>,
    output: &mut Output<W, E>,
) -> Result<()> {
    let Some(cli) = readiness.cli else {
        return Ok(());
    };
    // The gateway row of the same refusal already carries the reason; it is not said twice.
    let said = |reason: &str| {
        readiness.services.iter().any(|refresh| match refresh {
            ServiceBinaryRefresh::Refused { reason: said, .. }
            | ServiceBinaryRefresh::Downgrade { reason: said, .. } => said == reason,
            ServiceBinaryRefresh::Refreshed { .. } | ServiceBinaryRefresh::Stale { .. } => false,
        })
    };
    let mut lines = Vec::new();
    match cli {
        CliInstall::Refused { reason, .. } | CliInstall::Downgrade { reason, .. } => {
            if !said(reason) {
                lines.push(format!("the installed cowshed was kept: {reason}"));
            }
        }
        CliInstall::Installed {
            stable,
            replaced,
            from_installed_copy,
            path_entry,
        } => {
            if *replaced {
                lines.push(format!(
                    "installed this cowshed as {}: the daemon and the cowshed on PATH run it",
                    stable.display()
                ));
            }
            match path_entry {
                PathEntryOutcome::AlreadyInstalled { .. } => {}
                PathEntryOutcome::Repointed { entry, was } => lines.push(format!(
                    "{} said {}; it now names the installed cowshed, so the cowshed you type and the daemon are one binary",
                    entry.display(),
                    was.display()
                )),
                PathEntryOutcome::NotALink { entry } => lines.push(format!(
                    "the cowshed on your PATH, {}, is a program rather than a link, so it was not replaced and may not be the daemon's build",
                    entry.display()
                )),
                PathEntryOutcome::Missing => lines.push(String::from(
                    "no cowshed is on your PATH, so nothing there reaches the installed cowshed",
                )),
                PathEntryOutcome::Failed { entry, reason } => lines.push(format!(
                    "could not point {} at the installed cowshed: {reason}",
                    entry.display()
                )),
            }
            if *from_installed_copy {
                lines.push(String::from(
                    "this cowshed is the installed copy itself, so setup installed nothing: to install another build, run that build's own `cowshed setup` (a checkout's packages/cowshed/bin/cowshed)",
                ));
            }
        }
    }
    for line in lines {
        output.guidance(&line).map_err(output_error)?;
    }
    Ok(())
}

/// Name each harness copy of the skill this install rewrote; copies that already held it say
/// nothing.
fn emit_skill_install<W: Write, E: Write>(
    report: &SkillInstallReport,
    output: &mut Output<W, E>,
) -> Result<()> {
    let written: Vec<String> = report
        .installs
        .iter()
        .filter(|install| install.status == SkillInstallStatus::Written)
        .map(|install| install.path.display().to_string())
        .collect();
    if written.is_empty() {
        return Ok(());
    }
    output
        .guidance(&format!(
            "wrote this cowshed's agent skill for {} harness(es): {}",
            written.len(),
            written.join(", ")
        ))
        .map_err(output_error)
}

/// The commands that finish what setup could not do for the `PATH` entry, and the remedy of a
/// refusal.
fn cli_hints(cli: &CliInstall) -> Vec<String> {
    match cli {
        CliInstall::Refused { remedy, .. } | CliInstall::Downgrade { remedy, .. } => {
            vec![remedy.clone()]
        }
        CliInstall::Installed {
            stable, path_entry, ..
        } => match path_entry {
            PathEntryOutcome::NotALink { entry } | PathEntryOutcome::Failed { entry, .. } => {
                vec![format!(
                    "ln -sf {} {}",
                    shell_quoted(stable),
                    shell_quoted(entry)
                )]
            }
            PathEntryOutcome::Missing => vec![format!(
                "ln -s {} <a directory on your PATH>/cowshed",
                shell_quoted(stable)
            )],
            PathEntryOutcome::AlreadyInstalled { .. } | PathEntryOutcome::Repointed { .. } => {
                Vec::new()
            }
        },
    }
}

/// `path` as one shell word: the installed cowshed lives under `Application Support`.
fn shell_quoted(path: &Path) -> String {
    format!("'{}'", path.to_string_lossy().replace('\'', r"'\''"))
}

/// The conflict a refused downgrade ends the run with: the first one, gateway row before CLI row.
fn downgrade_failure(
    services: &[ServiceBinaryRefresh],
    cli: Option<&CliInstall>,
) -> Option<CowshedError> {
    let from_services = services.iter().find_map(|refresh| match refresh {
        ServiceBinaryRefresh::Downgrade { reason, remedy, .. } => Some((reason, remedy)),
        ServiceBinaryRefresh::Refreshed { .. }
        | ServiceBinaryRefresh::Stale { .. }
        | ServiceBinaryRefresh::Refused { .. } => None,
    });
    let from_cli = match cli {
        Some(CliInstall::Downgrade { reason, remedy }) => Some((reason, remedy)),
        Some(CliInstall::Installed { .. } | CliInstall::Refused { .. }) | None => None,
    };
    from_services
        .or(from_cli)
        .map(|(reason, remedy)| CowshedError::conflict(reason.clone(), remedy.clone()))
}

/// What the run removed of an earlier cowshed's sccache, one line each, and nothing on a host that
/// had none.
fn emit_legacy_sccache<W: Write, E: Write>(
    legacy: &[HostArtifactRemoval],
    output: &mut Output<W, E>,
) -> Result<()> {
    for removal in legacy {
        if removal.outcome == RemovalOutcome::Removed {
            output
                .guidance(&format!("removed the {}", removal.what))
                .map_err(output_error)?;
        }
    }
    Ok(())
}

/// One line per path the run added to mbx's target lists, and nothing when it added none.
pub(crate) fn emit_mbx_targets<W: Write, E: Write>(
    targets: Option<&TargetCollection>,
    output: &mut Output<W, E>,
) -> Result<()> {
    for phrase in targets.into_iter().flat_map(TargetCollection::phrases) {
        output.guidance(&phrase).map_err(output_error)?;
    }
    Ok(())
}

/// What the run did about the host's mbx, in one line, and nothing on a run that never reached it.
///
/// Unsuppressible guidance rather than a hint: the store path is the identity every project's mbx
/// is proven against, and a reader who cannot see which one is linked cannot tell a fresh pin from a
/// no-op.
fn emit_mbx_install<W: Write, E: Write>(
    install: Option<&MbxInstall>,
    output: &mut Output<W, E>,
) -> Result<()> {
    if let Some(install) = install {
        output.guidance(&install.phrase()).map_err(output_error)?;
    }
    Ok(())
}

/// `cowshed.store exists (…) and will be mounted at …: failed — <why>`.
///
/// The intent sentence is reused verbatim rather than reworded in the past tense, so the line a
/// person consented to and the line reporting it are recognisably the same action. No default
/// branch: an outcome core adds stops compiling here rather than being reported as a success.
fn action_outcome_row(outcome: &HostActionOutcome) -> String {
    let intent = action_intent(&outcome.action);
    match &outcome.outcome {
        HostActionResult::Done => format!("{intent}: done"),
        HostActionResult::Failed { error } => format!("{intent}: FAILED — {}", error.message),
        // "not attempted" rather than "skipped": the sequence stopped, so this was never reached,
        // and "skipped" reads as a decision cowshed made about it.
        HostActionResult::Skipped => format!("{intent}: not attempted"),
    }
}

fn render_uninstall<W: Write, E: Write>(
    census: &WorkspaceCensus,
    system_removals: &[UninstallServiceOutcome],
    removals: &[HostArtifactRemoval],
    report: &UninstallReport,
    output: &mut Output<W, E>,
) -> Result<()> {
    for removal in system_removals {
        output
            .guidance(&format!(
                "{}: {}",
                removal.what,
                removal.outcome.replace('-', " ")
            ))
            .map_err(output_error)?;
    }
    for removal in removals {
        output
            .guidance(&format!(
                "{}: {}",
                removal.what,
                removal_word(removal.outcome)
            ))
            .map_err(output_error)?;
    }
    output
        .guidance(&uninstall_fstab_phrase(&report.fstab))
        .map_err(output_error)?;
    output
        .guidance(&uninstall_status(census))
        .map_err(output_error)?;
    Ok(())
}

const fn removal_word(outcome: RemovalOutcome) -> &'static str {
    match outcome {
        RemovalOutcome::Removed => "removed",
        RemovalOutcome::AlreadyAbsent => "already absent",
    }
}

/// `cowshed.store (store): absent -> created`.
///
/// Role as well as name because the name is a mutable label and the role is the identity
/// (01a_apfs.md, "Ownership, identity, and the volume label"): a hand-renamed volume still has
/// to read as the store.
fn volume_row(volume: &VolumeOutcome) -> String {
    format!(
        "{} ({}): {} -> {}",
        volume.name,
        volume.role,
        state_phrase(&volume.state_before),
        volume.action
    )
}

/// The observed state, in words, with no default branch: a state core adds is a state that stops
/// compiling here rather than one that renders as something it is not.
fn state_phrase(state: &VolumeState) -> String {
    match state {
        VolumeState::Absent => String::from("absent"),
        VolumeState::MountedValid => String::from("mounted at its canonical path"),
        VolumeState::MountedIncomplete => String::from(
            "mounted, but its contents could not be identified as this host's cowshed volume",
        ),
        VolumeState::Detached => String::from("present but not mounted"),
        VolumeState::MisMounted { mounted_at } => {
            format!("mis-mounted at {}", mounted_at.display())
        }
        // Where the bytes are readable belongs in the row, beside the container and device that
        // identify them; the sentence that follows is reassurance and stays one clause long.
        VolumeState::FoundElsewhere {
            container,
            device,
            mounted_at,
        } => match mounted_at {
            Some(path) => format!(
                "found outside this host's container (container {container}, device {device}, mounted at {})",
                path.display()
            ),
            None => format!(
                "found outside this host's container (container {container}, device {device})"
            ),
        },
    }
}

/// The one state that needs a sentence of its own.
///
/// A `cowshed.store` in another container is not a missing volume and must never be reported as
/// one: adopting it would mean deleting a volume, so setup deliberately does nothing and says so.
/// One clause, because its whole job is reassurance — the container, device, and mount point are
/// already in the row above it.
fn state_guidance(state: &VolumeState) -> Option<String> {
    match state {
        VolumeState::Absent
        | VolumeState::MountedValid
        | VolumeState::MountedIncomplete
        | VolumeState::Detached
        | VolumeState::MisMounted { .. } => None,
        VolumeState::FoundElsewhere { device, .. } => Some(format!(
            "data is safe on {device}; cowshed left it untouched"
        )),
    }
}

fn fstab_phrase(fstab: &FstabOutcome) -> String {
    match fstab {
        FstabOutcome::Pinned => String::from("pinned the boot mounts in /etc/fstab"),
        FstabOutcome::AlreadyCurrent => String::from("/etc/fstab already pins the boot mounts"),
        FstabOutcome::Skipped(reason) => format!("/etc/fstab not pinned: {reason}"),
    }
}

fn uninstall_fstab_phrase(fstab: &UninstallFstabOutcome) -> String {
    match fstab {
        UninstallFstabOutcome::Removed => String::from("removed cowshed's /etc/fstab pins"),
        UninstallFstabOutcome::AlreadyClean => String::from("/etc/fstab carried no cowshed pins"),
    }
}

/// The last line, and the one a healthy host is run for.
///
/// Order matters: a run that stopped partway is reported as such before anything else, because
/// every other sentence here is a claim of completeness and would be false. Core reports partial
/// progress as a successful report carrying a failure rather than as an error, so this is the one
/// place the difference is visible to a person.
///
/// "Changed nothing" is read off the *plan*, not the per-volume action tokens: the plan is what
/// decided whether anything would happen, so a host with an empty plan and no escalation is the
/// exact definition of already set up. A volume left alone because it lives somewhere else is
/// reported separately, because claiming "everything already set up" over an unresolved finding
/// would be the comfortable answer rather than the true one.
///
/// The always-mounted mains qualify whichever readiness sentence was chosen rather than replacing
/// it: the volumes really are set up, and an unmounted main really is a host that is not serving
/// the user's own checkout (02_workspaces.md). It qualifies both healthy sentences because it
/// falsifies both — "everything already set up" over a missing checkout is the flattest lie of the
/// two, and is the branch a host with healthy volumes actually reaches. It never touches the
/// failure or FoundElsewhere sentences, which return above with headlines of their own.
fn repair_status(
    plan: &HostSetupPlan,
    report: &HostSetupReport,
    readiness: &RepairReadiness<'_>,
) -> String {
    if report.failure().is_some() {
        let done = count_outcomes(report, |result| matches!(result, HostActionResult::Done));
        let failed = count_outcomes(report, |result| {
            matches!(result, HostActionResult::Failed { .. })
        });
        let not_attempted =
            count_outcomes(report, |result| matches!(result, HostActionResult::Skipped));
        return format!(
            "host storage is NOT set up: {done} {} done, {failed} failed, {not_attempted} not attempted",
            plural(done, "action", "actions"),
        );
    }
    let failed = readiness
        .build_state
        .iter()
        .filter(|project| project.result.is_err())
        .count();
    if failed > 0 {
        return format!(
            "host storage is set up, but build-state migration failed for {failed} project(s)"
        );
    }
    let unresolved = report
        .volumes
        .iter()
        .filter(|volume| matches!(volume.state_before, VolumeState::FoundElsewhere { .. }))
        .count();
    if unresolved > 0 {
        return format!(
            "host storage is partially set up: {unresolved} {} outside this host's container and left untouched",
            plural(unresolved, "volume lives", "volumes live"),
        );
    }
    // A stale service binary this run could not refresh falsifies every ready sentence the
    // same way an unmounted main does: the volumes may be fine, but the host is not what the
    // invoking build says it should be.
    if let Some(ServiceBinaryRefresh::Stale { service, .. }) = readiness
        .services
        .iter()
        .find(|refresh| matches!(refresh, ServiceBinaryRefresh::Stale { .. }))
    {
        return format!("host storage is set up, but {service} runs a stale binary");
    }
    if readiness
        .services
        .iter()
        .any(|refresh| matches!(refresh, ServiceBinaryRefresh::Downgrade { .. }))
        || matches!(readiness.cli, Some(CliInstall::Downgrade { .. }))
    {
        return String::from(
            "host storage is set up, but the installed cowshed was kept: the invoking build is not shown to contain it",
        );
    }
    let cli_changed = matches!(
        readiness.cli,
        Some(CliInstall::Installed { replaced, path_entry, .. })
            if *replaced || matches!(path_entry, PathEntryOutcome::Repointed { .. })
    );
    let refreshed = cli_changed
        || readiness
            .services
            .iter()
            .any(|refresh| matches!(refresh, ServiceBinaryRefresh::Refreshed { .. }));
    let ready = if readiness.build_state.iter().any(|project| {
        project
            .result
            .as_ref()
            .is_ok_and(|state| !state.findings.is_empty())
    }) {
        String::from("host storage is set up; build-state discovery has findings")
    } else if refreshed {
        // The volumes needed nothing, but the host still drifted and was repaired; claiming
        // "already set up" over a service that just restarted would erase the one thing done.
        String::from("host services refreshed")
    } else if readiness.build_state.iter().any(|project| {
        project.result.as_ref().is_ok_and(|state| {
            state.created
                || !state.added.is_empty()
                || !state.discarded.is_empty()
                || !state.kept.is_empty()
        })
    }) {
        String::from("host storage is set up; build state refreshed")
    } else if plan.actions.is_empty() && !plan.requires_authorization {
        String::from("everything already set up")
    } else if report.authorized {
        String::from("host storage is set up (one administrator authorization was used)")
    } else {
        String::from("host storage is set up")
    };
    match readiness.mains {
        None => ready,
        Some(MainMounts::Checked(unmounted)) if unmounted.is_empty() => ready,
        Some(MainMounts::Checked(unmounted)) => format!(
            "{ready}, but {} main {} not mounted: {}",
            unmounted.len(),
            plural(unmounted.len(), "workspace is", "workspaces are"),
            unmounted
                .iter()
                .map(|main| main.repo_id.to_string())
                .collect::<Vec<_>>()
                .join(", "),
        ),
        Some(MainMounts::Unknown { reason }) => {
            format!("{ready}; main workspace mounts could not be checked: {reason}")
        }
    }
}

fn count_outcomes(
    report: &HostSetupReport,
    predicate: impl Fn(&HostActionResult) -> bool,
) -> usize {
    report
        .action_outcomes
        .iter()
        .filter(|outcome| predicate(&outcome.outcome))
        .count()
}

/// What teardown left behind, said plainly.
///
/// Always names the data that survives, because "uninstalled" is exactly the word a caller would
/// otherwise read as "erased". The census is the count it was allowed to take, forced or not.
fn uninstall_status(census: &WorkspaceCensus) -> String {
    match census {
        WorkspaceCensus::Counted { workspaces: 0, .. } => String::from(
            "cowshed's host presence is removed; no workspaces existed and no volume was touched",
        ),
        WorkspaceCensus::Counted {
            store,
            repo_ids,
            workspaces,
        } => format!(
            "cowshed's host presence is removed; {workspaces} {} ({}) and their images are still on {}, which was not touched",
            plural(*workspaces, "workspace", "workspaces"),
            format_repo_ids(repo_ids),
            store.display(),
        ),
        WorkspaceCensus::Unknown { .. } => String::from(
            "cowshed's host presence is removed; volume contents were never inspected and no volume was touched",
        ),
    }
}

fn format_repo_ids(repo_ids: &[String]) -> String {
    if repo_ids.is_empty() {
        return String::from("no named repositories");
    }
    repo_ids.join(", ")
}

const fn plural(count: usize, one: &'static str, many: &'static str) -> &'static str {
    if count == 1 { one } else { many }
}
