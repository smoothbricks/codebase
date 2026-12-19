use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::fmt;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, mpsc};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use toml::Spanned;

use crate::capabilities::{CapabilityId, CapabilityOverride, DeclaredState};
use cowshed_os::namespace::{HostNamespace, TestNamespace};
use cowshed_os::process::fmt_command_failure;

use super::fstab::FstabPin;

pub mod native;
pub mod zfs_root;
pub use native::{
    CachesVolume, FstabOutcome, HostAction, HostActionOutcome, HostActionResult, HostSetupPlan,
    HostSetupReport, HostUninstallPlan, UninstallFstabOutcome, UninstallReport,
    UninstallServiceOutcome, VolumeOutcome, VolumeState, ZfsRootSetup, execute_host_setup,
    execute_host_uninstall, execute_mount_root_provisioning, plan_host_setup, plan_host_uninstall,
};

pub const VOLUME_MARKER_FILE: &str = ".cowshed-volume.json";
pub const APFS_STORE_VOLUME: &str = "cowshed.store";
pub const APFS_CACHES_VOLUME: &str = "cowshed.caches";
use cowshed_gateway_types::STORE_ROOT;
/// Where the retired `cowshed.caches` volume (or `<root>/caches` dataset) is mounted on a
/// host that still has one. Nothing is provisioned there any more: setup moves what it holds into
/// the host HOME and `setup --retire-caches-volume` deletes it (03_caches.md).
pub const RETIRED_CACHES_MOUNTPOINT: &str = "/private/cowshed/caches";
/// The dedicated build-cache volume's label (01a_apfs.md, "Dedicated build-cache volume"). Only
/// `cowshed setup` and `doctor` plan it: a command that does not touch Cargo through mbx never
/// consults the volume.
pub const APFS_BUILD_CACHE_VOLUME: &str = "cowshed.build-cache";
pub use crate::storage::host_config::BUILD_CACHE_MOUNTPOINT;
/// The hidden verb setup runs the invoking cowshed as, as root inside its one authorization
/// session, to name an adopted volume through its held mount root:
/// `cowshed __name-volume <device> <mount-point> <name>` (01a_apfs.md, "Dedicated build-cache
/// volume"). Disk Arbitration's rename is refused for every caller, and a root-mounted volume is
/// named only by root.
pub const VOLUME_NAME_VERB: &str = "__name-volume";
/// Where launchd reads the storage mount service from; owned here so the CLI's doctor names the
/// same file the macOS planner installs.
pub const MOUNT_SERVICE_PLIST: &str = "/Library/LaunchDaemons/dev.cowshed.storage.plist";
/// The last component of every cowshed root dataset, `<parent>/cowshed` (09_substrates.md,
/// "Fixed dataset hierarchy"): the helper's own definition, so the two cannot disagree.
pub const ZFS_COWSHED_ROOT: &str = cowshed_helper::name::ROOT_COMPONENT;
pub const ZFS_STORE_CHILD: &str = "store";
/// The dataset that holds the one shared mbx cache directory (01b_zfs.md, "The mbx store on a ZFS
/// host"). Only `cowshed setup` and `doctor` plan it, as they do the APFS build-cache volume.
pub const ZFS_BUILD_CACHE_CHILD: &str = "build-cache";
/// The retired caches dataset of an earlier release: kept mounted where it exists, never created.
pub const ZFS_RETIRED_CACHES_CHILD: &str = "caches";
pub const ZFS_PROJECTS_CHILD: &str = "projects";
/// The user property on a root dataset that names the uid cowshed serves there; whoever
/// administers the root's parent sets it, and it is the whole authorization of the helper
/// (09_substrates.md, "Privileged helper").
pub const ZFS_OWNER_PROPERTY: &str = "cowshed:owner";
/// The user properties that mark a cowshed dataset: the marker of a dataset that is never
/// mounted, and the attestation beside the marker file of one that is.
pub const ZFS_ROLE_PROPERTY: &str = "cowshed:role";
pub const ZFS_VERSION_PROPERTY: &str = "cowshed:version";

/// The store-root names cowshed owns, so no walker mistakes one for a repository owner.
///
/// The store root is a mount point whose children are `<owner>/` project namespaces plus the
/// controller's own directories. Every enumeration has to skip the same set, and a walker holding
/// a shorter list reports a controller directory as an owner and then invents repositories under
/// it. Dotted names are reserved wholesale rather than listed: that covers the volume marker,
/// macOS's per-volume system directories (`.fseventsd`, `.Spotlight-V100`, `.Trashes`), and the
/// `.staging`/`.trash` object namespaces, none of which a name list could keep up with.
pub const RESERVED_STORE_NAMESPACES: &[&str] = &[
    "caches",
    "gateway",
    "mnt",
    "quarantine",
    "run",
    "telemetry",
    "tmp",
];

pub fn is_reserved_store_namespace(name: &str) -> bool {
    name.starts_with('.') || RESERVED_STORE_NAMESPACES.contains(&name)
}

/// Explicit project retirement records, `<owner>/<repo>.json` beside that project's lease files,
/// kept outside the project tree they fence so they outlive it (`project_retirement`). Dotted, so
/// [`is_reserved_store_namespace`] already keeps every owner walker out of it.
pub const RETIREMENTS_NAMESPACE: &str = ".retirements";
/// Whole project trees an explicit retirement preserved, one `<operation-id>` directory each,
/// beside its final record `<operation-id>.json`. Reserved host storage: never a project, never
/// re-discovered or healed, and nothing in cowshed reclaims it.
pub const RETIRED_PROJECTS_NAMESPACE: &str = ".retired-projects";

/// What makes a store-root directory a project owner: an empty regular file of this name in it,
/// written when cowshed provisions the owner's first project (01_storage.md "Directory layout").
/// An owner is a fact recorded where it lives, never an inference from what a directory holds: a
/// directory someone drops in the store root costs one `lstat` to pass over, whatever it holds.
/// Dotted, so no walker takes it for a repository.
pub const OWNER_MARKER_FILE: &str = ".cowshed-owner";

/// The store layout whose owners carry [`OWNER_MARKER_FILE`]. A store volume's marker at an
/// older version predates owner markers: `cowshed setup` marks its owners and then records this
/// version ([`mark_project_owners`]); nothing else enumerates such a store.
const STORE_LAYOUT_VERSION: u32 = 2;

/// The marker version a volume of `role` is written at and read as current.
const fn marker_version(role: VolumeRole) -> u32 {
    match role {
        VolumeRole::Store => STORE_LAYOUT_VERSION,
        VolumeRole::Caches | VolumeRole::Projects | VolumeRole::BuildCache => MARKER_VERSION,
    }
}

/// Why the project owners of a store cannot be enumerated.
#[derive(Debug, Error)]
pub enum OwnerScanError {
    #[error(
        "cowshed store {store} is at layout version {found}, whose project owners carry no {OWNER_MARKER_FILE} marker: run `cowshed setup` to mark them"
    )]
    Unmigrated { store: PathBuf, found: u32 },
    #[error("cannot read the volume marker of cowshed store {store}: {message}")]
    Marker { store: PathBuf, message: String },
    #[error("cannot {operation} {path}: {source}")]
    Io {
        operation: &'static str,
        path: PathBuf,
        source: std::io::Error,
    },
}

/// Is `owner`, the store-root entry named `name`, a project owner? Only a directory cowshed
/// marked is one; a reserved name never is.
pub fn is_project_owner(owner: &Path, name: &str) -> bool {
    !is_reserved_store_namespace(name)
        && std::fs::symlink_metadata(owner.join(OWNER_MARKER_FILE))
            .is_ok_and(|metadata| metadata.file_type().is_file())
}

/// The project owners of the store at `store_root`, in name order: the one enumeration every
/// walker of the store root uses. A store whose volume marker predates owner markers is refused,
/// naming the command that migrates it; a store root with no volume marker (a directory store)
/// has no older layout to migrate.
pub fn project_owner_directories(store_root: &Path) -> Result<Vec<PathBuf>, OwnerScanError> {
    require_store_layout(store_root)?;
    let entries = std::fs::read_dir(store_root).map_err(|source| OwnerScanError::Io {
        operation: "enumerate the owners of",
        path: store_root.to_owned(),
        source,
    })?;
    let mut owners = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|source| OwnerScanError::Io {
            operation: "enumerate the owners of",
            path: store_root.to_owned(),
            source,
        })?;
        let path = entry.path();
        if entry
            .file_name()
            .to_str()
            .is_some_and(|name| is_project_owner(&path, name))
        {
            owners.push(path);
        }
    }
    owners.sort();
    Ok(owners)
}

fn require_store_layout(store_root: &Path) -> Result<(), OwnerScanError> {
    let path = store_root.join(VOLUME_MARKER_FILE);
    let bytes = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(source) => {
            return Err(OwnerScanError::Io {
                operation: "read",
                path,
                source,
            });
        }
    };
    let marker = VolumeMarker::from_json(&bytes).map_err(|error| OwnerScanError::Marker {
        store: store_root.to_owned(),
        message: error.to_string(),
    })?;
    if marker.is_current() {
        Ok(())
    } else {
        Err(OwnerScanError::Unmigrated {
            store: store_root.to_owned(),
            found: marker.version,
        })
    }
}

/// Write [`OWNER_MARKER_FILE`] in `owner`; an existing one is kept.
pub fn write_owner_marker(owner: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(owner.join(OWNER_MARKER_FILE))
    {
        Ok(_) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        Err(error) => Err(error),
    }
}

/// Remove the owner directory `owner` once it holds no project: nothing but its
/// [`OWNER_MARKER_FILE`]. An owner that still holds anything else is kept as it is. A project
/// provisioned under it between the look and the removal keeps its owner: the directory is then
/// not empty, and the marker is written back.
pub fn remove_owner_if_projectless(owner: &Path) -> std::io::Result<()> {
    let entries = match std::fs::read_dir(owner) {
        Ok(entries) => entries.collect::<std::io::Result<Vec<_>>>()?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    if entries
        .iter()
        .any(|entry| entry.file_name() != std::ffi::OsStr::new(OWNER_MARKER_FILE))
    {
        return Ok(());
    }
    match std::fs::remove_file(owner.join(OWNER_MARKER_FILE)) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    match std::fs::remove_dir(owner) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::DirectoryNotEmpty => {
            write_owner_marker(owner)
        }
        Err(error) => Err(error),
    }
}

/// The store layout migration `cowshed setup` runs, and the one path allowed to walk the store
/// root by what it finds: mark every store-root directory that holds a `<repo>/repository.json`
/// as a project owner, then record [`STORE_LAYOUT_VERSION`] in the store's volume marker. A
/// directory holding no project binding is never marked. Answers the owners it marked. A store
/// already at the current layout is left as it is.
pub fn mark_project_owners(store_root: &Path) -> Result<Vec<PathBuf>, OwnerScanError> {
    let marker_path = store_root.join(VOLUME_MARKER_FILE);
    let bytes = std::fs::read(&marker_path).map_err(|source| OwnerScanError::Io {
        operation: "read",
        path: marker_path.clone(),
        source,
    })?;
    let marker = VolumeMarker::from_json(&bytes).map_err(|error| OwnerScanError::Marker {
        store: store_root.to_owned(),
        message: error.to_string(),
    })?;
    if marker.is_current() {
        return Ok(Vec::new());
    }
    let io = |operation, path: &Path| {
        let path = path.to_owned();
        move |source| OwnerScanError::Io {
            operation,
            path,
            source,
        }
    };
    let mut marked = Vec::new();
    for entry in std::fs::read_dir(store_root).map_err(io("enumerate", store_root))? {
        let entry = entry.map_err(io("enumerate", store_root))?;
        let owner = entry.path();
        let is_candidate = entry
            .file_name()
            .to_str()
            .is_some_and(|name| !is_reserved_store_namespace(name))
            && entry.file_type().map_err(io("inspect", &owner))?.is_dir();
        if !is_candidate {
            continue;
        }
        for child in std::fs::read_dir(&owner).map_err(io("enumerate", &owner))? {
            let child = child.map_err(io("enumerate", &owner))?;
            if !child
                .file_type()
                .map_err(io("inspect", &child.path()))?
                .is_dir()
            {
                continue;
            }
            let binding = child
                .path()
                .join(crate::repository::REPOSITORY_BINDING_FILE);
            if std::fs::symlink_metadata(&binding).is_ok_and(|metadata| metadata.is_file()) {
                write_owner_marker(&owner).map_err(io("mark", &owner))?;
                marked.push(owner);
                break;
            }
        }
    }
    marked.sort();
    let current = VolumeMarker::new(VolumeRole::Store, marker.substrate);
    let json = current.to_json().map_err(|error| OwnerScanError::Marker {
        store: store_root.to_owned(),
        message: error.to_string(),
    })?;
    // Recorded last, and atomically: a migration cut short leaves the old version, and the next
    // `cowshed setup` marks again, keeping every marker already written.
    let staged = store_root.join(format!("{VOLUME_MARKER_FILE}.migrating"));
    std::fs::write(&staged, json).map_err(io("write", &staged))?;
    std::fs::rename(&staged, &marker_path).map_err(io("record the layout in", &marker_path))?;
    Ok(marked)
}

pub(crate) use cowshed_apfs::device::DISKUTIL;
/// `zfs`, by its `PATH` name: reads only (`zfs list`, `zfs get`), which need no privilege. Every
/// mutation goes through [`ZFS_HELPER`] (09_substrates.md, "Privileged helper").
pub const ZFS: &str = "zfs";
/// The root helper's program name: found beside the running executable, then on `PATH`.
pub const ZFS_HELPER: &str = "cowshed-helper";
const MARKER_VERSION: u32 = 1;

/// Repository-owned settings accepted from `.cowshed.toml`.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct CowshedConfig {
    substrate: Option<SubstrateConfig>,
    /// `[sandbox] deny`: workspace-relative paths no job may read or write. Trusted only from
    /// main's checkout, which the operator owns; a workspace's copy is the agent's to edit.
    sandbox_deny: Vec<PathBuf>,
    /// `[caches] home`: HOME-relative cache directories the repository's own tooling places,
    /// shared into every sandbox of the project. Trusted only from main's checkout, exactly like
    /// `[sandbox] deny`.
    caches_home: Vec<PathBuf>,
    capabilities: std::collections::BTreeMap<
        crate::capabilities::CapabilityId,
        crate::capabilities::CapabilityOverride,
    >,
    /// `[build] capacity`: the capacity of the build volumes this project creates from nothing
    /// (16_build_volumes.md, "Substrate"); a clone and a seed inherit their source's instead.
    build_capacity: Option<cowshed_apfs::image::ImageCapacity>,
    /// `[build] state`: build state the repository declares for tools no capability detects
    /// (16_build_volumes.md, "Declared build state"), sorted, no spelling inside another.
    build_state: Vec<crate::capabilities::DeclaredState>,
    /// `[nx] daemon_idle`: how long a shed goes unused before its supervisor stops the Nx daemon
    /// it keeps (04_sandbox.md, "The Nx daemon stays on").
    nx_daemon_idle: Option<crate::runtime::supervisor::NxDaemonIdle>,
    /// `[nx] remote_cache`: whether cowshed owns stock Nx remote-cache wiring (`builtin`, default)
    /// or defers to an externally configured remote cache (`external`). Trusted only from main.
    nx_remote_cache: NxRemoteCacheMode,
    /// [nx] daemon: whether cowshed keeps a stock Nx daemon alive inside sheds (builtin, default)
    /// or defers to an external task runner (external). Trusted only from main.
    nx_daemon_mode: NxDaemonMode,
    /// `[land]`: the declared land route (02_workspaces.md "A declared land"). Trusted only from
    /// main's checkout, like `[sandbox] deny`: a gate the landing workspace could name would gate
    /// nothing.
    land: Option<crate::declared_land::LandDeclaration>,
    /// `[doc]`: what `cowshed doc-commit` may commit (02_workspaces.md "`cowshed doc-commit`");
    /// declared only beside `[land]`, whose turn names its ref turn.
    doc: Option<crate::declared_land::DocDeclaration>,
    /// `[scratch]`: host-side provider command supplying an exec host's scratch directory
    /// (04_sandbox.md, 06_cli.md). Trusted only from main's checkout, like `[land]` and `[doc]`.
    scratch: Option<ScratchDeclaration>,
    /// `[gateway.services.<name>]`: trusted host loopback HTTP/WebSocket services proxied by the
    /// workspace gateway at `/svc/<name>` with optional host-side bearer token injection.
    /// Trusted only from main's checkout.
    host_services: Vec<HostServiceConfig>,
}

impl CowshedConfig {
    pub fn substrate(&self) -> Option<&SubstrateConfig> {
        self.substrate.as_ref()
    }

    pub fn sandbox_deny(&self) -> &[PathBuf] {
        &self.sandbox_deny
    }

    pub fn caches_home(&self) -> &[PathBuf] {
        &self.caches_home
    }

    pub fn capabilities(
        &self,
    ) -> &std::collections::BTreeMap<
        crate::capabilities::CapabilityId,
        crate::capabilities::CapabilityOverride,
    > {
        &self.capabilities
    }

    /// The capacity a build volume created from nothing gets: `[build] capacity`, else
    /// [`crate::build_volume::DEFAULT_BUILD_VOLUME_CAPACITY`].
    pub fn build_capacity(&self) -> cowshed_apfs::image::ImageCapacity {
        self.build_capacity
            .unwrap_or(crate::build_volume::DEFAULT_BUILD_VOLUME_CAPACITY)
    }

    /// The entries `[build] state` declares; empty without it. Patterns are expanded against the
    /// checkout at discovery.
    pub fn build_state(&self) -> &[crate::capabilities::DeclaredState] {
        &self.build_state
    }

    /// How long a shed goes unused before its supervisor stops its Nx daemon: `[nx] daemon_idle`,
    /// else [`crate::runtime::supervisor::NxDaemonIdle::DEFAULT`].
    pub fn nx_daemon_idle(&self) -> crate::runtime::supervisor::NxDaemonIdle {
        self.nx_daemon_idle
            .unwrap_or(crate::runtime::supervisor::NxDaemonIdle::DEFAULT)
    }

    /// Whether cowshed owns stock Nx's remote-cache wiring: `[nx] remote_cache`, else
    /// [`NxRemoteCacheMode::Builtin`].
    pub fn nx_remote_cache(&self) -> NxRemoteCacheMode {
        self.nx_remote_cache
    }

    /// Whether cowshed keeps a stock Nx daemon inside sheds: [nx] daemon, else
    /// [NxDaemonMode::Builtin].
    pub fn nx_daemon_mode(&self) -> NxDaemonMode {
        self.nx_daemon_mode
    }

    /// The declared land route, `None` for a repository whose lands are the primitive.
    pub fn land(&self) -> Option<&crate::declared_land::LandDeclaration> {
        self.land.as_ref()
    }

    /// The declared doc lane, `None` for a repository that declares none.
    pub fn doc(&self) -> Option<&crate::declared_land::DocDeclaration> {
        self.doc.as_ref()
    }

    /// The declared scratch provider, `None` for a repository that declares none.
    pub fn scratch(&self) -> Option<&ScratchDeclaration> {
        self.scratch.as_ref()
    }

    /// `[gateway.services.<name>]`: trusted host loopback services declared by main's `.cowshed.toml`.
    pub fn host_services(&self) -> &[HostServiceConfig] {
        &self.host_services
    }
}

/// One `[gateway.services.<name>]` entry from main's `.cowshed.toml`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HostServiceConfig {
    name: String,
    upstream_port: u16,
    bearer_token_file: Option<PathBuf>,
    env: std::collections::BTreeMap<String, String>,
}

impl HostServiceConfig {
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn upstream_port(&self) -> u16 {
        self.upstream_port
    }

    pub fn bearer_token_file(&self) -> Option<&Path> {
        self.bearer_token_file.as_deref()
    }

    pub fn env(&self) -> &std::collections::BTreeMap<String, String> {
        &self.env
    }

    pub fn to_gateway_route(
        &self,
    ) -> std::result::Result<
        cowshed_gateway_types::HostServiceRoute,
        cowshed_gateway_types::PolicyError,
    > {
        cowshed_gateway_types::HostServiceRoute::loopback(
            self.name.clone(),
            self.upstream_port,
            self.bearer_token_file.clone(),
        )
    }
}

/// `[scratch]`: a project-declared host command supplying a scratch directory per exec host and
/// per sandboxed one-shot child (04_sandbox.md, 06_cli.md). Read from main's checkout alone.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScratchDeclaration {
    provider: Vec<String>,
}

impl ScratchDeclaration {
    /// The literal argv of the provider command; never empty and never contains `{…}` slots.
    pub fn provider(&self) -> &[String] {
        &self.provider
    }
}

/// `[nx] remote_cache`: whether cowshed owns stock Nx's remote-cache wiring (`builtin`, default)
/// or defers to an externally configured remote cache (`external`).
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum NxRemoteCacheMode {
    #[default]
    Builtin,
    External,
}

/// [nx] daemon: whether cowshed keeps a stock Nx daemon inside sheds (builtin, default)
/// or defers to an external task runner (external).
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum NxDaemonMode {
    #[default]
    Builtin,
    External,
}
/// `[substrate] kind = "zfs"`: the dataset whose `cowshed` child is the host's root dataset.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SubstrateConfig {
    parent: String,
}

impl SubstrateConfig {
    /// The root's parent: the pool, or any dataset in it (`<parent>/cowshed` is the root).
    pub fn parent(&self) -> &str {
        &self.parent
    }

    /// The declaration naming `root`, `<parent>/cowshed`, by its parent.
    #[cfg(target_os = "linux")]
    pub(crate) fn of_root(root: &cowshed_helper::name::Root) -> Self {
        let name = root.dataset().as_str();
        let parent = name
            .strip_suffix(cowshed_helper::name::ROOT_COMPONENT)
            .and_then(|parent| parent.strip_suffix('/'))
            .expect("a root is named <parent>/cowshed");
        Self {
            parent: parent.to_owned(),
        }
    }
}

/// `.cowshed.toml` as TOML spells it: every section and key cowshed reads, and nothing else. The
/// TOML parser refuses a duplicated key or table and serde an unknown one, so a setting cannot
/// silently change project detection; the spans locate each value for the validation in
/// [`parse_cowshed_config`].
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfigFile {
    substrate: Option<SubstrateSection>,
    sandbox: Option<SandboxSection>,
    build: Option<BuildSection>,
    caches: Option<CachesSection>,
    nx: Option<NxSection>,
    land: Option<LandSection>,
    doc: Option<DocSection>,
    scratch: Option<ScratchSection>,
    gateway: Option<GatewaySection>,
    #[serde(default)]
    capabilities: BTreeMap<CapabilityId, CapabilitySection>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GatewaySection {
    #[serde(default)]
    services: BTreeMap<String, HostServiceSection>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HostServiceSection {
    upstream: Spanned<String>,
    bearer_token_file: Option<Spanned<String>>,
    #[serde(default)]
    env: BTreeMap<String, Spanned<String>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ScratchSection {
    provider: Spanned<Vec<String>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LandSection {
    turn: Spanned<String>,
    gate: Option<Spanned<Vec<String>>>,
    gate_sandbox: Option<Spanned<Vec<String>>>,
    gate_host: Option<Spanned<Vec<String>>>,
    push: Option<Spanned<String>>,
    #[serde(default)]
    after: Vec<Spanned<Vec<String>>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DocSection {
    paths: Vec<Spanned<String>>,
    check: Option<Spanned<Vec<String>>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NxSection {
    daemon_idle: Option<Spanned<String>>,
    remote_cache: Option<NxRemoteCacheMode>,
    daemon: Option<NxDaemonMode>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SubstrateSection {
    kind: ExplicitSubstrate,
    parent: Spanned<String>,
}

/// `[substrate] kind`: only an explicit ZFS root overrides the filesystem evidence.
#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum ExplicitSubstrate {
    Zfs,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SandboxSection {
    deny: Vec<Spanned<String>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BuildSection {
    capacity: Option<Spanned<String>>,
    state: Option<Vec<Spanned<String>>>,
    /// `[build] keep`: the `[build] state` entries that hold work, kept intact when a refresh
    /// finds a real directory at their path; every other declared path is a cache it discards.
    keep: Option<Vec<Spanned<String>>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CachesSection {
    home: Vec<Spanned<String>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CapabilitySection {
    #[serde(default)]
    disabled: bool,
    directory: Option<Spanned<String>>,
}

/// Parse repository-owned storage, sandbox deny, build volume capacity and declared state,
/// repository cache, the Nx daemon idle bound and convention-only capability overrides. Unknown or duplicated settings fail
/// rather than silently changing project detection.
pub fn parse_cowshed_config(input: &str) -> Result<CowshedConfig, ConfigError> {
    let file: ConfigFile = toml::from_str(input).map_err(|error| ConfigError::Malformed {
        line: error.span().map(|span| line_at(input, span.start)),
        message: error.message().to_owned(),
    })?;
    let substrate = match file.substrate {
        Some(SubstrateSection {
            kind: ExplicitSubstrate::Zfs,
            parent,
        }) => {
            let parent = parent.into_inner();
            validate_dataset_name(&parent).map_err(ConfigError::InvalidParent)?;
            Some(SubstrateConfig { parent })
        }
        None => None,
    };
    let sandbox_deny = match file.sandbox {
        Some(section) => relative_paths(input, section.deny, "sandbox", "deny", "workspace")?,
        None => Vec::new(),
    };
    let caches_home = match file.caches {
        Some(section) => relative_paths(input, section.home, "caches", "home", "HOME")?,
        None => Vec::new(),
    };
    let (build_capacity, build_state) = match file.build {
        None => (None, Vec::new()),
        Some(BuildSection {
            capacity: None,
            state: None,
            keep: None,
        }) => return Err(ConfigError::EmptySection("build")),
        Some(BuildSection {
            capacity,
            state,
            keep,
        }) => (
            capacity
                .map(|capacity| {
                    cowshed_apfs::image::ImageCapacity::parse(capacity.get_ref()).map_err(
                        |reason| ConfigError::InvalidBuildCapacity {
                            line: line_of(input, &capacity),
                            reason,
                        },
                    )
                })
                .transpose()?,
            build_keep(
                input,
                match state {
                    Some(entries) => build_state(input, entries)?,
                    None => Vec::new(),
                },
                keep.unwrap_or_default(),
            )?,
        ),
    };
    let (nx_daemon_idle, nx_remote_cache, nx_daemon_mode) = match file.nx {
        None => (None, NxRemoteCacheMode::Builtin, NxDaemonMode::Builtin),
        Some(NxSection {
            daemon_idle: None,
            remote_cache: None,
            daemon: None,
        }) => return Err(ConfigError::EmptySection("nx")),
        Some(NxSection {
            daemon_idle,
            remote_cache,
            daemon,
        }) => (
            daemon_idle
                .map(|daemon_idle| {
                    nx_daemon_idle(daemon_idle.get_ref()).ok_or_else(|| {
                        ConfigError::InvalidNxDaemonIdle {
                            line: line_of(input, &daemon_idle),
                            value: daemon_idle.get_ref().clone(),
                        }
                    })
                })
                .transpose()?,
            remote_cache.unwrap_or_default(),
            daemon.unwrap_or_default(),
        ),
    };

    let capabilities =
        file.capabilities
            .into_iter()
            .map(|(id, section)| {
                let directory = section
                    .directory
                    .map(|directory| {
                        crate::capabilities::validate_override_directory(directory.get_ref())
                            .map_err(|reason| ConfigError::InvalidCapabilityDirectory {
                                section: id.section_name(),
                                line: line_of(input, &directory),
                                reason,
                            })
                    })
                    .transpose()?;
                Ok((
                    id,
                    CapabilityOverride {
                        disabled: section.disabled,
                        directory,
                    },
                ))
            })
            .collect::<Result<_, ConfigError>>()?;
    let land = file
        .land
        .map(|section| land_declaration(input, section))
        .transpose()?;
    let doc = file
        .doc
        .map(|section| doc_declaration(input, section))
        .transpose()?;
    if doc.is_some() && land.is_none() {
        return Err(ConfigError::DocWithoutLand);
    }
    let scratch = file
        .scratch
        .map(|section| scratch_declaration(input, section))
        .transpose()?;
    let host_services = match file.gateway {
        None => Vec::new(),
        Some(section) => host_services_declaration(input, section)?,
    };
    Ok(CowshedConfig {
        substrate,
        sandbox_deny,
        caches_home,
        capabilities,
        build_capacity,
        build_state,
        nx_daemon_idle,

        nx_remote_cache,
        nx_daemon_mode,
        land,
        doc,
        scratch,
        host_services,
    })
}

fn parse_loopback_http_port(raw: &str) -> std::result::Result<u16, String> {
    let rest = raw
        .strip_prefix("http://127.0.0.1:")
        .ok_or_else(|| "upstream must be http://127.0.0.1:<port>".to_owned())?;
    if rest.is_empty() || !rest.bytes().all(|b| b.is_ascii_digit()) {
        return Err("upstream must be http://127.0.0.1:<port> with no path or suffix".to_owned());
    }
    let port: u16 = rest
        .parse()
        .map_err(|_| "upstream port must be an integer 1..=65535".to_owned())?;
    if port == 0 {
        return Err("upstream port must be non-zero".to_owned());
    }
    Ok(port)
}

fn is_valid_env_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn host_services_declaration(
    input: &str,
    section: GatewaySection,
) -> Result<Vec<HostServiceConfig>, ConfigError> {
    if section.services.is_empty() {
        return Err(ConfigError::EmptySection("gateway"));
    }
    let mut out = Vec::with_capacity(section.services.len());
    for (name, svc) in section.services {
        let upstream_line = line_of(input, &svc.upstream);
        if !cowshed_gateway_types::is_valid_host_service_name(&name) {
            return Err(ConfigError::InvalidDeclaration {
                section: "gateway",
                key: "services",
                line: upstream_line,
                reason: format!(
                    "service name {name:?} must be 1..=32 lowercase letters, digits, '-' or '_' and not reserved"
                ),
            });
        }
        let upstream_port = parse_loopback_http_port(svc.upstream.get_ref()).map_err(|reason| {
            ConfigError::InvalidDeclaration {
                section: "gateway",
                key: "upstream",
                line: upstream_line,
                reason,
            }
        })?;
        let bearer_token_file = svc
            .bearer_token_file
            .map(|entry| {
                let line = line_of(input, &entry);
                let raw = entry.into_inner();
                let path = PathBuf::from(&raw);
                if raw.is_empty()
                    || raw.contains('\0')
                    || !path.is_absolute()
                    || path
                        .components()
                        .any(|c| matches!(c, Component::ParentDir | Component::CurDir))
                {
                    return Err(ConfigError::InvalidDeclaration {
                        section: "gateway",
                        key: "bearer_token_file",
                        line,
                        reason: "bearer_token_file must be a canonical absolute path".to_owned(),
                    });
                }
                Ok(path)
            })
            .transpose()?;
        let mut env = BTreeMap::new();
        for (var, val_spanned) in svc.env {
            let line = line_of(input, &val_spanned);
            if !is_valid_env_name(&var) {
                return Err(ConfigError::InvalidDeclaration {
                    section: "gateway",
                    key: "env",
                    line,
                    reason: format!("environment variable name {var:?} is invalid"),
                });
            }
            let val = val_spanned.into_inner();
            if val.is_empty() || val.contains(['\0', '\n', '\r']) {
                return Err(ConfigError::InvalidDeclaration {
                    section: "gateway",
                    key: "env",
                    line,
                    reason: format!(
                        "environment value for {var:?} must be a single non-empty line"
                    ),
                });
            }
            env.insert(var, val);
        }
        out.push(HostServiceConfig {
            name,
            upstream_port,
            bearer_token_file,
            env,
        });
    }
    Ok(out)
}

/// `[scratch]`: a literal provider argv list with at least its program and no `{…}` slots.
fn scratch_declaration(
    input: &str,
    section: ScratchSection,
) -> Result<ScratchDeclaration, ConfigError> {
    let line = line_of(input, &section.provider);
    let invalid = |reason: String| ConfigError::InvalidDeclaration {
        section: "scratch",
        key: "provider",
        line,
        reason,
    };
    let provider = section.provider.into_inner();
    let Some(program) = provider.first() else {
        return Err(invalid("provider needs at least its program".to_owned()));
    };
    if program.is_empty() {
        return Err(invalid("provider program must not be empty".to_owned()));
    }
    for word in &provider {
        if word.contains('\0') {
            return Err(invalid("provider words must not contain NUL".to_owned()));
        }
        if word.len() > 2 && word.starts_with('{') && word.ends_with('}') {
            return Err(invalid(format!("provider takes no slots, found {word:?}")));
        }
    }
    Ok(ScratchDeclaration { provider })
}

/// `[land]`: a turn whose ref turn is a queue too, a gate and after commands whose programs are
/// literal and whose slots are their own, and a remote that is a git remote name.
fn land_declaration(
    input: &str,
    section: LandSection,
) -> Result<crate::declared_land::LandDeclaration, ConfigError> {
    use crate::declared_land::{AfterCommand, GateCommand, LandDeclaration, RemoteName};
    let invalid =
        |key: &'static str, line: usize, reason: String| ConfigError::InvalidDeclaration {
            section: "land",
            key,
            line,
            reason,
        };
    if let Some(gate) = &section.gate
        && (section.gate_sandbox.is_some() || section.gate_host.is_some())
    {
        return Err(invalid(
            "gate",
            line_of(input, gate),
            "cannot combine `gate` with `gate_sandbox` or `gate_host`".to_owned(),
        ));
    }
    if section.gate.is_none() && section.gate_sandbox.is_none() && section.gate_host.is_none() {
        return Err(invalid(
            "gate",
            line_of(input, &section.turn),
            "declare `gate`, or at least one of `gate_sandbox` and `gate_host`".to_owned(),
        ));
    }
    let gate = section
        .gate
        .as_ref()
        .map(|gate| {
            GateCommand::parse(gate.get_ref().clone())
                .map_err(|error| invalid("gate", line_of(input, gate), error.to_string()))
        })
        .transpose()?;
    let gate_sandbox = section
        .gate_sandbox
        .as_ref()
        .map(|gate| {
            GateCommand::parse(gate.get_ref().clone())
                .map_err(|error| invalid("gate_sandbox", line_of(input, gate), error.to_string()))
        })
        .transpose()?;
    let gate_host = section
        .gate_host
        .as_ref()
        .map(|gate| {
            GateCommand::parse(gate.get_ref().clone())
                .map_err(|error| invalid("gate_host", line_of(input, gate), error.to_string()))
        })
        .transpose()?;
    let push = section
        .push
        .map(|push| {
            RemoteName::parse(push.get_ref().clone()).map_err(|name| {
                invalid(
                    "push",
                    line_of(input, &push),
                    format!("{name:?} is not a git remote name"),
                )
            })
        })
        .transpose()?;
    let after = section
        .after
        .iter()
        .map(|command| {
            AfterCommand::parse(command.get_ref().clone())
                .map_err(|error| invalid("after", line_of(input, command), error.to_string()))
        })
        .collect::<Result<_, _>>()?;
    match gate {
        Some(gate) => LandDeclaration::new(section.turn.get_ref(), gate, push, after),
        None => LandDeclaration::with_exec_gates(
            section.turn.get_ref(),
            gate_sandbox,
            gate_host,
            push,
            after,
        ),
    }
    .map_err(|error| invalid("turn", line_of(input, &section.turn), error.to_string()))
}

/// `[doc]`: at least one repository-relative pattern, and a check whose program is named.
fn doc_declaration(
    input: &str,
    section: DocSection,
) -> Result<crate::declared_land::DocDeclaration, ConfigError> {
    use crate::declared_land::{DocDeclaration, DocPattern};
    let invalid =
        |key: &'static str, line: usize, reason: String| ConfigError::InvalidDeclaration {
            section: "doc",
            key,
            line,
            reason,
        };
    if section.paths.is_empty() {
        return Err(ConfigError::EmptySection("doc"));
    }
    let paths = section
        .paths
        .iter()
        .map(|pattern| {
            DocPattern::parse(pattern.get_ref().clone()).map_err(|value| {
                invalid(
                    "paths",
                    line_of(input, pattern),
                    format!("{value:?} must be a non-empty repository-relative pattern"),
                )
            })
        })
        .collect::<Result<_, _>>()?;
    let check = section
        .check
        .map(|check| {
            if check.get_ref().is_empty() {
                return Err(invalid(
                    "check",
                    line_of(input, &check),
                    "a check needs at least its program".to_owned(),
                ));
            }
            Ok(check.into_inner())
        })
        .transpose()?;
    Ok(DocDeclaration { paths, check })
}

/// `[nx] daemon_idle`: a whole number of seconds, minutes or hours above zero (`"90s"`, `"5m"`,
/// `"1h"`); `None` for anything else.
fn nx_daemon_idle(text: &str) -> Option<crate::runtime::supervisor::NxDaemonIdle> {
    let (count, seconds) = [('s', 1), ('m', 60), ('h', 60 * 60)]
        .into_iter()
        .find_map(|(unit, seconds)| Some((text.strip_suffix(unit)?, seconds)))?;
    if count.is_empty() || !count.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let seconds = count.parse::<u64>().ok()?.checked_mul(seconds)?;
    crate::runtime::supervisor::NxDaemonIdle::new(std::time::Duration::from_secs(seconds))
}

/// Main's `.cowshed.toml`, the only copy whose `[sandbox]` and `[caches]` sections are trusted:
/// main's checkout is the operator's, while a workspace's copy is the agent's to edit. A missing
/// file declares nothing; an unreadable or invalid one refuses rather than drop a deny or a cache.
pub fn main_cowshed_config(main_mount: &Path) -> crate::Result<CowshedConfig> {
    let path = main_mount.join(".cowshed.toml");
    let input = match std::fs::read_to_string(&path) {
        Ok(input) => input,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(CowshedConfig::default());
        }
        Err(error) => {
            return Err(crate::CowshedError::environment_missing(
                format!("cannot read {}: {error}", path.display()),
                "make main's .cowshed.toml readable, then retry",
            ));
        }
    };
    parse_cowshed_config(&input).map_err(|error| {
        crate::CowshedError::usage(
            format!("invalid {}: {error}", path.display()),
            "fix main's .cowshed.toml, then retry",
        )
    })
}

/// The 1-based line `value` starts on in `input`.
fn line_of<T>(input: &str, value: &Spanned<T>) -> usize {
    line_at(input, value.span().start)
}

/// The 1-based line of byte `offset` in `input`.
fn line_at(input: &str, offset: usize) -> usize {
    input
        .bytes()
        .take(offset)
        .filter(|&byte| byte == b'\n')
        .count()
        + 1
}

/// `[sandbox] deny` and `[caches] home`: paths, each relative to `base` (the workspace, or HOME)
/// and a non-empty path of plain components — no root, no `.` or `..` — sorted and deduplicated.
fn relative_paths(
    input: &str,
    entries: Vec<Spanned<String>>,
    section: &'static str,
    key: &'static str,
    base: &'static str,
) -> Result<Vec<PathBuf>, ConfigError> {
    let mut paths = entries
        .into_iter()
        .map(|entry| {
            let line = line_of(input, &entry);
            let path = entry.into_inner();
            let relative = Path::new(&path);
            if path.is_empty()
                || relative
                    .components()
                    .any(|component| !matches!(component, Component::Normal(_)))
            {
                return Err(ConfigError::InvalidRelativePath {
                    section,
                    key,
                    base,
                    line,
                    path,
                });
            }
            Ok(relative.components().collect::<PathBuf>())
        })
        .collect::<Result<Vec<_>, _>>()?;
    paths.sort();
    paths.dedup();
    Ok(paths)
}

/// `[build] state`: checkout-relative paths or patterns, each a [`DeclaredState`], sorted and
/// deduplicated, no spelling inside another: one inside another would link state through state.
/// A pattern's expansion is checked again at discovery, where its matches are known.
fn build_state(
    input: &str,
    entries: Vec<Spanned<String>>,
) -> Result<Vec<DeclaredState>, ConfigError> {
    let mut state = entries
        .into_iter()
        .map(|entry| {
            let line = line_of(input, &entry);
            let path = entry.into_inner();
            DeclaredState::parse(&path)
                .map(|declared| (declared, line))
                .map_err(|reason| ConfigError::InvalidBuildState { line, path, reason })
        })
        .collect::<Result<Vec<_>, _>>()?;
    // Sorting by (entry, line) keeps a repeated entry's first line.
    state.sort();
    state.dedup_by(|later, earlier| later.0 == earlier.0);
    let spellings: Vec<(PathBuf, usize)> = state
        .iter()
        .map(|(entry, line)| (entry.spelling(), *line))
        .collect();
    for (index, (outer, _)) in spellings.iter().enumerate() {
        if let Some((inner, line)) = spellings
            .iter()
            .enumerate()
            .find(|(other, (inner, _))| *other != index && inner.starts_with(outer))
            .map(|(_, inner)| inner)
        {
            return Err(ConfigError::OverlappingBuildState {
                line: *line,
                outer: outer.clone(),
                inner: inner.clone(),
            });
        }
    }
    Ok(state.into_iter().map(|(entry, _)| entry).collect())
}

/// `[build] keep`: mark each named `[build] state` entry kept. An entry names one state entry by
/// its spelling, so a keep that matches none is refused rather than whitelisting nothing.
fn build_keep(
    input: &str,
    mut state: Vec<DeclaredState>,
    keep: Vec<Spanned<String>>,
) -> Result<Vec<DeclaredState>, ConfigError> {
    for entry in keep {
        let line = line_of(input, &entry);
        let path = entry.into_inner();
        let Some(index) = state
            .iter()
            .position(|declared| declared.spelling() == Path::new(&path))
        else {
            return Err(ConfigError::KeepNotDeclared { line, path });
        };
        state[index] = state[index].clone().kept();
    }
    Ok(state)
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum ConfigError {
    /// Not TOML, or TOML that is not a `.cowshed.toml`: a syntax error, a duplicated or unknown
    /// section or key, a missing key, or a value of the wrong type. `message` is the TOML
    /// reader's own, which names what it expected.
    #[error(
        "malformed configuration{}: {message}",
        line.map_or_else(String::new, |line| format!(" at line {line}"))
    )]
    Malformed {
        line: Option<usize>,
        message: String,
    },
    #[error(
        "[{section}] {key} entry {path:?} at line {line} must be a non-empty {base}-relative path without `.` or `..`"
    )]
    InvalidRelativePath {
        section: &'static str,
        key: &'static str,
        base: &'static str,
        line: usize,
        path: String,
    },
    #[error("[{section}] directory at line {line}: {reason}")]
    InvalidCapabilityDirectory {
        section: &'static str,
        line: usize,
        reason: &'static str,
    },
    #[error("[build] capacity at line {line}: {reason}")]
    InvalidBuildCapacity {
        line: usize,
        reason: cowshed_apfs::image::ImageCapacityError,
    },
    #[error("[build] state entry {path:?} at line {line} {reason}")]
    InvalidBuildState {
        line: usize,
        path: String,
        reason: &'static str,
    },
    #[error(
        "[build] state at line {line} declares {} inside {}; declare only the outer path",
        inner.display(),
        outer.display()
    )]
    OverlappingBuildState {
        line: usize,
        outer: PathBuf,
        inner: PathBuf,
    },
    #[error(
        "[build] keep entry {path:?} at line {line} is not a [build] state entry; keep names declared state as [build] state spells it"
    )]
    KeepNotDeclared { line: usize, path: String },
    #[error(
        "[nx] daemon_idle {value:?} at line {line} must be a whole number of seconds, minutes or hours above zero, such as \"5m\""
    )]
    InvalidNxDaemonIdle { line: usize, value: String },
    #[error("the [{0}] section sets nothing")]
    EmptySection(&'static str),
    #[error("[{section}] {key} at line {line}: {reason}")]
    InvalidDeclaration {
        section: &'static str,
        key: &'static str,
        line: usize,
        reason: String,
    },
    #[error("[doc] needs [land]: a doc commit holds the ref turn of the land turn [land] names")]
    DocWithoutLand,
    #[error("invalid ZFS parent dataset: {0}")]
    InvalidParent(DatasetNameError),
}

/// The ZFS dataset a path lies in, and the cowshed root that serves the caller from it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DelegatedZfsDataset {
    dataset: String,
    root_parent: Option<String>,
}

impl DelegatedZfsDataset {
    /// `dataset` contains the path. `root_parent` is the nearest of `dataset` and its ancestors
    /// whose `cowshed` child carries the caller's `cowshed:owner`, when one does: the gatherer
    /// asks for those exact names and never lists a pool.
    pub fn new(
        dataset: impl Into<String>,
        root_parent: Option<String>,
    ) -> Result<Self, DatasetNameError> {
        let dataset = dataset.into();
        validate_dataset_name(&dataset)?;
        if let Some(parent) = &root_parent {
            validate_dataset_name(parent)?;
            let contains = dataset == *parent
                || dataset
                    .strip_prefix(parent.as_str())
                    .is_some_and(|rest| rest.starts_with('/'));
            if !contains {
                return Err(DatasetNameError::InvalidDataset(parent.clone()));
            }
        }
        Ok(Self {
            dataset,
            root_parent,
        })
    }

    pub fn dataset(&self) -> &str {
        &self.dataset
    }

    /// The parent of the cowshed root that serves the caller here, if any.
    pub fn root_parent(&self) -> Option<&str> {
        self.root_parent.as_deref()
    }
}

/// Filesystem evidence gathered for the selection anchor. Gathering it is a platform concern;
/// selection itself remains pure.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StatFsEvidence {
    Apfs {
        mount_source: PathBuf,
        container: Option<String>,
    },
    Zfs {
        containing_dataset: Option<DelegatedZfsDataset>,
    },
    Other {
        fs_type: String,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SelectionEvidence {
    ApfsStatFs {
        mount_source: PathBuf,
        container: String,
    },
    DelegatedContainingDataset {
        dataset: String,
        parent: String,
    },
    ExplicitConfig {
        parent: String,
    },
    /// Neither an APFS container nor a ZFS root that names the caller: the store is a directory
    /// tree of the filesystem that holds it.
    DirectoryStatFs {
        fs_type: String,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SelectedSubstrate {
    Apfs {
        container: String,
        evidence: SelectionEvidence,
    },
    Zfs {
        /// The parent of the root dataset, `<parent>/cowshed`.
        parent: String,
        evidence: Vec<SelectionEvidence>,
    },
    Directory {
        evidence: SelectionEvidence,
    },
}

impl SelectedSubstrate {
    pub fn kind(&self) -> SubstrateKind {
        match self {
            Self::Apfs { .. } => SubstrateKind::Apfs,
            Self::Zfs { .. } => SubstrateKind::Zfs,
            Self::Directory { .. } => SubstrateKind::Directory,
        }
    }

    pub fn evidence(&self) -> &[SelectionEvidence] {
        match self {
            Self::Apfs { evidence, .. } | Self::Directory { evidence } => {
                std::slice::from_ref(evidence)
            }
            Self::Zfs { evidence, .. } => evidence,
        }
    }
}

/// Deterministically select from supplied evidence. This function performs no discovery and has no
/// API through which it could scan APFS containers or ZFS pools.
///
/// An explicit `[substrate]` names the ZFS root's parent and wins, unless the anchor already lies
/// under another root that serves the caller. Without one, an APFS anchor selects its container,
/// a ZFS anchor selects the root that serves the caller from its dataset chain, and every other
/// anchor selects the directory store, which any filesystem can hold.
pub fn select_substrate(
    statfs: StatFsEvidence,
    configured: Option<&SubstrateConfig>,
) -> Result<SelectedSubstrate, SelectionError> {
    if let Some(configured) = configured {
        let parent = configured.parent().to_owned();
        let mut evidence = vec![SelectionEvidence::ExplicitConfig {
            parent: parent.clone(),
        }];
        if let StatFsEvidence::Zfs {
            containing_dataset: Some(dataset),
        } = &statfs
            && let Some(containing) = dataset.root_parent()
        {
            if containing != parent {
                return Err(SelectionError::AmbiguousParents {
                    configured: parent,
                    containing: containing.to_owned(),
                });
            }
            evidence.insert(
                0,
                SelectionEvidence::DelegatedContainingDataset {
                    dataset: dataset.dataset().to_owned(),
                    parent: containing.to_owned(),
                },
            );
        }
        return Ok(SelectedSubstrate::Zfs { parent, evidence });
    }

    match statfs {
        StatFsEvidence::Apfs {
            mount_source,
            container: Some(container),
        } if !container.trim().is_empty() => Ok(SelectedSubstrate::Apfs {
            evidence: SelectionEvidence::ApfsStatFs {
                mount_source,
                container: container.clone(),
            },
            container,
        }),
        StatFsEvidence::Apfs { .. } => Err(SelectionError::MissingApfsContainer),
        StatFsEvidence::Zfs { containing_dataset } => {
            let serving = containing_dataset
                .as_ref()
                .and_then(|dataset| Some((dataset.dataset(), dataset.root_parent()?)));
            Ok(match serving {
                Some((dataset, parent)) => SelectedSubstrate::Zfs {
                    evidence: vec![SelectionEvidence::DelegatedContainingDataset {
                        dataset: dataset.to_owned(),
                        parent: parent.to_owned(),
                    }],
                    parent: parent.to_owned(),
                },
                None => SelectedSubstrate::Directory {
                    evidence: SelectionEvidence::DirectoryStatFs {
                        fs_type: "zfs".to_owned(),
                    },
                },
            })
        }
        StatFsEvidence::Other { fs_type } => Ok(SelectedSubstrate::Directory {
            evidence: SelectionEvidence::DirectoryStatFs { fs_type },
        }),
    }
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum SelectionError {
    #[error("APFS statfs evidence did not identify its container")]
    MissingApfsContainer,
    #[error(
        "configured ZFS parent {configured:?} conflicts with {containing:?}, whose cowshed root already serves this user here"
    )]
    AmbiguousParents {
        configured: String,
        containing: String,
    },
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum DatasetNameError {
    #[error("pool names must be one non-empty component without whitespace or traversal")]
    InvalidPool,
    #[error(
        "invalid dataset {0:?}: a dataset is <pool>[/<component>…] of ASCII letters, digits and `._:-`"
    )]
    InvalidDataset(String),
}

fn validate_pool_name(pool: &str) -> Result<(), DatasetNameError> {
    let mut chars = pool.chars();
    let first = chars.next().ok_or(DatasetNameError::InvalidPool)?;
    if first.is_ascii_digit()
        || !matches!(first, 'A'..='Z' | 'a'..='z' | '_')
        || !chars.all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '.' | ':'))
    {
        return Err(DatasetNameError::InvalidPool);
    }
    Ok(())
}

/// A pool, or a dataset in one, as the helper will accept it: the pool's own grammar for the
/// first component, the helper's ([`cowshed_helper::name::Dataset`]) for the whole name, so a
/// name selection accepts is one every helper verb accepts below it.
fn validate_dataset_name(dataset: &str) -> Result<(), DatasetNameError> {
    validate_pool_name(dataset.split('/').next().unwrap_or_default())?;
    cowshed_helper::name::Dataset::parse(dataset)
        .map(|_| ())
        .map_err(|_| DatasetNameError::InvalidDataset(dataset.to_owned()))
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum SubstrateKind {
    Apfs,
    Zfs,
    /// A store of real directories on whatever filesystem holds it: no volume, no dataset, no
    /// clone. Its marker says so, so nothing reads a directory store as either of the others.
    Directory,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum VolumeRole {
    Store,
    Caches,
    Projects,
    /// The dedicated build-cache volume (01a_apfs.md, "Dedicated build-cache volume").
    #[serde(rename = "build-cache")]
    BuildCache,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct VolumeMarker {
    version: u32,
    role: VolumeRole,
    substrate: SubstrateKind,
}

impl VolumeMarker {
    pub fn new(role: VolumeRole, substrate: SubstrateKind) -> Self {
        Self {
            version: marker_version(role),
            role,
            substrate,
        }
    }

    /// Is this marker at its role's current version? A store marker at an older one is a store
    /// `cowshed setup` has yet to migrate ([`mark_project_owners`]).
    pub fn is_current(&self) -> bool {
        self.version == marker_version(self.role)
    }

    pub fn role(&self) -> VolumeRole {
        self.role
    }

    pub fn substrate(&self) -> SubstrateKind {
        self.substrate
    }

    pub fn to_json(&self) -> Result<Vec<u8>, MarkerError> {
        let mut bytes = serde_json::to_vec_pretty(self).map_err(MarkerError::Encode)?;
        bytes.push(b'\n');
        Ok(bytes)
    }

    /// Reads a marker at any version its role has had: setup reads an older store marker to
    /// migrate it, and everything that enumerates the store refuses one ([`OwnerScanError`]).
    pub fn from_json(bytes: &[u8]) -> Result<Self, MarkerError> {
        let marker: Self = serde_json::from_slice(bytes).map_err(MarkerError::Decode)?;
        if !(MARKER_VERSION..=marker_version(marker.role)).contains(&marker.version) {
            return Err(MarkerError::UnsupportedVersion(marker.version));
        }
        Ok(marker)
    }
}

#[derive(Debug, Error)]
pub enum MarkerError {
    #[error("cannot encode volume marker: {0}")]
    Encode(serde_json::Error),
    #[error("cannot decode volume marker: {0}")]
    Decode(serde_json::Error),
    #[error("unsupported volume marker version {0}")]
    UnsupportedVersion(u32),
}

/// Refuse access through a mountpoint unless its authoritative marker is present and exact.
pub fn require_mounted_marker(
    bytes: Option<&[u8]>,
    expected_role: VolumeRole,
    expected_substrate: SubstrateKind,
) -> Result<VolumeMarker, MountGuardError> {
    let bytes = bytes.ok_or(MountGuardError::MissingMarker)?;
    let marker = VolumeMarker::from_json(bytes).map_err(MountGuardError::InvalidMarker)?;
    if marker.role() != expected_role || marker.substrate() != expected_substrate {
        return Err(MountGuardError::WrongMarker {
            expected_role,
            expected_substrate,
            actual: marker,
        });
    }
    Ok(marker)
}

#[derive(Debug, Error)]
pub enum MountGuardError {
    #[error("mountpoint marker is absent; treat the volume or dataset as unmounted")]
    MissingMarker,
    #[error("mountpoint marker is invalid: {0}")]
    InvalidMarker(MarkerError),
    #[error("mountpoint marker identifies the wrong role or substrate")]
    WrongMarker {
        expected_role: VolumeRole,
        expected_substrate: SubstrateKind,
        actual: VolumeMarker,
    },
}

/// A host store and the namespace it belongs to (01_storage.md, "Host namespace"): production's
/// machine-global store, or a test namespace's fixture store. The namespace decides every name
/// minted for the store and its port partition: production allocates from the host partition, a
/// test namespace from the fixture partition, whose detached blocks its store claims.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CanonicalRoots {
    store: Arc<Path>,
    telemetry: PathBuf,
    namespace: HostNamespace,
    ports: PortPartition,
    /// The gateway control socket a release nudges (05_gateway.md, "Deleting released images"):
    /// the host store's gateway, none for a fixture store.
    cleanup: Option<Arc<Path>>,
}

impl CanonicalRoots {
    pub fn global() -> Self {
        let roots = Self::new(
            PathBuf::from(STORE_ROOT),
            HostNamespace::Production,
            PortPartition::Host,
        );
        // Every release of the host store goes to that store's gateway (05_gateway.md, "Deleting
        // released images").
        Self {
            cleanup: Some(Arc::from(roots.control_socket())),
            ..roots
        }
    }

    /// `namespace`'s fixture store at `store`; it holds the claims on its detached blocks for as
    /// long as any handle to it lives, and delivers `memory_pressure` to supervisors opened on it.
    pub fn fixture(
        namespace: TestNamespace,
        store: PathBuf,
        memory_pressure: crate::host_pressure::Source,
    ) -> Self {
        Self::new(
            store,
            HostNamespace::Test(namespace),
            PortPartition::Fixture {
                claims: Arc::default(),
                memory_pressure,
            },
        )
    }

    fn new(store: PathBuf, namespace: HostNamespace, ports: PortPartition) -> Self {
        let telemetry = store.join("telemetry");
        Self {
            store: Arc::from(store),
            telemetry,
            namespace,
            ports,
            cleanup: None,
        }
    }

    pub fn store(&self) -> &Path {
        &self.store
    }

    /// The gateway control socket this store's releases nudge, if any.
    pub fn cleanup(&self) -> Option<&Arc<Path>> {
        self.cleanup.as_ref()
    }

    /// The store root shared, so a project's identity answer names it without copying it.
    pub fn shared_store(&self) -> &Arc<Path> {
        &self.store
    }

    pub fn telemetry(&self) -> &Path {
        &self.telemetry
    }

    /// Whose names this store's objects carry.
    pub fn namespace(&self) -> HostNamespace {
        self.namespace
    }

    /// The holder census of this store: its own leases, and every process for production's or
    /// the namespace owner's tree for a fixture's ([`crate::census::CensusScope`]).
    pub fn census(&self) -> crate::census::CensusScope {
        crate::census::CensusScope::new(self.namespace, Arc::clone(&self.store))
    }

    /// The store's gateway control socket, at its root: short for `sun_path` (01_storage.md).
    pub fn control_socket(&self) -> PathBuf {
        self.store.join(GATEWAY_SOCKET_NAME)
    }

    pub fn port_allocation(&self) -> crate::metadata::PortAllocation {
        match self.ports {
            PortPartition::Host => crate::metadata::PortAllocation::Host,
            PortPartition::Fixture { .. } => crate::metadata::PortAllocation::Fixture,
        }
    }

    /// The kernel claims a fixture store holds on its port blocks; the host store holds none.
    pub fn fixture_port_claims(&self) -> Option<&FixturePortClaims> {
        match &self.ports {
            PortPartition::Host => None,
            PortPartition::Fixture { claims, .. } => Some(claims),
        }
    }

    /// Where supervisors opened on this store receive memory-pressure reports: always the kernel
    /// for production's host store, and the source the fixture injected for a fixture store
    /// (05_gateway.md "Memory pressure", 08_testing.md "Fixtures").
    pub fn memory_pressure(&self) -> crate::host_pressure::Source {
        match &self.ports {
            PortPartition::Host => crate::host_pressure::Source::Kernel,
            PortPartition::Fixture {
                memory_pressure, ..
            } => memory_pressure.clone(),
        }
    }
}

/// The gateway control socket's name at its store's root.
pub const GATEWAY_SOCKET_NAME: &str = "gateway.sock";

/// A store's port allocation partition and fixture-only host handles. Two handles on one
/// partition are equal whatever claims or injected pressure feed each holds: those are the
/// store's runtime handles, not its identity.
#[derive(Clone, Debug)]
enum PortPartition {
    Host,
    Fixture {
        claims: Arc<FixturePortClaims>,
        memory_pressure: crate::host_pressure::Source,
    },
}

impl PartialEq for PortPartition {
    fn eq(&self, other: &Self) -> bool {
        matches!(
            (self, other),
            (Self::Host, Self::Host) | (Self::Fixture { .. }, Self::Fixture { .. })
        )
    }
}

impl Eq for PortPartition {}

/// The kernel claims of a fixture store's detached port blocks (08_testing.md): a listener on a
/// block's first service port, the port every test allocator on the host binds before it takes a
/// block's base. Every fixture store and test gateway shares the fixture partition, and removing
/// a detached workspace's gateway session unbinds its base until the next attach installs it
/// again, so the store claims the block before the removal and lets the claim go once the
/// session holds the base again, or hands it to a reservation of the block. A claim closes with
/// the store's last handle at the latest.
#[derive(Debug, Default)]
pub struct FixturePortClaims {
    held: std::sync::Mutex<BTreeMap<u16, cowshed_os::fork_lock::Fenced<std::net::TcpListener>>>,
}

impl FixturePortClaims {
    /// Claim `port` for the store, unless it already holds it.
    pub fn claim(&self, port: u16) -> std::io::Result<()> {
        let mut held = self.held();
        if let std::collections::btree_map::Entry::Vacant(entry) = held.entry(port) {
            entry.insert(cowshed_os::fork_lock::Fenced::create(|| {
                std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, port))
            })?);
        }
        Ok(())
    }

    /// Let `port`'s claim go, if the store holds it.
    pub fn release(&self, port: u16) {
        self.held().remove(&port);
    }

    /// Hold `listener`, already bound on `port`, as the store's claim: a test's way to claim a
    /// port it never lets go of.
    #[cfg(all(test, target_os = "macos"))]
    pub(crate) fn hold(&self, port: u16, listener: std::net::TcpListener) {
        self.held()
            .insert(port, cowshed_os::fork_lock::Fenced::new(listener));
    }

    /// `port`'s claim, handed over without an unbound interval to a reservation of its block.
    // Its one caller binds a macOS port block; no other host has a block to hand over.
    #[allow(dead_code)]
    pub(crate) fn take(
        &self,
        port: u16,
    ) -> Option<cowshed_os::fork_lock::Fenced<std::net::TcpListener>> {
        self.held().remove(&port)
    }

    fn held(
        &self,
    ) -> std::sync::MutexGuard<
        '_,
        BTreeMap<u16, cowshed_os::fork_lock::Fenced<std::net::TcpListener>>,
    > {
        // Every entry is one whole insert, so a holder that panicked left the map consistent.
        self.held
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Host-storage roots a project runtime, gateway, or service opens on, with the home they were
/// resolved for and the host program directories capability detection searches.
///
/// In production this is constructed only by the native boundaries that validated (or
/// bootstrapped) the machine-global volumes in place, and every component downstream takes the
/// value rather than resolving `$HOME` or the host's program directories again: one open, one
/// storage. A fixture passes its own.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ValidatedHostStorage {
    home: PathBuf,
    program_directories: Vec<PathBuf>,
    roots: CanonicalRoots,
}

impl ValidatedHostStorage {
    /// `program_directories` is [`crate::capabilities::host_program_directories`] of `home` on
    /// the real host ([`crate::capabilities::DetectionContext::program_directories`]).
    pub fn new(home: PathBuf, program_directories: Vec<PathBuf>, roots: CanonicalRoots) -> Self {
        Self {
            home,
            program_directories,
            roots,
        }
    }

    pub fn roots(&self) -> &CanonicalRoots {
        &self.roots
    }

    /// The holder census of this store ([`CanonicalRoots::census`]).
    pub fn census(&self) -> crate::census::CensusScope {
        self.roots.census()
    }

    /// Where this home's land records live (02_workspaces.md "A declared land"): `land-turn` in
    /// its state directory (`~/.local/state/cowshed/land-turn` on Linux,
    /// `~/Library/Application Support/dev.cowshed/land-turn` on macOS), a declared land's
    /// `lands.log` and its commands' output. A fixture's home is its scratch root, so no test
    /// records anything beside the host's lands. The queues themselves are the gateway's
    /// (05_gateway.md "Land turns").
    pub fn land_turn_root(&self) -> PathBuf {
        crate::host_dirs::land_turn_directory(&self.home)
    }

    pub fn home(&self) -> &Path {
        &self.home
    }

    pub fn program_directories(&self) -> &[PathBuf] {
        &self.program_directories
    }

    pub fn store(&self) -> &Path {
        self.roots.store()
    }

    pub fn telemetry(&self) -> &Path {
        self.roots.telemetry()
    }

    pub fn namespace(&self) -> HostNamespace {
        self.roots.namespace()
    }

    pub fn control_socket(&self) -> PathBuf {
        self.roots.control_socket()
    }

    /// The store's gateway as a land asks it for a turn: its control socket, and the install slot
    /// in this home's support directory (05_gateway.md "The read fences the turns").
    pub fn turn_gateway(&self) -> crate::land_turn::TurnGateway {
        crate::land_turn::TurnGateway {
            socket: self.control_socket(),
            support: crate::host_dirs::support_directory(&self.home),
            census: self.census(),
        }
    }
    pub fn port_allocation(&self) -> crate::metadata::PortAllocation {
        self.roots.port_allocation()
    }

    /// Where supervisors opened on this storage receive memory-pressure reports
    /// ([`CanonicalRoots::memory_pressure`]).
    pub fn memory_pressure(&self) -> crate::host_pressure::Source {
        self.roots.memory_pressure()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HostCommand {
    program: std::borrow::Cow<'static, str>,
    args: Vec<String>,
}

impl HostCommand {
    fn new(
        program: impl Into<std::borrow::Cow<'static, str>>,
        args: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        Self {
            program: program.into(),
            args: args.into_iter().map(Into::into).collect(),
        }
    }

    pub fn program(&self) -> &str {
        &self.program
    }

    pub fn args(&self) -> &[String] {
        &self.args
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum VolumeRef {
    ExistingExact(String),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ExistingMarkerEvidence {
    Missing,
    Invalid,
    UnsupportedVersion(u32),
    Valid(VolumeMarker),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ExistingStorage {
    Absent,
    MountedValid {
        exact_identifier: String,
    },
    ExistingUnmounted {
        exact_identifier: String,
        marker: ExistingMarkerEvidence,
    },
    /// Exact cowshed APFS volume mounted at its canonical path, but without a marker because a
    /// prior provisioning transaction stopped before ownership and publication completed.
    MountedIncomplete {
        exact_identifier: String,
    },
    /// Exact reserved-name cowshed APFS volume in the selected container, detached before its
    /// marker could become readable. Only explicit provisioning may re-attest and recover it.
    DetachedIncomplete {
        exact_identifier: String,
    },
    /// Exact reserved-name cowshed APFS volume mounted at a noncanonical path or without the
    /// canonical `nobrowse` flag. Only explicit provisioning may unmount and repair it.
    MisMountedIncomplete {
        exact_identifier: String,
        current_mountpoint: PathBuf,
    },
    /// A reserved-name volume exists, but not in the home volume's APFS container. It is never
    /// treated as absent because creating another volume with the same name could hide user data.
    FoundElsewhere {
        container: String,
        device: String,
        volume_uuid: String,
        size_bytes: u64,
        mounted_at: Option<PathBuf>,
    },
}

impl ExistingStorage {
    pub fn mounted_valid(exact_identifier: impl Into<String>) -> Self {
        Self::MountedValid {
            exact_identifier: exact_identifier.into(),
        }
    }

    pub fn existing_unmounted(exact_identifier: impl Into<String>, marker: VolumeMarker) -> Self {
        Self::ExistingUnmounted {
            exact_identifier: exact_identifier.into(),
            marker: ExistingMarkerEvidence::Valid(marker),
        }
    }

    pub fn mounted_incomplete(exact_identifier: impl Into<String>) -> Self {
        Self::MountedIncomplete {
            exact_identifier: exact_identifier.into(),
        }
    }

    pub fn detached_incomplete(exact_identifier: impl Into<String>) -> Self {
        Self::DetachedIncomplete {
            exact_identifier: exact_identifier.into(),
        }
    }

    pub fn mis_mounted_incomplete(
        exact_identifier: impl Into<String>,
        current_mountpoint: impl Into<PathBuf>,
    ) -> Self {
        Self::MisMountedIncomplete {
            exact_identifier: exact_identifier.into(),
            current_mountpoint: current_mountpoint.into(),
        }
    }

    fn exact_identifier(&self) -> Option<&str> {
        match self {
            Self::Absent => None,
            Self::MountedValid { exact_identifier }
            | Self::MountedIncomplete { exact_identifier }
            | Self::DetachedIncomplete { exact_identifier }
            | Self::MisMountedIncomplete {
                exact_identifier, ..
            }
            | Self::ExistingUnmounted {
                exact_identifier, ..
            } => Some(exact_identifier),
            Self::FoundElsewhere { device, .. } => Some(device),
        }
    }
}

/// Evidence for only cowshed's fixed storage objects. Callers obtain this by exact APFS volume,
/// ZFS dataset or host path identity; the type intentionally cannot represent a pool scan.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BootstrapEvidence {
    Apfs {
        store: ExistingStorage,
        caches: ExistingStorage,
    },
    Zfs {
        root: ExistingStorage,
        store: ExistingStorage,
        caches: ExistingStorage,
        /// Boxed so four ZFS snapshots do not dwarf the two-snapshot APFS variant.
        projects: Box<ExistingStorage>,
    },
    /// The store path of a directory store, and who it is provisioned for.
    Directory {
        store: ExistingDirectory,
        owner: DirectoryOwner,
    },
}

impl BootstrapEvidence {
    fn kind(&self) -> SubstrateKind {
        match self {
            Self::Apfs { .. } => SubstrateKind::Apfs,
            Self::Zfs { .. } => SubstrateKind::Zfs,
            Self::Directory { .. } => SubstrateKind::Directory,
        }
    }
}

/// What one fixed path of a directory store holds, read without following a link. A directory
/// store has no volume behind a path, so its marker alone says the path is published: there is
/// no detached or mis-mounted state to repair, and anything that is neither of these two is
/// refused by the gatherer by name, never planned over.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ExistingDirectory {
    /// No entry, or the owner's own empty directory that a provisioning cut short left without
    /// its marker: nothing is there to lose, and provisioning creates or completes it.
    Unpublished,
    /// The owner's directory carrying its exact marker.
    Published,
}

/// The user and group a directory store is provisioned for.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DirectoryOwner {
    pub uid: u32,
    pub gid: u32,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ApfsProvisionKind {
    Create,
    RepairMounted {
        exact_identifier: String,
    },
    RecoverDetached {
        exact_identifier: String,
    },
    RepairMisMounted {
        exact_identifier: String,
        current_mountpoint: PathBuf,
    },
    /// A role-less volume found mounted at the build-cache mountpoint under another label (a
    /// prototype): relabelled, remounted `nobrowse` when it is browsable, and completed in place
    /// by its identity, never recreated or deleted (01a_apfs.md, "Dedicated build-cache volume").
    Adopt {
        exact_identifier: String,
        label: String,
        remount: bool,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ApfsVolumeProvision {
    name: &'static str,
    mountpoint: PathBuf,
    role: VolumeRole,
    kind: ApfsProvisionKind,
}

impl ApfsVolumeProvision {
    pub fn name(&self) -> &'static str {
        self.name
    }

    pub fn mountpoint(&self) -> &Path {
        &self.mountpoint
    }

    pub fn role(&self) -> VolumeRole {
        self.role
    }

    pub fn kind(&self) -> &ApfsProvisionKind {
        &self.kind
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum HostOperation {
    /// Attest, by reading, that `required_root` exists and names the caller as its owner.
    VerifyZfsDelegation {
        parent: String,
        required_root: String,
    },
    GuardMountpoint {
        path: PathBuf,
        role: VolumeRole,
        substrate: SubstrateKind,
    },
    EnsureDirectory(PathBuf),
    /// Provision or attest one no-follow directory without taking over foreign ownership.
    EnsureOwnedDirectory {
        path: PathBuf,
        uid: u32,
        gid: u32,
        mode: u32,
    },
    /// Delete a launchd StandardErrorPath stub so an existing cowshed volume can remount.
    ReclaimMountpoint(PathBuf),
    MountApfsVolume {
        mountpoint: PathBuf,
        volume: VolumeRef,
    },
    /// Provision or recover every incomplete cowshed APFS volume under one explicit
    /// Authorization Services session.
    ProvisionApfsVolumes {
        container: String,
        volumes: Vec<ApfsVolumeProvision>,
    },
    RunCommand(HostCommand),
    WriteMarkerAtomic {
        path: PathBuf,
        marker: VolumeMarker,
    },
    PinVolumesInFstab {
        pins: Vec<FstabPin>,
    },
    ReportVolumeIssue {
        name: &'static str,
        detail: String,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BootstrapPlan {
    substrate: SelectedSubstrate,
    home: PathBuf,
    roots: CanonicalRoots,
    operations: Vec<HostOperation>,
}

impl BootstrapPlan {
    pub fn substrate(&self) -> &SelectedSubstrate {
        &self.substrate
    }

    pub fn home(&self) -> &Path {
        &self.home
    }

    pub fn roots(&self) -> &CanonicalRoots {
        &self.roots
    }

    pub fn operations(&self) -> &[HostOperation] {
        &self.operations
    }

    pub fn push_operation(&mut self, operation: HostOperation) {
        self.operations.push(operation);
    }
}

/// Build the complete immutable host bootstrap plan without invoking a command or filesystem API.
pub fn plan_bootstrap(
    substrate: SelectedSubstrate,
    home: &Path,
    evidence: BootstrapEvidence,
) -> Result<BootstrapPlan, PlanError> {
    let roots = CanonicalRoots::global();
    if !home.is_absolute()
        || home
            .components()
            .any(|component| matches!(component, Component::CurDir | Component::ParentDir))
    {
        return Err(PlanError::NonCanonicalHome(home.to_owned()));
    }
    let operations = match (&substrate, evidence) {
        (SelectedSubstrate::Apfs { container, .. }, BootstrapEvidence::Apfs { store, caches }) => {
            plan_apfs(container, &roots, &store, &caches)?
        }
        (
            SelectedSubstrate::Zfs { parent, .. },
            BootstrapEvidence::Zfs {
                root,
                store,
                caches,
                projects,
            },
        ) => plan_zfs(parent, &roots, &root, &store, &caches, &projects)?,
        (SelectedSubstrate::Directory { .. }, BootstrapEvidence::Directory { store, owner }) => {
            plan_directory(roots.store(), VolumeRole::Store, store, owner)
        }
        (selected, evidence) => {
            return Err(PlanError::EvidenceSubstrateMismatch {
                selected: selected.kind(),
                evidence: evidence.kind(),
            });
        }
    };
    Ok(BootstrapPlan {
        substrate,
        home: home.to_owned(),
        roots,
        operations,
    })
}

fn plan_apfs(
    container: &str,
    roots: &CanonicalRoots,
    store: &ExistingStorage,
    caches: &ExistingStorage,
) -> Result<Vec<HostOperation>, PlanError> {
    validate_existing_marker(store, VolumeRole::Store, SubstrateKind::Apfs)?;
    validate_existing_marker(caches, VolumeRole::Caches, SubstrateKind::Apfs)?;

    let mut operations = Vec::new();
    let mut volumes = Vec::new();

    if !mounted_but_unpublished_at(store, roots.store())
        && !remounting_from_elsewhere(store, roots.store())
    {
        operations.push(guard(roots.store(), VolumeRole::Store, SubstrateKind::Apfs));
    }
    plan_apfs_volume(
        &mut operations,
        &mut volumes,
        roots.store(),
        APFS_STORE_VOLUME,
        VolumeRole::Store,
        store,
    );

    // The caches volume is retired: never created, and an existing one is kept mounted only
    // until `setup --retire-caches-volume` deletes it (03_caches.md).
    if !matches!(caches, ExistingStorage::Absent) {
        let mountpoint = Path::new(RETIRED_CACHES_MOUNTPOINT);
        if !mounted_but_unpublished_at(caches, mountpoint)
            && !remounting_from_elsewhere(caches, mountpoint)
        {
            operations.push(guard(mountpoint, VolumeRole::Caches, SubstrateKind::Apfs));
        }
        plan_apfs_volume(
            &mut operations,
            &mut volumes,
            mountpoint,
            APFS_CACHES_VOLUME,
            VolumeRole::Caches,
            caches,
        );
    }

    if !volumes.is_empty() {
        operations.push(HostOperation::ProvisionApfsVolumes {
            container: container.to_owned(),
            volumes,
        });
    }
    Ok(operations)
}

/// A role-less volume the kernel snapshot shows mounted at the build-cache mountpoint under
/// another label. Labels are mutable and identity is the volume's: setup adopts it rather than
/// create a second volume beside it (01a_apfs.md, "Dedicated build-cache volume").
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BuildCacheAdoption {
    pub exact_identifier: String,
    pub label: String,
    /// Mounted browsable: the adoption remounts it `nobrowse`.
    pub remount: bool,
}

/// The build-cache volume's operations at `mountpoint`, for the plans of `cowshed setup` and
/// `doctor` only, in the same container and authorization session as the store's
/// (01a_apfs.md, "Dedicated build-cache volume"). An adoption replaces every other repair: the
/// volume is the one already mounted there.
pub fn plan_apfs_build_cache(
    container: &str,
    mountpoint: &Path,
    state: &ExistingStorage,
    adoption: Option<&BuildCacheAdoption>,
) -> Result<Vec<HostOperation>, PlanError> {
    validate_existing_marker(state, VolumeRole::BuildCache, SubstrateKind::Apfs)?;
    let mut operations = Vec::new();
    let mut volumes = Vec::new();
    if let Some(adoption) = adoption {
        volumes.push(ApfsVolumeProvision {
            name: APFS_BUILD_CACHE_VOLUME,
            mountpoint: mountpoint.to_owned(),
            role: VolumeRole::BuildCache,
            kind: ApfsProvisionKind::Adopt {
                exact_identifier: adoption.exact_identifier.clone(),
                label: adoption.label.clone(),
                remount: adoption.remount,
            },
        });
    } else {
        if !mounted_but_unpublished_at(state, mountpoint)
            && !remounting_from_elsewhere(state, mountpoint)
        {
            operations.push(guard(
                mountpoint,
                VolumeRole::BuildCache,
                SubstrateKind::Apfs,
            ));
        }
        plan_apfs_volume(
            &mut operations,
            &mut volumes,
            mountpoint,
            APFS_BUILD_CACHE_VOLUME,
            VolumeRole::BuildCache,
            state,
        );
    }
    if !volumes.is_empty() {
        operations.push(HostOperation::ProvisionApfsVolumes {
            container: container.to_owned(),
            volumes,
        });
    }
    Ok(operations)
}
fn mounted_but_unpublished_at(state: &ExistingStorage, path: &Path) -> bool {
    matches!(state, ExistingStorage::MountedIncomplete { .. })
        || matches!(
            state,
            ExistingStorage::MisMountedIncomplete {
                current_mountpoint,
                ..
            } if current_mountpoint == path
        )
}

fn remounting_from_elsewhere(state: &ExistingStorage, path: &Path) -> bool {
    matches!(
        state,
        ExistingStorage::MisMountedIncomplete {
            current_mountpoint,
            ..
        } if current_mountpoint != path
    )
}

fn plan_apfs_volume(
    operations: &mut Vec<HostOperation>,
    volumes: &mut Vec<ApfsVolumeProvision>,
    mountpoint: &Path,
    volume_name: &'static str,
    role: VolumeRole,
    state: &ExistingStorage,
) {
    match state {
        ExistingStorage::MountedValid { .. } => {}
        ExistingStorage::Absent => volumes.push(ApfsVolumeProvision {
            name: volume_name,
            mountpoint: mountpoint.to_owned(),
            role,
            kind: ApfsProvisionKind::Create,
        }),
        ExistingStorage::MountedIncomplete { exact_identifier } => {
            volumes.push(ApfsVolumeProvision {
                name: volume_name,
                mountpoint: mountpoint.to_owned(),
                role,
                kind: ApfsProvisionKind::RepairMounted {
                    exact_identifier: exact_identifier.clone(),
                },
            });
        }
        ExistingStorage::DetachedIncomplete { exact_identifier } => {
            volumes.push(ApfsVolumeProvision {
                name: volume_name,
                mountpoint: mountpoint.to_owned(),
                role,
                kind: ApfsProvisionKind::RecoverDetached {
                    exact_identifier: exact_identifier.clone(),
                },
            });
        }
        ExistingStorage::MisMountedIncomplete {
            exact_identifier,
            current_mountpoint,
        } if current_mountpoint == mountpoint => {
            volumes.push(ApfsVolumeProvision {
                name: volume_name,
                mountpoint: mountpoint.to_owned(),
                role,
                kind: ApfsProvisionKind::RepairMisMounted {
                    exact_identifier: exact_identifier.clone(),
                    current_mountpoint: current_mountpoint.clone(),
                },
            });
        }
        ExistingStorage::MisMountedIncomplete {
            exact_identifier,
            current_mountpoint,
        } => {
            operations.push(HostOperation::ReportVolumeIssue {
                name: volume_name,
                detail: format!(
                    "{volume_name} is mounted at {} instead of {}; cowshed setup will remount it and rewrite its /etc/fstab pin",
                    current_mountpoint.display(),
                    mountpoint.display()
                ),
            });
            operations.push(HostOperation::ReclaimMountpoint(mountpoint.to_owned()));
            operations.push(HostOperation::RunCommand(HostCommand::new(
                DISKUTIL,
                ["unmount", "force", exact_identifier.as_str()],
            )));
            operations.push(apfs_mount(
                mountpoint,
                VolumeRef::ExistingExact(exact_identifier.clone()),
            ));
            operations.push(guard(mountpoint, role, SubstrateKind::Apfs));
        }
        ExistingStorage::ExistingUnmounted {
            exact_identifier, ..
        } => {
            operations.push(HostOperation::EnsureDirectory(mountpoint.to_owned()));
            operations.push(apfs_mount(
                mountpoint,
                VolumeRef::ExistingExact(exact_identifier.clone()),
            ));
            operations.push(guard(mountpoint, role, SubstrateKind::Apfs));
        }
        ExistingStorage::FoundElsewhere {
            device, mounted_at, ..
        } => match mounted_at {
            Some(current) if current == mountpoint => {
                operations.push(guard(mountpoint, role, SubstrateKind::Apfs));
            }
            Some(_) => {
                operations.push(HostOperation::ReclaimMountpoint(mountpoint.to_owned()));
                operations.push(HostOperation::RunCommand(HostCommand::new(
                    DISKUTIL,
                    ["unmount", "force", device.as_str()],
                )));
                operations.push(apfs_mount(
                    mountpoint,
                    VolumeRef::ExistingExact(device.clone()),
                ));
                operations.push(guard(mountpoint, role, SubstrateKind::Apfs));
            }
            None => {
                operations.push(HostOperation::EnsureDirectory(mountpoint.to_owned()));
                operations.push(apfs_mount(
                    mountpoint,
                    VolumeRef::ExistingExact(device.clone()),
                ));
                operations.push(guard(mountpoint, role, SubstrateKind::Apfs));
            }
        },
    }
}

fn apfs_mount(mountpoint: &Path, volume: VolumeRef) -> HostOperation {
    HostOperation::MountApfsVolume {
        mountpoint: mountpoint.to_owned(),
        volume,
    }
}

/// The mode of a directory store's own directories: what a freshly created dataset's or volume's
/// root has. Everything private inside carries its own mode.
const DIRECTORY_STORE_MODE: u32 = 0o755;

/// Publish one fixed path of a directory store: every ancestor below `/` is root's and nobody
/// else's to write, the path itself is the owner's, and its marker goes in last, so a marker's
/// presence means the whole chain was provisioned.
pub fn plan_directory(
    path: &Path,
    role: VolumeRole,
    state: ExistingDirectory,
    owner: DirectoryOwner,
) -> Vec<HostOperation> {
    let mut operations = vec![guard(path, role, SubstrateKind::Directory)];
    if state == ExistingDirectory::Published {
        return operations;
    }
    let mut ancestors: Vec<&Path> = path
        .ancestors()
        .skip(1)
        .filter(|ancestor| ancestor.parent().is_some())
        .collect();
    ancestors.reverse();
    operations.extend(
        ancestors
            .into_iter()
            .map(|ancestor| HostOperation::EnsureOwnedDirectory {
                path: ancestor.to_owned(),
                uid: 0,
                gid: 0,
                mode: DIRECTORY_STORE_MODE,
            }),
    );
    operations.push(HostOperation::EnsureOwnedDirectory {
        path: path.to_owned(),
        uid: owner.uid,
        gid: owner.gid,
        mode: DIRECTORY_STORE_MODE,
    });
    operations.push(marker(
        path,
        VolumeMarker::new(role, SubstrateKind::Directory),
    ));
    operations
}

/// The root dataset `<parent>/cowshed`.
pub fn zfs_root(parent: &str) -> String {
    zfs_name(parent, ZFS_COWSHED_ROOT)
}

/// One of the root's fixed children (09_substrates.md, "Fixed dataset hierarchy").
pub fn zfs_child(parent: &str, child: &str) -> String {
    zfs_name(&zfs_root(parent), child)
}

fn plan_zfs(
    parent: &str,
    roots: &CanonicalRoots,
    root_state: &ExistingStorage,
    store_state: &ExistingStorage,
    caches_state: &ExistingStorage,
    projects_state: &ExistingStorage,
) -> Result<Vec<HostOperation>, PlanError> {
    let root = zfs_root(parent);
    let store = zfs_name(&root, ZFS_STORE_CHILD);
    let caches = zfs_name(&root, ZFS_RETIRED_CACHES_CHILD);
    let projects = zfs_name(&root, ZFS_PROJECTS_CHILD);
    validate_zfs_evidence(root_state, &root)?;
    validate_zfs_evidence(store_state, &store)?;
    validate_zfs_evidence(caches_state, &caches)?;
    validate_zfs_evidence(projects_state, &projects)?;
    // The root is the administrator's to create: its owner property is the helper's whole
    // authorization, and no helper verb takes the root itself.
    if matches!(root_state, ExistingStorage::Absent) {
        return Err(PlanError::MissingZfsRoot { root });
    }
    validate_existing_marker(store_state, VolumeRole::Store, SubstrateKind::Zfs)?;
    validate_existing_marker(caches_state, VolumeRole::Caches, SubstrateKind::Zfs)?;
    validate_existing_marker(projects_state, VolumeRole::Projects, SubstrateKind::Zfs)?;

    let mut operations = vec![
        HostOperation::VerifyZfsDelegation {
            parent: parent.to_owned(),
            required_root: root.clone(),
        },
        guard(roots.store(), VolumeRole::Store, SubstrateKind::Zfs),
    ];
    operations.extend(plan_zfs_mounted_dataset(
        &root,
        &store,
        roots.store(),
        VolumeRole::Store,
        store_state,
        DatasetMountpoint::Set,
    )?);
    // The caches dataset is retired: never created, and an existing one is kept mounted so the
    // migration can move what it holds (03_caches.md, "Retiring the caches volume"). Its
    // mountpoint is the one its own release set; the helper sets none outside the host paths.
    if !matches!(caches_state, ExistingStorage::Absent) {
        let mountpoint = Path::new(RETIRED_CACHES_MOUNTPOINT);
        operations.push(guard(mountpoint, VolumeRole::Caches, SubstrateKind::Zfs));
        operations.extend(plan_zfs_mounted_dataset(
            &root,
            &caches,
            mountpoint,
            VolumeRole::Caches,
            caches_state,
            DatasetMountpoint::Keep,
        )?);
    }
    if matches!(projects_state, ExistingStorage::Absent) {
        operations.push(helper(
            &root,
            "create",
            [projects, "mountpoint=none".to_owned()]
                .into_iter()
                .chain(zfs_marker(VolumeRole::Projects)),
        ));
    }
    Ok(operations)
}

/// The build-cache dataset `<parent>/cowshed/build-cache` at `mountpoint`, planned apart from
/// [`plan_bootstrap`] as the APFS build-cache volume is ([`plan_apfs_build_cache`]): only setup
/// and doctor consult it.
pub fn plan_zfs_build_cache(
    parent: &str,
    mountpoint: &Path,
    state: &ExistingStorage,
) -> Result<Vec<HostOperation>, PlanError> {
    let root = zfs_root(parent);
    let dataset = zfs_name(&root, ZFS_BUILD_CACHE_CHILD);
    validate_zfs_evidence(state, &dataset)?;
    validate_existing_marker(state, VolumeRole::BuildCache, SubstrateKind::Zfs)?;
    let mut operations = vec![guard(
        mountpoint,
        VolumeRole::BuildCache,
        SubstrateKind::Zfs,
    )];
    operations.extend(plan_zfs_mounted_dataset(
        &root,
        &dataset,
        mountpoint,
        VolumeRole::BuildCache,
        state,
        DatasetMountpoint::Set,
    )?);
    Ok(operations)
}

/// Destroy the retired caches dataset once it holds nothing but its marker (03_caches.md,
/// "Retiring the caches volume", step 4): unmounted, then destroyed, and nothing below it.
pub fn plan_zfs_retire_caches(parent: &str) -> Vec<HostOperation> {
    let root = zfs_root(parent);
    let caches = zfs_name(&root, ZFS_RETIRED_CACHES_CHILD);
    vec![
        helper(&root, "unmount", [caches.clone()]),
        helper(&root, "destroy", [caches]),
    ]
}

fn validate_existing_marker(
    state: &ExistingStorage,
    expected_role: VolumeRole,
    expected_substrate: SubstrateKind,
) -> Result<(), PlanError> {
    let ExistingStorage::ExistingUnmounted {
        exact_identifier,
        marker,
    } = state
    else {
        return Ok(());
    };
    if !matches!(
        marker,
        ExistingMarkerEvidence::Valid(actual)
            if actual.role() == expected_role && actual.substrate() == expected_substrate
    ) {
        return Err(PlanError::InvalidExistingStorageMarker {
            exact_identifier: exact_identifier.clone(),
            expected_role,
            expected_substrate,
        });
    }
    Ok(())
}

fn validate_zfs_evidence(state: &ExistingStorage, expected: &str) -> Result<(), PlanError> {
    if matches!(
        state,
        ExistingStorage::DetachedIncomplete { .. }
            | ExistingStorage::MisMountedIncomplete { .. }
            | ExistingStorage::FoundElsewhere { .. }
    ) {
        return Err(PlanError::ImpossibleStorageTopology(
            APFS_STATE_FOR_A_DATASET,
        ));
    }
    if let Some(actual) = state.exact_identifier()
        && actual != expected
    {
        return Err(PlanError::UnexpectedStorageIdentifier {
            expected: expected.to_owned(),
            actual: actual.to_owned(),
        });
    }
    Ok(())
}

const APFS_STATE_FOR_A_DATASET: &str = "an APFS volume state cannot describe a ZFS dataset";

/// Whether mounting an existing dataset first sets its mountpoint.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DatasetMountpoint {
    Set,
    Keep,
}

fn plan_zfs_mounted_dataset(
    root: &str,
    dataset: &str,
    mountpoint: &Path,
    role: VolumeRole,
    state: &ExistingStorage,
    existing: DatasetMountpoint,
) -> Result<Vec<HostOperation>, PlanError> {
    let at = format!("mountpoint={}", mountpoint.display());
    Ok(match state {
        ExistingStorage::MountedValid { .. } => Vec::new(),
        // `create` mounts the dataset, making the mountpoint's directories as root, and hands
        // its root directory to the caller; the marker file is then the caller's to write.
        ExistingStorage::Absent => vec![
            helper(
                root,
                "create",
                [dataset.to_owned(), at].into_iter().chain(zfs_marker(role)),
            ),
            marker(mountpoint, VolumeMarker::new(role, SubstrateKind::Zfs)),
        ],
        ExistingStorage::ExistingUnmounted { .. } => {
            let mut operations = Vec::with_capacity(3);
            if existing == DatasetMountpoint::Set {
                operations.push(helper(root, "set", [dataset.to_owned(), at]));
            }
            operations.push(helper(root, "mount", [dataset.to_owned()]));
            operations.push(guard(mountpoint, role, SubstrateKind::Zfs));
            operations
        }
        // Mounted where it belongs and still empty, without its marker: a provisioning cut
        // short between the create and the marker.
        ExistingStorage::MountedIncomplete { .. } => vec![
            helper(
                root,
                "set",
                std::iter::once(dataset.to_owned()).chain(zfs_marker(role)),
            ),
            marker(mountpoint, VolumeMarker::new(role, SubstrateKind::Zfs)),
        ],
        ExistingStorage::DetachedIncomplete { .. }
        | ExistingStorage::MisMountedIncomplete { .. }
        | ExistingStorage::FoundElsewhere { .. } => {
            return Err(PlanError::ImpossibleStorageTopology(
                APFS_STATE_FOR_A_DATASET,
            ));
        }
    })
}

fn guard(path: &Path, role: VolumeRole, substrate: SubstrateKind) -> HostOperation {
    HostOperation::GuardMountpoint {
        path: path.to_owned(),
        role,
        substrate,
    }
}

fn marker(root: &Path, marker: VolumeMarker) -> HostOperation {
    HostOperation::WriteMarkerAtomic {
        path: root.join(VOLUME_MARKER_FILE),
        marker,
    }
}

fn zfs_name(parent: &str, child: &str) -> String {
    format!("{parent}/{child}")
}

/// One invocation of the root helper: `cowshed-helper <root> <verb> …`, which runs exactly one
/// `zfs` mutation on datasets strictly below `root` (09_substrates.md, "Privileged helper").
fn helper(root: &str, verb: &str, arguments: impl IntoIterator<Item = String>) -> HostOperation {
    HostOperation::RunCommand(HostCommand::new(
        ZFS_HELPER,
        [root.to_owned(), verb.to_owned()]
            .into_iter()
            .chain(arguments),
    ))
}

/// The user properties that mark a dataset as `role`'s, as helper property arguments.
fn zfs_marker(role: VolumeRole) -> [String; 2] {
    [
        format!("{ZFS_VERSION_PROPERTY}={}", marker_version(role)),
        format!("{ZFS_ROLE_PROPERTY}={role}"),
    ]
}

impl fmt::Display for VolumeRole {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Store => "store",
            Self::Caches => "caches",
            Self::Projects => "projects",
            Self::BuildCache => "build-cache",
        })
    }
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum PlanError {
    #[error("home path must be absolute and normalized: {0:?}")]
    NonCanonicalHome(PathBuf),
    #[error("selected {selected:?} substrate cannot use {evidence:?} bootstrap evidence")]
    EvidenceSubstrateMismatch {
        selected: SubstrateKind,
        evidence: SubstrateKind,
    },
    #[error("storage evidence names {actual:?}, expected exact object {expected:?}")]
    UnexpectedStorageIdentifier { expected: String, actual: String },
    #[error(
        "existing storage {exact_identifier:?} has no valid {expected_substrate:?} {expected_role:?} marker"
    )]
    InvalidExistingStorageMarker {
        exact_identifier: String,
        expected_role: VolumeRole,
        expected_substrate: SubstrateKind,
    },
    #[error("impossible existing-storage topology: {0}")]
    ImpossibleStorageTopology(&'static str),
    #[error(
        "ZFS root {root} does not exist; whoever administers its parent creates it once, naming the user it serves: zfs create -o mountpoint=none -o cowshed:owner=<uid> {root}"
    )]
    MissingZfsRoot { root: String },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MountpointState {
    Missing,
    EmptyDirectory,
    /// Enumerated Data-volume residue that cowshed itself may create before the store volume is
    /// remounted. Every path is proven safe to remove; arbitrary entries remain fatal evidence.
    ReclaimableStub {
        paths: Vec<PathBuf>,
    },
    NonEmptyDirectoryWithoutMount,
    Mounted {
        marker: Option<Vec<u8>>,
    },
}

pub type HostCommandOutput = cowshed_os::process::CommandOutput;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HostCommandFailure {
    command: HostCommand,
    output: HostCommandOutput,
}

impl HostCommandFailure {
    pub fn new(command: HostCommand, output: HostCommandOutput) -> Self {
        Self { command, output }
    }
}

impl fmt::Display for HostCommandFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt_command_failure(
            f,
            "command",
            OsStr::new(self.command.program()),
            self.command.args(),
            &self.output,
        )
    }
}

/// Narrow synchronous host boundary. Implementations may block and therefore must only be called
/// by a [`BlockingLane`]. No planning function accepts this capability.
pub trait BootstrapHost: Send + Sync {
    /// Attest, by reading, that `required_root` is `parent`'s `cowshed` child and names the
    /// caller as its owner.
    fn verify_zfs_delegation(&self, parent: &str, required_root: &str) -> Result<(), HostError>;
    fn inspect_mountpoint(&self, path: &Path) -> Result<MountpointState, HostError>;
    fn create_dir_all(&self, path: &Path) -> Result<(), HostError>;
    fn ensure_owned_directory(
        &self,
        path: &Path,
        _uid: u32,
        _gid: u32,
        _mode: u32,
    ) -> Result<(), HostError> {
        Err(HostError::new(format!(
            "host cannot provision an owned directory at {}",
            path.display()
        )))
    }
    fn reclaim_mountpoint(&self, path: &Path) -> Result<(), HostError>;
    fn run_command(&self, command: &HostCommand) -> Result<HostCommandOutput, HostError>;
    fn run_command_with_input(
        &self,
        command: &HostCommand,
        _input: &[u8],
    ) -> Result<HostCommandOutput, HostError> {
        Err(HostError::new(format!(
            "host cannot provide standard input to {:?}",
            command.program()
        )))
    }
    fn provision_apfs_volumes(
        &self,
        container: &str,
        volumes: &[ApfsVolumeProvision],
    ) -> Result<(), HostError>;
    fn write_file_atomic(&self, path: &Path, contents: &[u8]) -> Result<(), HostError>;
    fn pin_volumes_in_fstab(&self, pins: &[FstabPin]) -> Result<(), HostError>;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum HostErrorKind {
    Other,
    AuthorizationDenied,
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
#[error("host operation failed: {message}")]
pub struct HostError {
    kind: HostErrorKind,
    message: String,
}

impl HostError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            kind: HostErrorKind::Other,
            message: message.into(),
        }
    }

    pub fn authorization_denied(message: impl Into<String>) -> Self {
        Self {
            kind: HostErrorKind::AuthorizationDenied,
            message: message.into(),
        }
    }

    pub(crate) fn is_authorization_denied(&self) -> bool {
        self.kind == HostErrorKind::AuthorizationDenied
    }
}

/// Root setup runs disk tools through [`cowshed_apfs::disk_lease::leased`] too, so a Disk
/// Arbitration rename is refused there as everywhere (01a_apfs.md, "Ownership, identity, and the
/// volume label").
impl From<cowshed_apfs::disk_lease::VolumeRenameRefused> for HostError {
    fn from(refused: cowshed_apfs::disk_lease::VolumeRenameRefused) -> Self {
        Self::new(refused.to_string())
    }
}

pub type BlockingJob = Box<dyn FnOnce() -> Result<(), BootstrapExecutionError> + Send + 'static>;

#[async_trait]
pub trait BlockingLane: Send + Sync {
    async fn dispatch(&self, job: BlockingJob) -> Result<(), BootstrapExecutionError>;
}

#[derive(Clone, Copy, Debug, Default)]
pub struct TokioBlockingLane;

#[async_trait]
impl BlockingLane for TokioBlockingLane {
    async fn dispatch(&self, job: BlockingJob) -> Result<(), BootstrapExecutionError> {
        tokio::task::spawn_blocking(job)
            .await
            .map_err(|error| BootstrapExecutionError::BlockingLane(error.to_string()))?
    }
}

/// Execute each potentially blocking host interaction through the injected blocking lane.
pub async fn execute_bootstrap<H, L>(
    plan: &BootstrapPlan,
    host: Arc<H>,
    lane: &L,
) -> Result<(), BootstrapExecutionError>
where
    H: BootstrapHost + ?Sized + 'static,
    L: BlockingLane,
{
    for operation in plan.operations() {
        execute_bootstrap_operation(operation, Arc::clone(&host), lane).await?;
    }
    Ok(())
}

pub(crate) async fn execute_bootstrap_operation<H, L>(
    operation: &HostOperation,
    host: Arc<H>,
    lane: &L,
) -> Result<(), BootstrapExecutionError>
where
    H: BootstrapHost + ?Sized + 'static,
    L: BlockingLane,
{
    let operation = resolve_operation(operation)?;
    let (sender, receiver) = mpsc::sync_channel(1);
    lane.dispatch(Box::new(move || {
        apply_operation(host.as_ref(), &operation)?;
        sender.send(()).map_err(|_| {
            BootstrapExecutionError::BlockingLane(
                "bootstrap operation result receiver closed".to_owned(),
            )
        })
    }))
    .await?;
    receiver.try_recv().map_err(|error| {
        BootstrapExecutionError::BlockingLane(format!(
            "bootstrap operation produced no result: {error}"
        ))
    })?;
    Ok(())
}

fn resolve_operation(operation: &HostOperation) -> Result<HostOperation, BootstrapExecutionError> {
    let HostOperation::MountApfsVolume { mountpoint, volume } = operation else {
        return Ok(operation.clone());
    };
    let VolumeRef::ExistingExact(exact_identifier) = volume;
    let mountpoint = mountpoint.to_str().ok_or_else(|| {
        BootstrapExecutionError::Host(HostError::new(format!(
            "APFS mountpoint is not UTF-8: {mountpoint:?}"
        )))
    })?;
    Ok(HostOperation::RunCommand(HostCommand::new(
        DISKUTIL,
        [
            "mount",
            "-nobrowse",
            "-mountPoint",
            mountpoint,
            exact_identifier,
        ],
    )))
}

fn apply_operation<H>(host: &H, operation: &HostOperation) -> Result<(), BootstrapExecutionError>
where
    H: BootstrapHost + ?Sized,
{
    match operation {
        HostOperation::VerifyZfsDelegation {
            parent,
            required_root,
        } => host
            .verify_zfs_delegation(parent, required_root)
            .map_err(BootstrapExecutionError::Host),
        HostOperation::GuardMountpoint {
            path,
            role,
            substrate,
        } => match host
            .inspect_mountpoint(path)
            .map_err(BootstrapExecutionError::Host)?
        {
            MountpointState::Missing
            | MountpointState::EmptyDirectory
            | MountpointState::ReclaimableStub { .. } => Ok(()),
            MountpointState::NonEmptyDirectoryWithoutMount => {
                Err(BootstrapExecutionError::MaskedData(path.clone()))
            }
            MountpointState::Mounted { marker } => {
                require_mounted_marker(marker.as_deref(), *role, *substrate)
                    .map(|_| ())
                    .map_err(|source| BootstrapExecutionError::MountGuard {
                        path: path.clone(),
                        source,
                    })
            }
        },
        HostOperation::EnsureDirectory(path) => host
            .create_dir_all(path)
            .map_err(BootstrapExecutionError::Host),
        HostOperation::EnsureOwnedDirectory {
            path,
            uid,
            gid,
            mode,
        } => host
            .ensure_owned_directory(path, *uid, *gid, *mode)
            .map_err(BootstrapExecutionError::Host),
        HostOperation::ReclaimMountpoint(path) => host
            .reclaim_mountpoint(path)
            .map_err(BootstrapExecutionError::Host),
        HostOperation::MountApfsVolume { .. } => {
            Err(BootstrapExecutionError::UnresolvedMountOperation)
        }
        HostOperation::RunCommand(command) => run_host_command(host, command).map(|_| ()),
        HostOperation::ProvisionApfsVolumes { container, volumes } => host
            .provision_apfs_volumes(container, volumes)
            .map_err(BootstrapExecutionError::Host),
        HostOperation::PinVolumesInFstab { pins } => host
            .pin_volumes_in_fstab(pins)
            .map_err(BootstrapExecutionError::Host),
        HostOperation::ReportVolumeIssue { .. } => Ok(()),
        HostOperation::WriteMarkerAtomic { path, marker } => {
            let contents = marker.to_json().map_err(BootstrapExecutionError::Marker)?;
            host.write_file_atomic(path, &contents)
                .map_err(BootstrapExecutionError::Host)
        }
    }
}

fn run_host_command<H>(
    host: &H,
    command: &HostCommand,
) -> Result<HostCommandOutput, BootstrapExecutionError>
where
    H: BootstrapHost + ?Sized,
{
    let output = host
        .run_command(command)
        .map_err(BootstrapExecutionError::Host)?;
    if output.succeeded() {
        Ok(output)
    } else {
        Err(BootstrapExecutionError::CommandFailed(
            HostCommandFailure::new(command.clone(), output),
        ))
    }
}

#[derive(Debug, Error)]
pub enum BootstrapExecutionError {
    #[error(transparent)]
    Host(HostError),
    #[error("blocking lane failed: {0}")]
    BlockingLane(String),
    #[error("refusing markerless non-empty mountpoint {0:?}")]
    MaskedData(PathBuf),
    #[error("mountpoint guard failed for {path:?}: {source}")]
    MountGuard {
        path: PathBuf,
        source: MountGuardError,
    },
    #[error("{0}")]
    CommandFailed(HostCommandFailure),
    #[error(transparent)]
    Marker(MarkerError),
    #[error("APFS mount operation reached execution without an exact DeviceIdentifier")]
    UnresolvedMountOperation,
    #[error("cannot identify the newly created APFS volume: {0}")]
    CreatedVolumeOutput(String),
    #[error("new APFS volume failed exact diskutil info attestation: {0}")]
    CreatedVolumeAttestation(String),
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use super::{
        RETIRED_PROJECTS_NAMESPACE, RETIREMENTS_NAMESPACE, VOLUME_MARKER_FILE,
        is_reserved_store_namespace,
    };

    /// One grammar for every store-root walker. `cache` and `temp` are the near-misses that have
    /// to stay usable as repository owners, and the empty name is not a namespace at all.
    #[test]
    fn reserved_store_namespaces_share_one_complete_grammar() {
        for name in [
            "caches",
            "telemetry",
            "gateway",
            "mnt",
            "run",
            "tmp",
            "quarantine",
            VOLUME_MARKER_FILE,
            ".staging",
            ".trash",
            RETIREMENTS_NAMESPACE,
            RETIRED_PROJECTS_NAMESPACE,
        ] {
            assert!(is_reserved_store_namespace(name), "{name}");
        }
        for name in ["acme", "widget", "cache", "temp", ""] {
            assert!(!is_reserved_store_namespace(name), "{name}");
        }
    }

    fn store_marker(root: &Path, version: u32) {
        std::fs::write(
            root.join(super::VOLUME_MARKER_FILE),
            format!(r#"{{"version":{version},"role":"store","substrate":"apfs"}}"#),
        )
        .expect("store marker");
    }

    /// A store-root directory shaped like an owner, with a `<repo>/repository.json` even, is
    /// passed over unless cowshed marked it; a marked reserved name is still never an owner.
    #[test]
    fn only_marked_owners_are_enumerated() {
        use super::{OWNER_MARKER_FILE, project_owner_directories, write_owner_marker};
        let root = crate::temp_root::TempRoot::new("owner-scan");
        store_marker(&root, 2);
        for repo in ["acme/widget", "archive/widget", "telemetry/widget"] {
            let project = root.join(repo);
            std::fs::create_dir_all(&project).expect("project fixture");
            std::fs::write(
                project.join(crate::repository::REPOSITORY_BINDING_FILE),
                b"{}",
            )
            .expect("binding fixture");
        }
        write_owner_marker(&root.join("acme")).expect("mark acme");
        write_owner_marker(&root.join("acme")).expect("marking again keeps the marker");
        std::fs::write(root.join("telemetry").join(OWNER_MARKER_FILE), b"").expect("marker");
        assert_eq!(
            project_owner_directories(&root).expect("owner scan"),
            vec![root.join("acme")]
        );
    }

    /// A store whose volume marker predates owner markers is refused by every enumeration, naming
    /// the store and the command that migrates it.
    #[test]
    fn an_unmigrated_store_refuses_enumeration_naming_the_store_and_setup() {
        use super::{OwnerScanError, project_owner_directories};
        let root = crate::temp_root::TempRoot::new("owner-scan-v1");
        store_marker(&root, 1);
        let error = project_owner_directories(&root).expect_err("a v1 store was enumerated");
        assert!(
            matches!(&error, OwnerScanError::Unmigrated { store, found: 1 } if store == &*root),
            "{error:?}"
        );
        let message = error.to_string();
        assert!(
            message.contains(&root.display().to_string()) && message.contains("`cowshed setup`"),
            "{message}"
        );
    }

    /// The migration marks exactly the directories that hold a project binding, records the
    /// current layout last, and finds nothing to do once the store is current.
    #[test]
    fn setup_marks_owners_with_a_project_binding_and_records_the_layout() {
        use super::{
            OWNER_MARKER_FILE, VolumeMarker, mark_project_owners, project_owner_directories,
        };
        let root = crate::temp_root::TempRoot::new("owner-migration");
        store_marker(&root, 1);
        let bound = root.join("acme/widget");
        std::fs::create_dir_all(&bound).expect("project fixture");
        std::fs::write(
            bound.join(crate::repository::REPOSITORY_BINDING_FILE),
            b"{}",
        )
        .expect("binding fixture");
        std::fs::create_dir_all(root.join("acme/half-adopted")).expect("unbound sibling");
        // A directory dropped in the store root: files, and a directory with no binding.
        let foreign = root.join("telemetry-archive-2026-10-19");
        std::fs::create_dir_all(foreign.join("2026-10-19")).expect("foreign fixture");
        std::fs::write(foreign.join("process-1.arrow"), b"").expect("foreign file");
        std::fs::create_dir_all(root.join("run/widget")).expect("reserved fixture");
        std::fs::write(
            root.join("run/widget")
                .join(crate::repository::REPOSITORY_BINDING_FILE),
            b"{}",
        )
        .expect("reserved binding");

        assert_eq!(
            mark_project_owners(&root).expect("migration"),
            vec![root.join("acme")]
        );
        assert!(
            !foreign.join(OWNER_MARKER_FILE).exists(),
            "a guess was marked"
        );
        assert!(!root.join("run").join(OWNER_MARKER_FILE).exists());
        let marker = VolumeMarker::from_json(
            &std::fs::read(root.join(super::VOLUME_MARKER_FILE)).expect("store marker"),
        )
        .expect("current marker");
        assert!(marker.is_current(), "{marker:?}");
        assert_eq!(
            project_owner_directories(&root).expect("owner scan"),
            vec![root.join("acme")]
        );
        assert_eq!(
            mark_project_owners(&root).expect("second migration"),
            Vec::<PathBuf>::new()
        );
    }
}
