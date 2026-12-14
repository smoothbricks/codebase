//! Generic ephemeral directory sandbox: run one argv command confined to an arbitrary host
//! directory without adopting a project, creating a workspace, or contacting the cowshed daemon.
//!
//! Each invocation prepares an RAII-cleaned temporary state root outside `--dir <path>` holding:
//! - `home/`: private `HOME` and `XDG_*` directories (granted read-write in the sandbox)
//! - `tmp/`: private `exec_temp_dir` / `TMPDIR`
//! - `run/profiles/`: rendered sandbox profile file (`store_root = state_dir`)
//! - `port-zero.cjs`: read-only port-0 redirect preload for Node and Bun on macOS
//!
//! Host `$HOME` (including `~/.ssh`, `~/Desktop`, `~/Library/Keychains`), the host's cowshed
//! mount root, and `/private/cowshed` remain denied by the same Seatbelt / Landlock policy
//! engine used for adopted workspaces.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs::{self, DirBuilder};
use std::io;
use std::os::unix::fs::DirBuilderExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use cowshed_os::fork_lock::Spawn as _;

use crate::CowshedError;
use crate::capabilities::DetectedCapabilities;
use crate::exec::{
    self, ExecError, ExecOutcome, SandboxExecRequest, SpawnFailure, SpawnPlan, WrapperStage,
};
#[cfg(target_os = "macos")]
use crate::metadata::PortAllocation;
use crate::metadata::PortBlock;
use crate::port_zero;
use crate::sandbox::{RunSandboxMode, SandboxConfig, SandboxGrants, cowshed_root};
#[cfg(target_os = "macos")]
use crate::storage::bootstrap::FixturePortClaims;
use crate::workspace_environment::{PORT_BASE_ENV, PORT_BLOCK_SIZE_ENV, TEMP_DIR_ENV};

/// One request to run an argv command inside an ephemeral directory sandbox.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EphemeralSandboxRequest {
    /// Directory exposed as the sandboxed workspace root (`--dir <path>`).
    pub dir: PathBuf,
    /// Optional working directory relative to `dir` (`--cwd <rel>`).
    pub cwd: Option<PathBuf>,
    /// Additional host paths granted read-only access (`--read <path>`).
    pub read: Vec<PathBuf>,
    /// Explicit `KEY=VALUE` environment variables for the child (`--env <KEY=VALUE>`).
    pub env: Vec<(String, String)>,
    /// Read-write by default; [`RunSandboxMode::ReadOnly`] when `--ro` is set.
    pub mode: RunSandboxMode,
    /// Allow outbound loopback TCP to any localhost port instead of claiming a fixture port block.
    pub loopback_any: bool,
    /// Command program and arguments (`-- <cmd...>`).
    pub argv: Vec<OsString>,
}

/// RAII temporary state directory removed on drop (on normal exit, error, or unwind).
#[derive(Debug)]
struct StateRoot(PathBuf);

impl StateRoot {
    fn create(parent: &Path) -> Result<Self, CowshedError> {
        let canonical_parent = fs::canonicalize(parent).map_err(|error| {
            CowshedError::environment_missing(
                format!(
                    "cannot resolve temporary state parent {}: {error}",
                    parent.display()
                ),
                "ensure /tmp is accessible and writable",
            )
        })?;
        let created = cowshed_os::scratch::create_named(&canonical_parent, "cowshed-sandbox")
            .map_err(|error| {
                CowshedError::internal(format!(
                    "cannot create ephemeral sandbox state root under {}: {error}",
                    canonical_parent.display()
                ))
            })?;
        let canonical = fs::canonicalize(&created).map_err(|error| {
            let _ = fs::remove_dir_all(&created);
            CowshedError::internal(format!(
                "cannot resolve ephemeral sandbox state root {}: {error}",
                created.display()
            ))
        })?;
        Ok(Self(canonical))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for StateRoot {
    fn drop(&mut self) {
        match fs::remove_dir_all(&self.0) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => {
                cowshed_os::eprintln!(
                    "cowshed: cannot remove ephemeral sandbox state root {}: {error}",
                    self.0.display()
                );
            }
        }
    }
}

/// A validated, ready-to-launch ephemeral directory sandbox.
///
/// Owns its temporary state root (and, on macOS when `!loopback_any`, its claimed fixture port
/// block base) so both live for the child's lifetime and are cleaned up on drop.
#[derive(Debug)]
pub struct PreparedEphemeralSandbox {
    state_root: StateRoot,
    sandbox: SandboxConfig,
    plan: SpawnPlan,
    env: Vec<(OsString, OsString)>,
    #[cfg(target_os = "macos")]
    _port_claims: Option<FixturePortClaims>,
}

impl PreparedEphemeralSandbox {
    /// The rendered sandbox configuration.
    #[must_use]
    pub fn sandbox(&self) -> &SandboxConfig {
        &self.sandbox
    }

    /// The launcher spawn plan produced by [`exec::plan_exec`].
    #[must_use]
    pub fn plan(&self) -> &SpawnPlan {
        &self.plan
    }

    /// The clean child environment pairs that will be applied after `env_clear()`.
    #[must_use]
    pub fn env(&self) -> &[(OsString, OsString)] {
        &self.env
    }

    /// The RAII-owned temporary state directory holding `home/`, `tmp/`, `run/profiles/`, and
    /// `port-zero.cjs`.
    #[must_use]
    pub fn state_dir(&self) -> &Path {
        self.state_root.path()
    }

    /// The claimed macOS fixture port block, if any.
    #[must_use]
    pub fn port_block(&self) -> Option<PortBlock> {
        self.sandbox.port_block
    }

    /// Launch the planned command with a cleared environment, descriptor sweep, and inherited
    /// stdio, waiting until the child exits and cleaning up the temporary state root on return.
    ///
    /// # Errors
    ///
    /// Returns a [`CowshedError`] if descriptor preparation, spawning, or waiting fails.
    pub fn run(self) -> Result<ExecOutcome, CowshedError> {
        let mut command = Command::new(&self.plan.program);
        command
            .args(&self.plan.args)
            .current_dir(&self.plan.cwd)
            .env_clear()
            .envs(self.env.iter().map(|(key, value)| (key, value)))
            .stdin(Stdio::inherit())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit());
        exec::prepare_child_descriptors(&mut command)
            .map_err(ExecError::from)
            .map_err(map_exec_error)?;
        let mut child = command
            .spawn_locked()
            .map_err(exec::classify_spawn_error)
            .map_err(ExecError::from)
            .map_err(map_exec_error)?;
        // WHY unbounded: the sandboxed command is the whole work this runner executes in the
        // caller's place; it ends when the child exits or the caller interrupts it.
        #[allow(clippy::disallowed_methods)]
        let status = child
            .wait()
            .map_err(|source| SpawnFailure {
                stage: WrapperStage::Wait,
                source,
            })
            .map_err(ExecError::from)
            .map_err(map_exec_error)?;
        Ok(ExecOutcome { status })
    }
}

/// Prepare an ephemeral directory sandbox using the host's canonical `$HOME`, default mount root,
/// and canonical `/tmp` parent.
///
/// # Errors
///
/// Returns a [`CowshedError`] if `$HOME` or `--dir` cannot be resolved, any grant or `--cwd`
/// violates sandbox boundaries, a port block cannot be claimed, or profile planning fails.
pub fn prepare(
    request: &EphemeralSandboxRequest,
) -> Result<PreparedEphemeralSandbox, CowshedError> {
    let host_home = resolve_host_home()?;
    let mount_root = crate::host_dirs::default_mount_root(&host_home);
    let state_parent = default_state_parent()?;
    prepare_with_roots(request, &host_home, &mount_root, &state_parent)
}

/// Prepare an ephemeral directory sandbox using explicit host roots and state parent.
///
/// Exposed so callers and tests can verify the exact SBPL / Landlock policy, environment
/// isolation, and [`SpawnPlan`] without depending on ambient `$HOME` or `/tmp` write access.
///
/// # Errors
///
/// Returns a [`CowshedError`] if `--dir`, `--cwd`, `--read`, or `--env` fail validation, if the
/// state root would intersect `--dir`, or if sandbox profile generation fails.
pub fn prepare_with_roots(
    request: &EphemeralSandboxRequest,
    host_home: &Path,
    mount_root: &Path,
    state_parent: &Path,
) -> Result<PreparedEphemeralSandbox, CowshedError> {
    validate_env_pairs(&request.env)?;

    let workspace_mount = canonicalize_dir(&request.dir)?;
    let requested_cwd = match request.cwd.as_deref() {
        None => workspace_mount.clone(),
        Some(path) if path.as_os_str().is_empty() || path == Path::new(".") => {
            workspace_mount.clone()
        }
        Some(path) => path.to_path_buf(),
    };
    let cwd = exec::contained_cwd(&workspace_mount, &requested_cwd).map_err(map_exec_error)?;

    let mut read_grants = Vec::with_capacity(request.read.len() + 1);
    for path in &request.read {
        let canonical = fs::canonicalize(path).map_err(|error| {
            CowshedError::usage(
                format!("cannot resolve --read path {}: {error}", path.display()),
                "pass an existing file or directory path to --read",
            )
        })?;
        if !read_grants.contains(&canonical) {
            read_grants.push(canonical);
        }
    }

    let state_root = StateRoot::create(state_parent)?;
    let state_dir = state_root.path();
    if paths_intersect(state_dir, &workspace_mount) {
        return Err(CowshedError::sandbox_denied(
            format!(
                "ephemeral sandbox state root {} intersects --dir {}",
                state_dir.display(),
                workspace_mount.display()
            ),
            "pass a narrower directory to --dir that does not enclose the temporary state root",
        ));
    }

    let private_home = state_dir.join("home");
    let xdg_config = private_home.join(".config");
    let xdg_cache = private_home.join(".cache");
    let xdg_data = private_home.join(".local/share");
    let xdg_state = private_home.join(".local/state");
    let exec_temp_dir = state_dir.join("tmp");
    let profiles_dir = state_dir.join("run/profiles");
    for directory in [
        &private_home,
        &xdg_config,
        &xdg_cache,
        &xdg_data,
        &xdg_state,
        &exec_temp_dir,
        &profiles_dir,
    ] {
        create_private_dir(directory)?;
    }

    let preload_path = state_dir.join(
        port_zero::PRELOAD_NAME
            .to_str()
            .expect("PRELOAD_NAME is ASCII"),
    );
    fs::write(&preload_path, port_zero::PRELOAD).map_err(|error| {
        CowshedError::internal(format!(
            "cannot write port-zero preload {}: {error}",
            preload_path.display()
        ))
    })?;
    read_grants.push(preload_path.clone());

    #[cfg(target_os = "macos")]
    let (port_block, port_claims) = if request.loopback_any {
        (None, None)
    } else {
        let (block, claims) = claim_fixture_port_block()?;
        (Some(block), Some(claims))
    };
    #[cfg(not(target_os = "macos"))]
    let port_block: Option<PortBlock> = None;

    let sandbox = SandboxConfig {
        home: host_home.to_path_buf(),
        mount_root: mount_root.to_path_buf(),
        workspace_mount,
        shed_links: Vec::new(),
        exec_temp_dir: exec_temp_dir.clone(),
        store_root: state_dir.to_path_buf(),
        cpu_pool_directory: None,
        port_block,
        retained_port_blocks: Vec::new(),
        mode: request.mode,
        grants: SandboxGrants {
            read: read_grants,
            write: vec![private_home.clone()],
            deny_write: Vec::new(),
            deny: Vec::new(),
            egress: Vec::new(),
            loopback_any: request.loopback_any,
        },
        allowed_unix_sockets: Vec::new(),
        additional_denies: Vec::new(),
        git_worktree_repository: None,
        main_mount: None,
        build_volume_mount: None,
        build_cache_read_only: None,
        repository_caches: Vec::new(),
        program_directories: Vec::new(),
        capabilities: DetectedCapabilities::default(),
    };

    let plan = exec::plan_exec(
        SandboxExecRequest {
            argv: request.argv.clone(),
            cwd,
        },
        &sandbox,
    )
    .map_err(map_exec_error)?;

    let env = build_child_env(
        &private_home,
        &exec_temp_dir,
        host_home,
        mount_root,
        &request.env,
        port_block,
        &preload_path,
    )?;

    Ok(PreparedEphemeralSandbox {
        state_root,
        sandbox,
        plan,
        env,
        #[cfg(target_os = "macos")]
        _port_claims: port_claims,
    })
}

/// Prepare and run one ephemeral directory sandbox command.
///
/// # Errors
///
/// Returns any preparation, policy, spawn, or wait error.
pub fn run(request: &EphemeralSandboxRequest) -> Result<ExecOutcome, CowshedError> {
    prepare(request)?.run()
}

fn resolve_host_home() -> Result<PathBuf, CowshedError> {
    let home = std::env::var_os("HOME").ok_or_else(|| {
        CowshedError::environment_missing("HOME is not set", "set HOME to your login directory")
    })?;
    let home = PathBuf::from(home);
    fs::canonicalize(&home).map_err(|error| {
        CowshedError::environment_missing(
            format!("cannot resolve HOME {}: {error}", home.display()),
            "set HOME to an existing login directory",
        )
    })
}

fn default_state_parent() -> Result<PathBuf, CowshedError> {
    match fs::canonicalize("/tmp") {
        Ok(path) if path.is_dir() => Ok(path),
        _ => fs::canonicalize(std::env::temp_dir()).map_err(|error| {
            CowshedError::environment_missing(
                format!("cannot resolve temporary directory: {error}"),
                "ensure /tmp is accessible",
            )
        }),
    }
}

fn canonicalize_dir(dir: &Path) -> Result<PathBuf, CowshedError> {
    if dir.as_os_str().is_empty() {
        return Err(CowshedError::usage(
            "--dir must not be empty",
            "pass an existing directory to --dir <path>",
        ));
    }
    let canonical = fs::canonicalize(dir).map_err(|error| {
        CowshedError::usage(
            format!("cannot resolve --dir {}: {error}", dir.display()),
            "pass an existing directory to --dir <path>",
        )
    })?;
    if !canonical.is_dir() {
        return Err(CowshedError::usage(
            format!("--dir {} is not a directory", canonical.display()),
            "pass a directory path to --dir <path>",
        ));
    }
    Ok(canonical)
}

fn create_private_dir(path: &Path) -> Result<(), CowshedError> {
    let mut builder = DirBuilder::new();
    builder.recursive(true).mode(0o700);
    builder.create(path).map_err(|error| {
        CowshedError::internal(format!(
            "cannot create ephemeral sandbox directory {}: {error}",
            path.display()
        ))
    })
}

fn paths_intersect(left: &Path, right: &Path) -> bool {
    left.starts_with(right) || right.starts_with(left)
}

fn validate_env_pairs(pairs: &[(String, String)]) -> Result<(), CowshedError> {
    for (key, value) in pairs {
        if key.is_empty() || key.contains('=') || key.contains('\0') {
            return Err(CowshedError::usage(
                format!("invalid --env variable name `{key}`"),
                "pass --env KEY=VALUE with a non-empty variable name",
            ));
        }
        if value.contains('\0') {
            return Err(CowshedError::usage(
                format!("--env value for `{key}` must not contain NUL"),
                "remove NUL bytes from --env values",
            ));
        }
    }
    Ok(())
}

/// Build the clean child environment from an empty base (`env_clear()`).
fn build_child_env(
    private_home: &Path,
    exec_temp_dir: &Path,
    host_home: &Path,
    mount_root: &Path,
    extra_env: &[(String, String)],
    port_block: Option<PortBlock>,
    preload_path: &Path,
) -> Result<Vec<(OsString, OsString)>, CowshedError> {
    let mut env = BTreeMap::<String, String>::new();
    let home_text = utf8_path(private_home, "private HOME")?;
    let temp_text = utf8_path(exec_temp_dir, "private TMPDIR")?;

    env.insert("HOME".to_owned(), home_text.clone());
    env.insert(TEMP_DIR_ENV.to_owned(), temp_text);
    env.insert("XDG_CONFIG_HOME".to_owned(), format!("{home_text}/.config"));
    env.insert("XDG_CACHE_HOME".to_owned(), format!("{home_text}/.cache"));
    env.insert(
        "XDG_DATA_HOME".to_owned(),
        format!("{home_text}/.local/share"),
    );
    env.insert(
        "XDG_STATE_HOME".to_owned(),
        format!("{home_text}/.local/state"),
    );
    env.insert(
        "PATH".to_owned(),
        safe_tool_path(std::env::var_os("PATH").as_deref(), host_home, mount_root),
    );
    let lang = std::env::var("LANG")
        .ok()
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| "C.UTF-8".to_owned());
    env.insert("LANG".to_owned(), lang);

    for (key, value) in extra_env {
        env.insert(key.clone(), value.clone());
    }

    if let Some(block) = port_block {
        env.insert(PORT_BASE_ENV.to_owned(), block.base().to_string());
        env.insert(PORT_BLOCK_SIZE_ENV.to_owned(), block.size().to_string());
        let options = port_zero::loader_options(preload_path).map_err(|error| {
            CowshedError::internal(format!("cannot build port-zero loader options: {error}"))
        })?;
        for (variable, clause) in options {
            match env.get_mut(variable) {
                Some(existing) if !existing.trim().is_empty() => {
                    existing.push(' ');
                    existing.push_str(&clause);
                }
                _ => {
                    env.insert(variable.to_owned(), clause);
                }
            }
        }
    }

    Ok(env
        .into_iter()
        .map(|(key, value)| (OsString::from(key), OsString::from(value)))
        .collect())
}

fn utf8_path(path: &Path, label: &str) -> Result<String, CowshedError> {
    path.to_str().map(str::to_owned).ok_or_else(|| {
        CowshedError::internal(format!("{label} is not valid UTF-8: {}", path.display()))
    })
}

/// Filter ambient `PATH` entries to absolute system/toolchain directories outside `host_home`,
/// `mount_root`, and `/private/cowshed`, ensuring standard system directories remain available.
fn safe_tool_path(
    ambient_path: Option<&std::ffi::OsStr>,
    host_home: &Path,
    mount_root: &Path,
) -> String {
    let cowshed = cowshed_root();
    let mut kept = Vec::<PathBuf>::new();
    let mut push_if_safe = |candidate: PathBuf| {
        if !candidate.is_absolute()
            || paths_intersect(&candidate, host_home)
            || paths_intersect(&candidate, mount_root)
            || paths_intersect(&candidate, cowshed)
        {
            return;
        }
        if !kept.contains(&candidate) {
            kept.push(candidate);
        }
    };

    if let Some(ambient) = ambient_path {
        for entry in std::env::split_paths(ambient) {
            push_if_safe(entry);
        }
    }
    for fallback in [
        "/opt/homebrew/bin",
        "/usr/local/bin",
        "/usr/bin",
        "/bin",
        "/usr/sbin",
        "/sbin",
    ] {
        push_if_safe(PathBuf::from(fallback));
    }

    std::env::join_paths(&kept)
        .ok()
        .and_then(|joined| joined.into_string().ok())
        .unwrap_or_else(|| "/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin".to_owned())
}

/// Claim one free fixture port block on macOS, holding `base` in `FixturePortClaims` for the
/// child's lifetime while releasing `base+1..base+size` for child listeners.
#[cfg(target_os = "macos")]
fn claim_fixture_port_block() -> Result<(PortBlock, FixturePortClaims), CowshedError> {
    let candidates: Vec<PortBlock> = PortBlock::macos_candidates(PortAllocation::Fixture).collect();
    for block in candidates.into_iter().rev() {
        let claims = FixturePortClaims::default();
        let ports = block.ports().map_err(|error| {
            CowshedError::internal(format!("invalid candidate port block {block}: {error}"))
        })?;
        match ports.clone().try_for_each(|port| claims.claim(port)) {
            Ok(()) => {
                for port in ports.filter(|port| *port != block.base()) {
                    claims.release(port);
                }
                return Ok((block, claims));
            }
            Err(error) if error.kind() == io::ErrorKind::AddrInUse => {}
            Err(error) => {
                return Err(CowshedError::internal(format!(
                    "cannot claim ephemeral sandbox port block {block}: {error}"
                )));
            }
        }
    }
    Err(CowshedError::conflict(
        "every ephemeral sandbox port block is currently in use",
        "retry after other sandboxed commands exit, or pass --loopback-any",
    ))
}

fn map_exec_error(error: ExecError) -> CowshedError {
    match error {
        ExecError::InvalidRequest { message } => {
            CowshedError::usage(message, "check `cowshed sandbox --help`")
        }
        ExecError::SandboxDenied { message } => {
            CowshedError::sandbox_denied(message, "check --dir, --cwd, and --read boundaries")
        }
        ExecError::WrapperFailure { message, .. } => CowshedError::internal(message),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::os::unix::fs::PermissionsExt as _;

    use super::*;
    use crate::sandbox::{SandboxProfileRole, seatbelt_profile};
    use crate::temp_root::TempRoot;

    fn env_map(prepared: &PreparedEphemeralSandbox) -> BTreeMap<String, String> {
        prepared
            .env()
            .iter()
            .map(|(k, v)| {
                (
                    k.to_string_lossy().into_owned(),
                    v.to_string_lossy().into_owned(),
                )
            })
            .collect()
    }

    fn test_fixture() -> (TempRoot, PathBuf, PathBuf, PathBuf, PathBuf) {
        crate::sandbox::tests::name_launcher();
        let root = TempRoot::new_in(&crate::temp_parent::scratch_parent(), "ephemeral-sb");
        let work = root.join("work");
        let nested = work.join("sub/dir");
        let extra = root.join("extra-read");
        let state_parent = root.join("state-parent");
        fs::create_dir_all(&nested).unwrap();
        fs::create_dir_all(&extra).unwrap();
        fs::create_dir_all(&state_parent).unwrap();
        let host_home = PathBuf::from("/Users/tester");
        let default_mount = crate::host_dirs::default_mount_root(&host_home);
        assert!(default_mount.is_absolute());
        // Synthetic mount root distinct from any enclosing workspace's real mount root so tests
        // running inside `cowshed exec` do not place their scratch state under `mount_root`.
        let mount_root = PathBuf::from("/private/var/folders/cowshed/999999/mnt");
        (root, work, extra, state_parent, mount_root)
    }

    #[test]
    fn prepare_builds_isolated_state_root_policy_env_and_cleans_up_on_drop() {
        let (_root, work, extra, state_parent, mount_root) = test_fixture();
        let host_home = PathBuf::from("/Users/tester");
        let request = EphemeralSandboxRequest {
            dir: work.clone(),
            cwd: Some(PathBuf::from("sub/dir")),
            read: vec![extra.clone()],
            env: vec![
                ("FOO".to_owned(), "bar".to_owned()),
                (
                    "NODE_OPTIONS".to_owned(),
                    "--max-old-space-size=2048".to_owned(),
                ),
            ],
            mode: RunSandboxMode::ReadWrite,
            loopback_any: false,
            argv: vec![OsString::from("echo"), OsString::from("hello")],
        };

        let prepared = prepare_with_roots(&request, &host_home, &mount_root, &state_parent)
            .expect("prepare ephemeral sandbox");
        let state_dir = prepared.state_dir().to_path_buf();

        // State root is outside --dir and mode 0700.
        let canonical_work = fs::canonicalize(&work).unwrap();
        assert!(!paths_intersect(&state_dir, &canonical_work));
        let mode = fs::metadata(&state_dir).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o700);
        assert!(state_dir.join("home").is_dir());
        assert!(state_dir.join("tmp").is_dir());
        assert!(state_dir.join("run/profiles").is_dir());
        assert_eq!(
            fs::read(state_dir.join("port-zero.cjs")).unwrap(),
            port_zero::PRELOAD
        );

        // SandboxConfig sets host home + default mount root + private home write grant + extra read.
        let config = prepared.sandbox();
        assert_eq!(config.home, host_home);
        assert_eq!(config.mount_root, mount_root);
        assert_eq!(config.workspace_mount, canonical_work);
        assert_eq!(config.exec_temp_dir, state_dir.join("tmp"));
        assert_eq!(config.store_root, state_dir);
        assert_eq!(config.mode, RunSandboxMode::ReadWrite);
        assert!(config.grants.write.contains(&state_dir.join("home")));
        assert!(
            config
                .grants
                .read
                .contains(&fs::canonicalize(&extra).unwrap())
        );

        // Plan points at the launcher, profile under state_dir/run/profiles, and child cwd + argv.
        let plan = prepared.plan();
        assert_eq!(plan.program, crate::sandbox::launcher().unwrap().program());
        assert_eq!(plan.cwd, canonical_work.join("sub/dir"));
        let start = plan.command_start();
        assert_eq!(&plan.args[start..], ["echo", "hello"]);
        let profile_arg = PathBuf::from(&plan.args[start - 2]);
        assert!(profile_arg.starts_with(state_dir.join("run/profiles")));

        // Verify generated policy denies host $HOME, secrets, mount_root, and /private/cowshed.
        let rendered = seatbelt_profile(config, SandboxProfileRole::ExecutedChild)
            .unwrap()
            .into_text();
        #[cfg(not(target_os = "macos"))]
        assert!(!rendered.is_empty());
        #[cfg(target_os = "macos")]
        {
            assert!(
                rendered.contains("(deny file-read* (subpath \"/Users/tester\"))"),
                "SBPL must deny host HOME (including ~/Desktop): {rendered}"
            );
            assert!(
                rendered.contains("/Users/tester/.ssh"),
                "SBPL must deny host ~/.ssh: {rendered}"
            );
            assert!(
                rendered.contains("/Users/tester/Library/Keychains"),
                "SBPL must deny host ~/Library/Keychains: {rendered}"
            );
            assert!(
                rendered.contains("/private/cowshed"),
                "SBPL must deny /private/cowshed: {rendered}"
            );
            assert!(
                rendered.contains(&mount_root.display().to_string()),
                "SBPL must deny mount_root: {rendered}"
            );
            assert!(
                rendered.contains(&format!(
                    "(allow file-read* (subpath \"{}\"))",
                    canonical_work.display()
                )) && rendered.contains(&format!(
                    "(allow file-write* (subpath \"{}\"))",
                    canonical_work.display()
                )),
                "SBPL must allow workspace read-write: {rendered}"
            );
            assert!(
                !rendered.contains("(allow network-outbound (remote tcp \"localhost:*\"))"),
                "bounded loopback must not allow wildcard localhost: {rendered}"
            );
        }

        // Verify clean environment isolation.
        let env = env_map(&prepared);
        assert_eq!(
            env.get("HOME").map(String::as_str),
            Some(state_dir.join("home").to_str().unwrap())
        );
        assert_eq!(
            env.get("TMPDIR").map(String::as_str),
            Some(state_dir.join("tmp").to_str().unwrap())
        );
        assert_eq!(
            env.get("XDG_CONFIG_HOME").map(String::as_str),
            Some(state_dir.join("home/.config").to_str().unwrap())
        );
        assert_eq!(
            env.get("XDG_CACHE_HOME").map(String::as_str),
            Some(state_dir.join("home/.cache").to_str().unwrap())
        );
        assert_eq!(
            env.get("XDG_DATA_HOME").map(String::as_str),
            Some(state_dir.join("home/.local/share").to_str().unwrap())
        );
        assert_eq!(
            env.get("XDG_STATE_HOME").map(String::as_str),
            Some(state_dir.join("home/.local/state").to_str().unwrap())
        );
        assert_eq!(env.get("FOO").map(String::as_str), Some("bar"));
        assert!(!env.contains_key("AWS_SECRET_ACCESS_KEY"));
        let path_value = env.get("PATH").expect("PATH set");
        for entry in std::env::split_paths(path_value) {
            assert!(
                !paths_intersect(&entry, &host_home),
                "PATH must not include host home entry: {}",
                entry.display()
            );
            assert!(
                !paths_intersect(&entry, &mount_root),
                "PATH must not include mount_root entry: {}",
                entry.display()
            );
        }

        #[cfg(target_os = "macos")]
        {
            let block = prepared.port_block().expect("macOS claims a fixture block");
            assert!(PortAllocation::Fixture.contains(block));
            assert_eq!(
                env.get(PORT_BASE_ENV).map(String::as_str),
                Some(block.base().to_string().as_str())
            );
            assert_eq!(
                env.get(PORT_BLOCK_SIZE_ENV).map(String::as_str),
                Some(block.size().to_string().as_str())
            );
            let node_options = env.get("NODE_OPTIONS").expect("NODE_OPTIONS set");
            assert!(
                node_options.starts_with("--max-old-space-size=2048 --require="),
                "port-zero preload must append to caller NODE_OPTIONS: {node_options}"
            );
            let bun_options = env.get("BUN_OPTIONS").expect("BUN_OPTIONS set");
            assert!(
                bun_options.starts_with("--preload="),
                "port-zero preload must set BUN_OPTIONS: {bun_options}"
            );
            // Base port is held by FixturePortClaims while prepared lives.
            let bind_err =
                std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, block.base()))
                    .expect_err("claimed port block base must stay bound");
            assert_eq!(bind_err.kind(), io::ErrorKind::AddrInUse);
        }

        // RAII cleanup removes the temporary state root on drop.
        drop(prepared);
        assert!(
            !state_dir.exists(),
            "state root {} must be removed on drop",
            state_dir.display()
        );
    }

    #[test]
    fn read_only_and_loopback_any_modes_shape_policy_and_env() {
        let (_root, work, _extra, state_parent, mount_root) = test_fixture();
        let host_home = PathBuf::from("/Users/tester");
        let request = EphemeralSandboxRequest {
            dir: work.clone(),
            cwd: None,
            read: Vec::new(),
            env: Vec::new(),
            mode: RunSandboxMode::ReadOnly,
            loopback_any: true,
            argv: vec![OsString::from("true")],
        };

        let prepared = prepare_with_roots(&request, &host_home, &mount_root, &state_parent)
            .expect("prepare read-only loopback-any sandbox");
        assert_eq!(prepared.sandbox().mode, RunSandboxMode::ReadOnly);
        assert!(prepared.sandbox().grants.loopback_any);
        assert!(prepared.port_block().is_none());

        let env = env_map(&prepared);
        assert!(!env.contains_key(PORT_BASE_ENV));
        assert!(!env.contains_key(PORT_BLOCK_SIZE_ENV));
        assert!(!env.contains_key("NODE_OPTIONS"));
        assert!(!env.contains_key("BUN_OPTIONS"));

        #[cfg(target_os = "macos")]
        {
            let rendered = seatbelt_profile(prepared.sandbox(), SandboxProfileRole::ExecutedChild)
                .unwrap()
                .into_text();
            let canonical_work = fs::canonicalize(&work).unwrap();
            assert!(
                rendered.contains("(allow network-outbound (remote tcp \"localhost:*\"))"),
                "loopback-any must allow wildcard localhost TCP: {rendered}"
            );
            assert!(
                rendered.contains(&format!(
                    "(allow file-read* (subpath \"{}\"))",
                    canonical_work.display()
                )),
                "read-only mode must allow workspace read: {rendered}"
            );
            assert!(
                !rendered.contains(&format!(
                    "(allow file-write* (subpath \"{}\"))",
                    canonical_work.display()
                )),
                "read-only mode must not grant workspace write: {rendered}"
            );
        }
    }

    #[test]
    fn cwd_traversal_and_protected_read_grants_are_refused() {
        let (root, work, _extra, state_parent, mount_root) = test_fixture();
        let host_home = root.join("fake-home");
        let fake_ssh = host_home.join(".ssh");
        fs::create_dir_all(&fake_ssh).unwrap();
        let host_home = fs::canonicalize(&host_home).unwrap();
        let fake_ssh = fs::canonicalize(&fake_ssh).unwrap();

        // --cwd escaping --dir is refused as SandboxDenied.
        let escape = EphemeralSandboxRequest {
            dir: work.clone(),
            cwd: Some(PathBuf::from("../extra-read")),
            read: Vec::new(),
            env: Vec::new(),
            mode: RunSandboxMode::ReadWrite,
            loopback_any: true,
            argv: vec![OsString::from("true")],
        };
        let err = prepare_with_roots(&escape, &host_home, &mount_root, &state_parent).unwrap_err();
        assert_eq!(err.code, crate::ErrorCode::SandboxDenied);

        // --read pointing into ~/.ssh is refused as SandboxDenied.
        let secret_read = EphemeralSandboxRequest {
            dir: work.clone(),
            cwd: None,
            read: vec![fake_ssh],
            env: Vec::new(),
            mode: RunSandboxMode::ReadWrite,
            loopback_any: true,
            argv: vec![OsString::from("true")],
        };
        let err =
            prepare_with_roots(&secret_read, &host_home, &mount_root, &state_parent).unwrap_err();
        assert_eq!(err.code, crate::ErrorCode::SandboxDenied);

        // --read pointing at a nonexistent path is refused as Usage.
        let missing_read = EphemeralSandboxRequest {
            dir: work.clone(),
            cwd: None,
            read: vec![root.join("does-not-exist")],
            env: Vec::new(),
            mode: RunSandboxMode::ReadWrite,
            loopback_any: true,
            argv: vec![OsString::from("true")],
        };
        let err =
            prepare_with_roots(&missing_read, &host_home, &mount_root, &state_parent).unwrap_err();
        assert_eq!(err.code, crate::ErrorCode::Usage);

        // --dir enclosing state_parent is refused as SandboxDenied.
        let enclosing_dir = EphemeralSandboxRequest {
            dir: root.to_path_buf(),
            cwd: None,
            read: Vec::new(),
            env: Vec::new(),
            mode: RunSandboxMode::ReadWrite,
            loopback_any: true,
            argv: vec![OsString::from("true")],
        };
        let err =
            prepare_with_roots(&enclosing_dir, &host_home, &mount_root, &state_parent).unwrap_err();
        assert_eq!(err.code, crate::ErrorCode::SandboxDenied);
    }

    #[test]
    fn safe_tool_path_strips_host_home_and_mount_root_entries() {
        let host_home = Path::new("/Users/tester");
        let mount_root = Path::new("/private/var/folders/cowshed/502/mnt");
        let ambient = OsString::from(
            "/Users/tester/.cargo/bin:/private/var/folders/cowshed/502/mnt/org/repo/bin:/private/cowshed/store/bin:/nix/store/abc-tool/bin:/usr/bin:relative/dir",
        );
        let filtered = safe_tool_path(Some(&ambient), host_home, mount_root);
        let entries: Vec<PathBuf> = std::env::split_paths(&filtered).collect();
        assert!(entries.contains(&PathBuf::from("/nix/store/abc-tool/bin")));
        assert!(entries.contains(&PathBuf::from("/usr/bin")));
        assert!(!entries.contains(&PathBuf::from("/Users/tester/.cargo/bin")));
        assert!(!entries.contains(&PathBuf::from(
            "/private/var/folders/cowshed/502/mnt/org/repo/bin"
        )));
        assert!(!entries.contains(&PathBuf::from("/private/cowshed/store/bin")));
        assert!(!entries.contains(&PathBuf::from("relative/dir")));
    }
}
