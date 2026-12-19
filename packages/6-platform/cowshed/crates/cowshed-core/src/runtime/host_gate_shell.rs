//! Cached workspace shell activation for host-scoped gate commands (`ExecScope::HostGate`).
//!
//! A host gate runs on the host outside every sandbox, so it cannot use the sandboxed warm shell
//! pool. Without caching, a workspace whose `.envrc` evaluates a Nix/devenv shell pays a full cold
//! evaluation on every fresh fork. This module reuses [`super::shell_inherit`] with a project-scoped
//! host activation record in the cowshed store: on matching watched inputs and host baseline it
//! adopts the exported environment in milliseconds (relocating checkout paths and tail-sourcing
//! `.cowshed/env` / `.envrc-local`), and falls back to `direnv allow` + `direnv export json` on a
//! miss.

use cowshed_os::fork_lock::Spawn;
use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::io::Read as _;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Instant;

use crate::error::{CowshedError, Result};

use super::shell_inherit::{self, Placement};
use super::shell_watch::{ActivationEvidence, decode_direnv_watches, encode_direnv_diff};

/// Upper bound on `direnv export json` output kept in memory (matches `cowshed-shell`).
const MAX_EXPORT_BYTES: usize = 8 * 1024 * 1024;

/// Activate the workspace's `.envrc` on the host, adopting the project's cached host activation
/// record when every watched input and the host baseline still match.
///
/// Returns `Ok(None)` when `mount/.envrc` is absent or `direnv` is not on `baseline["PATH"]`.
pub(super) async fn activate(
    mount: &Path,
    record_path: &Path,
    baseline: &BTreeMap<OsString, OsString>,
) -> Result<Option<BTreeMap<OsString, OsString>>> {
    if !mount.join(".envrc").is_file() {
        return Ok(None);
    }
    let Some(direnv) = resolve_program("direnv", baseline.get(OsStr::new("PATH"))) else {
        return Ok(None);
    };
    let mount = mount.to_path_buf();
    let record_path = record_path.to_path_buf();
    let baseline = baseline.clone();
    tokio::task::spawn_blocking(move || activate_blocking(&mount, &record_path, &direnv, &baseline))
        .await
        .map_err(|error| CowshedError::internal(format!("host gate shell task failed: {error}")))?
        .map(Some)
}

fn activate_blocking(
    mount: &Path,
    record_path: &Path,
    direnv: &Path,
    baseline: &BTreeMap<OsString, OsString>,
) -> Result<BTreeMap<OsString, OsString>> {
    let started = Instant::now();
    let placement = Placement::of(mount, baseline, &[]);
    let miss = match shell_inherit::verify_at(record_path, &placement, baseline) {
        Ok(verified) => match adopt_verified(mount, direnv, baseline, &verified) {
            Ok(adopted) => {
                cowshed_os::eprintln!(
                    "cowshed: host gate adopted cached shell in {} ms",
                    started.elapsed().as_millis()
                );
                return Ok(adopted);
            }
            Err(reason) => reason,
        },
        Err(miss) => miss.to_string(),
    };

    cowshed_os::eprintln!("cowshed: host gate evaluating workspace shell: {miss}");
    ensure_allowed(direnv, mount, baseline)?;
    let diff = export_json(direnv, mount, baseline)?;
    let mut activated = baseline.clone();
    apply_diff(&mut activated, &diff);

    if let Some(watches) = activated
        .get(OsStr::new("DIRENV_WATCHES"))
        .and_then(|value| value.to_str())
    {
        match decode_direnv_watches(watches) {
            Ok(entries) => {
                let (_snapshot, contents) = ActivationEvidence::observe(&entries);
                if let Some(contents) = contents {
                    if let Some(parent) = record_path.parent()
                        && let Err(error) = std::fs::create_dir_all(parent)
                    {
                        cowshed_os::eprintln!(
                            "cowshed: host gate shell cache dir {} could not be created: {error}",
                            parent.display()
                        );
                    } else if let Err(error) = shell_inherit::write_record_at(
                        record_path,
                        &placement,
                        baseline,
                        &entries,
                        &contents,
                        &diff,
                    ) {
                        cowshed_os::eprintln!(
                            "cowshed: host gate shell export could not be cached at {}: {error}",
                            record_path.display()
                        );
                    }
                }
            }
            Err(error) => {
                cowshed_os::eprintln!(
                    "cowshed: host gate DIRENV_WATCHES could not be decoded ({error}); skipping cache write"
                );
            }
        }
    }

    Ok(activated)
}

fn adopt_verified(
    mount: &Path,
    direnv: &Path,
    baseline: &BTreeMap<OsString, OsString>,
    verified: &shell_inherit::VerifiedActivation,
) -> std::result::Result<BTreeMap<OsString, OsString>, String> {
    let mut staged = baseline.clone();
    apply_diff(&mut staged, verified.environment());
    for name in verified.from_tail() {
        staged.remove(OsStr::new(name));
    }
    if !verified.tail().is_empty() || !verified.from_tail().is_empty() {
        let dump = source_tail(direnv, mount, baseline, &staged, verified.tail())?;
        for name in verified.from_tail() {
            if !dump.contains_key(name) {
                return Err(format!(
                    "the inherited host shell had {name}, and this checkout's own files do not set it"
                ));
            }
        }
        for (name, value) in dump {
            if matches!(name.as_str(), "PWD" | "OLDPWD" | "SHLVL" | "_") {
                continue;
            }
            staged.insert(OsString::from(name), OsString::from(value));
        }
    }
    staged.insert(
        OsString::from("DIRENV_DIFF"),
        OsString::from(encode_direnv_diff(baseline, &staged)),
    );
    Ok(staged)
}

fn source_tail(
    direnv: &Path,
    mount: &Path,
    baseline: &BTreeMap<OsString, OsString>,
    environment: &BTreeMap<OsString, OsString>,
    tail: &[PathBuf],
) -> std::result::Result<BTreeMap<String, String>, String> {
    // WHY unbounded: `direnv status` reads direnv's own trust store and returns immediately.
    #[allow(clippy::disallowed_methods)]
    let status = direnv_command(direnv, mount, baseline)
        .arg("status")
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .map_err(|error| format!("cannot run direnv status: {error}"))?;
    let Some(bash) = String::from_utf8_lossy(&status.stdout)
        .lines()
        .find_map(|line| line.strip_prefix("bash_path ").map(PathBuf::from))
    else {
        return Err("direnv status names no bash_path".to_owned());
    };
    // WHY unbounded: sources only `.cowshed/env` and `.envrc-local` (local shell assignments)
    // and dumps the environment as JSON.
    #[allow(clippy::disallowed_methods)]
    let output = Command::new(bash)
        .env_clear()
        .envs(environment)
        .env("PWD", mount)
        .current_dir(mount)
        .arg("-c")
        .arg(r#"eval "$("$0" stdlib)" || exit; for rc; do source_env_if_exists "$rc" || exit; done; "$0" dump json"#)
        .arg(direnv)
        .args(tail)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .output()
        .map_err(|error| format!("cannot source checkout tail files: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "sourcing checkout tail files failed: {}",
            output.status
        ));
    }
    serde_json::from_slice(&output.stdout)
        .map_err(|error| format!("direnv dump json is not an environment: {error}"))
}

fn ensure_allowed(
    direnv: &Path,
    mount: &Path,
    baseline: &BTreeMap<OsString, OsString>,
) -> Result<()> {
    // WHY unbounded: `direnv status` inspects local trust files and returns immediately.
    #[allow(clippy::disallowed_methods)]
    let status = direnv_command(direnv, mount, baseline)
        .arg("status")
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .map_err(|error| {
            CowshedError::environment_missing(
                format!("cannot run direnv status for host gate: {error}"),
                "ensure direnv is installed and on PATH",
            )
        })?;
    if status.status.success()
        && String::from_utf8_lossy(&status.stdout).contains("Found RC allowed 0")
    {
        return Ok(());
    }
    // WHY unbounded: `direnv allow .` writes one local trust record and exits immediately.
    #[allow(clippy::disallowed_methods)]
    let allow = direnv_command(direnv, mount, baseline)
        .args(["allow", "."])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .status()
        .map_err(|error| {
            CowshedError::environment_missing(
                format!("cannot run direnv allow for host gate: {error}"),
                "ensure direnv is installed and on PATH",
            )
        })?;
    if !allow.success() {
        return Err(CowshedError::environment_missing(
            format!("direnv allow failed for {}: {allow}", mount.display()),
            "repair the workspace .envrc and retry",
        ));
    }
    Ok(())
}

fn export_json(
    direnv: &Path,
    mount: &Path,
    baseline: &BTreeMap<OsString, OsString>,
) -> Result<BTreeMap<String, Option<String>>> {
    let mut child = direnv_command(direnv, mount, baseline)
        .args(["export", "json"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn_locked()
        .map_err(|error| {
            CowshedError::environment_missing(
                format!("cannot run direnv export json for host gate: {error}"),
                "ensure direnv is installed and on PATH",
            )
        })?;
    let mut exported = Vec::new();
    let read = child
        .stdout
        .take()
        .ok_or_else(|| CowshedError::internal("direnv export json has no stdout pipe"))?
        .take(u64::try_from(MAX_EXPORT_BYTES + 1).unwrap_or(u64::MAX))
        .read_to_end(&mut exported);
    // WHY unbounded: a host gate's shell evaluation runs as long as its `.envrc` (e.g. a cold Nix
    // evaluation) takes; its stdout pipe has already reached EOF or the byte cap.
    #[allow(clippy::disallowed_methods)]
    let status = child.wait().map_err(|error| {
        CowshedError::internal(format!("waiting for direnv export json failed: {error}"))
    })?;
    read.map_err(|error| {
        CowshedError::internal(format!("reading direnv export json failed: {error}"))
    })?;
    if !status.success() {
        return Err(CowshedError::environment_missing(
            format!(
                "host gate shell activation failed for {}: {status}",
                mount.display()
            ),
            "repair the workspace .envrc and retry",
        ));
    }
    if exported.len() > MAX_EXPORT_BYTES {
        return Err(CowshedError::environment_missing(
            "direnv export json output exceeds its bound",
            "reduce environment output in .envrc",
        ));
    }
    if exported.iter().all(|byte| byte.is_ascii_whitespace()) {
        return Ok(BTreeMap::new());
    }
    serde_json::from_slice(&exported).map_err(|error| {
        CowshedError::environment_missing(
            format!("direnv export json is not an environment diff: {error}"),
            "repair the workspace .envrc and retry",
        )
    })
}

fn direnv_command(direnv: &Path, mount: &Path, baseline: &BTreeMap<OsString, OsString>) -> Command {
    let mut command = Command::new(direnv);
    command
        .env_clear()
        .envs(baseline)
        .env("PWD", mount)
        .current_dir(mount);
    command
}

fn apply_diff(
    environment: &mut BTreeMap<OsString, OsString>,
    diff: &BTreeMap<String, Option<String>>,
) {
    for (name, value) in diff {
        match value {
            Some(value) => {
                environment.insert(OsString::from(name), OsString::from(value));
            }
            None => {
                environment.remove(OsStr::new(name));
            }
        }
    }
}

fn resolve_program(name: &str, path: Option<&OsString>) -> Option<PathBuf> {
    let path = path?;
    std::env::split_paths(path)
        .map(|directory| directory.join(name))
        .find(|candidate| {
            std::fs::metadata(candidate).is_ok_and(|metadata| {
                metadata.is_file() && metadata.permissions().mode() & 0o111 != 0
            })
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn adopts_cached_host_shell_across_checkouts_without_reevaluating() {
        let Some(path) = std::env::var_os("PATH") else {
            return;
        };
        if resolve_program("direnv", Some(&path)).is_none() {
            return;
        }
        let temp = std::env::temp_dir().join(format!(
            "cowshed-host-gate-shell-{}",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&temp).expect("tempdir");
        let root = std::fs::canonicalize(&temp).expect("canonical tempdir");
        let home = root.join("home");
        let xdg_data = root.join("xdg-data");
        let xdg_config = root.join("xdg-config");
        std::fs::create_dir_all(&home).expect("home");
        std::fs::create_dir_all(&xdg_data).expect("xdg-data");
        std::fs::create_dir_all(&xdg_config).expect("xdg-config");

        let counter = root.join("evals.count");
        let record_path = root.join("store/host-shell/test/repo/activation.json");
        let envrc = format!(
            "echo x >> '{}'\nexport HOST_SHELL_ROOT=\"$PWD/sub\"\nsource_env_if_exists .cowshed/env\n",
            counter.display()
        );

        let checkout_a = root.join("ws-a");
        std::fs::create_dir_all(checkout_a.join(".cowshed")).expect("ws-a .cowshed");
        std::fs::write(checkout_a.join(".envrc"), &envrc).expect("ws-a .envrc");
        std::fs::write(
            checkout_a.join(".cowshed/env"),
            "export COWSHED_WORKSPACE=ws-a\n",
        )
        .expect("ws-a tail");

        let baseline = BTreeMap::from([
            (OsString::from("HOME"), home.into_os_string()),
            (OsString::from("PATH"), path),
            (OsString::from("XDG_DATA_HOME"), xdg_data.into_os_string()),
            (
                OsString::from("XDG_CONFIG_HOME"),
                xdg_config.into_os_string(),
            ),
        ]);

        let first = activate(&checkout_a, &record_path, &baseline)
            .await
            .expect("first activation")
            .expect("activated");
        assert_eq!(
            first.get(OsStr::new("HOST_SHELL_ROOT")),
            Some(&OsString::from(format!("{}/sub", checkout_a.display())))
        );
        assert_eq!(
            first.get(OsStr::new("COWSHED_WORKSPACE")),
            Some(&OsString::from("ws-a"))
        );
        assert!(
            record_path.is_file(),
            "host activation record must be written"
        );
        assert_eq!(
            std::fs::read_to_string(&counter)
                .expect("count")
                .lines()
                .count(),
            1
        );

        // Second checkout with identical .envrc adopts the cached record without re-evaluating.
        let checkout_b = root.join("ws-b");
        std::fs::create_dir_all(checkout_b.join(".cowshed")).expect("ws-b .cowshed");
        std::fs::write(checkout_b.join(".envrc"), &envrc).expect("ws-b .envrc");
        std::fs::write(
            checkout_b.join(".cowshed/env"),
            "export COWSHED_WORKSPACE=ws-b\n",
        )
        .expect("ws-b tail");

        let second = activate(&checkout_b, &record_path, &baseline)
            .await
            .expect("second activation")
            .expect("adopted");
        assert_eq!(
            std::fs::read_to_string(&counter)
                .expect("count")
                .lines()
                .count(),
            1,
            "second checkout must adopt cached host shell without re-running .envrc"
        );
        assert_eq!(
            second.get(OsStr::new("HOST_SHELL_ROOT")),
            Some(&OsString::from(format!("{}/sub", checkout_b.display())))
        );
        assert_eq!(
            second.get(OsStr::new("COWSHED_WORKSPACE")),
            Some(&OsString::from("ws-b"))
        );

        // Editing .envrc invalidates the cached host shell and triggers a fresh evaluation.
        std::fs::write(
            checkout_b.join(".envrc"),
            format!("{envrc}export HOST_SHELL_CHANGED=yes\n"),
        )
        .expect("edited .envrc");
        let third = activate(&checkout_b, &record_path, &baseline)
            .await
            .expect("third activation")
            .expect("re-evaluated");
        assert_eq!(
            std::fs::read_to_string(&counter)
                .expect("count")
                .lines()
                .count(),
            2,
            "edited .envrc must invalidate the cached host shell"
        );
        assert_eq!(
            third.get(OsStr::new("HOST_SHELL_CHANGED")),
            Some(&OsString::from("yes"))
        );
        let _ = std::fs::remove_dir_all(&root);
    }
}
