//! Prune orphaned gitignored-only manifest directories after a tree movement (`land` fast-forward
//! and `rebase` / `rebase --continue`).
//!
//! When a commit deletes (or renames away) a Cargo workspace member crate or npm workspace package
//! under a glob (`crates/*`, `packages/*`), Git removes only the tracked files. Any gitignored
//! build residue left behind inside that directory (`dist/`, `.cache/`, `node_modules/`, `target/`)
//! keeps the empty-of-sources directory alive on disk, where Cargo's workspace glob still matches
//! it and fails immediately on the missing `Cargo.toml`.
//!
//! Safety comes first: a directory is removed only when its manifest was deleted between `old_head`
//! and `new_head`, every path component from the repository root to the directory is a real
//! directory (never a symlink), neither `Cargo.toml` nor `package.json` exists on disk there, Git
//! tracks zero files beneath it, and Git reports zero non-ignored untracked files beneath it.

use std::cmp::Reverse;
use std::collections::BTreeSet;
use std::ffi::{OsStr, OsString};
use std::fs;
use std::io::ErrorKind;
use std::os::unix::ffi::OsStrExt;
use std::path::{Component, Path, PathBuf};
use std::process::Output;
use std::sync::Arc;

use crate::api::dto::GitOid;
use crate::error::{CowshedError, Result};

const MANIFEST_NAMES: [&[u8]; 2] = [b"Cargo.toml", b"package.json"];
const PROTECTED_COMPONENTS: [&[u8]; 2] = [b".git", b".cowshed"];

/// Observed filesystem and Git facts for one candidate deleted-manifest directory.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct DirPruneFacts {
    /// Every path component from the repository root through `<dir>` exists as a real directory
    /// (not a symlink or non-directory).
    is_real_dir: bool,
    /// Whether `<dir>/Cargo.toml` or `<dir>/package.json` still exists on disk.
    manifest_present_on_disk: bool,
    /// Whether `git ls-files --cached -- <dir>` reported any tracked/indexed entry.
    has_tracked_files: bool,
    /// Whether `git ls-files --others --exclude-standard -- <dir>` reported any non-ignored
    /// untracked entry.
    has_unignored_untracked_files: bool,
}

/// Pure decision on whether a candidate directory may be pruned.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PruneDecision {
    Prune,
    Keep(KeepReason),
}

/// Why a candidate directory was preserved.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum KeepReason {
    NotRealDir,
    ManifestPresent,
    HasTrackedFiles,
    HasUnignoredUntrackedFiles,
}

/// Pure decision: prune `<dir>` if and only if all four safety invariants hold.
#[must_use]
const fn decide_prune(facts: &DirPruneFacts) -> PruneDecision {
    if !facts.is_real_dir {
        PruneDecision::Keep(KeepReason::NotRealDir)
    } else if facts.manifest_present_on_disk {
        PruneDecision::Keep(KeepReason::ManifestPresent)
    } else if facts.has_tracked_files {
        PruneDecision::Keep(KeepReason::HasTrackedFiles)
    } else if facts.has_unignored_untracked_files {
        PruneDecision::Keep(KeepReason::HasUnignoredUntrackedFiles)
    } else {
        PruneDecision::Prune
    }
}

/// Pure core: extract unique candidate parent directories from the NUL-separated output of
/// `git diff --no-renames --diff-filter=D --name-only -z <old_head> <new_head> --`.
///
/// Only paths ending in `/Cargo.toml` or `/package.json` with a non-empty, plain-relative parent
/// directory (never repository root, never containing `.git` or `.cowshed`) are returned, ordered
/// deepest-first (descending component count, then ascending lexicographic) so nested crates are
/// pruned before any deleted enclosing package.
#[must_use]
fn deleted_manifest_dirs(nul_separated_paths: &[u8]) -> Vec<PathBuf> {
    let mut dirs = BTreeSet::new();
    for raw in nul_separated_paths
        .split(|byte| *byte == 0)
        .filter(|entry| !entry.is_empty())
    {
        let path = Path::new(OsStr::from_bytes(raw));
        let Some(file_name) = path.file_name() else {
            continue;
        };
        if !MANIFEST_NAMES.contains(&file_name.as_bytes()) {
            continue;
        }
        let Some(parent) = path.parent() else {
            continue;
        };
        if !is_safe_relative_dir(parent) {
            continue;
        }
        dirs.insert(parent.to_path_buf());
    }
    let mut ordered: Vec<PathBuf> = dirs.into_iter().collect();
    ordered.sort_by(|left, right| {
        let left_depth = left.components().count();
        let right_depth = right.components().count();
        Reverse(left_depth)
            .cmp(&Reverse(right_depth))
            .then_with(|| {
                left.as_os_str()
                    .as_bytes()
                    .cmp(right.as_os_str().as_bytes())
            })
    });
    ordered
}

/// Pure core: strict non-root ancestors of `dir` from deepest to shallowest, stopping before the
/// repository root or any protected/non-normal path component.
#[must_use]
fn prunable_empty_ancestors(dir: &Path) -> Vec<PathBuf> {
    let mut ancestors = Vec::new();
    for ancestor in dir.ancestors().skip(1) {
        if !is_safe_relative_dir(ancestor) {
            break;
        }
        ancestors.push(ancestor.to_path_buf());
    }
    ancestors
}

/// Whether `dir` is a non-empty plain-relative directory path containing no `.git` or `.cowshed`
/// component.
#[must_use]
fn is_safe_relative_dir(dir: &Path) -> bool {
    let mut has_component = false;
    for component in dir.components() {
        match component {
            Component::Normal(segment) => {
                if PROTECTED_COMPONENTS.contains(&segment.as_bytes()) {
                    return false;
                }
                has_component = true;
            }
            Component::Prefix(_)
            | Component::RootDir
            | Component::CurDir
            | Component::ParentDir => {
                return false;
            }
        }
    }
    has_component
}

/// Build a Git literal pathspec `:(literal)<dir>` so directory names containing glob characters or
/// leading colons are matched literally.
#[must_use]
fn literal_pathspec(dir: &Path) -> OsString {
    let mut spec = OsString::from(":(literal)");
    spec.push(dir.as_os_str());
    spec
}

enum GitMode<'a> {
    Confined { store_root: &'a Arc<Path> },
    Host,
}

/// Prune orphaned gitignored-only manifest directories in `root` after its checked-out tree moved
/// from `old_head` to `new_head`, using confined controller Git under `store_root`.
///
/// # Errors
/// Returns an error if Git cannot inspect the repository diff or index, or if an unexpected I/O
/// error occurs while inspecting or removing a candidate directory.
pub(crate) async fn prune_deleted_manifest_dirs_sandboxed(
    store_root: &Arc<Path>,
    root: &Path,
    old_head: &GitOid,
    new_head: &GitOid,
) -> Result<Vec<PathBuf>> {
    prune_deleted_manifest_dirs_with(root, old_head, new_head, GitMode::Confined { store_root })
        .await
}

/// Prune orphaned gitignored-only manifest directories in `root` after its checked-out tree moved
/// from `old_head` to `new_head`, using host Git (`git -C <root>`).
///
/// # Errors
/// Returns an error if Git cannot inspect the repository diff or index, or if an unexpected I/O
/// error occurs while inspecting or removing a candidate directory.
pub async fn prune_deleted_manifest_dirs_host(
    root: &Path,
    old_head: &GitOid,
    new_head: &GitOid,
) -> Result<Vec<PathBuf>> {
    prune_deleted_manifest_dirs_with(root, old_head, new_head, GitMode::Host).await
}

async fn prune_deleted_manifest_dirs_with(
    root: &Path,
    old_head: &GitOid,
    new_head: &GitOid,
    mode: GitMode<'_>,
) -> Result<Vec<PathBuf>> {
    if old_head == new_head {
        return Ok(Vec::new());
    }
    let diff = run_git_query(
        &mode,
        root,
        vec![
            OsString::from("diff"),
            OsString::from("--no-renames"),
            OsString::from("--diff-filter=D"),
            OsString::from("--name-only"),
            OsString::from("-z"),
            OsString::from(old_head.as_str()),
            OsString::from(new_head.as_str()),
            OsString::from("--"),
        ],
        "list deleted files across tree update",
    )
    .await?;
    let candidates = deleted_manifest_dirs(&diff.stdout);
    if candidates.is_empty() {
        return Ok(Vec::new());
    }

    let mut pruned = Vec::new();
    for dir in candidates {
        let is_real_dir = verify_real_dir_chain(root, &dir)?;
        if !is_real_dir {
            continue;
        }
        let abs_dir = root.join(&dir);
        let manifest_present_on_disk = manifest_exists_on_disk(&abs_dir)?;
        if manifest_present_on_disk {
            continue;
        }
        let pathspec = literal_pathspec(&dir);
        let tracked = run_git_query(
            &mode,
            root,
            vec![
                OsString::from("ls-files"),
                OsString::from("-z"),
                OsString::from("--cached"),
                OsString::from("--"),
                pathspec.clone(),
            ],
            "list tracked files in deleted manifest directory",
        )
        .await?;
        let has_tracked_files = !tracked.stdout.is_empty();
        if has_tracked_files {
            continue;
        }
        let untracked = run_git_query(
            &mode,
            root,
            vec![
                OsString::from("ls-files"),
                OsString::from("-z"),
                OsString::from("--others"),
                OsString::from("--exclude-standard"),
                OsString::from("--"),
                pathspec,
            ],
            "list non-ignored untracked files in deleted manifest directory",
        )
        .await?;
        let facts = DirPruneFacts {
            is_real_dir,
            manifest_present_on_disk,
            has_tracked_files,
            has_unignored_untracked_files: !untracked.stdout.is_empty(),
        };
        if decide_prune(&facts) == PruneDecision::Prune {
            remove_dir_tree(&abs_dir)?;
            prune_empty_ancestors(root, &dir)?;
            pruned.push(dir);
        }
    }
    Ok(pruned)
}

async fn run_git_query(
    mode: &GitMode<'_>,
    root: &Path,
    args: Vec<OsString>,
    operation: &'static str,
) -> Result<Output> {
    let store_root = match mode {
        GitMode::Confined { store_root } => Some(Arc::clone(store_root)),
        GitMode::Host => None,
    };
    let root_owned = root.to_path_buf();
    let output = tokio::task::spawn_blocking(move || -> Result<_> {
        let mut command = match store_root {
            Some(store_root) => crate::git::sandboxed_git_command_at(&store_root, &root_owned)?,
            None => {
                let mut command = std::process::Command::new("git");
                command
                    .arg("-C")
                    .arg(&root_owned)
                    .args([
                        "-c",
                        "core.hooksPath=/dev/null",
                        "-c",
                        "gc.auto=0",
                        "-c",
                        "maintenance.auto=false",
                    ])
                    .env("GIT_TERMINAL_PROMPT", "0");
                command
            }
        };
        command.args(&args);
        Ok(cowshed_os::deadline::output_by_progress(
            "git",
            &mut command,
            cowshed_os::deadline::Members::OwnGroup,
            cowshed_os::deadline::HEARTBEAT_SILENCE,
            &mut || None,
        ))
    })
    .await
    .map_err(|error| CowshedError::internal(format!("git task for {operation} failed: {error}")))??
    .map_err(|error| match error {
        cowshed_os::deadline::RunError::Spawn { source, .. } => {
            crate::git::git_spawn_error(&source)
        }
        error => CowshedError::environment_missing(
            format!("{operation} failed: {error}"),
            "the named git process stopped making progress: see what it waits for, then retry",
        ),
    })?;
    if !output.status.success() {
        return Err(CowshedError::integrity(
            format!(
                "{operation} in {} failed: {}",
                root.display(),
                crate::git::git_ended(&output)
            ),
            "inspect the repository state with `git status`",
        ));
    }
    Ok(output)
}

/// Verify that every component from `root` through `root.join(dir)` exists on disk as a real
/// directory, never following a symlink.
fn verify_real_dir_chain(root: &Path, dir: &Path) -> Result<bool> {
    let mut current = root.to_path_buf();
    for component in dir.components() {
        let Component::Normal(segment) = component else {
            return Ok(false);
        };
        current.push(segment);
        match fs::symlink_metadata(&current) {
            Ok(metadata) => {
                if !metadata.file_type().is_dir() {
                    return Ok(false);
                }
            }
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
            Err(error) => {
                return Err(CowshedError::environment_missing(
                    format!(
                        "cannot inspect deleted manifest directory {}: {error}",
                        current.display()
                    ),
                    "check permissions on the workspace checkout",
                ));
            }
        }
    }
    Ok(true)
}

/// Whether `Cargo.toml` or `package.json` still exists (as any entry, including a symlink) inside
/// `abs_dir`.
fn manifest_exists_on_disk(abs_dir: &Path) -> Result<bool> {
    for name in MANIFEST_NAMES {
        let candidate = abs_dir.join(OsStr::from_bytes(name));
        match fs::symlink_metadata(&candidate) {
            Ok(_) => return Ok(true),
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => {
                return Err(CowshedError::environment_missing(
                    format!(
                        "cannot inspect manifest path {}: {error}",
                        candidate.display()
                    ),
                    "check permissions on the workspace checkout",
                ));
            }
        }
    }
    Ok(false)
}

fn remove_dir_tree(abs_dir: &Path) -> Result<()> {
    match fs::remove_dir_all(abs_dir) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(CowshedError::environment_missing(
            format!(
                "cannot remove orphaned manifest directory {}: {error}",
                abs_dir.display()
            ),
            "check permissions or open handles on that directory, then remove it manually",
        )),
    }
}

fn prune_empty_ancestors(root: &Path, dir: &Path) -> Result<()> {
    for ancestor in prunable_empty_ancestors(dir) {
        if !verify_real_dir_chain(root, &ancestor)? {
            break;
        }
        let abs_ancestor = root.join(&ancestor);
        match fs::remove_dir(&abs_ancestor) {
            Ok(()) => {}
            Err(error)
                if matches!(
                    error.kind(),
                    ErrorKind::DirectoryNotEmpty | ErrorKind::AlreadyExists | ErrorKind::NotFound
                ) =>
            {
                break;
            }
            Err(error) => {
                return Err(CowshedError::environment_missing(
                    format!(
                        "cannot remove empty parent directory {}: {error}",
                        abs_ancestor.display()
                    ),
                    "check permissions on the workspace checkout",
                ));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::symlink;
    use std::path::{Path, PathBuf};

    use cowshed_os::test_backstop::CommandBackstop as _;

    use super::{
        DirPruneFacts, KeepReason, PruneDecision, decide_prune, deleted_manifest_dirs,
        prunable_empty_ancestors, prune_deleted_manifest_dirs_host,
    };
    use crate::api::dto::GitOid;
    use crate::temp_parent::scratch_parent;
    use crate::temp_root::TempRoot;

    fn nul_join(paths: &[&str]) -> Vec<u8> {
        let mut bytes = Vec::new();
        for path in paths {
            bytes.extend_from_slice(path.as_bytes());
            bytes.push(0);
        }
        bytes
    }

    #[test]
    fn deleted_manifest_dirs_extracts_dedups_filters_and_orders_deepest_first() {
        let input = nul_join(&[
            "Cargo.toml",
            "package.json",
            "packages/foo/Cargo.toml",
            "packages/foo/package.json",
            "packages/foo/src/lib.rs",
            "packages/foo/crates/bar/Cargo.toml",
            "packages/alpha/package.json",
            ".git/Cargo.toml",
            ".cowshed/pkg/package.json",
            "packages/.git/Cargo.toml",
            "../escape/Cargo.toml",
            "/abs/path/Cargo.toml",
            "./dot/Cargo.toml",
            "crates/zeta/Cargo.toml",
        ]);
        let dirs = deleted_manifest_dirs(&input);
        assert_eq!(
            dirs,
            vec![
                PathBuf::from("packages/foo/crates/bar"),
                PathBuf::from("crates/zeta"),
                PathBuf::from("packages/alpha"),
                PathBuf::from("packages/foo"),
            ]
        );
    }

    #[test]
    fn deleted_manifest_dirs_returns_empty_for_non_manifest_or_root_only_deletions() {
        assert!(deleted_manifest_dirs(b"").is_empty());
        assert!(
            deleted_manifest_dirs(&nul_join(&[
                "Cargo.toml",
                "package.json",
                "crates/a/src/lib.rs",
                "crates/a/Cargo.toml.bak",
                "crates/a/my-package.json",
            ]))
            .is_empty()
        );
    }

    #[test]
    fn decide_prune_requires_all_four_safety_checks() {
        let cases = [
            (
                "all safe",
                DirPruneFacts {
                    is_real_dir: true,
                    manifest_present_on_disk: false,
                    has_tracked_files: false,
                    has_unignored_untracked_files: false,
                },
                PruneDecision::Prune,
            ),
            (
                "not a real dir",
                DirPruneFacts {
                    is_real_dir: false,
                    manifest_present_on_disk: false,
                    has_tracked_files: false,
                    has_unignored_untracked_files: false,
                },
                PruneDecision::Keep(KeepReason::NotRealDir),
            ),
            (
                "manifest still on disk",
                DirPruneFacts {
                    is_real_dir: true,
                    manifest_present_on_disk: true,
                    has_tracked_files: false,
                    has_unignored_untracked_files: false,
                },
                PruneDecision::Keep(KeepReason::ManifestPresent),
            ),
            (
                "tracked files remain",
                DirPruneFacts {
                    is_real_dir: true,
                    manifest_present_on_disk: false,
                    has_tracked_files: true,
                    has_unignored_untracked_files: false,
                },
                PruneDecision::Keep(KeepReason::HasTrackedFiles),
            ),
            (
                "unignored untracked files remain",
                DirPruneFacts {
                    is_real_dir: true,
                    manifest_present_on_disk: false,
                    has_tracked_files: false,
                    has_unignored_untracked_files: true,
                },
                PruneDecision::Keep(KeepReason::HasUnignoredUntrackedFiles),
            ),
        ];
        for (label, facts, expected) in cases {
            assert_eq!(decide_prune(&facts), expected, "case: {label}");
        }
    }

    #[test]
    fn prunable_empty_ancestors_excludes_root_and_protected_dirs() {
        assert_eq!(
            prunable_empty_ancestors(Path::new("packages/group/crates/member")),
            vec![
                PathBuf::from("packages/group/crates"),
                PathBuf::from("packages/group"),
                PathBuf::from("packages"),
            ]
        );
        assert!(prunable_empty_ancestors(Path::new("solo")).is_empty());
        assert!(prunable_empty_ancestors(Path::new(".cowshed/foo")).is_empty());
    }

    fn run_git(root: &Path, args: &[&str]) -> String {
        let output = std::process::Command::new("git")
            .arg("-C")
            .arg(root)
            .args(args)
            .output_bounded()
            .expect("spawn git");
        assert!(
            output.status.success(),
            "git {args:?} in {} failed: {}",
            root.display(),
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).expect("utf-8 git output")
    }

    fn head_oid(root: &Path) -> GitOid {
        GitOid::new(run_git(root, &["rev-parse", "HEAD"]).trim().to_owned()).expect("valid oid")
    }

    fn init_workspace_repo(label: &str) -> (TempRoot, PathBuf) {
        let scratch = TempRoot::new_in(&scratch_parent(), label);
        let repo = scratch.join("repo");
        std::fs::create_dir_all(&repo).expect("create repo");
        run_git(&repo, &["init", "-q", "-b", "main"]);
        run_git(&repo, &["config", "user.email", "test@example.com"]);
        run_git(&repo, &["config", "user.name", "Test"]);
        std::fs::write(
            repo.join(".gitignore"),
            "dist/\n.cache/\nnode_modules/\ntarget/\n",
        )
        .expect("write .gitignore");
        std::fs::write(
            repo.join("Cargo.toml"),
            "[workspace]\nresolver = \"2\"\nmembers = [\"crates/*\"]\n",
        )
        .expect("write root Cargo.toml");
        write_crate(&repo, "crates/keep", "keep");
        write_crate(&repo, "crates/gone", "gone");
        run_git(&repo, &["add", "."]);
        run_git(&repo, &["commit", "-q", "-m", "initial workspace"]);
        (scratch, repo)
    }

    fn write_crate(repo: &Path, rel: &str, name: &str) {
        let dir = repo.join(rel);
        std::fs::create_dir_all(dir.join("src")).expect("create crate src");
        std::fs::write(
            dir.join("Cargo.toml"),
            format!("[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2021\"\n"),
        )
        .expect("write crate Cargo.toml");
        std::fs::write(dir.join("src/lib.rs"), "pub fn ok() -> u32 { 1 }\n")
            .expect("write crate lib.rs");
    }

    fn cargo_metadata_status(repo: &Path) -> std::process::Output {
        std::process::Command::new(std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into()))
            .args([
                "metadata",
                "--no-deps",
                "--format-version",
                "1",
                "--offline",
            ])
            .current_dir(repo)
            .output_bounded()
            .expect("spawn cargo metadata")
    }

    #[tokio::test]
    async fn host_prune_removes_gitignored_only_deleted_crate_so_cargo_metadata_succeeds() {
        let (_scratch, repo) = init_workspace_repo("prune-deleted-crate");
        let old = head_oid(&repo);
        // Simulate leftover gitignored build residue inside the crate being deleted.
        std::fs::create_dir_all(repo.join("crates/gone/dist")).expect("create dist");
        std::fs::write(repo.join("crates/gone/dist/bundle.js"), "ignored").expect("write dist");
        std::fs::create_dir_all(repo.join("crates/gone/.cache")).expect("create .cache");
        std::fs::write(repo.join("crates/gone/.cache/item"), "ignored").expect("write .cache");

        run_git(&repo, &["rm", "-q", "-r", "crates/gone"]);
        run_git(&repo, &["commit", "-q", "-m", "delete gone crate"]);
        let new = head_oid(&repo);

        // Before pruning, git left `crates/gone/dist`, breaking Cargo's workspace glob.
        assert!(repo.join("crates/gone/dist/bundle.js").exists());
        assert!(
            !cargo_metadata_status(&repo).status.success(),
            "orphan dir with gitignored residue must break cargo metadata before pruning"
        );

        let pruned = prune_deleted_manifest_dirs_host(&repo, &old, &new)
            .await
            .expect("prune deleted manifest dirs");
        assert_eq!(pruned, vec![PathBuf::from("crates/gone")]);
        assert!(!repo.join("crates/gone").exists());
        assert!(repo.join("crates/keep/Cargo.toml").exists());

        let metadata = cargo_metadata_status(&repo);
        assert!(
            metadata.status.success(),
            "cargo metadata must succeed after pruning: {}",
            String::from_utf8_lossy(&metadata.stderr)
        );
    }

    #[tokio::test]
    async fn host_prune_preserves_deleted_crate_with_non_ignored_untracked_file() {
        let (_scratch, repo) = init_workspace_repo("prune-preserves-wip");
        let old = head_oid(&repo);
        std::fs::create_dir_all(repo.join("crates/gone/dist")).expect("create dist");
        std::fs::write(repo.join("crates/gone/dist/out.js"), "ignored").expect("write dist");
        std::fs::create_dir_all(repo.join("crates/gone/sub")).expect("create sub");
        std::fs::write(repo.join("crates/gone/sub/notes.txt"), "user wip").expect("write notes");

        run_git(&repo, &["rm", "-q", "-r", "crates/gone"]);
        run_git(&repo, &["commit", "-q", "-m", "delete gone crate"]);
        let new = head_oid(&repo);

        let pruned = prune_deleted_manifest_dirs_host(&repo, &old, &new)
            .await
            .expect("prune call succeeds without removing user WIP");
        assert!(pruned.is_empty());
        assert_eq!(
            std::fs::read_to_string(repo.join("crates/gone/sub/notes.txt")).expect("read wip"),
            "user wip"
        );
    }

    #[tokio::test]
    async fn host_prune_preserves_directory_that_still_has_tracked_files() {
        let (_scratch, repo) = init_workspace_repo("prune-preserves-tracked");
        std::fs::write(repo.join("crates/gone/README.md"), "still tracked").expect("write readme");
        run_git(&repo, &["add", "crates/gone/README.md"]);
        run_git(&repo, &["commit", "-q", "-m", "add readme"]);
        let old = head_oid(&repo);

        std::fs::create_dir_all(repo.join("crates/gone/dist")).expect("create dist");
        std::fs::write(repo.join("crates/gone/dist/out.js"), "ignored").expect("write dist");
        run_git(&repo, &["rm", "-q", "crates/gone/Cargo.toml"]);
        run_git(&repo, &["commit", "-q", "-m", "delete only Cargo.toml"]);
        let new = head_oid(&repo);

        let pruned = prune_deleted_manifest_dirs_host(&repo, &old, &new)
            .await
            .expect("prune call succeeds");
        assert!(pruned.is_empty());
        assert!(repo.join("crates/gone/README.md").exists());
        assert!(repo.join("crates/gone/dist/out.js").exists());
    }

    #[tokio::test]
    async fn host_prune_never_touches_root_manifests() {
        let (_scratch, repo) = init_workspace_repo("prune-never-root");
        std::fs::write(repo.join("package.json"), "{}\n").expect("write root package.json");
        run_git(&repo, &["add", "package.json"]);
        run_git(&repo, &["commit", "-q", "-m", "add root package.json"]);
        let old = head_oid(&repo);

        run_git(&repo, &["rm", "-q", "Cargo.toml", "package.json"]);
        run_git(&repo, &["commit", "-q", "-m", "remove root manifests"]);
        let new = head_oid(&repo);

        let pruned = prune_deleted_manifest_dirs_host(&repo, &old, &new)
            .await
            .expect("prune call succeeds");
        assert!(pruned.is_empty());
        assert!(repo.join("crates/keep/Cargo.toml").exists());
    }

    #[tokio::test]
    async fn host_prune_catches_renamed_crate_and_never_follows_symlink() {
        let (scratch, repo) = init_workspace_repo("prune-rename-and-symlink");
        let old = head_oid(&repo);
        std::fs::create_dir_all(repo.join("crates/gone/dist")).expect("create dist");
        std::fs::write(repo.join("crates/gone/dist/out.js"), "ignored").expect("write dist");

        // Rename `crates/gone` -> `crates/renamed` (git default diff detects R100 without --no-renames).
        run_git(
            &repo,
            &[
                "mv",
                "crates/gone/Cargo.toml",
                "crates/keep/extra-copy.toml",
            ],
        );
        run_git(&repo, &["rm", "-q", "-r", "crates/gone"]);
        run_git(&repo, &["commit", "-q", "-m", "move manifest"]);
        let new = head_oid(&repo);

        let pruned = prune_deleted_manifest_dirs_host(&repo, &old, &new)
            .await
            .expect("prune renamed crate dir");
        assert_eq!(pruned, vec![PathBuf::from("crates/gone")]);
        assert!(!repo.join("crates/gone").exists());

        // Now place a symlink at `crates/gone` pointing to an external directory and re-run:
        // must never follow or delete the symlink or its target.
        let outside = scratch.join("outside");
        std::fs::create_dir_all(&outside).expect("create outside");
        std::fs::write(outside.join("secret.txt"), "keep").expect("write secret");
        symlink(&outside, repo.join("crates/gone")).expect("create symlink");

        let pruned_again = prune_deleted_manifest_dirs_host(&repo, &old, &new)
            .await
            .expect("symlink check succeeds");
        assert!(pruned_again.is_empty());
        assert!(outside.join("secret.txt").exists());
    }

    #[tokio::test]
    async fn host_prune_cleans_nested_package_and_empty_parent_chain() {
        let (_scratch, repo) = init_workspace_repo("prune-nested-and-parents");
        let nested_crate = repo.join("packages/group/crates/sub");
        std::fs::create_dir_all(nested_crate.join("src")).expect("create nested crate");
        std::fs::write(
            repo.join("packages/group/package.json"),
            "{\"name\":\"group\"}\n",
        )
        .expect("write group package.json");
        std::fs::write(
            nested_crate.join("Cargo.toml"),
            "[package]\nname = \"sub\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
        )
        .expect("write sub Cargo.toml");
        std::fs::write(nested_crate.join("src/lib.rs"), "").expect("write lib.rs");
        run_git(&repo, &["add", "packages"]);
        run_git(&repo, &["commit", "-q", "-m", "add nested group"]);
        let old = head_oid(&repo);

        std::fs::create_dir_all(nested_crate.join("target")).expect("create target");
        std::fs::write(nested_crate.join("target/a"), "ignored").expect("write target");
        std::fs::create_dir_all(repo.join("packages/group/node_modules/x"))
            .expect("create node_modules");
        std::fs::write(
            repo.join("packages/group/node_modules/x/index.js"),
            "ignored",
        )
        .expect("write node_modules");

        run_git(&repo, &["rm", "-q", "-r", "packages/group"]);
        run_git(&repo, &["commit", "-q", "-m", "remove nested group"]);
        let new = head_oid(&repo);

        let pruned = prune_deleted_manifest_dirs_host(&repo, &old, &new)
            .await
            .expect("prune nested dirs");
        assert_eq!(
            pruned,
            vec![
                PathBuf::from("packages/group/crates/sub"),
                PathBuf::from("packages/group"),
            ]
        );
        assert!(!repo.join("packages").exists());
    }
}
