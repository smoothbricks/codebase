//! The installed cowshed is one slot, and this is what decides who may fill it
//! (05_gateway.md "The installed cowshed": "The install slot" and "Build records and the basis").
//!
//! Two installers once ran within the hour, neither aware of the other: one installed a gc fix,
//! the other had a full-width build running from a commit that predated it, and setup's guard
//! compared commit *times*. A sibling committed later sorts as newer while carrying none of the
//! other's fixes, so the second install would have taken the fix back out and said nothing.
//!
//! Two rules close that, each the only way past its own failure:
//!
//! * **One install at a time.** [`InstallSlot`] is an exclusive `flock(2)` on
//!   `dev.cowshed/install.lock` — the lock `lockf(1)` takes, so a shell `lockf <file> …` waits
//!   in the same line — held for the whole install. A second installer waits, and judges against
//!   whatever was installed while it waited, because the judgement runs after the lock is taken.
//! * **Contain what is installed.** [`judge`] admits a build only when an adopted project's own
//!   `main` holds its commit, and that main shows the build holding every installed commit, by
//!   ancestry or patch identity (`GitRepository::commits_not_held`) — an identity question, not
//!   `cowshed rm`'s content one. Main is the authority because it is the one repository that
//!   outlives every shed: the commit a shed built from may be rebased away when it lands, and the
//!   shed itself removed, while main only moves forward.

use crate::build_record::{BuildRecord, lost_commits_refusal, unproven_refusal};
use cowshed_core::git::GitRepository;
use cowshed_core::{CowshedError, Result};
use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// The install slot's lock file, beside `bin` in `dev.cowshed`. Never removed: uninstall removes
/// what the slot holds, not the line to fill it.
pub use cowshed_core::host_dirs::INSTALL_LOCK_NAME;

/// The install slot, held: an exclusive lock on [`INSTALL_LOCK_NAME`], which the kernel drops
/// when this value is dropped or the process dies, so no crash leaves the slot held.
#[derive(Debug)]
pub struct InstallSlot {
    _lock: File,
}

impl InstallSlot {
    /// Take the slot, waiting in line behind any install that holds it.
    ///
    /// The wait is said on stderr before it starts: an install that sits silent behind another
    /// one reads as a hang.
    pub async fn take(support_directory: &Path) -> Result<Self> {
        let path = support_directory.join(INSTALL_LOCK_NAME);
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(&path)
            .map_err(|error| slot_error(&path, "open", &error))?;
        let lock = match lock.try_lock() {
            Ok(()) => lock,
            Err(std::fs::TryLockError::WouldBlock) => {
                cowshed_os::eprintln!(
                    "cowshed: another install holds {}; waiting for it to finish",
                    path.display()
                );
                let waited = path.clone();
                let slot = path.clone();
                let census = cowshed_core::storage::bootstrap::CanonicalRoots::global().census();
                // WHY unbounded: queued, not silent: an installer waits in line behind the install
                // ahead, said on stderr first and its holder named again once per HOLDER_REPORT; that
                // install's release at its end, or the kernel's at its exit, ends the wait, and the
                // operator may interrupt.
                #[allow(clippy::disallowed_methods)]
                let locked = tokio::task::spawn_blocking(move || {
                    cowshed_os::flock::queued(
                        &slot,
                        cowshed_os::flock::HOLDER_REPORT,
                        |lock| cowshed_core::held_lock::holders(&census, lock),
                        || loop {
                            match lock.lock() {
                                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                                taken => return taken,
                            }
                        },
                    )
                    .map(|()| lock)
                })
                .await;
                locked
                    .map_err(|error| {
                        CowshedError::internal(format!(
                            "waiting for {} failed: {error}",
                            waited.display()
                        ))
                    })?
                    .map_err(|error| slot_error(&path, "lock", &error))?
            }
            Err(std::fs::TryLockError::Error(error)) => {
                return Err(slot_error(&path, "lock", &error));
            }
        };
        Ok(Self { _lock: lock })
    }

    /// Whether an install holds the slot in `support_directory` — read without taking the slot
    /// from it.
    ///
    /// A shared `flock(2)` tried without blocking conflicts with the holder's exclusive one, so
    /// it fails exactly while an install holds the slot. When the slot is free it succeeds and
    /// is let go at once; an installer arriving in that instant waits for it as it would for any
    /// install, and says so.
    pub fn observe(support_directory: &Path) -> Result<bool> {
        let path = support_directory.join(INSTALL_LOCK_NAME);
        let lock = match OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(&path)
        {
            Ok(lock) => lock,
            // No install ever took the slot on this host.
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(slot_error(&path, "open", &error)),
        };
        match lock.try_lock_shared() {
            Ok(()) => Ok(false),
            Err(std::fs::TryLockError::WouldBlock) => Ok(true),
            Err(std::fs::TryLockError::Error(error)) => Err(slot_error(&path, "lock", &error)),
        }
    }
}

/// A land step's wait for the install in progress, if one is (05_gateway.md, "A land step waits
/// for an install in progress"): an install takes the slot exclusive until the gateway it
/// restarted serves, so a step that starts meanwhile waits for it and then reaches the new
/// gateway, saying so on stderr. The wait holds nothing afterwards, so an install never waits on
/// a land step: holding the slot for the whole step made every install wait on the longest gate
/// (measured 2026-10-21, when two gates were killed to let an install run). A daemon connection
/// refused later in the step, mid-restart, waits for that install too
/// (`supervisor_manager::connect_across_install`). Answers whether it waited: a step that did
/// may now be another build than the daemon the install left ([`continue_as_installed`]).
pub async fn wait_for_install(support_directory: &Path) -> Result<bool> {
    let support = support_directory.to_path_buf();
    let path = support_directory.join(INSTALL_LOCK_NAME);
    let census = cowshed_core::storage::bootstrap::CanonicalRoots::global().census();
    tokio::task::spawn_blocking(move || {
        cowshed_core::host_dirs::wait_for_running_install(&census, &support)
    })
    .await
    .map_err(|error| {
        CowshedError::internal(format!("waiting for {} failed: {error}", path.display()))
    })?
    .map_err(|error| slot_error(&path, "lock", &error))
}

/// The stored copy the stable name in `support_directory` points to, as a command with `argv[0]`
/// set to `cowshed` and no arguments yet. Reads the stable symlink once so a later rename does not
/// change what runs.
pub fn installed_command(support_directory: &Path) -> Result<std::process::Command> {
    let bin = support_directory.join("bin");
    let stable = bin.join(crate::launchd::COWSHED_BINARY_NAME);
    let named = std::fs::read_link(&stable).map_err(|error| {
        CowshedError::environment_missing(
            format!(
                "an install replaced this cowshed while the land step waited, and the installed \
                 cowshed {} cannot be read: {error}",
                stable.display()
            ),
            "rerun the land step with the installed cowshed",
        )
    })?;
    let copy = bin.join(named);
    let mut command = std::process::Command::new(&copy);
    {
        use std::os::unix::process::CommandExt as _;
        command.arg0(crate::launchd::COWSHED_BINARY_NAME);
    }
    Ok(command)
}

/// The command that carries a land step on as the installed cowshed, with this process's own
/// arguments (05_gateway.md, "A land step waits for an install in progress"). A step that waited
/// for an install is still the build it started as, and the daemon the install left refuses that
/// build: measured 2026-10-21, a land's gate passed in 1,503 s, its next step waited for an
/// install, and the daemon refused it as another build (exit 4), throwing the green gate away.
/// So the step execs the stored copy the stable name says now, in place: the same pid, cwd,
/// environment and descriptors, so the land's watchdog and log go on with it. The stable name is
/// read once, here: the copy it names is the one this exec runs, whatever renames it afterwards.
pub fn continue_as_installed(support_directory: &Path) -> Result<std::process::Command> {
    let mut command = installed_command(support_directory)?;
    command.args(std::env::args_os().skip(1));
    Ok(command)
}

/// Where a land step began: the stored copy the stable name named then. A step an install
/// replaced since — while it waited for that install at its start, or while it ran before its turn
/// — is still the build it started as, and the daemon the install left refuses it.
pub struct StepStart {
    support: PathBuf,
    installed: Option<PathBuf>,
}

impl StepStart {
    /// Read the stable name in `support_directory` now, as a land step begins.
    pub fn at(support_directory: &Path) -> Self {
        Self {
            support: support_directory.to_path_buf(),
            installed: installed_copy(support_directory),
        }
    }

    /// Whether the stable name names another copy than it did when the step began: an install
    /// replaced the installed cowshed since. A step that goes on as the installed cowshed reads it
    /// afresh, so it never goes on as the same copy twice.
    pub fn replaced(&self) -> bool {
        installed_copy(&self.support) != self.installed
    }

    pub fn support(&self) -> &Path {
        &self.support
    }
}

/// The copy the stable name in `support_directory` names; `None` when it names none or cannot
/// be read, which no install leaves.
fn installed_copy(support_directory: &Path) -> Option<PathBuf> {
    std::fs::read_link(
        support_directory
            .join("bin")
            .join(crate::launchd::COWSHED_BINARY_NAME),
    )
    .ok()
}

fn slot_error(path: &Path, operation: &str, error: &io::Error) -> CowshedError {
    CowshedError::environment_missing(
        format!(
            "could not {operation} the install slot {}: {error}",
            path.display()
        ),
        format!(
            "repair {}, then rerun the install",
            cowshed_core::host_dirs::SUPPORT_DIRECTORY_DISPLAY
        ),
    )
}

/// The adopted mains that judge an install, with the store whose controller Git reads them: the
/// CLI process serves the host store, a test its own (04_sandbox.md, "Exec pipeline" step 4).
#[derive(Clone)]
pub struct Mains {
    pub store: Arc<Path>,
    pub roots: Vec<PathBuf>,
}

/// Whether the build at `source`, recording `candidate`, may replace the installed build
/// recording `installed`, judged in the adopted mains of `mains`.
///
/// The main whose checked-out branch holds the candidate's commit is the one that judges it: the
/// branch `land` merges into and `rm` measures against (02_workspaces.md, "Lanes"). No such
/// main is a refusal: a commit only a shed holds may be rebased away when it lands, so what it
/// contains is not yet a question with a lasting answer. In that main, every commit the installed
/// build carries must be held by the candidate; one that is not is named in the refusal. A
/// comparison git cannot make — the installed commit absent from that main — is a refusal too:
/// not knowing is not permission, and installing on it is the silent revert this replaces.
pub async fn judge(
    source: &Path,
    candidate: &BuildRecord,
    installed: &BuildRecord,
    mains: &Mains,
) -> Result<()> {
    let mut searched = Vec::with_capacity(mains.roots.len());
    for main in &mains.roots {
        let repository = GitRepository::from_root(&mains.store, main);
        let branch = match repository.current_branch().await {
            Ok(Some(branch)) => branch,
            Ok(None) => {
                searched.push(format!(
                    "{} has a detached HEAD, so no branch of it holds anything",
                    main.display()
                ));
                continue;
            }
            Err(error) => {
                searched.push(format!(
                    "{}'s checked-out branch could not be read: {}",
                    main.display(),
                    error.message
                ));
                continue;
            }
        };
        match repository
            .commit_is_ancestor(&candidate.commit, &format!("refs/heads/{branch}"))
            .await
        {
            Ok(true) => {
                let lost = repository
                    .commits_not_held(&candidate.commit, &installed.commit)
                    .await
                    .map_err(|error| {
                        unproven_refusal(
                            source,
                            candidate,
                            installed,
                            &format!(
                                "{} holds the build's commit on {branch} but \
                                 cannot compare it with the installed one: {}",
                                main.display(),
                                error.message
                            ),
                        )
                    })?;
                return match lost.is_empty() {
                    true => Ok(()),
                    false => Err(lost_commits_refusal(source, candidate, installed, &lost)),
                };
            }
            Ok(false) => searched.push(format!("{}'s {branch} does not hold it", main.display())),
            Err(error) => searched.push(format!(
                "{} could not be read: {}",
                main.display(),
                error.message
            )),
        }
    }
    let reason = match searched.is_empty() {
        true => String::from("no project is adopted on this host to judge it against"),
        false => format!(
            "its commit is on no adopted project's checked-out branch ({}); a build's contents \
             are judged once its commit is on its main's branch, so land it and install the \
             build of that branch",
            searched.join("; ")
        ),
    };
    Err(unproven_refusal(source, candidate, installed, &reason))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use cowshed_os::test_backstop::CommandBackstop as _;
    use std::ffi::OsStr;
    use std::fs;
    use std::process::Command;

    /// A scratch repository standing in for an adopted main: a real git repository on a real
    /// filesystem, so the containment it answers is git's own. What it is not is the host's
    /// adopted-project registry; [`judge`] is handed its path the way the registry would.
    pub(crate) struct Main {
        pub root: PathBuf,
        /// The fixture's own store under the canonical `/tmp` parent, where its controller Git
        /// writes sandbox profiles (08_testing.md, "Fixtures").
        store: Arc<Path>,
    }

    impl Main {
        pub(crate) fn new(label: &str) -> Self {
            // The judgement runs controller Git under its sandbox. Linux has no system launcher
            // and a test binary is not its own, so it names the one built with it; macOS's is
            // `sandbox-exec`.
            #[cfg(target_os = "linux")]
            crate::sandbox_launcher::name(cowshed_core::sandbox::name_launcher);
            let nonce = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos();
            let root = std::env::temp_dir().join(format!(
                "cowshed-basis-{label}-{}-{nonce}",
                std::process::id()
            ));
            fs::create_dir_all(&root).expect("main root");
            let store = fs::canonicalize("/tmp")
                .expect("canonical /tmp")
                .join(format!(
                    "cowshed-basis-store-{label}-{}-{nonce}",
                    std::process::id()
                ));
            fs::create_dir_all(&store).expect("fixture store");
            let main = Self {
                root,
                store: Arc::from(store),
            };
            main.git(["init", "-q", "-b", "main", "."]);
            main.commit("base.txt", "base\n", "base", 1_000);
            main
        }

        pub(crate) fn git<I, S>(&self, args: I) -> String
        where
            I: IntoIterator<Item = S>,
            S: AsRef<OsStr>,
        {
            git_at(&self.root, args, None)
        }

        /// Commit `contents` to `file` on the current branch at commit time `time`, and return
        /// the build record a release build of that commit would carry.
        pub(crate) fn commit(
            &self,
            file: &str,
            contents: &str,
            message: &str,
            time: u64,
        ) -> BuildRecord {
            fs::write(self.root.join(file), contents).expect("write file");
            self.git(["add", "-A"]);
            git_at(&self.root, ["commit", "-q", "-m", message], Some(time));
            self.head(time)
        }

        pub(crate) fn head(&self, time: u64) -> BuildRecord {
            BuildRecord {
                commit: self.git(["rev-parse", "HEAD"]).trim().to_owned(),
                commit_time: time,
            }
        }

        /// This main alone, as the adopted-project registry would hand it to [`judge`].
        pub(crate) fn mains(&self) -> Mains {
            Mains {
                store: Arc::clone(&self.store),
                roots: vec![self.root.clone()],
            }
        }
    }

    impl Drop for Main {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.root);
            let _ = fs::remove_dir_all(&self.store);
        }
    }

    fn git_at<I, S>(root: &Path, args: I, time: Option<u64>) -> String
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        let mut command = Command::new("git");
        command
            .arg("-C")
            .arg(root)
            .args(args)
            .env("GIT_AUTHOR_NAME", "fixture")
            .env("GIT_AUTHOR_EMAIL", "fixture@example.invalid")
            .env("GIT_COMMITTER_NAME", "fixture")
            .env("GIT_COMMITTER_EMAIL", "fixture@example.invalid")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_SYSTEM", "/dev/null");
        if let Some(time) = time {
            let date = format!("@{time} +0000");
            command
                .env("GIT_AUTHOR_DATE", &date)
                .env("GIT_COMMITTER_DATE", &date);
        }
        let output = command.output_bounded().expect("run git");
        assert!(
            output.status.success(),
            "git failed in {}: {}",
            root.display(),
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).expect("git output is UTF-8")
    }

    const SOURCE: &str = "/Users/dev/checkout/dist/bin/darwin-arm64/cowshed";

    async fn judged(main: &Main, candidate: &BuildRecord, installed: &BuildRecord) -> Result<()> {
        judge(Path::new(SOURCE), candidate, installed, &main.mains()).await
    }

    /// Today's collision, reproduced: two siblings of one parent on main, the later-committed one
    /// lacking the earlier one's gc fix. The clock calls it newer; containment names the fix it
    /// would remove, with both builds and the override.
    #[tokio::test]
    async fn a_later_sibling_that_lacks_the_installed_fix_is_refused_naming_the_fix() {
        let main = Main::new("sibling");
        main.git(["checkout", "-q", "-b", "gc-fix"]);
        let installed = main.commit(
            "gc.rs",
            "judge strays by the ignore rules\n",
            "fix(cowshed): judge strays by the project ignore rules",
            2_000,
        );
        main.git(["checkout", "-q", "main"]);
        let sibling = main.commit(
            "release.txt",
            "next prerelease\n",
            "chore(release): prepare next prerelease",
            3_000,
        );

        let refusal = judged(&main, &sibling, &installed)
            .await
            .expect_err("a sibling lacking the installed fix is refused");
        assert_eq!(refusal.code.as_str(), "conflict");
        assert!(refusal.message.contains(SOURCE), "{}", refusal.message);
        assert!(
            refusal.message.contains(sibling.short_commit()),
            "{}",
            refusal.message
        );
        assert!(
            refusal.message.contains(installed.short_commit()),
            "{}",
            refusal.message
        );
        assert!(
            refusal
                .message
                .contains("fix(cowshed): judge strays by the project ignore rules"),
            "the refusal names the fix it would remove: {}",
            refusal.message
        );
        assert!(refusal.hint.contains("--downgrade"), "{}", refusal.hint);
        assert!(
            refusal.hint.contains(installed.short_commit()),
            "{}",
            refusal.hint
        );
        cowshed_os::eprintln!("refusal: {}\nhint: {}", refusal.message, refusal.hint);
    }

    /// An adopted main on `master` judges as one on `main` does: the branch main's checkout has
    /// checked out is the one that has to hold the build (02_workspaces.md, "Lanes").
    #[tokio::test]
    async fn a_main_on_master_judges_a_build_its_checked_out_branch_holds() {
        let main = Main::new("master");
        main.git(["branch", "-q", "-m", "main", "master"]);
        let installed = main.commit("gc.rs", "first\n", "fix(cowshed): first", 2_000);
        let candidate = main.commit("gc.rs", "second\n", "fix(cowshed): second", 3_000);

        judged(&main, &candidate, &installed)
            .await
            .expect("master holds the candidate and everything the installed build carries");
    }

    /// A build of main that descends from the installed commit holds everything it carries.
    #[tokio::test]
    async fn a_descendant_on_main_is_admitted() {
        let main = Main::new("descendant");
        let installed = main.commit("gc.rs", "fixed\n", "fix(cowshed): the gc fix", 2_000);
        let newer = main.commit("next.rs", "next\n", "feat(cowshed): the next thing", 1_500);
        judged(&main, &newer, &installed)
            .await
            .expect("a descendant holds the installed commit, whatever the clock says");
    }

    /// Work that reached main under another commit — rebased when it landed, cherry-picked, or
    /// squashed from a single commit — is held by patch identity, so the build of main that
    /// carries it is admitted although the installed commit is no ancestor of it.
    #[tokio::test]
    async fn a_fix_that_landed_under_another_commit_is_held_by_patch_identity() {
        let main = Main::new("rebased");
        main.git(["checkout", "-q", "-b", "shed"]);
        let installed = main.commit("gc.rs", "fixed\n", "fix(cowshed): the gc fix", 2_000);
        main.git(["checkout", "-q", "main"]);
        main.commit(
            "other.rs",
            "other\n",
            "feat(cowshed): landed meanwhile",
            2_500,
        );
        git_at(
            &main.root,
            ["cherry-pick", "--allow-empty", &installed.commit],
            Some(3_000),
        );
        let landed = main.head(3_000);
        assert_ne!(landed.commit, installed.commit);
        judged(&main, &landed, &installed)
            .await
            .expect("the rebased fix is held by patch identity");
    }

    /// The limit of patch identity, measured rather than assumed: two installed commits squashed
    /// into one on main have no single patch-identical commit, so the squash does not count as
    /// holding them. The refusal names both, which is how an operator sees why.
    #[tokio::test]
    async fn a_multi_commit_squash_is_not_recognised_and_says_so() {
        let main = Main::new("squash");
        main.git(["checkout", "-q", "-b", "shed"]);
        main.commit("a.rs", "a\n", "fix(cowshed): first half", 2_000);
        let installed = main.commit("b.rs", "b\n", "fix(cowshed): second half", 2_100);
        main.git(["checkout", "-q", "main"]);
        main.git(["merge", "-q", "--squash", "shed"]);
        git_at(
            &main.root,
            ["commit", "-q", "-m", "fix(cowshed): both halves"],
            Some(3_000),
        );
        let squashed = main.head(3_000);
        let refusal = judged(&main, &squashed, &installed)
            .await
            .expect_err("a multi-commit squash is not patch-identical to either half");
        assert!(refusal.message.contains("2 commits"), "{}", refusal.message);
        assert!(
            refusal.message.contains("fix(cowshed): first half")
                && refusal.message.contains("fix(cowshed): second half"),
            "{}",
            refusal.message
        );
    }

    /// A build whose commit only a shed holds is refused: what it contains is not yet a question
    /// main can answer.
    #[tokio::test]
    async fn a_build_whose_commit_is_not_on_main_is_refused() {
        let main = Main::new("shed-only");
        let installed = main.head(1_000);
        main.git(["checkout", "-q", "-b", "shed"]);
        let shed = main.commit("gc.rs", "fixed\n", "fix(cowshed): unlanded", 2_000);
        main.git(["checkout", "-q", "main"]);
        let refusal = judged(&main, &shed, &installed)
            .await
            .expect_err("a shed-only commit is refused");
        assert!(
            refusal
                .message
                .contains("is on no adopted project's checked-out branch")
                && refusal.message.contains("'s main does not hold it"),
            "{}",
            refusal.message
        );
        assert!(
            refusal.message.contains(&main.root.display().to_string()),
            "the refusal names the main it looked in: {}",
            refusal.message
        );
    }

    /// The installed commit absent from main — a build installed from a shed whose commit was
    /// rebased away — cannot be compared, and is refused rather than guessed.
    #[tokio::test]
    async fn an_installed_commit_main_cannot_see_is_refused_not_guessed() {
        let main = Main::new("unseen");
        let candidate = main.commit("next.rs", "next\n", "feat(cowshed): next", 2_000);
        let installed = BuildRecord {
            commit: "f0bfb52defe2357afc492f6619789607acbc70ca".into(),
            commit_time: 1_500,
        };
        let refusal = judged(&main, &candidate, &installed)
            .await
            .expect_err("an unseen installed commit is refused");
        assert!(
            refusal
                .message
                .contains("cannot compare it with the installed one"),
            "{}",
            refusal.message
        );
        assert!(
            refusal.message.contains("f0bfb52defe2"),
            "{}",
            refusal.message
        );
    }

    /// The slot is exclusive across descriptors, as two installers' are: while one holds it, a
    /// second `flock` on the same file would block, and once it is dropped the next one takes it.
    #[tokio::test]
    async fn the_install_slot_is_exclusive_until_dropped() {
        let main = Main::new("slot");
        let held = InstallSlot::take(&main.root).await.expect("first install");
        let probe = File::open(main.root.join(INSTALL_LOCK_NAME)).expect("lock file");
        assert!(
            matches!(probe.try_lock(), Err(std::fs::TryLockError::WouldBlock)),
            "the slot is held"
        );
        let waiter = tokio::spawn({
            let root = main.root.clone();
            async move { InstallSlot::take(&root).await }
        });
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(!waiter.is_finished(), "a second installer waits in line");
        drop(held);
        waiter
            .await
            .expect("waiter")
            .expect("the second installer takes the slot once the first lets go");
    }

    /// A land step never holds the slot: an install takes it while land steps run, and a land
    /// step that arrives while an install holds it waits for that install, then holds nothing.
    #[tokio::test]
    async fn an_install_never_waits_on_a_land_step_and_a_land_step_waits_on_an_install() {
        let main = Main::new("land-wait");
        assert!(
            !wait_for_install(&main.root)
                .await
                .expect("no install runs, so the step goes on at once"),
            "a step that found no install did not wait"
        );
        let slot = InstallSlot::take(&main.root)
            .await
            .expect("an install takes the slot although a land step ran");
        let step = tokio::spawn({
            let root = main.root.clone();
            async move { wait_for_install(&root).await }
        });
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(!step.is_finished(), "the land step waits for the install");
        drop(slot);
        assert!(
            step.await
                .expect("land step")
                .expect("the land step goes on once the install ends"),
            "a step that waited says so, so it can go on as the build the install left"
        );
        let probe = File::open(main.root.join(INSTALL_LOCK_NAME)).expect("lock file");
        probe
            .try_lock()
            .expect("the land step holds nothing once it goes on: the next install takes the slot");
    }

    /// A land step the install it waited for replaced goes on as the copy the stable name says
    /// once the install is done, with this process's own arguments: an install that wrote a new
    /// copy and pointed `cowshed` at it is run in place of the old build, and the stored copy is
    /// run by its own path, so a later rename of the stable name does not change what runs.
    #[test]
    fn a_replaced_land_step_goes_on_as_the_copy_the_install_left() {
        let main = Main::new("continue");
        let bin = main.root.join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        let copy = format!("cowshed-{}", "e".repeat(64));
        let script = bin.join(&copy);
        // A script's `$0` is its path whatever argv[0] says, so it reports its arguments alone.
        std::fs::write(&script, b"#!/bin/sh\nprintf '%s|' \"$@\"\n").unwrap();
        std::fs::set_permissions(
            &script,
            <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o755),
        )
        .unwrap();
        std::os::unix::fs::symlink(&copy, bin.join(crate::launchd::COWSHED_BINARY_NAME)).unwrap();

        let mut command = continue_as_installed(&main.root).expect("the installed cowshed");
        assert_eq!(command.get_program(), script.as_os_str());
        let ours: Vec<_> = std::env::args_os().skip(1).collect();
        assert_eq!(command.get_args().collect::<Vec<_>>(), ours);
        // The install's next one renames the stable name; the copy this step resolved still runs.
        std::fs::remove_file(bin.join(crate::launchd::COWSHED_BINARY_NAME)).unwrap();
        let ran = command.output_bounded().expect("run the installed copy");
        let mut expected = String::new();
        for argument in &ours {
            expected.push_str(&argument.to_string_lossy());
            expected.push('|');
        }
        assert_eq!(String::from_utf8_lossy(&ran.stdout), expected);

        let missing = Main::new("continue-missing");
        let refused = continue_as_installed(&missing.root).expect_err("no installed cowshed");
        assert!(
            refused.message.contains("cannot be read"),
            "{}",
            refused.message
        );
    }

    /// A land step is replaced exactly when the stable name names another copy than it did as the
    /// step began, however long the step has run; a step that went on as the installed copy reads
    /// the stable name afresh, so it is never replaced by the copy it now is.
    #[test]
    fn a_land_step_is_replaced_only_by_an_install_since_it_began() {
        let main = Main::new("step-start");
        let bin = main.root.join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        let stable = bin.join(crate::launchd::COWSHED_BINARY_NAME);
        std::os::unix::fs::symlink(format!("cowshed-{}", "a".repeat(64)), &stable).unwrap();
        let step = StepStart::at(&main.root);
        assert!(!step.replaced(), "no install ran since the step began");

        std::fs::remove_file(&stable).unwrap();
        std::os::unix::fs::symlink(format!("cowshed-{}", "b".repeat(64)), &stable).unwrap();
        assert!(
            step.replaced(),
            "an install replaced the copy since the step began"
        );
        assert!(
            !StepStart::at(&main.root).replaced(),
            "the step that goes on as the new copy is not replaced by it"
        );

        let nothing = Main::new("step-start-none");
        assert!(
            !StepStart::at(&nothing.root).replaced(),
            "no installed cowshed is no install"
        );
    }

    /// Status reads an install exactly while one holds the slot: true while a holder has it,
    /// false once the holder lets it go, whether it finished or died.
    #[tokio::test]
    async fn status_reads_an_install_exactly_while_one_holds_the_slot() {
        let main = Main::new("slot-observe");
        assert!(
            !InstallSlot::observe(&main.root).expect("observe"),
            "no install ever took the slot"
        );
        let held = InstallSlot::take(&main.root).await.expect("first install");
        assert!(InstallSlot::observe(&main.root).expect("observe"), "held");
        drop(held);
        assert!(!InstallSlot::observe(&main.root).expect("observe"), "free");
        let next = InstallSlot::take(&main.root).await.expect("next install");
        assert!(
            InstallSlot::observe(&main.root).expect("observe"),
            "held again"
        );
        drop(next);
        assert!(
            !InstallSlot::observe(&main.root).expect("observe"),
            "free again"
        );
    }
}
