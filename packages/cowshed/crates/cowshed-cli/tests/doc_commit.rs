//! `cowshed doc-commit`, run as the binary an agent runs, on a real git repository whose main
//! `.cowshed.toml` declares `[land]` and `[doc]` (02_workspaces.md "`cowshed doc-commit`"): an
//! edit is applied and committed in one hold of the ref turn, a path that is not documentation or
//! that main held uncommitted is refused with main's tree put back, and a doc commit waits in line
//! behind the turn's holder. The ref turn is the gateway's: each test runs its own.
#![cfg(unix)]

use std::fs;
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::mpsc;
use std::thread;

use cowshed_os::test_backstop::{
    ChildBackstop as _, CommandBackstop as _, UnixStreamBackstop as _,
};

use cowshed_core::api::dto::LandTurnQueue;

#[path = "../../cowshed-core/tests/support/temp_parent.rs"]
mod temp_parent;
#[path = "../../cowshed-core/tests/support/temp_root.rs"]
mod temp_root;
#[path = "support/test_gateway.rs"]
mod test_gateway;

use test_gateway::TestGateway;

const TURN: &str = "docrepo";

fn cowshed() -> PathBuf {
    PathBuf::from(
        std::env::var_os("CARGO_BIN_EXE_cowshed")
            .expect("cargo and nextest set CARGO_BIN_EXE_cowshed for an integration test"),
    )
}

/// A fresh HOME and a main checkout beside it: a git repository with one commit holding
/// `README.md`, `src/lib.rs` and the `.cowshed.toml` of `config`, and the gateway whose ref turn
/// its doc commits take.
struct Repo {
    root: PathBuf,
    gateway: TestGateway,
}

impl Repo {
    fn new(doc: &str) -> Self {
        Self::new_with_gateway(doc, TestGateway::start())
    }

    fn new_with_bounded_deadline(doc: &str, deadline: std::time::Duration) -> Self {
        Self::new_with_gateway(doc, TestGateway::start_with_bounded_deadline(deadline))
    }

    fn new_with_gateway(doc: &str, gateway: TestGateway) -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let root =
            std::env::temp_dir().join(format!("cowshed-doc-commit-{}-{n}", std::process::id()));
        fs::create_dir_all(root.join("home")).expect("create the test HOME");
        fs::create_dir_all(root.join("bin")).expect("create the test PATH directory");
        let root = fs::canonicalize(&root).expect("canonicalize the test root");
        let repo = Self { root, gateway };
        let main = repo.main();
        fs::create_dir_all(main.join("src")).expect("create main");
        git(&main, &["init", "-q", "-b", "main"]);
        git(&main, &["config", "user.email", "doc@example.invalid"]);
        git(&main, &["config", "user.name", "Doc Commit"]);
        fs::write(main.join("README.md"), "# readme\n").expect("write README.md");
        fs::write(main.join("src/lib.rs"), "fn lib() {}\n").expect("write src/lib.rs");
        fs::write(
            main.join(".cowshed.toml"),
            format!("[land]\nturn = \"{TURN}\"\ngate = [\"true\"]\n\n[doc]\n{doc}"),
        )
        .expect("write .cowshed.toml");
        git(&main, &["add", "-A"]);
        git(&main, &["commit", "-q", "-m", "initial"]);
        repo
    }

    fn main(&self) -> PathBuf {
        self.root.join("main")
    }

    fn home(&self) -> PathBuf {
        self.root.join("home")
    }

    /// How many tickets the gateway holds in the ref turn `<TURN>.ref`.
    fn ref_tickets(&self) -> usize {
        let queue = format!("{TURN}.ref");
        self.gateway
            .land_turns(u64::MAX)
            .into_iter()
            .find(|turns| turns.repo.as_str() == queue)
            .map_or(0, |turns| turns.tickets.len())
    }

    /// Every land-turn queue the gateway lists, the probe's ticket left out, read while a probe
    /// holds the ref turn `<TURN>.ref`: the gateway gives the probe the turn only once it has
    /// processed the departure of every ticket asked before it, which reaches it after their
    /// processes exit.
    fn settled_turns(&self) -> Vec<LandTurnQueue> {
        let (mut probe, _said) = self.hold_ref_turn("probe");
        let mut turns = self.gateway.land_turns(0);
        for queue in &mut turns {
            queue.tickets.retain(|ticket| ticket.workspace != "probe");
        }
        turns.retain(|queue| !queue.tickets.is_empty() || !queue.abandoned.is_empty());
        assert!(probe.wait_bounded().expect("the probe ends").success());
        turns
    }

    /// `cowshed land-turn <TURN>.ref` as `workspace`, answered once it holds the turn: its command
    /// says so on stdout as it starts and holds the turn until its stdin closes. The receiver of
    /// the rest of its stdout goes with it, so nothing it prints later meets a closed pipe.
    fn hold_ref_turn(&self, workspace: &str) -> (Child, mpsc::Receiver<String>) {
        let mut holder = self
            .command(&[
                "land-turn",
                &format!("{TURN}.ref"),
                "--gateway-socket",
                self.gateway.socket.to_str().unwrap(),
                "--workspace",
                workspace,
                "--",
                "sh",
                "-c",
                "echo held && exec cat >/dev/null",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn the ref turn's holder");
        let said = lines(holder.stdout.take().expect("stdout is piped"));
        let held = said
            .recv_timeout(cowshed_os::test_backstop::NO_PROGRESS)
            .expect("the holder's command starts before the no-progress backstop");
        assert_eq!(held, "held", "the holder's command says it holds the turn");
        (holder, said)
    }

    /// A file in the test's own directory.
    fn file(&self, name: &str, contents: &str) -> PathBuf {
        let path = self.root.join(name);
        fs::write(&path, contents).expect("write a test input");
        path
    }

    /// An executable `icm` on the test's PATH that runs `script` as the program would.
    fn icm(&self, script: &str) {
        let path = self.root.join("bin/icm");
        fs::write(&path, format!("#!/bin/sh\n{script}\n")).expect("write the fake icm");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).expect("make icm executable");
    }

    fn command(&self, args: &[&str]) -> Command {
        self.in_test_environment(Command::new(cowshed()), args)
    }

    /// `cowshed <args>` started with SIGTERM ignored. An ignored disposition is inherited across
    /// fork and exec, and cowshed watches no signal it inherited as ignored, so every command the
    /// doc commit spawns ignores SIGTERM from its first instruction and ends only by its own
    /// work: it stands for a command that finishes before the signal lands, the losing side of a
    /// race with the turn's loss, every time.
    fn command_ignoring_sigterm(&self, args: &[&str]) -> Command {
        let mut command = Command::new("sh");
        command
            .arg("-c")
            .arg("trap '' TERM && exec \"$0\" \"$@\"")
            .arg(cowshed());
        self.in_test_environment(command, args)
    }

    fn in_test_environment(&self, mut command: Command, args: &[&str]) -> Command {
        let path = format!(
            "{}:{}",
            self.root.join("bin").display(),
            std::env::var("PATH").unwrap_or_default()
        );
        command
            .env("HOME", self.home())
            .env("PATH", path)
            .current_dir(self.main())
            .args(args)
            .stdin(Stdio::null());
        command
    }

    /// `cowshed <args>`, a doc-commit with its verb and any global flag before it, on this test's
    /// gateway.
    fn doc_commit(&self, args: &[&str]) -> Command {
        let mut command = self.command(args);
        command.arg("--gateway-socket").arg(&self.gateway.socket);
        command
    }

    fn run(&self, args: &[&str]) -> Output {
        self.doc_commit(args)
            .output_bounded()
            .expect("run cowshed doc-commit")
    }

    fn head(&self) -> String {
        stdout(&self.main(), &["rev-parse", "HEAD"])
    }

    fn status(&self) -> String {
        stdout(
            &self.main(),
            &["status", "--porcelain", "--untracked-files=all"],
        )
    }

    /// Install a git that counts the binary's own git runs, then becomes the real git by
    /// exec, so its pid, stdin and exit are the real one's. It stands in this test HOME's
    /// installed binary directory, first on the bootstrap PATH a doc commit's pure
    /// environment resolves git through, so every git the production runner spawns in
    /// that environment is one line of the log and nothing behind git is reproduced.
    fn counting_git(&self) {
        let real = std::env::split_paths(&std::env::var_os("PATH").expect("the test PATH"))
            .map(|directory| directory.join("git"))
            .find(|candidate| {
                candidate.metadata().is_ok_and(|metadata| {
                    metadata.is_file() && metadata.permissions().mode() & 0o111 != 0
                })
            })
            .expect("git on the test PATH");
        let directory = cowshed_core::host_dirs::installed_binary_directory(&self.home());
        fs::create_dir_all(&directory).expect("create the installed binary directory");
        let path = directory.join("git");
        fs::write(
            &path,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"{}\"\nexec \"{}\" \"$@\"\n",
                self.root.join("git-calls.log").display(),
                real.display()
            ),
        )
        .expect("write the counting git");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755))
            .expect("make the counting git executable");
    }

    /// How many of the counted git runs named the given verb (ls-files, ls-tree, ...).
    fn git_calls(&self, verb: &str) -> usize {
        let Ok(calls) = fs::read_to_string(self.root.join("git-calls.log")) else {
            return 0;
        };
        calls
            .lines()
            .filter(|line| line.split_whitespace().any(|word| word == verb))
            .count()
    }
}

impl Drop for Repo {
    fn drop(&mut self) {
        let removed = fs::remove_dir_all(&self.root);
        if !thread::panicking() {
            removed.expect("remove the test root");
        }
    }
}

fn git(directory: &Path, args: &[&str]) {
    let status = Command::new("git")
        .arg("-C")
        .arg(directory)
        .args(args)
        .status_bounded()
        .expect("run git");
    assert!(
        status.success(),
        "git {args:?} failed in {}",
        directory.display()
    );
}

fn git_fails(directory: &Path, args: &[&str]) {
    let status = Command::new("git")
        .arg("-C")
        .arg(directory)
        .args(args)
        .status_bounded()
        .expect("run git");
    assert!(
        !status.success(),
        "git {args:?} succeeded in {}",
        directory.display()
    );
}

fn git_bytes(directory: &Path, args: &[&str]) -> Vec<u8> {
    let output = Command::new("git")
        .arg("-C")
        .arg(directory)
        .args(args)
        .output_bounded()
        .expect("run git");
    assert!(output.status.success(), "git {args:?}: {output:?}");
    output.stdout
}

fn stdout(directory: &Path, args: &[&str]) -> String {
    let output = Command::new("git")
        .arg("-C")
        .arg(directory)
        .args(args)
        .output_bounded()
        .expect("run git");
    assert!(output.status.success(), "git {args:?}: {output:?}");
    String::from_utf8(output.stdout)
        .expect("git prints UTF-8")
        .trim()
        .to_owned()
}

fn said(output: &Output) -> String {
    format!(
        "status {:?}\nstdout: {}\nstderr: {}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

const NOTES_PATCH: &str = "diff --git a/docs/notes.md b/docs/notes.md\nnew file mode 100644\n--- /dev/null\n+++ b/docs/notes.md\n@@ -0,0 +1 @@\n+notes\n";
const README_PATCH: &str = "diff --git a/README.md b/README.md\n--- a/README.md\n+++ b/README.md\n@@ -1 +1,2 @@\n # readme\n+more\n";
const CODE_PATCH: &str = "diff --git a/README.md b/README.md\n--- a/README.md\n+++ b/README.md\n@@ -1 +1,2 @@\n # readme\n+more\ndiff --git a/src/lib.rs b/src/lib.rs\n--- a/src/lib.rs\n+++ b/src/lib.rs\n@@ -1 +1,2 @@\n fn lib() {}\n+fn more() {}\n";

/// A Markdown patch is committed as exactly that commit, the hold ends its ref turn rather than
/// abandoning it, and main's tree is clean after it.
#[test]
fn a_markdown_patch_commits_exactly_its_paths_under_the_ref_turn() {
    let repo = Repo::new("paths = [\"*.md\"]\n");
    let before = repo.head();
    let patch = repo.file("notes.diff", NOTES_PATCH);
    let output = repo.run(&[
        "--json",
        "doc-commit",
        "-m",
        "docs: add notes",
        "--patch",
        patch.to_str().unwrap(),
    ]);
    assert!(output.status.success(), "{}", said(&output));
    let envelope: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("the report is JSON");
    let head = repo.head();
    assert_eq!(
        envelope["result"]["commit"],
        head.as_str(),
        "{}",
        said(&output)
    );
    assert_eq!(
        envelope["result"]["paths"],
        serde_json::json!(["docs/notes.md"])
    );
    assert_eq!(stdout(&repo.main(), &["rev-parse", "HEAD~1"]), before);
    assert_eq!(
        stdout(
            &repo.main(),
            &["show", "--name-only", "--format=%s", "HEAD"]
        ),
        "docs: add notes\n\ndocs/notes.md"
    );
    assert_eq!(repo.status(), "", "main's tree is clean after the commit");
    assert_eq!(
        repo.settled_turns(),
        [],
        "the doc commit ended its ref turn with its outcome"
    );
}

/// The commands a doc commit runs find `git` on the declared bootstrap `PATH`, whose system
/// directories are the host's system `PATH` as `host_path` lists it (04_sandbox.md, "The host's
/// system PATH"): on macOS the installed developer directory's `usr/bin` ahead of `/usr/bin`, so
/// `git` is the developer directory's own and never `/usr/bin/git`, the `xcode-select` shim that
/// asks xcrun for the tool on every run (01c_macos.md, "The `/usr/bin` developer-tool shims").
/// The declared check records the `git` its environment resolves, the one every git step of the
/// hold runs.
#[cfg(target_os = "macos")]
#[test]
fn a_doc_commits_git_is_never_the_usr_bin_developer_tool_shim() {
    let repo = Repo::new(
        "paths = [\"*.md\"]\ncheck = [\"sh\", \"-c\", \"command -v git > ../git-resolved\"]\n",
    );
    let patch = repo.file("notes.diff", NOTES_PATCH);
    let output = repo.run(&[
        "doc-commit",
        "-m",
        "docs: add notes",
        "--patch",
        patch.to_str().unwrap(),
    ]);
    assert!(output.status.success(), "{}", said(&output));
    let resolved = fs::read_to_string(repo.root.join("git-resolved"))
        .expect("the check recorded the git it resolves");
    assert_ne!(
        resolved.trim(),
        "/usr/bin/git",
        "a doc commit's git is the xcode-select shim: {}",
        said(&output)
    );
}

/// A patch that also writes code is refused before main's tree is touched.
#[test]
fn a_patch_that_writes_code_is_refused_and_main_is_untouched() {
    let repo = Repo::new("paths = [\"*.md\"]\n");
    let before = repo.head();
    let patch = repo.file("code.diff", CODE_PATCH);
    let output = repo.run(&[
        "doc-commit",
        "-m",
        "docs: sneak",
        "--patch",
        patch.to_str().unwrap(),
    ]);
    assert_eq!(output.status.code(), Some(4), "{}", said(&output));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("src/lib.rs"),
        "the refusal names the code path: {stderr}"
    );
    assert!(
        stderr.contains("cowshed land"),
        "the hint names the land route: {stderr}"
    );
    assert_eq!(repo.head(), before);
    assert_eq!(repo.status(), "");
}

/// A path main holds uncommitted is someone else's edit: refused, and its bytes kept.
#[test]
fn a_patch_to_a_path_main_holds_uncommitted_is_refused_and_that_edit_kept() {
    let repo = Repo::new("paths = [\"*.md\"]\n");
    let before = repo.head();
    fs::write(repo.main().join("README.md"), "# readme\nsomeone else's\n").expect("dirty README");
    let patch = repo.file("readme.diff", README_PATCH);
    let output = repo.run(&[
        "doc-commit",
        "-m",
        "docs: more",
        "--patch",
        patch.to_str().unwrap(),
    ]);
    assert_eq!(output.status.code(), Some(4), "{}", said(&output));
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("uncommitted edits at README.md"),
        "{}",
        said(&output)
    );
    assert_eq!(repo.head(), before);
    assert_eq!(
        fs::read_to_string(repo.main().join("README.md")).unwrap(),
        "# readme\nsomeone else's\n",
        "the held edit is kept byte for byte"
    );
}

/// An ICM program's paths are what it wrote: one that also writes code is refused and every path
/// it wrote is put back, a held path to its own bytes.
#[test]
fn an_icm_program_that_writes_code_is_refused_and_put_back() {
    let repo = Repo::new("paths = [\"*.md\"]\n");
    let before = repo.head();
    fs::write(repo.main().join("held.md"), "held\n").expect("an untracked held path");
    repo.icm(
        "root=$4\nprintf 'more\\n' >> \"$root/README.md\"\nprintf 'x\\n' >> \"$root/src/lib.rs\"\nprintf 'new\\n' > \"$root/new.md\"\nprintf 'clobbered\\n' > \"$root/held.md\"\necho '{\"state\":\"OK\"}'",
    );
    let program = repo.file("edit.ts", "// the fake icm ignores its program\n");
    let output = repo.run(&[
        "doc-commit",
        "-m",
        "docs: icm",
        "--icm",
        program.to_str().unwrap(),
    ]);
    assert_eq!(output.status.code(), Some(4), "{}", said(&output));
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("src/lib.rs"),
        "{}",
        said(&output)
    );
    assert_eq!(repo.head(), before);
    assert_eq!(
        repo.status(),
        "?? held.md",
        "only the held path is left, as it was"
    );
    assert_eq!(
        fs::read_to_string(repo.main().join("held.md")).unwrap(),
        "held\n"
    );
}

/// A held path is put back as the entry it was, never through it: a held deletion the program
/// recreated is removed again, and a held symlink it retargeted points where it did, with neither
/// file it named rewritten.
#[test]
fn a_refused_icm_program_puts_back_a_held_deletion_and_a_held_symlink() {
    let repo = Repo::new("paths = [\"*.md\"]\n");
    fs::write(repo.main().join("a.md"), "a\n").expect("write a.md");
    fs::write(repo.main().join("b.md"), "b\n").expect("write b.md");
    git(&repo.main(), &["add", "a.md", "b.md"]);
    git(&repo.main(), &["commit", "-q", "-m", "a and b"]);
    let before = repo.head();
    fs::remove_file(repo.main().join("README.md")).expect("a held deletion");
    std::os::unix::fs::symlink("a.md", repo.main().join("link.md")).expect("a held symlink");
    repo.icm(
        "root=$4\nprintf 'back\\n' > \"$root/README.md\"\nln -sfn b.md \"$root/link.md\"\necho '{\"state\":\"OK\"}'",
    );
    let program = repo.file("edit.ts", "// the fake icm ignores its program\n");
    let output = repo.run(&[
        "doc-commit",
        "-m",
        "docs: held",
        "--icm",
        program.to_str().unwrap(),
    ]);
    assert_eq!(output.status.code(), Some(4), "{}", said(&output));
    assert_eq!(repo.head(), before);
    assert!(
        !repo.main().join("README.md").exists(),
        "the held deletion is put back absent: {}",
        said(&output)
    );
    assert_eq!(
        fs::read_link(repo.main().join("link.md")).expect("link.md is a symlink again"),
        PathBuf::from("a.md")
    );
    assert_eq!(fs::read_to_string(repo.main().join("a.md")).unwrap(), "a\n");
    assert_eq!(fs::read_to_string(repo.main().join("b.md")).unwrap(), "b\n");
    assert_eq!(repo.status(), "D README.md\n?? link.md");
}

/// An ICM program that writes only documentation commits what it wrote, and the declared check
/// runs on those paths and may rewrite them before the commit.
#[test]
fn an_icm_program_commits_what_it_wrote_after_the_declared_check() {
    let repo = Repo::new(
        "paths = [\"*.md\"]\ncheck = [\"sh\", \"-c\", \"for p; do printf 'checked\\\\n' >> \\\"$p\\\"; done\", \"check\"]\n",
    );
    repo.icm("printf 'more\\n' >> \"$4/README.md\"\necho '{\"state\":\"OK\"}'");
    let program = repo.file("edit.ts", "// the fake icm ignores its program\n");
    let output = repo.run(&[
        "doc-commit",
        "-m",
        "docs: icm",
        "--icm",
        program.to_str().unwrap(),
    ]);
    assert!(output.status.success(), "{}", said(&output));
    assert_eq!(
        stdout(&repo.main(), &["show", "HEAD:README.md"]),
        "# readme\nmore\nchecked"
    );
    assert_eq!(repo.status(), "");
}

/// The lines `stream` carries, read to its end on a thread of its own, so the test waits for each
/// within the no-progress backstop (`recv_timeout`).
fn lines(stream: impl std::io::Read + Send + 'static) -> mpsc::Receiver<String> {
    let (lines, heard) = mpsc::channel();
    thread::spawn(move || {
        for line in BufReader::new(stream).lines().map_while(Result::ok) {
            if lines.send(line).is_err() {
                break;
            }
        }
    });
    heard
}
/// A doc commit asks for the ref turn in line: while another writer holds it, the doc commit
/// says who and waits, and it commits once the holder ends.
#[test]
fn a_doc_commit_waits_in_line_behind_the_ref_turn_holder() {
    let repo = Repo::new("paths = [\"*.md\"]\n");
    let (mut holder, _holder_said) = repo.hold_ref_turn("holder");
    let patch = repo.file("notes.diff", NOTES_PATCH);
    let mut doc = repo
        .doc_commit(&[
            "doc-commit",
            "-m",
            "docs: waited",
            "--patch",
            patch.to_str().unwrap(),
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn the doc commit");
    // The doc commit's stderr, line by line, so its wait is read within a bound.
    let heard = lines(doc.stderr.take().expect("stderr is piped"));
    let line = heard
        .recv_timeout(cowshed_os::test_backstop::NO_PROGRESS)
        .expect("the doc commit reports its wait before the no-progress backstop");
    assert!(line.contains("holder"), "the wait names the holder: {line}");
    let before = repo.head();
    assert_eq!(
        repo.ref_tickets(),
        2,
        "the doc commit waits behind the holder"
    );
    // The holder's command ends once its stdin closes, and with it the holder's turn.
    drop(holder.stdin.take());
    assert!(holder.wait_bounded().expect("the holder ends").success());
    let output = doc.wait_with_output_bounded().expect("the doc commit ends");
    assert!(
        output.status.success(),
        "{}\nstderr: {:?}",
        said(&output),
        heard.try_iter().collect::<Vec<_>>()
    );
    assert_ne!(repo.head(), before);
    assert_eq!(
        stdout(&repo.main(), &["log", "-1", "--format=%s"]),
        "docs: waited"
    );
}

/// A doc lane needs `[land]`, whose turn names the ref turn: a `[doc]` alone is refused.
#[test]
fn a_repository_without_a_declared_doc_lane_is_refused() {
    let repo = Repo::new("paths = [\"*.md\"]\n");
    fs::write(repo.main().join(".cowshed.toml"), "").expect("declare nothing");
    git(&repo.main(), &["commit", "-q", "-am", "declare nothing"]);
    let patch = repo.file("notes.diff", NOTES_PATCH);
    let output = repo.run(&[
        "doc-commit",
        "-m",
        "docs",
        "--patch",
        patch.to_str().unwrap(),
    ]);
    assert_eq!(output.status.code(), Some(5), "{}", said(&output));
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("declares no doc lane"),
        "{}",
        said(&output)
    );
}

/// Keeping the paths main holds uncommitted reads the index once, however many it holds,
/// and not at all when it holds none: one counted ls-files for 1, 8 and 64 held paths,
/// none for zero, with the edit itself committing exactly as before.
#[test]
fn keeping_held_paths_reads_the_index_once_however_many_are_held() {
    for held in [0usize, 1, 8, 64] {
        let repo = Repo::new("paths = [\"*.md\"]\n");
        for index in 0..held {
            fs::write(repo.main().join(format!("held-{index}.md")), "held\n").expect("a held path");
        }
        repo.counting_git();
        repo.icm("printf 'more\\n' >> \"$4/README.md\"\necho '{\"state\":\"OK\"}'");
        let program = repo.file("edit.ts", "// the fake icm ignores its program\n");
        let output = repo.run(&[
            "doc-commit",
            "-m",
            "docs: icm",
            "--icm",
            program.to_str().unwrap(),
        ]);
        assert!(output.status.success(), "held={held}: {}", said(&output));
        assert_eq!(
            repo.git_calls("ls-files"),
            usize::from(held > 0),
            "held={held}: one index read, counted at the git the hold ran"
        );
        assert_eq!(
            stdout(&repo.main(), &["show", "HEAD:README.md"]),
            "# readme\nmore",
            "held={held}"
        );
    }
}

/// Putting a refused edit back runs a constant number of git batches however many paths
/// it restores: one HEAD classification, two index batches for the held paths (their
/// current stages removed, their kept stages replayed), one restore of the paths HEAD
/// has and one index removal of the paths it lacks -- the same counts for 1, 8 and 64
/// paths of each kind, and no index work at all when none are held.
#[test]
fn putting_back_runs_a_constant_number_of_git_batches_however_many_paths_it_restores() {
    for held in [0usize, 1, 8, 64] {
        let repo = Repo::new("paths = [\"*.md\"]\n");
        let main = repo.main();
        for index in 0..held {
            fs::write(main.join(format!("held-{index}.md")), "held base\n").expect("held base");
            fs::write(main.join(format!("tracked-{index}.md")), "tracked\n").expect("tracked");
        }
        if held > 0 {
            git(&main, &["add", "-A"]);
            git(&main, &["commit", "-q", "-m", "held and tracked"]);
        }
        let before = repo.head();
        for index in 0..held {
            fs::write(main.join(format!("held-{index}.md")), "held edit\n").expect("held edit");
        }
        repo.counting_git();
        let mut script = String::from("root=$4\n");
        for index in 0..held {
            script.push_str(&format!(
                "printf 'clobbered\\n' > \"$root/held-{index}.md\"\n"
            ));
            script.push_str(&format!(
                "printf 'more\\n' >> \"$root/tracked-{index}.md\"\n"
            ));
            script.push_str(&format!("printf 'new\\n' > \"$root/new-{index}.md\"\n"));
        }
        script.push_str(
            "printf 'more\\n' >> \"$root/README.md\"\nprintf 'new\\n' > \"$root/created.md\"\nprintf 'x\\n' >> \"$root/src/lib.rs\"\necho '{\"state\":\"OK\"}'",
        );
        repo.icm(&script);
        let program = repo.file("edit.ts", "// the fake icm ignores its program\n");
        let output = repo.run(&[
            "doc-commit",
            "-m",
            "docs: icm",
            "--icm",
            program.to_str().unwrap(),
        ]);
        assert_eq!(
            output.status.code(),
            Some(4),
            "held={held}: {}",
            said(&output)
        );
        assert_eq!(repo.head(), before, "held={held}");
        assert_eq!(
            repo.git_calls("ls-files"),
            usize::from(held > 0),
            "held={held}"
        );
        assert_eq!(repo.git_calls("ls-tree"), 1, "held={held}");
        assert_eq!(
            repo.git_calls("update-index"),
            if held > 0 { 2 } else { 0 },
            "held={held}"
        );
        assert_eq!(repo.git_calls("restore"), 1, "held={held}");
        assert_eq!(repo.git_calls("rm"), 1, "held={held}");
        for index in 0..held {
            assert_eq!(
                fs::read_to_string(main.join(format!("held-{index}.md"))).unwrap(),
                "held edit\n",
                "held={held} index={index}"
            );
            assert_eq!(
                fs::read_to_string(main.join(format!("tracked-{index}.md"))).unwrap(),
                "tracked\n",
                "held={held} index={index}"
            );
            assert!(
                !main.join(format!("new-{index}.md")).exists(),
                "held={held} index={index}"
            );
        }
        assert_eq!(
            fs::read_to_string(main.join("README.md")).unwrap(),
            "# readme\n"
        );
        assert_eq!(
            fs::read_to_string(main.join("src/lib.rs")).unwrap(),
            "fn lib() {}\n"
        );
        assert!(!main.join("created.md").exists());
        assert_eq!(repo.status().lines().count(), held, "held={held}");
    }
}

/// A held path is put back with the very index stages it was kept with -- a merge
/// conflict's three stages byte for byte, its conflict-marked entry bytes, and another
/// held path's mode -- while the refused edit's tracked paths return to HEAD and its
/// created path goes.
#[test]
fn a_refused_icm_program_puts_back_held_conflict_stages_bytes_and_mode() {
    let repo = Repo::new("paths = [\"*.md\"]\n");
    let main = repo.main();
    fs::write(main.join("conflict.md"), "base\n").expect("write conflict.md");
    fs::write(main.join("mode.md"), "mode\n").expect("write mode.md");
    git(&main, &["add", "conflict.md", "mode.md"]);
    git(&main, &["commit", "-q", "-m", "conflict and mode"]);
    git(&main, &["checkout", "-q", "-b", "side"]);
    fs::write(main.join("conflict.md"), "side\n").expect("side of the conflict");
    git(&main, &["commit", "-q", "-am", "side"]);
    git(&main, &["checkout", "-q", "main"]);
    fs::write(main.join("conflict.md"), "main\n").expect("main of the conflict");
    git(&main, &["commit", "-q", "-am", "main side"]);
    git_fails(&main, &["merge", "-q", "side"]);
    let before = repo.head();
    let conflict_index = git_bytes(&main, &["ls-files", "-s", "-z", "--", "conflict.md"]);
    assert_eq!(
        conflict_index
            .split(|&byte| byte == 0)
            .filter(|record| !record.is_empty())
            .count(),
        3,
        "the conflict is held at three stages"
    );
    let conflict_entry = fs::read(main.join("conflict.md")).expect("the conflicted entry");
    fs::write(main.join("mode.md"), "held mode\n").expect("a held mode edit");
    fs::set_permissions(main.join("mode.md"), fs::Permissions::from_mode(0o755))
        .expect("a held mode");
    let mode_index = git_bytes(&main, &["ls-files", "-s", "-z", "--", "mode.md"]);
    repo.icm(
        "root=$4\nprintf 'clobbered\\n' > \"$root/conflict.md\"\nprintf 'clobbered\\n' > \"$root/mode.md\"\nchmod 644 \"$root/mode.md\"\nprintf 'more\\n' >> \"$root/README.md\"\nprintf 'new\\n' > \"$root/new.md\"\nprintf 'x\\n' >> \"$root/src/lib.rs\"\necho '{\"state\":\"OK\"}'",
    );
    let program = repo.file("edit.ts", "// the fake icm ignores its program\n");
    let output = repo.run(&[
        "doc-commit",
        "-m",
        "docs: held",
        "--icm",
        program.to_str().unwrap(),
    ]);
    assert_eq!(output.status.code(), Some(4), "{}", said(&output));
    assert_eq!(repo.head(), before);
    assert_eq!(
        git_bytes(&main, &["ls-files", "-s", "-z", "--", "conflict.md"]),
        conflict_index,
        "every conflict stage is back byte for byte"
    );
    assert_eq!(
        fs::read(main.join("conflict.md")).unwrap(),
        conflict_entry,
        "the conflicted entry is back byte for byte"
    );
    assert_eq!(
        git_bytes(&main, &["ls-files", "-s", "-z", "--", "mode.md"]),
        mode_index
    );
    assert_eq!(
        fs::read_to_string(main.join("mode.md")).unwrap(),
        "held mode\n"
    );
    assert_eq!(
        fs::metadata(main.join("mode.md"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o755,
        "the held mode is back"
    );
    assert_eq!(
        fs::read_to_string(main.join("README.md")).unwrap(),
        "# readme\n"
    );
    assert_eq!(
        fs::read_to_string(main.join("src/lib.rs")).unwrap(),
        "fn lib() {}\n"
    );
    assert!(!main.join("new.md").exists());
    assert_eq!(repo.status(), "UU conflict.md\n M mode.md");
}

/// A patch's rename is judged on both its sides, and a check that then refuses puts both
/// back: the side HEAD has restored, the side it created removed.
#[test]
fn a_rename_whose_check_refuses_puts_back_both_sides() {
    let repo = Repo::new("paths = [\"*.md\"]\ncheck = [\"sh\", \"-c\", \"exit 1\", \"check\"]\n");
    let main = repo.main();
    fs::write(main.join("old.md"), "old\n").expect("write old.md");
    git(&main, &["add", "old.md"]);
    git(&main, &["commit", "-q", "-m", "old"]);
    let before = repo.head();
    let patch = repo.file(
        "rename.diff",
        "diff --git a/old.md b/renamed.md\nsimilarity index 100%\nrename from old.md\nrename to renamed.md\n",
    );
    let output = repo.run(&[
        "doc-commit",
        "-m",
        "docs: rename",
        "--patch",
        patch.to_str().unwrap(),
    ]);
    assert_eq!(output.status.code(), Some(4), "{}", said(&output));
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("declared doc check"),
        "{}",
        said(&output)
    );
    assert_eq!(repo.head(), before);
    assert_eq!(fs::read_to_string(main.join("old.md")).unwrap(), "old\n");
    assert!(!main.join("renamed.md").exists());
    assert_eq!(repo.status(), "");
}

/// A HEAD that moved under the hold means the edit landed before the stop: the doc
/// commit still refuses -- its own commit then has nothing left to commit -- but puts
/// nothing back, so the landed edit stays exactly as HEAD has it.
#[test]
fn a_head_that_moved_under_the_hold_is_not_put_back() {
    let repo = Repo::new(
        "paths = [\"*.md\"]\ncheck = [\"sh\", \"-c\", \"git add README.md && git commit -q -m checked\", \"check\"]\n",
    );
    let before = repo.head();
    repo.icm("printf 'more\\n' >> \"$4/README.md\"\necho '{\"state\":\"OK\"}'");
    let program = repo.file("edit.ts", "// the fake icm ignores its program\n");
    let output = repo.run(&[
        "doc-commit",
        "-m",
        "docs: icm",
        "--icm",
        program.to_str().unwrap(),
    ]);
    assert_eq!(output.status.code(), Some(4), "{}", said(&output));
    assert!(
        said(&output).contains("nothing to put back"),
        "{}",
        said(&output)
    );
    assert_ne!(repo.head(), before);
    assert_eq!(
        stdout(&repo.main(), &["show", "HEAD:README.md"]),
        "# readme\nmore",
        "the landed edit stays committed"
    );
    assert_eq!(repo.status(), "");
}

/// RB1: with a land ticket held and an install waiting (`await-turns`), `cowshed doc-commit` asks
/// bounded, is numbered at once (not parked), and commits while the install still waits.
#[test]
fn doc_commit_completes_behind_a_held_land_while_an_install_waits() {
    let repo = Repo::new("paths = [\"*.md\"]\n");
    let before = repo.head();

    // Hold the repository's non-bounded land turn `<TURN>` with a legacy (unfenced) ask so the
    // waiting install genuinely waits (`w > 0, f = 0`) while `doc-commit` runs behind it.
    let mut land = std::os::unix::net::UnixStream::connect_bounded(&repo.gateway.socket)
        .expect("connect legacy land holder");
    let ask = serde_json::json!({
        "op": cowshed_core::land_turn::LAND_TURN_OP,
        "repo": TURN,
        "workspace": "long-land",
        "command": "legacy land",
    });
    land.write_all(format!("{ask}\n").as_bytes())
        .expect("send legacy land ask");
    let mut land_reader = BufReader::new(land.try_clone().expect("clone legacy land stream"));
    let mut held_line = String::new();
    land_reader
        .read_line(&mut held_line)
        .expect("read legacy land answer");
    let held: serde_json::Value =
        serde_json::from_str(&held_line).expect("parse legacy land answer");
    assert_eq!(held["turn"], serde_json::json!("held"), "{held}");

    // Start a waiting install behind that held land turn.
    let mut install = repo
        .command(&[
            "gateway",
            "await-turns",
            "--gateway-socket",
            repo.gateway.socket.to_str().unwrap(),
            "--",
            "true",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn await-turns");
    let install_stderr = lines(install.stderr.take().expect("install stderr"));
    loop {
        let line = install_stderr
            .recv_timeout(cowshed_os::test_backstop::NO_PROGRESS)
            .expect("await-turns announces its wait");
        if line.starts_with("cowshed: await-turns: the install waits for 1 land turn(s)") {
            break;
        }
    }

    // A doc commit asks bounded on `<TURN>.ref` and finishes while the land holds `<TURN>` and the
    // install still waits.
    let patch = repo.file("notes.diff", NOTES_PATCH);
    let output = repo.run(&[
        "doc-commit",
        "-m",
        "docs: under waiting install",
        "--patch",
        patch.to_str().unwrap(),
    ]);
    assert!(
        output.status.success(),
        "doc-commit should complete behind a held land while an install waits: {}",
        said(&output)
    );
    assert_ne!(repo.head(), before, "doc commit moved HEAD");
    assert!(
        install.try_wait().expect("poll waiting install").is_none(),
        "install must still be waiting on the held land turn"
    );

    land.write_all(b"{\"step\":\"end\",\"outcome\":\"exited 0\"}\n")
        .expect("end legacy land");
    let _ = land.shutdown(std::net::Shutdown::Write);
    let mut rest = String::new();
    let _ = land_reader.read_to_string(&mut rest);
    assert!(install.wait_bounded().expect("install exits").success());
}

/// RB3: when a bounded doc-commit turn stays held past `bounded_turn_deadline`, the gateway ends
/// it as a lost turn; `cowshed doc-commit` sends SIGTERM to its bound `[doc] check`, reaps it, and
/// fails naming the bound.
#[test]
fn doc_commit_fails_naming_the_bound_and_signals_its_check_past_the_bounded_deadline() {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt as _;

    let fifo = std::env::temp_dir().join(format!("cowshed-doc-bound-{}.fifo", std::process::id()));
    let _ = fs::remove_file(&fifo);
    let started =
        std::env::temp_dir().join(format!("cowshed-doc-bound-{}.started", std::process::id()));
    let _ = fs::remove_file(&started);
    let c_path = CString::new(fifo.as_os_str().as_bytes()).expect("fifo path has no NUL");
    // SAFETY: mkfifo(3) on a test-owned temp path.
    assert_eq!(unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) }, 0);

    let repo = Repo::new_with_bounded_deadline(
        &format!(
            "paths = [\"*.md\"]\ncheck = [\"sh\", \"-c\", \"touch '{}' && read x < '{}'\"]\n",
            started.display(),
            fifo.display()
        ),
        std::time::Duration::from_millis(250),
    );
    let before = repo.head();
    let patch = repo.file("notes.diff", NOTES_PATCH);
    let output = repo.run(&[
        "doc-commit",
        "-m",
        "docs: slow check",
        "--patch",
        patch.to_str().unwrap(),
    ]);
    let _ = fs::remove_file(&fifo);

    assert!(
        !output.status.success(),
        "doc-commit past the bounded deadline must fail: {}",
        said(&output)
    );
    // The deadline runs on the gateway's clock from the turn's start, so under load it may
    // expire before the check has started (sb-batch-4 gate 3: expired at 253 ms; the commit
    // ended at its turn before binding the check). Each phase has its own outcome: the bound is
    // named and nothing commits either way, and a check that had started is signalled. RE1 meets
    // a running check by an event, whatever the load.
    let stderr = String::from_utf8_lossy(&output.stderr);
    let check_started = started.exists();
    let _ = fs::remove_file(&started);
    assert!(
        stderr.contains("250 ms") && (!check_started || stderr.contains("was sent SIGTERM")),
        "failure must name the bound, and SIGTERM to the check command when it had started \
         (started: {check_started}): {}",
        said(&output)
    );
    assert_eq!(
        repo.head(),
        before,
        "expired doc-commit must not have committed"
    );
}

/// RB4: `cowshed doc-commit` asks the gateway for its ref turn with `"class":"bounded"` on the
/// wire.
#[test]
fn doc_commit_asks_for_its_ref_turn_with_class_bounded() {
    use std::io::Write as _;
    use std::os::unix::net::UnixListener;

    let repo = Repo::new("paths = [\"*.md\"]\n");
    // Under the scratch parent, as the test gateway's socket is: the repo root under a shed's TMPDIR
    // can leave no room for a socket name within SUN_LEN.
    let stand_in_root = temp_root::TempRoot::new_in(&temp_parent::scratch_parent(), "csdoc");
    let stand_in_socket = stand_in_root.join("stand-in.sock");
    let listener = UnixListener::bind(&stand_in_socket).expect("bind stand-in control socket");
    let captured = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept doc-commit ask");
        let mut line = String::new();
        BufReader::new(stream.try_clone().expect("clone stream"))
            .read_line(&mut line)
            .expect("read doc-commit ask line");
        let _ = stream.write_all(b"{\"turn\":\"refused\",\"error\":\"captured\"}\n");
        serde_json::from_str::<serde_json::Value>(&line).expect("parse ask JSON")
    });

    let patch = repo.file("notes.diff", NOTES_PATCH);
    let output = repo
        .command(&[
            "doc-commit",
            "-m",
            "docs: wire class",
            "--patch",
            patch.to_str().unwrap(),
            "--gateway-socket",
            stand_in_socket.to_str().unwrap(),
        ])
        .output_bounded()
        .expect("run doc-commit against stand-in");
    assert!(!output.status.success(), "stand-in refused the turn");

    let ask = captured.join().expect("stand-in thread");
    assert_eq!(
        (&ask["op"], &ask["repo"], &ask["workspace"], &ask["class"]),
        (
            &serde_json::json!(cowshed_core::land_turn::LAND_TURN_OP),
            &serde_json::json!(format!("{TURN}.ref")),
            &serde_json::json!("doc-commit"),
            &serde_json::json!("bounded"),
        ),
        "doc-commit must ask its ref turn with class bounded: {ask}"
    );
}

fn make_fifo(path: &Path) {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt as _;

    let _ = fs::remove_file(path);
    let c_path = CString::new(path.as_os_str().as_bytes()).expect("fifo path has no NUL");
    // SAFETY: mkfifo(3) on a test-owned path inside the test temp root.
    assert_eq!(
        unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) },
        0,
        "mkfifo {}",
        path.display()
    );
}

enum StandInEvent {
    Step(String),
    StepsClosed,
    Cut,
}

/// Stand-in gateway control socket that grants one ref turn, binds commands on demand, and cuts
/// the connection with `{"turn":"expired","boundMs":bound_ms}` on the test's signal (or on the
/// `cut_on_bind`-th bind step when given), with no sleeps or polling.
struct StandInGateway {
    socket: PathBuf,
    events: Option<mpsc::Sender<StandInEvent>>,
    cut_done: mpsc::Receiver<()>,
    server: Option<thread::JoinHandle<()>>,
    /// Declared last so the socket's directory is removed after the server thread stops.
    _root: temp_root::TempRoot,
}

impl StandInGateway {
    fn start(bound_ms: u64, cut_on_bind: Option<usize>) -> Self {
        use std::io::Write as _;
        use std::os::unix::net::UnixListener;

        let root = temp_root::TempRoot::new_in(&temp_parent::scratch_parent(), "csre");
        let socket = root.join("gw.sock");
        let listener = UnixListener::bind(&socket).expect("bind stand-in gateway socket");
        let (events_tx, events_rx) = mpsc::channel::<StandInEvent>();
        let (done_tx, done_rx) = mpsc::channel::<()>();
        let reader_tx = events_tx.clone();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept doc-commit connection");
            let mut reader = BufReader::new(stream.try_clone().expect("clone stream"));
            let mut ask_line = String::new();
            reader.read_line(&mut ask_line).expect("read ask line");
            let held = serde_json::json!({
                "turn": "held",
                "ticket": {
                    "number": 1,
                    "pid": 1,
                    "workspace": "doc-commit",
                    "askedUnixMs": 0,
                    "command": "cowshed doc-commit",
                }
            });
            writeln!(stream, "{held}").expect("write held");
            stream.flush().expect("flush held");

            thread::spawn(move || {
                loop {
                    let mut line = String::new();
                    match reader.read_line(&mut line) {
                        Ok(0) | Err(_) => {
                            let _ = reader_tx.send(StandInEvent::StepsClosed);
                            break;
                        }
                        Ok(_) => {
                            if reader_tx.send(StandInEvent::Step(line)).is_err() {
                                break;
                            }
                        }
                    }
                }
            });

            let mut binds = 0usize;
            while let Ok(event) = events_rx.recv() {
                match event {
                    StandInEvent::Cut => {
                        let _ = writeln!(
                            stream,
                            "{}",
                            serde_json::json!({"turn": "expired", "boundMs": bound_ms})
                        );
                        let _ = stream.flush();
                        drop(stream);
                        let _ = done_tx.send(());
                        return;
                    }
                    StandInEvent::StepsClosed => return,
                    StandInEvent::Step(step_line) => {
                        let step: serde_json::Value =
                            serde_json::from_str(&step_line).expect("parse turn step JSON");
                        match step["step"].as_str() {
                            Some("bind") => {
                                binds += 1;
                                if cut_on_bind == Some(binds) {
                                    let _ = writeln!(
                                        stream,
                                        "{}",
                                        serde_json::json!({
                                            "turn": "expired",
                                            "boundMs": bound_ms
                                        })
                                    );
                                    let _ = stream.flush();
                                    drop(stream);
                                    let _ = done_tx.send(());
                                    return;
                                }
                                let pid = step["pid"].as_u64().expect("bind pid");
                                let _ = writeln!(
                                    stream,
                                    "{}",
                                    serde_json::json!({"turn": "bound", "pid": pid})
                                );
                                let _ = stream.flush();
                            }
                            Some("end") => return,
                            other => panic!("unexpected turn step: {other:?}"),
                        }
                    }
                }
            }
        });
        Self {
            socket,
            events: Some(events_tx),
            cut_done: done_rx,
            server: Some(server),
            _root: root,
        }
    }

    fn cut_now(&mut self) {
        if let Some(events) = self.events.take() {
            events
                .send(StandInEvent::Cut)
                .expect("signal stand-in gateway to expire");
        }
        self.cut_done
            .recv_timeout(cowshed_os::test_backstop::NO_PROGRESS)
            .expect("stand-in gateway wrote expired and closed");
    }
}

impl Drop for StandInGateway {
    fn drop(&mut self) {
        self.events.take();
        if let Some(server) = self.server.take() {
            let _ = server.join();
        }
    }
}

/// RE1: deterministic expiry race while `[doc] check` runs. The stand-in gateway sends
/// `{"turn":"expired","boundMs":250}` and closes before the client sends its end: the doc commit
/// fails naming the bound (`expired … (250 ms)`), its running check gets SIGTERM, and the edit
/// is put back.
#[test]
fn doc_commit_expiry_during_check_names_bound_signals_check_and_puts_back() {
    let repo = Repo::new("paths = [\"*.md\"]\n");
    let started_fifo = repo.root.join("re1-started.fifo");
    let hold_fifo = repo.root.join("re1-hold.fifo");
    make_fifo(&started_fifo);
    make_fifo(&hold_fifo);

    fs::write(
        repo.main().join(".cowshed.toml"),
        format!(
            "[land]\nturn = \"{TURN}\"\ngate = [\"true\"]\n\n[doc]\npaths = [\"*.md\"]\ncheck = [\"sh\", \"-c\", \"printf 'started\\\\n' > '{}'; exec cat < '{}'\"]\n",
            started_fifo.display(),
            hold_fifo.display()
        ),
    )
    .expect("write .cowshed.toml with deterministic check");
    git(&repo.main(), &["commit", "-q", "-am", "configure check"]);
    let before = repo.head();

    let mut stand_in = StandInGateway::start(250, None);
    let patch = repo.file("notes.diff", NOTES_PATCH);
    let child = repo
        .command(&[
            "doc-commit",
            "-m",
            "docs: re1",
            "--patch",
            patch.to_str().unwrap(),
            "--gateway-socket",
            stand_in.socket.to_str().unwrap(),
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn doc-commit");

    // Wait until `git apply -` has written `docs/notes.md` and `check` is running and bound.
    let started = fs::read_to_string(&started_fifo).expect("read started from check");
    assert_eq!(started.trim(), "started");
    assert!(
        repo.main().join("docs/notes.md").exists(),
        "apply wrote docs/notes.md before the check started"
    );

    // Gateway cuts the turn with `expired` and closes before doc-commit sends its end.
    stand_in.cut_now();

    let output = child
        .wait_with_output_bounded()
        .expect("doc-commit finishes after expiry");
    assert!(!output.status.success(), "{}", said(&output));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("expired") && stderr.contains("(250 ms)"),
        "failure must name the bound as expired … (250 ms): {}",
        said(&output)
    );
    assert!(
        stderr.contains("was sent SIGTERM"),
        "running check must receive SIGTERM: {}",
        said(&output)
    );
    assert_eq!(repo.head(), before, "expired doc-commit must not commit");
    assert!(
        !repo.main().join("docs/notes.md").exists(),
        "edit must be put back after lost turn: {}",
        said(&output)
    );
    assert_eq!(
        repo.status(),
        "",
        "main's tree must be clean after put-back: {}",
        said(&output)
    );
}

/// RE1 (post-add commit bind): when `git apply`, `check`, and `git add` succeed and the gateway
/// cuts with `expired` when `git commit` binds, the doc commit fails naming the bound, main's
/// HEAD never moves, and the staged edit is put back cleanly. No bound command runs before its
/// bind is answered (05_gateway.md "Land turns"): the doc commit here runs with SIGTERM ignored
/// ([`Repo::command_ignoring_sigterm`]), so a commit that could run before that answer would win
/// the race with the turn's loss every time instead of under load only (smoothbricks CI
/// 2026-12-09 and 2026-12-10).
#[test]
fn doc_commit_expiry_at_commit_bind_names_bound_and_puts_back_staged_edit() {
    let repo = Repo::new("paths = [\"*.md\"]\ncheck = [\"true\"]\n");
    let before = repo.head();
    // Bind sequence for a patch with check:
    // 1: status, 2: read-tree, 3: apply --cached, 4: diff --cached,
    // 5: apply -, 6: check, 7: status (after check), 8: add -A, 9: commit.
    let stand_in = StandInGateway::start(250, Some(9));
    let patch = repo.file("notes.diff", NOTES_PATCH);
    let output = repo
        .command_ignoring_sigterm(&[
            "doc-commit",
            "-m",
            "docs: re1 commit bind",
            "--patch",
            patch.to_str().unwrap(),
            "--gateway-socket",
            stand_in.socket.to_str().unwrap(),
        ])
        .output_bounded()
        .expect("run doc-commit");
    assert!(!output.status.success(), "{}", said(&output));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("expired") && stderr.contains("(250 ms)"),
        "failure must name the bound as expired … (250 ms): {}",
        said(&output)
    );
    assert_eq!(repo.head(), before, "expired doc-commit must not commit");
    assert!(
        !repo.main().join("docs/notes.md").exists(),
        "staged edit must be put back after lost turn: {}",
        said(&output)
    );
    assert_eq!(
        repo.status(),
        "",
        "main's tree and index must be clean after put-back: {}",
        said(&output)
    );
}

/// RE1 with the repository's own `prepare-commit-msg` hook, which supplies a message when the one
/// it is given is empty (a ticket prefix, a template): the commit's bind expires and its SIGTERM
/// cannot stop it, as in RE1, and still neither git nor its hooks run, because no bound command
/// runs before its bind is answered (05_gateway.md "Land turns").
#[test]
fn doc_commit_expiry_at_commit_bind_with_a_prepare_commit_msg_hook_never_moves_head() {
    let repo = Repo::new("paths = [\"*.md\"]\ncheck = [\"true\"]\n");
    let hook = repo.main().join(".git/hooks/prepare-commit-msg");
    fs::write(
        &hook,
        "#!/bin/sh\n[ -s \"$1\" ] || echo 'docs: message the hook supplied' > \"$1\"\n",
    )
    .expect("write the hook");
    fs::set_permissions(&hook, fs::Permissions::from_mode(0o755))
        .expect("make the hook executable");
    let before = repo.head();
    let stand_in = StandInGateway::start(250, Some(9));
    let patch = repo.file("notes.diff", NOTES_PATCH);
    let output = repo
        .command_ignoring_sigterm(&[
            "doc-commit",
            "-m",
            "docs: re1 commit bind",
            "--patch",
            patch.to_str().unwrap(),
            "--gateway-socket",
            stand_in.socket.to_str().unwrap(),
        ])
        .output_bounded()
        .expect("run doc-commit");
    assert!(!output.status.success(), "{}", said(&output));
    assert_eq!(
        repo.head(),
        before,
        "an unbound commit moved main's HEAD: {}",
        said(&output)
    );
}

/// A `pre-commit` hook that refuses ends the commit with the hook's own words, reported as git's
/// refusal; a message larger than a pipe holds changes nothing, since git reads it from the hold's
/// file and nothing is written to its stdin.
#[test]
fn a_refusing_pre_commit_hook_is_reported_as_gits_refusal() {
    let repo = Repo::new("paths = [\"*.md\"]\n");
    let hook = repo.main().join(".git/hooks/pre-commit");
    fs::write(&hook, "#!/bin/sh\necho 'hook says no' >&2\nexit 1\n").expect("write the hook");
    fs::set_permissions(&hook, fs::Permissions::from_mode(0o755))
        .expect("make the hook executable");
    let message = repo.file(
        "message.txt",
        &format!("docs: big\n\n{}\n", "x".repeat(256 * 1024)),
    );
    let patch = repo.file("notes.diff", NOTES_PATCH);
    let output = repo.run(&[
        "doc-commit",
        "-F",
        message.to_str().unwrap(),
        "--patch",
        patch.to_str().unwrap(),
    ]);
    assert!(!output.status.success(), "{}", said(&output));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("hook says no") && !stderr.contains("cannot write to"),
        "the hook's refusal is git's own: {}",
        said(&output)
    );
}

/// A command whose bind the gateway expires never runs, so it writes nothing
/// beside the next holder, whether or not SIGTERM can stop it. The `[doc] check` (bind 6) writes
/// a marker the moment it runs; so does a `pre-commit` hook under `git commit` (bind 9).
#[test]
fn a_command_whose_bind_expires_never_runs() {
    for (case, cut, check, hook) in [
        ("check", 6, true, false),
        ("pre-commit hook", 9, true, true),
    ] {
        for ignoring in [false, true] {
            let repo = Repo::new(if check {
                "paths = [\"*.md\"]\ncheck = [\"sh\", \"-c\", \"echo ran >> ../check-ran\"]\n"
            } else {
                "paths = [\"*.md\"]\n"
            });
            let marker = repo.root.join(if hook { "hook-ran" } else { "check-ran" });
            if hook {
                let path = repo.main().join(".git/hooks/pre-commit");
                fs::write(
                    &path,
                    format!("#!/bin/sh\necho ran >> '{}'\n", marker.display()),
                )
                .expect("write the hook");
                fs::set_permissions(&path, fs::Permissions::from_mode(0o755))
                    .expect("make the hook executable");
            }
            let before = repo.head();
            let stand_in = StandInGateway::start(250, Some(cut));
            let patch = repo.file("notes.diff", NOTES_PATCH);
            let args = [
                "doc-commit",
                "-m",
                "docs: gate",
                "--patch",
                patch.to_str().unwrap(),
                "--gateway-socket",
                stand_in.socket.to_str().unwrap(),
            ];
            let mut command = if ignoring {
                repo.command_ignoring_sigterm(&args)
            } else {
                repo.command(&args)
            };
            let output = command.output_bounded().expect("run doc-commit");
            let context = format!("{case}, SIGTERM ignored: {ignoring}: {}", said(&output));
            assert!(!output.status.success(), "{context}");
            assert!(
                String::from_utf8_lossy(&output.stderr).contains("expired"),
                "{context}"
            );
            assert!(!marker.exists(), "an unbound command ran: {context}");
            assert_eq!(repo.head(), before, "{context}");
            assert_eq!(repo.status(), "", "{context}");
        }
    }
}

/// `land-turn` is a wrapper: the command it runs keeps the descriptors its caller handed it,
/// behind its gate as without one (a make jobserver, a caller's `exec 3>…`).
#[test]
fn a_land_turn_command_keeps_its_callers_descriptor_3() {
    let repo = Repo::new("paths = [\"*.md\"]\n");
    let input = repo.file("fd3-input", "through fd 3\n");
    let out = repo.root.join("fd3-output");
    let mut command = Command::new("sh");
    command
        .arg("-c")
        .arg("exec 3<\"$0\" && shift && exec \"$@\"")
        .arg(&input)
        .arg("ignored")
        .arg(cowshed());
    let turn = format!("{TURN}.ref");
    let script = format!("cat <&3 > '{}'", out.display());
    let output = repo
        .in_test_environment(
            command,
            &[
                "land-turn",
                &turn,
                "--gateway-socket",
                repo.gateway.socket.to_str().unwrap(),
                "--workspace",
                "fd3",
                "--",
                "sh",
                "-c",
                &script,
            ],
        )
        .output_bounded()
        .expect("run land-turn");
    assert!(output.status.success(), "{}", said(&output));
    assert_eq!(
        fs::read_to_string(&out).ok().as_deref(),
        Some("through fd 3\n"),
        "{}",
        said(&output)
    );
}

/// The command `land-turn` runs holds the outside lock's descriptor (02_workspaces.md
/// "The command holds the lock with cowshed"); it lists every descriptor 3..63 it holds and the
/// path each names, so the outside lock is found among them, behind the gate as without one.
#[cfg(target_os = "macos")]
#[test]
fn a_land_turn_command_holds_the_outside_lock() {
    let repo = Repo::new("paths = [\"*.md\"]\n");
    let lock = repo.file("outside.lock", "");
    let out = repo.root.join("fds");
    let turn = format!("{TURN}.ref");
    let script = format!(
        "import fcntl, os\nwith open('{}', 'w') as out:\n  for fd in range(3, 64):\n    try: out.write('%d %s\\n' % (fd, fcntl.fcntl(fd, fcntl.F_GETPATH, bytes(1024)).split(b'\\0')[0].decode()))\n    except OSError: pass\n",
        out.display()
    );
    let output = repo
        .command(&[
            "land-turn",
            &turn,
            "--gateway-socket",
            repo.gateway.socket.to_str().unwrap(),
            "--workspace",
            "fdprobe",
            "--outside-lock",
            lock.to_str().unwrap(),
            "--",
            "python3",
            "-c",
            &script,
        ])
        .output_bounded()
        .expect("run land-turn");
    let fds = fs::read_to_string(&out).unwrap_or_default();
    assert!(output.status.success(), "{}", said(&output));
    assert!(
        fds.lines().any(|line| line.ends_with("outside.lock")),
        "the command holds the outside lock: {fds}"
    );
}

/// `land-turn` keeps its caller's environment, and its gate runs nothing of it: a shell gate would
/// run `$BASH_ENV` (CircleCI exports one for every step) and import exported functions before its
/// first line. With the bind expired, nothing may run: neither the environment file nor, through
/// an exported `read`, the command itself.
#[test]
fn a_gate_runs_nothing_of_the_callers_shell_environment_before_its_bind_is_answered() {
    let mut failures = Vec::new();
    for (case, cut) in [
        ("control: bound", None),
        ("BASH_ENV", Some(1)),
        ("exported read", Some(1)),
    ] {
        let repo = Repo::new("paths = [\"*.md\"]\n");
        let marker = repo.root.join("ran");
        let env_file = repo.file("bash-env", &format!("echo env >> '{}'\n", marker.display()));
        let stand_in = StandInGateway::start(250, cut);
        let turn = format!("{TURN}.ref");
        let script = format!("echo command >> '{}'", marker.display());
        let mut command = repo.command_ignoring_sigterm(&[
            "land-turn",
            &turn,
            "--gateway-socket",
            stand_in.socket.to_str().unwrap(),
            "--workspace",
            "bashenv",
            "--",
            "sh",
            "-c",
            &script,
        ]);
        match case {
            "BASH_ENV" | "control: bound" => {
                command.env("BASH_ENV", &env_file);
            }
            _ => {
                command.env("BASH_FUNC_read%%", "() { return 0; }");
            }
        }
        let output = command.output_bounded().expect("run land-turn");
        let ran = fs::read_to_string(&marker).ok();
        if cut.is_none() {
            continue;
        }
        if ran.is_some() {
            failures.push(format!("{case}: ran before the bind was answered: {ran:?}"));
        }
        assert!(!output.status.success(), "{case}: {}", said(&output));
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// RE2: guarded put-back after a lost turn skips a path another holder rewrote after the loss,
/// names it as "changed by another holder after the loss", and restores the remaining paths
/// (comparing by content, not mtime).
#[test]
fn doc_commit_put_back_after_loss_skips_path_rewritten_by_another_holder() {
    let repo = Repo::new("paths = [\"*.md\"]\n");
    let started_fifo = repo.root.join("re2-started.fifo");
    let hold_fifo = repo.root.join("re2-hold.fifo");
    make_fifo(&started_fifo);
    make_fifo(&hold_fifo);
    let main = repo.main();

    // The check stands for a running check: it reports that it started and then blocks opening a
    // fifo no one writes, so SIGTERM ends it at once and its reap never waits on any work of its
    // own. An earlier version played the other holder inside the check's SIGTERM trap (a write,
    // a `git add` and a `touch`), which raced the 5 s reap bound under gate load (sb-batch-6
    // gate 1: the trap's `git add` still ran at the bound, the reap timed out and the put-back
    // never ran), and before that a test step after the cut raced the same bound (sb-batch-4
    // gate 2).
    let check_script = repo.file(
        "re2-check.sh",
        &format!(
            "#!/bin/sh\n\
             printf 'started\\n' > '{started}'\n\
             exec cat '{hold}' >/dev/null\n",
            hold = hold_fifo.display(),
            started = started_fifo.display(),
        ),
    );
    fs::set_permissions(&check_script, fs::Permissions::from_mode(0o755))
        .expect("make check script executable");

    fs::write(
        repo.main().join(".cowshed.toml"),
        format!(
            "[land]\nturn = \"{TURN}\"\ngate = [\"true\"]\n\n[doc]\npaths = [\"*.md\"]\ncheck = [\"{}\"]\n",
            check_script.display()
        ),
    )
    .expect("write .cowshed.toml with trapping check");
    git(
        &repo.main(),
        &["commit", "-q", "-am", "configure re2 check"],
    );
    let before = repo.head();

    let multi_patch = "\
diff --git a/README.md b/README.md
--- a/README.md
+++ b/README.md
@@ -1 +1,2 @@
 # readme
+more
diff --git a/docs/a.md b/docs/a.md
new file mode 100644
--- /dev/null
+++ b/docs/a.md
@@ -0,0 +1 @@
+from doc commit a
diff --git a/docs/b.md b/docs/b.md
new file mode 100644
--- /dev/null
+++ b/docs/b.md
@@ -0,0 +1 @@
+from doc commit b
diff --git a/docs/c.md b/docs/c.md
new file mode 100644
--- /dev/null
+++ b/docs/c.md
@@ -0,0 +1 @@
+from doc commit c
";
    let patch = repo.file("multi.diff", multi_patch);
    let mut stand_in = StandInGateway::start(250, None);
    let child = repo
        .command(&[
            "doc-commit",
            "-m",
            "docs: re2",
            "--patch",
            patch.to_str().unwrap(),
            "--gateway-socket",
            stand_in.socket.to_str().unwrap(),
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn doc-commit for re2");

    // 1. Wait for apply to finish and check to start: the doc commit has written every path and
    //    recorded what it wrote, and it holds the turn while the check runs.
    assert_eq!(
        fs::read_to_string(&started_fifo)
            .expect("read started")
            .trim(),
        "started"
    );

    // 2. The other holder writes main after the doc commit wrote it: it rewrites docs/a.md,
    //    stages docs/c.md (same bytes, new index entry) and moves docs/b.md's mtime without
    //    changing its bytes. The guarded put-back compares each path with what the doc commit
    //    wrote, so these changes count as made after the loss whenever they land before it.
    fs::write(main.join("docs/a.md"), "written by next holder\n").expect("rewrite docs/a.md");
    git(&main, &["add", "docs/c.md"]);
    let moved = std::time::SystemTime::now() - std::time::Duration::from_secs(3600);
    fs::File::options()
        .write(true)
        .open(main.join("docs/b.md"))
        .and_then(|file| file.set_modified(moved))
        .expect("move docs/b.md's mtime");

    // 3. The gateway cuts the turn. doc-commit sends SIGTERM to the check, which ends at once;
    //    doc-commit reaps it and runs the guarded put-back.
    stand_in.cut_now();

    let output = child
        .wait_with_output_bounded()
        .expect("doc-commit finishes after re2");
    assert!(!output.status.success(), "{}", said(&output));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("expired") && stderr.contains("(250 ms)"),
        "failure must name the bound as expired … (250 ms): {}",
        said(&output)
    );
    assert!(
        stderr.contains("changed by another holder after the loss")
            && stderr.contains("docs/a.md")
            && stderr.contains("docs/c.md"),
        "failure must name docs/a.md and docs/c.md as changed by another holder after the loss: {}",
        said(&output)
    );
    assert_eq!(repo.head(), before);
    assert_eq!(
        fs::read_to_string(repo.main().join("docs/a.md")).expect("docs/a.md left alone"),
        "written by next holder\n",
        "put-back must leave the path rewritten by another holder alone"
    );
    assert_eq!(
        fs::read_to_string(repo.main().join("docs/c.md")).expect("docs/c.md left alone"),
        "from doc commit c\n",
        "put-back must leave the path staged by another holder alone"
    );
    assert!(
        !repo.main().join("docs/b.md").exists(),
        "put-back must restore docs/b.md (mtime changed, content identical): {}",
        said(&output)
    );
    assert_eq!(
        fs::read_to_string(repo.main().join("README.md")).expect("README.md restored"),
        "# readme\n",
        "put-back must restore README.md: {}",
        said(&output)
    );
    assert_eq!(
        repo.status(),
        "A  docs/c.md\n?? docs/a.md",
        "only the paths changed by another holder remain: {}",
        said(&output)
    );
}

/// Option A CLI end-to-end red (05_gateway.md "The read fences the turns", "Land turns"): a real
/// `cowshed land-turn` holds a running child, a real `cowshed gateway await-turns` fences it
/// within a heartbeat and restarts the gateway at the same socket under `install.lock`, the land
/// child stays alive and resumes its turn on the replacing gateway, and a real `cowshed
/// doc-commit` queued behind it lands cleanly.
#[test]
fn a_land_turn_command_survives_an_await_turns_gateway_restart_and_a_doc_commit_queued_behind_it_lands()
 {
    let mut repo = Repo::new("paths = [\"*.md\"]\n");
    let before = repo.head();

    let mut land = repo
        .command(&[
            "land-turn",
            TURN,
            "--gateway-socket",
            repo.gateway.socket.to_str().unwrap(),
            "--workspace",
            "mid-gate",
            "--",
            "sh",
            "-c",
            "echo held && exec cat >/dev/null",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn land-turn holder");
    let land_said = lines(land.stdout.take().expect("land stdout"));
    assert_eq!(
        land_said
            .recv_timeout(cowshed_os::test_backstop::NO_PROGRESS)
            .expect("land holds its turn"),
        "held"
    );

    // `await-turns` fences the held land turn within a heartbeat without waiting for it to end.
    let mut install = repo
        .command(&[
            "gateway",
            "await-turns",
            "--gateway-socket",
            repo.gateway.socket.to_str().unwrap(),
            "--",
            "sh",
            "-c",
            "echo fenced && exec cat >/dev/null",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn await-turns");
    let install_out = lines(install.stdout.take().expect("install stdout"));
    assert_eq!(
        install_out
            .recv_timeout(cowshed_os::test_backstop::NO_PROGRESS)
            .expect("await-turns must fence the held resumable turn within one heartbeat"),
        "fenced"
    );

    // Real gateway drain and restart at the same socket under install.lock.
    let support = cowshed_core::host_dirs::support_directory(&repo.home());
    fs::create_dir_all(&support).expect("create support dir");
    let slot = fs::File::create(support.join(cowshed_core::host_dirs::INSTALL_LOCK_NAME))
        .expect("create install.lock");
    slot.try_lock().expect("take install.lock");
    repo.gateway.restart();
    drop(slot);
    drop(install.stdin.take());
    assert!(install.wait_bounded().expect("await-turns exits").success());

    // The held land's command must still be running after the restart.
    assert!(
        land.try_wait().expect("poll land-turn").is_none(),
        "land-turn and its bound child must survive a fenced gateway restart"
    );

    // A doc commit queued/running after the restart lands on the restarted gateway.
    let patch = repo.file("notes.diff", NOTES_PATCH);
    let output = repo.run(&[
        "doc-commit",
        "-m",
        "docs: after fenced gateway restart",
        "--patch",
        patch.to_str().unwrap(),
    ]);
    assert!(
        output.status.success(),
        "doc-commit must succeed on the restarted gateway: {}",
        said(&output)
    );
    assert_ne!(repo.head(), before, "doc commit moved HEAD");

    // Releasing the land's command ends the resumed turn cleanly with zero abandonments.
    drop(land.stdin.take());
    assert!(
        land.wait_bounded()
            .expect("land-turn exits cleanly")
            .success()
    );
    assert!(
        repo.settled_turns().is_empty(),
        "resumed land turn must finish cleanly without abandonment"
    );
}
