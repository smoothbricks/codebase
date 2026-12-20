//! A cold evaluation's waiters see who holds it, and one that stops making progress is ended
//! (11_shell.md, "Cold activation is single-flight per workspace"). The tests play the host:
//! a real process leading its own group stands for it, and the test answers its control socket,
//! so the activation path under test is the real one.

use std::future::Future;
use std::io::{BufRead as _, BufReader, Write as _};
use std::os::unix::net::UnixStream as StdUnixStream;
use std::pin::Pin;
use std::time::Duration;

use super::super::nix_builds::Builds;
use super::super::shell_host::read_frame;
use super::evaluation::{BuildProbe, STALL_BOUND, StallClock};
use super::*;

/// A clock the test moves by hand.
struct FakeClock(tokio::sync::watch::Sender<Instant>);

impl FakeClock {
    fn new() -> Arc<Self> {
        Arc::new(Self(tokio::sync::watch::Sender::new(Instant::now())))
    }

    fn advance(&self, by: Duration) {
        self.0.send_modify(|now| *now += by);
    }
}

impl StallClock for FakeClock {
    fn now(&self) -> Instant {
        *self.0.borrow()
    }

    fn sleep_until(&self, deadline: Instant) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        let mut moved = self.0.subscribe();
        Box::pin(async move {
            let reached = moved.wait_for(|now| *now >= deadline).await.is_ok();
            // A dropped clock never moves again.
            if !reached {
                std::future::pending::<()>().await;
            }
        })
    }
}

/// A build probe that answers what the test set and counts how often it was asked.
struct FakeProbe {
    building: bool,
    asked: tokio::sync::watch::Sender<usize>,
}

impl FakeProbe {
    fn new(building: bool) -> (Arc<Self>, tokio::sync::watch::Receiver<usize>) {
        let (asked, count) = tokio::sync::watch::channel(0);
        (Arc::new(Self { building, asked }), count)
    }
}

impl BuildProbe for FakeProbe {
    fn running(&self) -> io::Result<Builds> {
        self.asked.send_modify(|asked| *asked += 1);
        Ok(if self.building {
            Builds::Running
        } else {
            Builds::Idle
        })
    }
}

/// Each test's own bound on a wait: an evaluation nothing ends hangs until it.
const TEST_BOUND: Duration = Duration::from_secs(20);

/// A workspace with a `.envrc` and no inherited record, so every activation evaluates.
struct Workspace(PathBuf);

impl Workspace {
    fn new() -> Self {
        let root =
            std::env::temp_dir().join(format!("cowshed-stall-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(root.join(".cowshed")).unwrap();
        std::fs::write(root.join(".envrc"), "").unwrap();
        Self(root)
    }

    /// The activator never starts its program: each test hands it a [`FakeHost`]. It binds `/bin/sh`,
    /// which every runner has at that path, as the stand-in host does.
    fn activator(&self, gate: ActivationGate) -> Arc<HostActivator> {
        Arc::new(HostActivator {
            program: ShellHostProgram::dedicated("/bin/sh").expect("/bin/sh"),
            workspace_mount: self.0.clone(),
            repo_shell_record: None,
            profile: crate::runtime::supervisor::ChildProfile::unbound(
                "",
                &self.0.join("profiles"),
            ),
            scratch: None,
            read_only: false,
            environment: BTreeMap::new(),
            shared_daemons: Vec::new(),
            envrc_directory: Some(self.0.clone()),
            activation: Arc::new(gate),
        })
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.0) {
            cowshed_os::eprintln!("remove {}: {error}", self.0.display());
        }
    }
}

/// The test's side of a host: the process standing for it and its control socket's other end.
struct FakeHost {
    fence: ChildFence,
    socket: StdUnixStream,
    /// The write end of the stand-in's stdin: it reads until this closes.
    _stdin: OwnedFd,
}

impl FakeHost {
    fn start() -> (ExecHost, Self) {
        let (ours, theirs) = StdUnixStream::pair().unwrap();
        // `/bin/sh`'s builtin `read` on a pipe this test holds stands for the host, as the fence's
        // own tests run one: it needs no other program, which a runner may not have at any path.
        let (read, stdin) = pipe().unwrap();
        let mut command = std::process::Command::new("/bin/sh");
        command
            .args(["-c", "read -r line"])
            .stdin(Stdio::from(read))
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        let fence = ChildFence::spawn(command).unwrap();
        ours.set_nonblocking(true).unwrap();
        let host = ExecHost {
            fence: fence.clone(),
            process: OwnedProcess {
                birth: fence.birth().clone(),
                spawned: Instant::now(),
                host: crate::host_load::read_host_load(),
            },
            control: tokio::net::UnixStream::from_std(ours).unwrap(),
            closed: false,
            scratch: None,
            fallback_reason: None,
        };
        (
            host,
            Self {
                fence,
                socket: theirs,
                _stdin: stdin,
            },
        )
    }

    fn pid(&self) -> i32 {
        self.fence.pid()
    }

    /// Approve the `.envrc`, then take the evaluation's stderr from the activation request.
    fn evaluation(&self) -> std::fs::File {
        let (frame, _) = read_frame(&self.socket)
            .unwrap()
            .expect("an approval request");
        assert_eq!(FrameReader::new(&frame).unwrap().0, REQUEST_APPROVE);
        (&self.socket)
            .write_all(&FrameWriter::new(REPLY_APPROVED).i32(0).finish().unwrap())
            .unwrap();
        let (frame, mut descriptors) = read_frame(&self.socket)
            .unwrap()
            .expect("an activation request");
        assert_eq!(FrameReader::new(&frame).unwrap().0, REQUEST_ACTIVATE);
        std::fs::File::from(descriptors.pop().expect("the evaluation's stderr"))
    }

    /// Answer the activation with an export that sets nothing.
    fn activated(&self) {
        let reply = FrameWriter::new(REPLY_ACTIVATED)
            .u32(0)
            .bytes(b"{}")
            .and_then(FrameWriter::finish)
            .unwrap();
        (&self.socket).write_all(&reply).unwrap();
    }
}

impl Drop for FakeHost {
    fn drop(&mut self) {
        if !self.fence.reaped()
            && let Err(error) = self.fence.signal(libc::SIGKILL)
        {
            cowshed_os::eprintln!("end fake host {}: {error:?}", self.fence.pid());
        }
    }
}

/// A job's stdout and stderr for an activation, and the read end of its stderr.
fn job_stdio() -> (std::fs::File, (OwnedFd, OwnedFd)) {
    let (_, stdout) = pipe().unwrap();
    let (stderr_read, stderr) = pipe().unwrap();
    (std::fs::File::from(stderr_read), (stdout, stderr))
}

fn job(id: u64) -> TreeOwner {
    TreeOwner::Job(JobId::new(id).unwrap())
}

/// Activate `host` for job `id` on its own task.
fn activate(
    activator: &Arc<HostActivator>,
    mut host: ExecHost,
    id: u64,
    stdio: (OwnedFd, OwnedFd),
) -> tokio::task::JoinHandle<HostActivation> {
    let activator = Arc::clone(activator);
    tokio::spawn(async move {
        let stderr_lane = JobStderr::try_clone_from(&stdio.1).unwrap();
        activator
            .activate_host(&mut host, job(id), Vec::new(), stdio, Some(stderr_lane))
            .await
    })
}

/// The lines of a job's stderr, as they arrive.
fn lines(stderr: std::fs::File) -> mpsc::UnboundedReceiver<String> {
    let (sender, receiver) = mpsc::unbounded_channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stderr).lines() {
            let Ok(line) = line else { return };
            if sender.send(line).is_err() {
                return;
            }
        }
    });
    receiver
}

fn outcome(activation: HostActivation) -> String {
    match activation {
        HostActivation::Ready(Ok(_)) => "ready".to_owned(),
        HostActivation::Ready(Err(reason)) => format!("ready, unstable: {reason}"),
        HostActivation::Failed { status } => format!("failed with status {status}"),
        HostActivation::Broken(error) => format!("broken: {}", error.message),
    }
}

/// A waiter says which process holds the evaluation, how long it has run and the last line it
/// wrote.
#[tokio::test]
async fn a_waiter_names_the_holders_pid_age_and_last_line() {
    let workspace = Workspace::new();
    let clock = FakeClock::new();
    let (probe, _) = FakeProbe::new(false);
    let activator = workspace.activator(ActivationGate::new(clock.clone(), probe));
    let (host, holder) = FakeHost::start();
    let (_holder_stderr, stdio) = job_stdio();
    let holding = activate(&activator, host, 1, stdio);
    let (holder, _evaluation) = tokio::task::spawn_blocking(move || {
        let mut evaluation = holder.evaluation();
        evaluation.write_all(b"building mbx\n").unwrap();
        (holder, evaluation)
    })
    .await
    .unwrap();
    clock.advance(Duration::from_secs(42));

    let (host, _waiter) = FakeHost::start();
    let (stderr, stdio) = job_stdio();
    let waiting = activate(&activator, host, 2, stdio);
    let mut lines = lines(stderr);
    let expected = format!(
        "cowshed: waiting for this workspace's shell evaluation (pid {}, running 42s, last: \
         \"building mbx\")",
        holder.pid()
    );
    let mut seen = Vec::new();
    let named = tokio::time::timeout(TEST_BOUND, async {
        while let Some(line) = lines.recv().await {
            let found = line == expected;
            seen.push(line);
            if found {
                return;
            }
        }
    })
    .await;
    holding.abort();
    waiting.abort();
    assert!(named.is_ok(), "no waiting line names the holder: {seen:?}");
}

/// An evaluation silent for the bound while no Nix build runs fails its job by name, its host
/// is ended, and the waiter takes the claim and evaluates afresh.
#[tokio::test]
async fn a_silent_evaluation_without_a_build_is_ended_and_its_waiter_evaluates() {
    let workspace = Workspace::new();
    let clock = FakeClock::new();
    let (probe, mut asked) = FakeProbe::new(false);
    let activator = workspace.activator(ActivationGate::new(clock.clone(), probe));
    let (host, holder) = FakeHost::start();
    let (_holder_stderr, stdio) = job_stdio();
    let holding = activate(&activator, host, 1, stdio);
    let (holder, _evaluation) = tokio::task::spawn_blocking(move || {
        let evaluation = holder.evaluation();
        (holder, evaluation)
    })
    .await
    .unwrap();
    clock.advance(STALL_BOUND);
    let (host, waiter) = FakeHost::start();
    let (_waiter_stderr, stdio) = job_stdio();
    let waiting = activate(&activator, host, 2, stdio);
    let fresh = tokio::task::spawn_blocking(move || {
        let _evaluation = waiter.evaluation();
        waiter.activated();
        waiter
    });

    let Ok(held) = tokio::time::timeout(TEST_BOUND, holding).await else {
        panic!("the silent evaluation was never ended");
    };
    let held = outcome(held.unwrap());
    assert_eq!(
        held,
        "broken: the workspace shell evaluation wrote nothing for 5 min and no Nix build was \
         running: it wrote no line"
    );
    assert_eq!(
        *asked.borrow_and_update(),
        1,
        "the probe is asked once the bound passed"
    );
    assert!(
        holder.fence.reaped(),
        "the stalled evaluation's host is ended"
    );
    let waited = tokio::time::timeout(TEST_BOUND, waiting)
        .await
        .expect("the waiter takes the claim")
        .unwrap();
    assert!(outcome(waited).starts_with("ready"));
    tokio::time::timeout(TEST_BOUND, fresh)
        .await
        .expect("the waiter evaluates afresh")
        .unwrap();
}

/// An evaluation silent past the bound while a Nix build runs is not ended: each build seen
/// restarts the bound, and the evaluation's answer still arrives.
#[tokio::test]
async fn a_silent_evaluation_while_a_build_runs_is_not_ended() {
    let workspace = Workspace::new();
    let clock = FakeClock::new();
    let (probe, mut asked) = FakeProbe::new(true);
    let activator = workspace.activator(ActivationGate::new(clock.clone(), probe));
    let (host, holder) = FakeHost::start();
    let (_holder_stderr, stdio) = job_stdio();
    let holding = activate(&activator, host, 1, stdio);
    let (holder, _evaluation) = tokio::task::spawn_blocking(move || {
        let evaluation = holder.evaluation();
        (holder, evaluation)
    })
    .await
    .unwrap();

    for round in 1..=3 {
        clock.advance(STALL_BOUND);
        tokio::time::timeout(TEST_BOUND, asked.wait_for(|asked| *asked >= round))
            .await
            .expect("the probe is asked each time the bound passes")
            .unwrap();
    }
    assert!(
        !holding.is_finished(),
        "a building evaluation keeps running"
    );
    let holder = tokio::task::spawn_blocking(move || {
        holder.activated();
        holder
    })
    .await
    .unwrap();
    let held = tokio::time::timeout(TEST_BOUND, holding)
        .await
        .expect("the evaluation's answer arrives")
        .unwrap();
    assert!(outcome(held).starts_with("ready"));
    assert!(!holder.fence.reaped(), "its host was not ended");
}

/// A stalled evaluation closes the job's stderr once its buffered output is forwarded, even when
/// a descendant outside the host's process group keeps the evaluation's stderr pipe open, so the
/// job can seal and fail visibly instead of hanging on output EOF.
#[tokio::test]
async fn a_stalled_evaluation_closes_job_stderr_even_when_a_descendant_keeps_its_pipe_open() {
    let workspace = Workspace::new();
    let clock = FakeClock::new();
    let (probe, _) = FakeProbe::new(false);
    let activator = workspace.activator(ActivationGate::new(clock.clone(), probe));
    let (host, holder) = FakeHost::start();
    let (holder_stderr, stdio) = job_stdio();
    let holding = activate(&activator, host, 1, stdio);
    let (holder, evaluation) = tokio::task::spawn_blocking(move || {
        let mut evaluation = holder.evaluation();
        evaluation.write_all(b"building mbx\n").unwrap();
        // Kept open to stand for a descendant outside the host's process group.
        (holder, evaluation)
    })
    .await
    .unwrap();

    // Read the job's stderr on a blocking thread: wait for the forwarded line first so
    // `Tee::forward` has recorded it at the initial clock before advancing past `STALL_BOUND`,
    // then keep reading to EOF.
    let (saw_line, line_seen) = oneshot::channel();
    let (eof_tx, eof_rx) = oneshot::channel();
    std::thread::spawn(move || {
        let mut reader = BufReader::new(holder_stderr);
        let mut content = String::new();
        let mut saw_line = Some(saw_line);
        let mut line = String::new();
        loop {
            line.clear();
            let read = reader.read_line(&mut line).unwrap();
            if read == 0 {
                break;
            }
            content.push_str(&line);
            if line.contains("building mbx")
                && let Some(notify) = saw_line.take()
            {
                let _ = notify.send(());
            }
        }
        let _ = eof_tx.send(content);
    });

    tokio::time::timeout(TEST_BOUND, line_seen)
        .await
        .expect("the evaluation's line reaches job stderr")
        .unwrap();

    clock.advance(STALL_BOUND);

    let Ok(held) = tokio::time::timeout(TEST_BOUND, holding).await else {
        panic!("the silent evaluation was never ended");
    };
    let held = outcome(held.unwrap());
    assert_eq!(
        held,
        "broken: the workspace shell evaluation wrote nothing for 5 min and no Nix build was \
         running: \"building mbx\""
    );
    assert!(
        holder.fence.reaped(),
        "the stalled evaluation's host is ended"
    );

    let content = tokio::time::timeout(TEST_BOUND, eof_rx)
        .await
        .expect("job stderr reaches EOF even while a descendant keeps the evaluation pipe open")
        .unwrap();
    assert!(
        content.contains("building mbx"),
        "forwarded evaluation output reached job stderr: {content:?}"
    );
    drop(evaluation);
}
