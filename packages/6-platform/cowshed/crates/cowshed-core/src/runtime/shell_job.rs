//! Commands that run in warm exec hosts: the supervisor's side of [`super::shell_host`].
//!
//! A job keeps its own anonymous stdin/stdout/stderr pipes, pumped and quota-accounted by the
//! supervisor exactly as for a one-shot child, and its exact exit. Cold activation remains owned
//! by its host. How a command's start is handed to its host and observed is the platform's
//! (`shell_job/linux.rs`, `shell_job/macos.rs`): where a job has a kernel membership, each
//! command enters it before argv exec or script interpretation, and its signals go to that
//! membership, never the warm host's group, a capability that survives host loss. Where it has
//! none, the host retains the command's group leader until the job concludes, so signals still
//! reach descendants that outlive it.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::io;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt as _;
use std::os::unix::fs::PermissionsExt as _;
use std::os::unix::process::{CommandExt as _, ExitStatusExt as _};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;

use async_trait::async_trait;
use bytes::Bytes;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, Interest};
use tokio::sync::{mpsc, oneshot};

use super::child_fence::{ChildFence, NotSignalled};
use super::job_groups::Birth;
use super::shell_host::{
    BINDING_ARRAY, BINDING_SCALAR, FrameReader, FrameWriter, Inherited, MAX_FRAME_BYTES,
    REPLY_ACTIVATED, REPLY_ACTIVATION_EXITED, REPLY_ACTIVATION_UNUSABLE, REPLY_ADOPTION_REFUSED,
    REPLY_APPROVED, REPLY_EXITED, REPLY_HOST_FAILED, REPLY_RELEASED, REPLY_SCRIPT_SYNTAX,
    REPLY_SIGNAL_FAILED, REPLY_STARTED, REQUEST_ACTIVATE, REQUEST_ADOPT, REQUEST_APPROVE,
    REQUEST_RELEASE, REQUEST_RUN, REQUEST_SCRIPT, REQUEST_SIGNAL, RawWaitStatus,
    SHELL_HOST_DIRECTORY, ShellHostProgram, dropped_host_end, send_with_descriptors,
};
use super::shell_inherit::{self, Placement, VerifiedActivation};
use super::shell_pool::{Acquired, Activation, Activator, PoolCounts, ShellPool, ShellPoolConfig};
use super::shell_watch::{
    ActivationEvidence, Contents, EvaluationClock, FsInstant, FsSeparation, Snapshot, WatchEntry,
    decode_direnv_watches,
};
use super::supervisor::{
    CommandPlacement, JobMembership, OwnedProcess, ProcessEvent, ProcessSignal, RunningProcess,
    SandboxEnvironment, StdinLane, process_termination_from_wait, run_system_output,
    run_system_stdin,
};
use crate::api::dto::{ExitStatus, JobId, Sha256Digest};
use crate::error::{CowshedError, Result};
use crate::exec::{ExecError, ProfileLaunch, classify_spawn_error, prepare_child_descriptors};
use crate::storage::job_artifact::StreamKind;
use cowshed_os::fork_lock::Spawn as _;

#[path = "shell_evaluation.rs"]
mod evaluation;
use evaluation::{ActivationGate, Tee};

#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "macos")]
mod macos;
#[cfg(target_os = "linux")]
use linux as platform;
#[cfg(target_os = "macos")]
use macos as platform;

use platform::pipe_with;

/// Everything that makes one warm shell interchangeable with another: the same profile (mode
/// and grants) bound to the same build volume, the same sandbox environment, the same `.envrc`
/// or none, the same host program.
fn pool_key(
    profile: &ProfileLaunch,
    environment: &BTreeMap<OsString, OsString>,
    envrc_directory: Option<&Path>,
    grant_revision: u64,
    program: &ShellHostProgram,
) -> Sha256Digest {
    let mut bytes = Vec::with_capacity(4096);
    let mut field = |value: &[u8]| {
        bytes.extend_from_slice(&u64::try_from(value.len()).unwrap_or(u64::MAX).to_le_bytes());
        bytes.extend_from_slice(value);
    };
    for part in profile.identity() {
        field(part.as_bytes());
    }
    match envrc_directory {
        Some(directory) => {
            field(b"envrc");
            field(directory.as_os_str().as_bytes());
        }
        None => field(b"bare"),
    }
    field(&grant_revision.to_le_bytes());
    field(program.executable().as_os_str().as_bytes());
    field(&program.identity().0.to_le_bytes());
    field(&program.identity().1.to_le_bytes());
    for argument in program.arguments() {
        field(argument.as_bytes());
    }
    for (name, value) in environment {
        field(name.as_bytes());
        field(value.as_bytes());
    }
    Sha256Digest::compute(&bytes)
}

/// The warm shells of one workspace supervisor, one pool per shell identity.
pub(super) struct WorkspaceShells {
    program: ShellHostProgram,
    config: ShellPoolConfig,
    /// Per-supervisor scratch provider, if declared in main's `.cowshed.toml`.
    scratch: Option<Arc<super::scratch::ScratchClient>>,
    /// Cold hosts share publication, not command execution or mutable shell state; waiters see
    /// the holder's evaluation, and one that stalls is ended.
    activation: Arc<ActivationGate>,
    /// Keyed by (read-only, `.envrc` directory or none); a changed identity replaces the pool,
    /// whose idle hosts end with it and whose executing hosts are not returned.
    pools: BTreeMap<(bool, Option<PathBuf>), (Sha256Digest, ShellPool<HostActivator>)>,
    /// What the pools a changed identity replaced had counted.
    retired: PoolCounts,
}

/// What a warm host runs for one job.
pub(super) enum HostCommand {
    Argv(Vec<OsString>),
    Script(crate::script::RenderedScript),
}

/// The job's stdio pipes and pre-exec handoff prepared on the blocking pool inside
/// `prepare_spawn`, keeping every Darwin `fork_lock::create` and Linux `cgroup.procs` open off
/// the supervisor's runtime thread without adding a blocking-pool hop to the warm path.
pub(super) struct PreparedWarmIo {
    stdin_read: OwnedFd,
    stdin_write: OwnedFd,
    stdout_read: OwnedFd,
    stdout_write: OwnedFd,
    stderr_read: OwnedFd,
    stderr_write: OwnedFd,
    handoff: platform::Handoff,
}

impl PreparedWarmIo {
    pub(super) fn prepare(placement: &CommandPlacement) -> Result<Self> {
        let (stdin_read, stdin_write) = pipe().map_err(pipe_error)?;
        let (stdout_read, stdout_write) = pipe().map_err(pipe_error)?;
        let (stderr_read, stderr_write) = pipe().map_err(pipe_error)?;
        let handoff = platform::Handoff::prepare(placement)?;
        Ok(Self {
            stdin_read,
            stdin_write,
            stdout_read,
            stdout_write,
            stderr_read,
            stderr_write,
            handoff,
        })
    }
}

/// One command admitted to run in a warm shell.
pub(super) struct PooledSpawn<'a> {
    pub job_id: JobId,
    pub incarnation: &'a crate::metadata::WorkspaceIncarnation,
    /// Where the command is placed before it runs anything of the job's.
    pub placement: CommandPlacement,
    pub command: HostCommand,
    pub cwd: PathBuf,
    /// The executed-child profile the supervisor rendered once for its authority.
    pub profile: &'a super::supervisor::ChildProfile,
    /// The effective sandbox configuration (used to validate a scratch provider's directory and
    /// format the store `TMPDIR` fallback notice).
    pub sandbox: crate::sandbox::SandboxConfig,
    pub read_only: bool,
    pub workspace_mount: PathBuf,
    /// Project-scoped workspace shell activation cache shared across checkouts of the same repo.
    pub repo_shell_record: Option<PathBuf>,
    /// The `.envrc` a host activates, or `None` for a workspace with no shell configuration.
    pub envrc_directory: Option<PathBuf>,
    pub environment: SandboxEnvironment,
    pub caller: &'a BTreeMap<String, String>,
    pub grant_revision: u64,
    /// The job's jobserver and count, which the command alone runs under, never its host.
    pub cpu: &'a super::supervisor::CpuPlacement,
    /// Whether the project has the mbx capability, which names the job's pool priority.
    pub mbx: bool,
    pub monitor: super::process_monitor::ProcessMonitor,
    pub io: PreparedWarmIo,
}

impl WorkspaceShells {
    pub(super) fn new(
        program: ShellHostProgram,
        config: ShellPoolConfig,
        scratch: Option<Arc<super::scratch::ScratchClient>>,
    ) -> Self {
        Self {
            program,
            config,
            scratch,
            activation: Arc::new(ActivationGate::system()),
            pools: BTreeMap::new(),
            retired: PoolCounts::default(),
        }
    }

    /// How every command of this supervisor got its warm host, across every pool it started.
    pub(super) fn counts(&self) -> PoolCounts {
        self.pools
            .values()
            .fold(self.retired, |sum, (_, pool)| sum + pool.counts())
    }

    pub(super) fn spawn(
        &mut self,
        spawn: PooledSpawn<'_>,
        events: mpsc::Sender<ProcessEvent>,
    ) -> Result<Box<dyn RunningProcess>> {
        let PooledSpawn {
            incarnation,
            job_id,
            command,
            cwd,
            profile,
            sandbox,
            read_only,
            workspace_mount,
            repo_shell_record,
            envrc_directory,
            environment,
            caller,
            grant_revision,
            cpu,
            mbx,
            placement,
            monitor,
            io:
                PreparedWarmIo {
                    stdin_read,
                    stdin_write,
                    stdout_read,
                    stdout_write,
                    stderr_read,
                    stderr_write,
                    handoff,
                },
        } = spawn;
        let base = environment.base();
        let key = pool_key(
            profile.planned(),
            &base,
            envrc_directory.as_deref(),
            grant_revision,
            &self.program,
        );
        let family = (read_only, envrc_directory.clone());
        let pool = match self.pools.get(&family) {
            Some((current, pool)) if *current == key => pool.clone(),
            _ => {
                let pool = ShellPool::start(
                    Arc::new(HostActivator {
                        program: self.program.clone(),
                        workspace_mount,
                        repo_shell_record,
                        profile: profile.clone(),
                        scratch: self.scratch.clone().map(|client| (client, sandbox)),
                        read_only,
                        environment: base,
                        shared_daemons: environment.shared_daemons.clone(),
                        envrc_directory,
                        activation: Arc::clone(&self.activation),
                    }),
                    self.config,
                );
                cowshed_os::timing::event("pool", || "start: a new shell identity".to_owned());
                if let Some((_, replaced)) = self.pools.insert(family, (key, pool.clone())) {
                    self.retired = self.retired + replaced.counts();
                }
                pool
            }
        };
        // The job's jobserver and count are its supervisor's, laid over whatever the caller named.
        let mut overlay = environment.overlay(caller);
        overlay.extend(cpu.environment(incarnation, job_id, caller, mbx));
        let stdout =
            tokio::net::unix::pipe::Receiver::from_owned_fd(stdout_read).map_err(pipe_error)?;
        let stderr =
            tokio::net::unix::pipe::Receiver::from_owned_fd(stderr_read).map_err(pipe_error)?;
        let stdin =
            tokio::net::unix::pipe::Sender::from_owned_fd(stdin_write).map_err(pipe_error)?;
        let (stdin_sender, stdin_receiver) = mpsc::channel(1);
        tokio::spawn(run_system_stdin(
            job_id,
            stdin,
            stdin_receiver,
            events.clone(),
        ));
        tokio::spawn(run_system_output(
            job_id,
            StreamKind::Stdout,
            stdout,
            events.clone(),
        ));
        tokio::spawn(run_system_output(
            job_id,
            StreamKind::Stderr,
            stderr,
            events.clone(),
        ));
        let control = Arc::new(JobControl::new(placement.membership().cloned()));
        let (release, released) = oneshot::channel();
        tokio::spawn(drive(
            pool,
            JobIo {
                stdin: stdin_read,
                stdout: stdout_write,
                stderr: stderr_write,
                handoff,
            },
            RunCommand {
                command,
                cwd,
                overlay,
                placement,
                monitor: monitor.clone(),
            },
            Arc::clone(&control),
            released,
            job_id,
            events,
        ));
        Ok(Box::new(PooledProcess {
            stdin: StdinLane::new(stdin_sender),
            control,
            _release: release,
            monitor,
        }))
    }
}

fn pipe_error(error: io::Error) -> CowshedError {
    CowshedError::environment_missing(
        format!("cannot create the job's pipes: {error}"),
        "retry the command; check the supervisor's descriptor limit",
    )
}

/// A pipe whose ends are both close-on-exec from birth: only an explicit `dup2` or `SCM_RIGHTS`
/// hands an end to a process. A spawn that inherited an end would hold the job's input or output
/// open for its own lifetime, and the job's end of stream with it.
pub(super) fn pipe() -> io::Result<(OwnedFd, OwnedFd)> {
    pipe_with(|| ())
}

fn null_device() -> io::Result<OwnedFd> {
    Ok(OwnedFd::from(
        std::fs::OpenOptions::new().write(true).open("/dev/null")?,
    ))
}

// ---------------------------------------------------------------------------------------------
// Job control shared with the supervisor actor

/// Where a job's signals go now, retaining requests until a command has been placed.
///
/// A cold activation is signalled through its host's reap fence. Once activation ends, a job
/// with a kernel membership is signalled through it directly, and one without through the
/// command's parent host. A request while placement is pending is replayed when the command
/// starts, so signalling an initially empty membership cannot lose a cancellation. A kernel
/// membership keeps that authority after host loss.
pub(super) struct JobControl {
    target: Mutex<Target>,
    requested: AtomicI32,
    membership: Option<JobMembership>,
}

#[derive(Default)]
enum Target {
    #[default]
    Pending,
    Host(ChildFence),
    /// The command's host, through the run that forwards signals to it.
    Command(mpsc::UnboundedSender<i32>),
    /// The run ended: the command was released, or never started, or its host is gone.
    Finished,
}

impl Target {
    fn deliver(&self, signal: i32, membership: Option<&JobMembership>) -> Result<()> {
        if let Some(membership) = membership
            && !matches!(self, Self::Host(_))
        {
            return membership.signal(match signal {
                libc::SIGTERM => ProcessSignal::Term,
                libc::SIGKILL => ProcessSignal::Kill,
                _ => unreachable!("job control only requests TERM or KILL"),
            });
        }
        match self {
            Self::Host(fence) => fence.signal(signal).map_err(NotSignalled::into_error),
            Self::Command(host) => host.send(signal).map_err(|_| {
                CowshedError::conflict(
                    "the job's run no longer forwards signals to its host: the host is gone",
                    "inspect the job's status",
                )
            }),
            // Recorded in `requested`; delivered once a target is published.
            Self::Pending => Ok(()),
            Self::Finished => Err(CowshedError::conflict(
                "the job's run has ended: its command was released or never started, or its \
                 host is gone, so nothing of it is left to signal",
                "inspect the job's status",
            )),
        }
    }
}

impl JobControl {
    /// A job's control before any target exists: nothing requested, nothing stopped.
    pub(super) fn new(membership: Option<JobMembership>) -> Self {
        Self {
            target: Mutex::new(Target::Pending),
            requested: AtomicI32::new(0),
            membership,
        }
    }
    /// Publish where signals go from now on, delivering the one already requested, if any.
    fn publish(&self, published: Target) -> Result<()> {
        let mut target = self.target.lock().unwrap_or_else(PoisonError::into_inner);
        let requested = self.requested.load(Ordering::SeqCst);
        let delivered = if requested == 0 {
            Ok(())
        } else {
            published.deliver(requested, self.membership.as_ref())
        };
        *target = published;
        delivered
    }

    fn finish(&self) {
        *self.target.lock().unwrap_or_else(PoisonError::into_inner) = Target::Finished;
    }

    fn signal(&self, signal: i32) -> Result<()> {
        self.requested.store(signal, Ordering::SeqCst);
        self.target
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .deliver(signal, self.membership.as_ref())
    }
}

struct PooledProcess {
    stdin: StdinLane,
    control: Arc<JobControl>,
    monitor: super::process_monitor::ProcessMonitor,
    /// Dropped with the handle, once the job concluded or its supervisor went away: the run then
    /// has the host reap the command.
    _release: oneshot::Sender<()>,
}

impl RunningProcess for PooledProcess {
    fn membership(&self) -> Option<&JobMembership> {
        self.control.membership.as_ref()
    }

    fn process(&self) -> Option<&OwnedProcess> {
        // The job's processes arrive with `ProcessEvent::Activating` and `ProcessEvent::Started`.
        None
    }

    fn nice(&self) -> Option<i32> {
        // The command's observed nice arrives with `ProcessEvent::Started`.
        None
    }

    fn observations(&self) -> Option<&super::process_monitor::ProcessMonitor> {
        Some(&self.monitor)
    }

    fn try_write_stdin(&mut self, bytes: Bytes) -> Result<bool> {
        self.stdin.try_write(bytes)
    }

    fn close_stdin(&mut self) -> bool {
        self.stdin.close()
    }

    fn end_stdin(&mut self) {
        self.stdin.end();
    }

    fn signal_process_tree(&mut self, signal: ProcessSignal) -> Result<()> {
        match signal {
            ProcessSignal::Term => self.control.signal(libc::SIGTERM),
            ProcessSignal::Kill => self.control.signal(libc::SIGKILL),
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Driving one command

struct JobIo {
    stdin: OwnedFd,
    stdout: OwnedFd,
    stderr: OwnedFd,
    handoff: platform::Handoff,
}

/// Chunks buffered ahead of a job's stderr writer task: at 4 KiB per tee read, one pipe's
/// capacity (64 KiB) of backpressure before the tee yields on `reserve`.
const JOB_STDERR_QUEUE_CHUNKS: usize = 16;

/// One ordered writer lane for everything the supervisor writes to a job's stderr: the tee's
/// forwarding, waiting and evaluating lines, and why no command ran.
///
/// The supervisor drains the job's stderr pipe on its one runtime thread, so a `write(2)` made
/// there into a full pipe waits on a reader that cannot run and wedges every `hello` behind it
/// (11_shell.md, "Cold activation is single-flight per workspace"). One task owns the `File`,
/// wraps it in [`cowshed_os::stdio::Blocking`] so `O_NONBLOCK` is never mutated on a description
/// shared with the host or command, and writes each chunk on tokio's blocking pool. Once every
/// sender drops, the task ends and drops its `File`, letting the job's stderr reach EOF.
#[derive(Clone)]
pub(super) struct JobStderr {
    chunks: mpsc::Sender<Box<[u8]>>,
}

impl JobStderr {
    /// Start the job's stderr writer owning `file` directly, without cloning its descriptor.
    pub(super) fn from_file(file: std::fs::File) -> Self {
        use std::io::Write as _;
        let (chunks, mut received) = mpsc::channel::<Box<[u8]>>(JOB_STDERR_QUEUE_CHUNKS);
        tokio::spawn(async move {
            let mut sink = Some(cowshed_os::stdio::Blocking::new(file));
            while let Some(chunk) = received.recv().await {
                let Some(mut writer) = sink.take() else {
                    continue;
                };
                match tokio::task::spawn_blocking(move || {
                    let result = writer.write_all(&chunk);
                    (writer, result)
                })
                .await
                {
                    Ok((writer, Ok(()))) => sink = Some(writer),
                    Ok((_writer, Err(error))) => {
                        cowshed_os::eprintln!(
                            "cowshed: the job's stderr refused supervisor output: {error}"
                        );
                    }
                    Err(error) => {
                        cowshed_os::eprintln!(
                            "cowshed: the job's stderr writer task failed: {error}"
                        );
                    }
                }
            }
        });
        Self { chunks }
    }

    /// Clone `stderr` once and start the job's stderr writer on that clone.
    pub(super) fn try_clone_from(stderr: &OwnedFd) -> io::Result<Self> {
        let clone = stderr.try_clone()?;
        Ok(Self::from_file(std::fs::File::from(clone)))
    }

    /// Reserve one slot before reading a source pipe so a cancelled read loses no bytes.
    pub(super) async fn reserve(&self) -> Option<mpsc::Permit<'_, Box<[u8]>>> {
        self.chunks.reserve().await.ok()
    }

    /// Enqueue one diagnostic line with a trailing newline, in order with all other writes.
    pub(super) async fn write_line(&self, line: &str) {
        let mut bytes = Vec::with_capacity(line.len() + 1);
        bytes.extend_from_slice(line.as_bytes());
        bytes.push(b'\n');
        let _ = self.chunks.send(bytes.into_boxed_slice()).await;
    }
}

struct RunCommand {
    command: HostCommand,
    cwd: PathBuf,
    overlay: Vec<(OsString, OsString)>,
    /// Where the command is placed before it runs anything of the job's.
    placement: CommandPlacement,
    monitor: super::process_monitor::ProcessMonitor,
}

enum Outcome {
    Exited(ExitStatus),
    /// A started command's exit was reported as it happened, and its hold has ended.
    Reported,
    /// The command ran but its end was not observed: its host is gone. Linux retains the cgroup
    /// capability; on macOS the one process that could prove its group is gone too.
    Unobserved(CowshedError),
    /// No command was started; the diagnostic is already on the job's stderr.
    NotLaunched(CowshedError),
    /// The script did not parse; the host wrote the diagnostic to the job's stderr.
    ScriptSyntax,
}

fn decode(status: RawWaitStatus) -> Outcome {
    match process_termination_from_wait(Ok(std::process::ExitStatus::from_raw(status))) {
        Ok(exit) => Outcome::Exited(exit),
        Err(error) => Outcome::Unobserved(error),
    }
}

async fn drive(
    pool: ShellPool<HostActivator>,
    io: JobIo,
    command: RunCommand,
    control: Arc<JobControl>,
    released: oneshot::Receiver<()>,
    job_id: JobId,
    events: mpsc::Sender<ProcessEvent>,
) {
    // One writer lane over a copy of the job's stderr, for activation output and saying why no
    // command ran. Its handle is dropped the moment the command starts: while this process holds
    // a writer, the job's stderr never ends, and the job never concludes.
    let mut diagnostics = match JobStderr::try_clone_from(&io.stderr) {
        Ok(stderr) => Some(stderr),
        Err(cause) => {
            let error = CowshedError::environment_missing(
                format!("cannot clone the job's stderr for diagnostics: {cause}"),
                "retry the command; check the supervisor's descriptor limit",
            );
            note(
                Some(&JobStderr::from_file(std::fs::File::from(io.stderr))),
                &error,
            )
            .await;
            control.finish();
            let _ = events
                .send(ProcessEvent::LaunchFailed { job_id, error })
                .await;
            return;
        }
    };
    let outcome = run_pooled(
        pool,
        io,
        command,
        &control,
        released,
        &mut diagnostics,
        job_id,
        &events,
    )
    .await;
    control.finish();
    let event = match outcome {
        Outcome::Exited(exit) => ProcessEvent::Exited { job_id, exit },
        Outcome::Reported => return,
        Outcome::Unobserved(error) => ProcessEvent::WaitFailed { job_id, error },
        Outcome::NotLaunched(error) => {
            note(diagnostics.as_ref(), &error).await;
            ProcessEvent::LaunchFailed { job_id, error }
        }
        Outcome::ScriptSyntax => ProcessEvent::ScriptSyntax { job_id },
    };
    drop(diagnostics);
    let _ = events.send(event).await;
}

/// Tell the job, on its own stderr, why its command did not run.
async fn note(stderr: Option<&JobStderr>, error: &CowshedError) {
    if let Some(stderr) = stderr {
        stderr
            .write_line(&format!("cowshed: {}", error.message))
            .await;
    }
}

/// Report a signal the job asked for that did not reach its target.
async fn signal_failed(events: &mpsc::Sender<ProcessEvent>, job_id: JobId, delivered: Result<()>) {
    if let Err(error) = delivered {
        let _ = events
            .send(ProcessEvent::SignalFailed { job_id, error })
            .await;
    }
}

#[allow(
    clippy::too_many_arguments,
    reason = "one job's run: its pool, streams, command, control, release, diagnostics and event lane"
)]
async fn run_pooled(
    pool: ShellPool<HostActivator>,
    io: JobIo,
    command: RunCommand,
    control: &JobControl,
    mut released: oneshot::Receiver<()>,
    diagnostics: &mut Option<JobStderr>,
    job_id: JobId,
    events: &mpsc::Sender<ProcessEvent>,
) -> Outcome {
    let acquired = match pool.acquire().await {
        Ok(acquired) => acquired,
        Err(error) => return Outcome::NotLaunched(error),
    };
    let mut checkout = match acquired {
        Acquired::Warm(mut checkout) => {
            if let Some(reason) = checkout.host_mut().fallback_reason.take() {
                pool.activator()
                    .report_fallback(&reason, diagnostics.as_ref())
                    .await;
            }
            checkout
        }
        Acquired::Activate(ticket) => {
            let activator = ticket.activator();
            let mut host = match activator.spawn_host(diagnostics.as_ref()).await {
                Ok(host) => host,
                Err(error) => return Outcome::NotLaunched(error),
            };
            // The cold activation is owned work, but the reusable host is not this command's
            // retained root. Keep that unobserved birth explicit rather than inventing an exit
            // when the host becomes reusable.
            {
                let monitor = command.monitor.clone();
                let pid = host.process.birth.pid();
                if let Err(error) = tokio::task::spawn_blocking(move || {
                    monitor.gap(crate::api::process::ProcessCoverageGap::UnobservedBirth { pid })
                })
                .await
                .unwrap_or_else(|panic| std::panic::resume_unwind(panic.into_panic()))
                {
                    return Outcome::NotLaunched(error);
                }
            }
            // Activation belongs to this job, but the reusable host stays outside its cgroup.
            let _ = events
                .send(ProcessEvent::Activating {
                    job_id,
                    process: host.process.clone(),
                })
                .await;
            signal_failed(
                events,
                job_id,
                control.publish(Target::Host(host.fence.clone())),
            )
            .await;
            let activation = match (io.stdout.try_clone(), io.stderr.try_clone()) {
                (Ok(stdout), Ok(stderr)) => Ok(activator
                    .activate_host(
                        &mut host,
                        TreeOwner::Job(job_id),
                        ticket.predicted(),
                        (stdout, stderr),
                        diagnostics.clone(),
                    )
                    .await),
                (Err(error), _) | (_, Err(error)) => Err(pipe_error(error)),
            };
            // The activation is over, however it ended, and the host is still held here: its
            // interval's cost is read now, before anything can reap the host or it serves
            // the command, so the job counts it once and nothing the host does later.
            let _ = events
                .send(ProcessEvent::ActivationEnded {
                    job_id,
                    usage: super::job_accounting::read_leader(&host.process.birth),
                })
                .await;
            match activation {
                Err(error) => return Outcome::NotLaunched(error),
                Ok(HostActivation::Ready(evidence)) => ticket.activated(host, evidence).await,
                Ok(HostActivation::Failed { status }) => return decode(status),
                Ok(HostActivation::Broken(error)) => {
                    // The command never ran, and the job says why. The one death that is the
                    // job's own is a signal the host took by itself while it activated for this
                    // job: a kill of the job reaches its activation, and a crash is the job's to
                    // see. A host that ended with a code, or that was still running and ended
                    // here, is a launch that failed.
                    return match host.end().await {
                        HostEnd::Own(status) if libc::WIFSIGNALED(status) => {
                            note(diagnostics.as_ref(), &error).await;
                            decode(status)
                        }
                        HostEnd::Own(_) | HostEnd::Killed => Outcome::NotLaunched(error),
                    };
                }
            }
        }
    };
    // Activation is over: stop signalling its host while it forks the command. Linux uses the
    // job cgroup now and replays the request after placement; macOS waits for the held group.
    signal_failed(events, job_id, control.publish(Target::Pending)).await;
    let host = checkout.host_mut();
    let JobIo {
        stdin,
        stdout,
        stderr,
        handoff,
    } = io;
    // The descriptors travel to the host and are closed here once sent, so end of output is
    // decided by the command's process tree alone.
    let started = host.run(&command, [stdin, stdout, stderr], handoff).await;
    // The host forked the command just before it replied: this is the first moment this
    // process knows of it.
    let spawned = Instant::now();
    let (birth, nice, host_at_spawn) = match started {
        Ok(Started::Running { birth, nice }) => {
            let host_at_spawn = crate::host_load::read_host_load();
            // The command runs and holds the job's streams; nothing here may.
            *diagnostics = None;
            (birth, nice, host_at_spawn)
        }
        Ok(Started::Unexecutable(exit)) => return Outcome::Exited(exit),
        Ok(Started::ScriptSyntax) => return Outcome::ScriptSyntax,
        Err(error) => {
            checkout.poison();
            return Outcome::NotLaunched(error);
        }
    };
    // Publishing the placed command replays pending requests. Linux signals the cgroup directly;
    // macOS forwards signals to the host until it releases the command.
    let (signals, mut forwarded) = mpsc::unbounded_channel();
    signal_failed(events, job_id, control.publish(Target::Command(signals))).await;
    let _ = events
        .send(ProcessEvent::Started {
            job_id,
            process: OwnedProcess {
                birth,
                spawned,
                host: host_at_spawn,
            },
            nice,
        })
        .await;
    let exit = match host.exited(&mut forwarded, job_id, events).await {
        Ok(exit) => exit,
        Err(error) => {
            // The host is gone, so no group signal is safe from here. Linux still retains the
            // job cgroup independently of this run and can end every remaining member.
            checkout.poison();
            return Outcome::Unobserved(error);
        }
    };
    let _ = events.send(ProcessEvent::Exited { job_id, exit }).await;
    // Descendants may outlive the leader. Its host retains it until the job concludes; Linux
    // membership and cancellation remain the cgroup's, independent of this hold.
    if let Err(error) = host
        .released(&mut forwarded, &mut released, job_id, events)
        .await
    {
        checkout.poison();
        let _ = events
            .send(ProcessEvent::WaitFailed { job_id, error })
            .await;
    }
    Outcome::Reported
}

// ---------------------------------------------------------------------------------------------
// The host process and its protocol, supervisor side

pub(super) struct ExecHost {
    /// This process is the host's parent and reaps it only inside this fence.
    fence: ChildFence,
    /// The host as this process observed it right after spawning it.
    process: OwnedProcess,
    control: tokio::net::UnixStream,
    /// Set once the host closed its end of the control socket, or announced that it exits.
    closed: bool,
    /// Scratch directory lease owned by this host; settled only after `fence` exits and is reaped.
    scratch: Option<super::scratch::ScratchLease>,
    /// Unreported fallback reason from a spare host whose scratch provider failed; reported once
    /// on the first job served by this host if this supervisor has not yet reported that reason.
    fallback_reason: Option<String>,
}

/// A dropped host's control socket closes with it. An idle host then exits; one activating ends
/// its activation's group; one holding a command ends the command's group -- SIGTERM, a grace,
/// SIGKILL -- reaps it, and exits. The host is not signalled here: a command it holds leads a
/// group of its own, which only the host can still prove the command's. It is reaped in the
/// background, through its fence, unless [`ExecHost::end`] already collected it for the job
/// that saw it fail. Any end but an idle host's exit 0, and any failure to collect it, is said in
/// this supervisor's log, since no job waits on it to say it
/// ([`super::shell_host::DroppedHostEnd`]).
impl Drop for ExecHost {
    fn drop(&mut self) {
        let scratch = self.scratch.take();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            if self.fence.reaped() {
                if let Some(scratch) = scratch {
                    runtime.spawn(scratch.settle());
                }
                return;
            }
            let fence = self.fence.clone();
            runtime.spawn(async move {
                let pid = fence.birth().pid();
                match fence.wait().await {
                    Ok(status) => match process_termination_from_wait(Ok(status)) {
                        Ok(exit) => {
                            if let Some(end) = dropped_host_end(exit) {
                                cowshed_os::eprintln!("cowshed: dropped exec host {pid} {end}");
                            }
                        }
                        Err(error) => {
                            cowshed_os::eprintln!(
                                "cowshed: dropped exec host {pid}: {}",
                                error.message
                            );
                        }
                    },
                    Err(error) => {
                        cowshed_os::eprintln!(
                            "cowshed: cannot reap dropped exec host {pid}: {error}"
                        );
                    }
                }
                // Settle the host's scratch lease only after the host (and its process group) has
                // exited and been reaped.
                if let Some(scratch) = scratch {
                    scratch.settle().await;
                }
            });
        }
    }
}

enum Started {
    /// The command runs; the host observed its group leader before it could reap it. `nice` is
    /// the one this process placed it at through the fence (macOS); none on Linux, where the
    /// job's cgroup carries its class.
    Running { birth: Birth, nice: Option<i32> },
    /// The argv could not be executed; the host already wrote why to the job's stderr.
    Unexecutable(ExitStatus),
    /// The script did not parse; the host already wrote why to the job's stderr.
    ScriptSyntax,
}

/// The first fields of a script request: its text and its bindings.
fn script_request(script: &crate::script::RenderedScript) -> io::Result<FrameWriter> {
    let count = u32::try_from(script.bindings.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "too many script bindings"))?;
    let mut frame = FrameWriter::new(REQUEST_SCRIPT)
        .bytes(script.text.as_bytes())?
        .u32(count);
    for binding in &script.bindings {
        frame = match binding {
            crate::script::Binding::Scalar { name, value } => frame
                .bytes(name.as_bytes())?
                .u32(u32::from(BINDING_SCALAR))
                .list(std::iter::once(value.as_bytes()))?,
            crate::script::Binding::Array { name, values } => frame
                .bytes(name.as_bytes())?
                .u32(u32::from(BINDING_ARRAY))
                .list(values.iter().map(String::as_bytes))?,
        };
    }
    Ok(frame)
}

fn protocol_error(what: &str, error: impl std::fmt::Display) -> CowshedError {
    CowshedError::internal(format!("workspace exec host {what}: {error}"))
}

/// Whether an I/O error on the control socket means the host has closed its end: it is
/// exiting, and its own wait status says how.
fn host_closed(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::UnexpectedEof | io::ErrorKind::BrokenPipe | io::ErrorKind::ConnectionReset
    )
}

/// How a host that broke its protocol ended.
enum HostEnd {
    /// It ended by itself, with this wait status.
    Own(RawWaitStatus),
    /// It was still running and was killed here.
    Killed,
}

impl ExecHost {
    async fn send(&mut self, frame: Vec<u8>, descriptors: &[RawFd]) -> Result<()> {
        let socket = self.control.as_raw_fd();
        let sent = self
            .control
            .async_io(Interest::WRITABLE, || {
                send_with_descriptors(socket, &frame, descriptors)
            })
            .await;
        let written = match sent {
            Ok(sent) => self.control.write_all(&frame[sent..]).await,
            Err(error) => Err(error),
        };
        written.map_err(|error| {
            self.closed |= host_closed(&error);
            protocol_error("send", error)
        })
    }

    async fn receive(&mut self) -> Result<Vec<u8>> {
        receive_frame(&mut self.control, &mut self.closed).await
    }

    async fn run(
        &mut self,
        command: &RunCommand,
        descriptors: [OwnedFd; 3],
        handoff: platform::Handoff,
    ) -> Result<Started> {
        let frame = match &command.command {
            HostCommand::Argv(argv) => {
                FrameWriter::new(REQUEST_RUN).list(argv.iter().map(|argument| argument.as_bytes()))
            }
            HostCommand::Script(script) => script_request(script),
        };
        let mut overlay = command.overlay.clone();
        super::scratch::push_tmpdir_overlay(&mut overlay, self.scratch.as_ref());
        let frame = frame
            .and_then(|frame| frame.bytes(command.cwd.as_os_str().as_bytes()))
            .and_then(|frame| {
                frame.list(
                    overlay
                        .iter()
                        .flat_map(|(name, value)| [name.as_bytes(), value.as_bytes()])
                        .collect::<Vec<_>>()
                        .into_iter(),
                )
            })
            .and_then(FrameWriter::finish)
            .map_err(|error| protocol_error("request", error))?;
        let raw = handoff.descriptors(descriptors.each_ref().map(AsRawFd::as_raw_fd));
        self.send(frame, &raw).await?;
        drop(descriptors);
        // What the handoff placed and observed of the command before it ran anything. A refusal
        // fails the launch; this host is then dropped, which ends the held command.
        let placed = handoff
            .sent(self.fence.pid(), &command.placement, &command.monitor)
            .await?;
        let payload = self.receive().await?;
        let (tag, mut fields) =
            FrameReader::new(&payload).map_err(|error| protocol_error("reply", error))?;
        let started = match tag {
            REPLY_STARTED => {
                placed.fenced()?;
                let birth = fields.birth().map_err(|e| protocol_error("reply", e))?;
                Started::Running {
                    nice: placed.started(&birth, &command.monitor).await,
                    birth,
                }
            }
            REPLY_EXITED => {
                Started::Unexecutable(fields.exit().map_err(|e| protocol_error("reply", e))?)
            }
            REPLY_SCRIPT_SYNTAX => {
                fields.bytes().map_err(|e| protocol_error("reply", e))?;
                Started::ScriptSyntax
            }
            other => return Err(protocol_error("reply", format!("unexpected tag {other}"))),
        };
        fields
            .finish()
            .map_err(|error| protocol_error("reply", error))?;
        Ok(started)
    }

    /// Wait for the command's leader to exit, forwarding the job's signals meanwhile.
    async fn exited(
        &mut self,
        signals: &mut mpsc::UnboundedReceiver<i32>,
        job_id: JobId,
        events: &mpsc::Sender<ProcessEvent>,
    ) -> Result<ExitStatus> {
        let payload = self.next_reply(signals, None, job_id, events).await?;
        let (tag, mut fields) =
            FrameReader::new(&payload).map_err(|error| protocol_error("reply", error))?;
        if tag != REPLY_EXITED {
            return Err(protocol_error("reply", format!("unexpected tag {tag}")));
        }
        let exit = fields
            .exit()
            .map_err(|error| protocol_error("reply", error))?;
        fields
            .finish()
            .map_err(|error| protocol_error("reply", error))?;
        Ok(exit)
    }

    /// Keep forwarding the job's signals to its exited command's group until `release` resolves,
    /// then have the host reap the command.
    async fn released(
        &mut self,
        signals: &mut mpsc::UnboundedReceiver<i32>,
        release: &mut oneshot::Receiver<()>,
        job_id: JobId,
        events: &mpsc::Sender<ProcessEvent>,
    ) -> Result<()> {
        let payload = self
            .next_reply(signals, Some(release), job_id, events)
            .await?;
        let (tag, fields) =
            FrameReader::new(&payload).map_err(|error| protocol_error("reply", error))?;
        if tag != REPLY_RELEASED {
            return Err(protocol_error("reply", format!("unexpected tag {tag}")));
        }
        fields
            .finish()
            .map_err(|error| protocol_error("reply", error))
    }

    /// The host's next reply about the held command, forwarding the job's signals meanwhile and
    /// reporting each the host could not deliver ([`REPLY_SIGNAL_FAILED`]). With a `release`, the
    /// command is released once it resolves: no signal follows the release request.
    async fn next_reply(
        &mut self,
        signals: &mut mpsc::UnboundedReceiver<i32>,
        release: Option<&mut oneshot::Receiver<()>>,
        job_id: JobId,
        events: &mpsc::Sender<ProcessEvent>,
    ) -> Result<Vec<u8>> {
        let mut closed = false;
        let payload = {
            let (mut replies, mut requests) = self.control.split();
            let release = async move {
                match release {
                    // A dropped sender is a release as much as a sent one.
                    Some(release) => {
                        let _ = release.await;
                    }
                    None => std::future::pending::<()>().await,
                }
            };
            tokio::pin!(release);
            let mut releasing = true;
            let mut forwarding = true;
            loop {
                let reply = receive_frame(&mut replies, &mut closed);
                tokio::pin!(reply);
                let payload = loop {
                    tokio::select! {
                        payload = &mut reply => break payload,
                        () = &mut release, if releasing => {
                            releasing = false;
                            forwarding = false;
                            let sent = match FrameWriter::new(REQUEST_RELEASE).finish() {
                                Ok(frame) => requests.write_all(&frame).await,
                                Err(error) => Err(error),
                            };
                            if let Err(error) = sent {
                                // The reply says how the host ended.
                                cowshed_os::eprintln!(
                                    "cowshed: cannot release job {}'s command to its host: \
                                     {error}",
                                    job_id.get()
                                );
                            }
                        }
                        signal = signals.recv(), if forwarding => match signal {
                            Some(signal) => {
                                let sent = match FrameWriter::new(REQUEST_SIGNAL).i32(signal).finish() {
                                    Ok(frame) => requests.write_all(&frame).await,
                                    Err(error) => Err(error),
                                };
                                if let Err(error) = sent {
                                    // The reply says how the host ended; the signal reached
                                    // nothing.
                                    forwarding = false;
                                    let _ = events
                                        .send(ProcessEvent::SignalFailed {
                                            job_id,
                                            error: protocol_error("signal", error),
                                        })
                                        .await;
                                }
                            }
                            None => forwarding = false,
                        },
                    }
                };
                let payload = match payload {
                    Ok(payload) => payload,
                    Err(error) => break Err(error),
                };
                match signal_failure(&payload) {
                    Some(error) => {
                        let _ = events
                            .send(ProcessEvent::SignalFailed { job_id, error })
                            .await;
                    }
                    None => break Ok(payload),
                }
            }
        };
        self.closed |= closed;
        payload
    }

    /// End a host that broke its protocol. One that closed its end is exiting and is waited
    /// for; one still running is killed, and its death is this call's, not the job's.
    async fn end(&mut self) -> HostEnd {
        if !self.closed {
            match self.fence.try_reap() {
                Ok(Some(status)) => return HostEnd::Own(status.into_raw()),
                Ok(None) => {
                    let _ = self.fence.signal(libc::SIGKILL);
                    let _ = self.fence.wait().await;
                    return HostEnd::Killed;
                }
                // Not reapable: something else collected the host, so its id may name another
                // process and nothing is signalled.
                Err(_) => return HostEnd::Killed,
            }
        }
        match self.fence.wait().await {
            Ok(status) => HostEnd::Own(status.into_raw()),
            Err(_) => HostEnd::Killed,
        }
    }
}

/// The failure a [`REPLY_SIGNAL_FAILED`] reply names; `None` for any other reply.
fn signal_failure(payload: &[u8]) -> Option<CowshedError> {
    let (REPLY_SIGNAL_FAILED, mut fields) = FrameReader::new(payload).ok()? else {
        return None;
    };
    Some(match (fields.i32(), fields.bytes()) {
        (Ok(signal), Ok(reason)) => CowshedError::environment_missing(
            format!(
                "the workspace shell host could not deliver signal {signal} to the job's \
                 process group: {}",
                String::from_utf8_lossy(reason)
            ),
            "inspect the job's processes",
        ),
        (Err(error), _) | (_, Err(error)) => protocol_error("reply", error),
    })
}

/// One reply frame from a host's control socket. A host that names why it failed is closed, and
/// so is one whose end of the socket is gone.
async fn receive_frame<R: tokio::io::AsyncRead + Unpin>(
    control: &mut R,
    closed: &mut bool,
) -> Result<Vec<u8>> {
    let mut header = [0_u8; 4];
    if let Err(error) = control.read_exact(&mut header).await {
        *closed |= host_closed(&error);
        return Err(protocol_error("reply", error));
    }
    let length = usize::try_from(u32::from_le_bytes(header)).unwrap_or(usize::MAX);
    if length > MAX_FRAME_BYTES {
        return Err(protocol_error("reply", "frame exceeds its bound"));
    }
    let mut payload = vec![0_u8; length];
    if let Err(error) = control.read_exact(&mut payload).await {
        *closed |= host_closed(&error);
        return Err(protocol_error("reply", error));
    }
    // The host names why it could not serve the request, then exits.
    if let Ok((REPLY_HOST_FAILED, mut fields)) = FrameReader::new(&payload) {
        *closed = true;
        let reason = fields
            .bytes()
            .map(|reason| String::from_utf8_lossy(reason).into_owned())
            .unwrap_or_else(|error| format!("an unreadable reason ({error})"));
        return Err(CowshedError::environment_missing(
            format!("the workspace shell host failed: {reason}"),
            "cowshed doctor --json",
        ));
    }
    Ok(payload)
}

use super::process_tree::TreeOwner;
enum HostActivation {
    Ready(std::result::Result<ActivationEvidence, String>),
    Failed { status: RawWaitStatus },
    Broken(CowshedError),
}

/// Starts exec hosts for one shell identity and activates them.
pub(super) struct HostActivator {
    program: ShellHostProgram,
    workspace_mount: PathBuf,
    repo_shell_record: Option<PathBuf>,
    /// Made sure of at each host start: `cowshed gc` may have removed its file since the last.
    profile: super::supervisor::ChildProfile,
    /// Per-supervisor scratch provider and the effective sandbox configuration for validation and
    /// fallback notices, if `[scratch] provider` is declared in main's `.cowshed.toml`.
    scratch: Option<(
        Arc<super::scratch::ScratchClient>,
        crate::sandbox::SandboxConfig,
    )>,
    read_only: bool,
    environment: BTreeMap<OsString, OsString>,
    shared_daemons: Vec<PathBuf>,
    /// `None` for a workspace with no shell configuration: its hosts hold the sandbox
    /// environment itself, which no workspace file can make stale.
    envrc_directory: Option<PathBuf>,
    activation: Arc<ActivationGate>,
}

fn mirror_shell_record(source: &Path, destination: &Path) -> std::io::Result<()> {
    let bytes = std::fs::read(source)?;
    let Some(parent) = destination.parent() else {
        return Ok(());
    };
    std::fs::create_dir_all(parent)?;
    let temp = parent.join(format!("activation.json.mirror.{}", std::process::id()));
    std::fs::write(&temp, bytes)?;
    if let Err(error) = std::fs::rename(&temp, destination) {
        let _ = std::fs::remove_file(&temp);
        return Err(error);
    }
    Ok(())
}

/// The inherited baseline of a host: its environment and the directory its shell is selected from,
/// under a reserved name that cannot collide with an environment variable. No grant is in it: a
/// grant can only make an evaluation's read or fetch fail, and a failed evaluation leaves no export
/// (11_shell.md, "Inherited shells").
pub(super) fn inherited_baseline(
    environment: &BTreeMap<OsString, OsString>,
    shell: &Path,
) -> BTreeMap<OsString, OsString> {
    let mut keyed = environment.clone();
    keyed.insert(
        shell_inherit::SHELL_KEY.into(),
        shell.as_os_str().to_owned(),
    );
    keyed
}

impl HostActivator {
    /// This host's inherited baseline ([`inherited_baseline`]).
    fn keyed_baseline(&self) -> BTreeMap<OsString, OsString> {
        inherited_baseline(&self.environment, self.home())
    }

    /// Where the host starts: the `.envrc`'s directory, or the workspace root.
    fn home(&self) -> &Path {
        self.envrc_directory
            .as_deref()
            .unwrap_or(&self.workspace_mount)
    }

    /// Report a scratch provider fallback reason to `stderr_lane` if this supervisor has not yet
    /// reported it to any job.
    async fn report_fallback(&self, reason: &str, stderr_lane: Option<&JobStderr>) {
        if let (Some((client, sandbox)), Some(stderr)) = (&self.scratch, stderr_lane)
            && let Some(notice) = client.take_notice(reason, &sandbox.exec_temp_dir)
        {
            stderr.write_line(&notice).await;
        }
    }

    async fn spawn_host(&self, stderr_lane: Option<&JobStderr>) -> Result<ExecHost> {
        let (scratch_lease, fallback_reason) = match &self.scratch {
            Some((client, sandbox)) => match client.acquire(sandbox).await {
                super::scratch::ScratchOutcome::Lease(lease) => (Some(lease), None),
                super::scratch::ScratchOutcome::Fallback { reason } => {
                    if let Some(stderr) = stderr_lane {
                        if let Some(notice) = client.take_notice(&reason, &sandbox.exec_temp_dir) {
                            stderr.write_line(&notice).await;
                        }
                        (None, None)
                    } else {
                        // A spare host has no job stderr yet; carry the reason so the first job it
                        // serves prints the notice if this supervisor has not reported it yet.
                        (None, Some(reason))
                    }
                }
            },
            None => (None, None),
        };
        let scratch_dir = scratch_lease
            .as_ref()
            .map(|lease| lease.directory().to_path_buf());
        let mount = self.workspace_mount.clone();
        let program = self.program.clone();
        let profile = self.profile.clone();
        let environment = self.environment.clone();
        let home = self.home().to_path_buf();
        let (ours, spawned, process) = tokio::task::spawn_blocking(move || -> Result<_> {
            let staged = stage_host_executable(&mount, &program)?;
            let (ours, theirs) = std::os::unix::net::UnixStream::pair().map_err(pipe_error)?;
            let theirs_raw = theirs.as_raw_fd();
            let launcher = crate::sandbox::launcher().map_err(|error| error.report())?;
            let launch = match scratch_dir.as_deref() {
                Some(directory) => profile.launch_with_scratch(directory)?,
                None => profile.launch()?,
            };
            let mut command = std::process::Command::new(launcher.program());
            command
                .args(launch.args(launcher))
                .arg(&staged)
                .args(program.arguments())
                .env_clear()
                .envs(&environment)
                .env("PWD", &home)
                .current_dir(&home)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null());
            prepare_child_descriptors(&mut command)
                .map_err(ExecError::from)
                .map_err(super::supervisor::map_exec_error)?;
            // SAFETY: runs between fork and exec; setpgid, dup2 and fcntl are async-signal-safe
            // and touch no memory the closure captures beyond one integer. The host leads its own
            // group so a command's group kill never reaches it, and a kill during activation
            // reaches the direnv/nix processes it started. `prepare_child_descriptors` above
            // marked every non-stdio descriptor close-on-exec; dup2 yields a descriptor 3 without
            // that flag.
            unsafe {
                command.pre_exec(move || {
                    if libc::setpgid(0, 0) == -1 {
                        return Err(io::Error::last_os_error());
                    }
                    let installed = if theirs_raw == super::shell_host::CONTROL_DESCRIPTOR {
                        libc::fcntl(theirs_raw, libc::F_SETFD, 0)
                    } else {
                        libc::dup2(theirs_raw, super::shell_host::CONTROL_DESCRIPTOR)
                    };
                    if installed == -1 {
                        return Err(io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
            // Through `std`: this process alone reaps the host, inside its fence ([`ChildFence`]).
            let child = command
                .spawn_locked()
                .map_err(classify_spawn_error)
                .map_err(ExecError::from)
                .map_err(super::supervisor::map_exec_error)?;
            drop(theirs);
            let spawned = super::supervisor::Spawned::new(child, None)?;
            let process = OwnedProcess {
                birth: spawned.fence().birth().clone(),
                spawned: spawned.at,
                host: crate::host_load::read_host_load(),
            };
            ours.set_nonblocking(true).map_err(pipe_error)?;
            Ok((ours, spawned, process))
        })
        .await
        .map_err(|error| CowshedError::internal(format!("host spawn task failed: {error}")))??;
        let control = tokio::net::UnixStream::from_std(ours).map_err(pipe_error)?;
        let fence = spawned.adopt();
        Ok(ExecHost {
            fence,
            process,
            control,
            closed: false,
            scratch: scratch_lease,
            fallback_reason,
        })
    }

    /// Adopt the verified activation, or approve and evaluate only for a read-write host.
    async fn activate_host(
        &self,
        host: &mut ExecHost,
        owner: TreeOwner,
        predicted: Vec<PathBuf>,
        (stdout, stderr): (OwnedFd, OwnedFd),
        stderr_lane: Option<JobStderr>,
    ) -> HostActivation {
        let Some(envrc_directory) = &self.envrc_directory else {
            // Nothing to evaluate and nothing to watch: the generation never goes stale.
            return HostActivation::Ready(Ok(ActivationEvidence {
                entries: Vec::new(),
                before: Snapshot::default(),
                clock: None,
                after: Snapshot::default(),
                contents: Some(Default::default()),
            }));
        };
        // The first cold host publishes the existing activation record. Other hosts then
        // verify and adopt that record instead of evaluating the same inputs concurrently.
        let claim = match self.activation.try_claim() {
            Some(claim) => claim,
            None => tokio::select! {
                claim = self.activation.claim(stderr_lane.as_ref()) => claim,
                ended = host.fence.exited() => {
                    return HostActivation::Broken(match ended {
                        Ok(_) => CowshedError::conflict(
                            "the exec host ended while waiting for the workspace shell evaluation",
                            "retry the command",
                        ),
                        Err(error) => error,
                    });
                }
            },
        };
        // A clone carries its origin's verified export (11_shell.md, "Shell activation and
        // process reuse"). Proving it for this checkout reads every recorded input once; a miss
        // says why and evaluates only for read-write hosts.
        let mount = self.workspace_mount.clone();
        let baseline = self.keyed_baseline();
        let shared_daemons = self.shared_daemons.clone();
        let repo_record = (!self.read_only)
            .then(|| self.repo_shell_record.clone())
            .flatten();
        let verified = tokio::task::spawn_blocking(move || {
            let placement = Placement::of(&mount, &baseline, &shared_daemons);
            match shell_inherit::verify(&placement, &baseline) {
                Ok(verified) => Ok(verified),
                Err(local_miss) => {
                    let Some(repo_record) = repo_record else {
                        return Err(local_miss);
                    };
                    match shell_inherit::verify_at(&repo_record, &placement, &baseline) {
                        Ok(verified) => {
                            let _ = mirror_shell_record(
                                &repo_record,
                                &shell_inherit::record_path(&mount),
                            );
                            Ok(verified)
                        }
                        Err(_) => Err(local_miss),
                    }
                }
            }
        })
        .await;
        let miss = match verified {
            Ok(Ok(verified)) => match self
                .adopt_host(host, owner, envrc_directory, &verified, &stderr)
                .await
            {
                Ok(Ok(())) => return HostActivation::Ready(Ok(verified.into_evidence())),
                Ok(Err(refused)) => refused,
                Err(error) => return HostActivation::Broken(error),
            },
            Ok(Err(miss)) => miss.to_string(),
            Err(error) => format!("the inheritance check failed: {error}"),
        };
        if self.read_only {
            return HostActivation::Broken(CowshedError::environment_missing(
                format!(
                    "activation needed: run one RW exec for {} before read-only exec: {miss}",
                    self.workspace_mount.display()
                ),
                "run cowshed exec <workspace> -- true, then retry read-only",
            ));
        }
        report_on(
            stderr_lane.as_ref(),
            &format!("cowshed: evaluating the workspace shell: {miss}"),
        )
        .await;
        let envrc = envrc_directory.join(".envrc");
        let request = FrameWriter::new(REQUEST_APPROVE)
            .bytes(envrc.as_os_str().as_bytes())
            .and_then(FrameWriter::finish);
        let request = match request {
            Ok(request) => request,
            Err(error) => return HostActivation::Broken(protocol_error("request", error)),
        };
        // The evaluation writes to the job's stderr through a tee that keeps its last line.
        let (evaluation_stderr, mut tee) = match Tee::new(stderr_lane).await {
            Ok(tee) => tee,
            Err(error) => return HostActivation::Broken(pipe_error(error)),
        };
        if let Err(error) = host
            .send(request, &[stdout.as_raw_fd(), stderr.as_raw_fd()])
            .await
        {
            return HostActivation::Broken(error);
        }
        drop((stdout, stderr));
        match expect_status(host, REPLY_APPROVED).await {
            Ok(0) => {}
            Ok(status) => return HostActivation::Failed { status },
            Err(error) => return HostActivation::Broken(error),
        }
        // Taken after approval, which rewrites direnv's allow file, and before evaluation. The
        // start is read off the workspace filesystem's clocks, which stamp the inputs; waiting
        // for the slowest to move past the approval costs at most one stamping tick.
        let before = Snapshot::take(predicted.iter().map(PathBuf::as_path));
        let clock = self.workspace_mount.join(SHELL_HOST_DIRECTORY);
        let start_clock = clock.clone();
        let started =
            match tokio::task::spawn_blocking(move || FsSeparation::take(&start_clock)).await {
                Ok(Ok(started)) => Ok(started),
                Ok(Err(error)) => Err(format!(
                    "cannot read the workspace filesystem's clock: {error}"
                )),
                Err(error) => Err(format!("the filesystem clock task failed: {error}")),
            };
        let request = FrameWriter::new(REQUEST_ACTIVATE)
            .tree_owner(owner)
            .bytes(envrc_directory.as_os_str().as_bytes())
            .and_then(FrameWriter::finish);
        let request = match request {
            Ok(request) => request,
            Err(error) => return HostActivation::Broken(protocol_error("request", error)),
        };
        // Shared before the request, so the evaluation's start precedes anything its host does.
        let evaluation = claim.evaluating(host.fence.pid());
        if let Err(error) = host.send(request, &[evaluation_stderr.as_raw_fd()]).await {
            return HostActivation::Broken(error);
        }
        drop(evaluation_stderr);
        let payload = match claim.watch(&evaluation, &mut tee, host.receive()).await {
            Ok(received) => {
                tee.finish().await;
                match received {
                    Ok(payload) => payload,
                    Err(error) => return HostActivation::Broken(error),
                }
            }
            Err(stall) => {
                let ended = match host.end().await {
                    HostEnd::Killed => "was ended".to_owned(),
                    HostEnd::Own(status) => format!("had already exited with wait status {status}"),
                };
                tee.finish_stalled().await;
                return HostActivation::Broken(stall.into_error(&ended));
            }
        };
        let parsed = FrameReader::new(&payload).and_then(|(tag, mut fields)| {
            let reply = match tag {
                REPLY_ACTIVATION_EXITED => ActivateReply::Exited(fields.i32()?),
                REPLY_ACTIVATION_UNUSABLE => {
                    ActivateReply::Unusable(String::from_utf8_lossy(fields.bytes()?).into_owned())
                }
                REPLY_ACTIVATED => {
                    let watches = match fields.u32()? {
                        0 => None,
                        _ => Some(String::from_utf8_lossy(fields.bytes()?).into_owned()),
                    };
                    let export = fields.bytes()?.to_vec();
                    ActivateReply::Activated(watches, export)
                }
                other => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("unexpected tag {other}"),
                    ));
                }
            };
            fields.finish()?;
            Ok(reply)
        });
        match parsed {
            Err(error) => HostActivation::Broken(protocol_error("reply", error)),
            Ok(ActivateReply::Exited(status)) => HostActivation::Failed { status },
            Ok(ActivateReply::Unusable(reason)) => {
                HostActivation::Broken(CowshedError::environment_missing(
                    format!("workspace shell activation produced no usable environment: {reason}"),
                    "repair the workspace .envrc and retry",
                ))
            }
            Ok(ActivateReply::Activated(None, _)) => {
                HostActivation::Ready(Err("the activation recorded no DIRENV_WATCHES".into()))
            }
            Ok(ActivateReply::Activated(Some(watches), export)) => {
                let evidence = decode_direnv_watches(&watches)
                    .map_err(|error| error.to_string())
                    .and_then(|entries| {
                        let (after, contents) = ActivationEvidence::observe(&entries);
                        // Read again once the inputs are snapshotted: a clock that ran backwards
                        // across the evaluation orders no input against its start.
                        let finished = FsInstant::read(&clock).map_err(|error| {
                            format!("cannot read the workspace filesystem's clock: {error}")
                        })?;
                        Ok(ActivationEvidence {
                            entries,
                            before,
                            clock: Some(EvaluationClock {
                                started: started?,
                                finished,
                            }),
                            after,
                            contents,
                        })
                    });
                // Only an export whose inputs stayed put while it ran answers for them, so only
                // that one is left for the checkouts cloned from this one.
                if let Ok(evidence) = &evidence
                    && evidence.stable()
                    && let Some(contents) = &evidence.contents
                {
                    self.record(evidence.entries.clone(), contents.clone(), export)
                        .await;
                }
                HostActivation::Ready(evidence)
            }
        }
    }

    /// Leave a stable evaluation's export in this checkout's host directory for its clones.
    /// A record that cannot be written only means a clone evaluates for itself; that is reported.
    async fn record(&self, entries: Vec<WatchEntry>, contents: Contents, export: Vec<u8>) {
        let mount = self.workspace_mount.clone();
        let baseline = self.keyed_baseline();
        let shared_daemons = self.shared_daemons.clone();
        let repo_record = self.repo_shell_record.clone();
        let written = tokio::task::spawn_blocking(move || {
            let export: BTreeMap<String, Option<String>> = serde_json::from_slice(&export)
                .map_err(|error| {
                    format!("the activation's export is not an environment diff: {error}")
                })?;
            let placement = Placement::of(&mount, &baseline, &shared_daemons);
            shell_inherit::write_record(&placement, &baseline, &entries, &contents, &export)
                .map_err(|error| error.to_string())?;
            if let Some(repo_record) = repo_record {
                let _ = shell_inherit::write_record_at(
                    &repo_record,
                    &placement,
                    &baseline,
                    &entries,
                    &contents,
                    &export,
                );
            }
            Ok(())
        })
        .await
        .map_err(|error| error.to_string())
        .and_then(|written| written);
        let mount = self.workspace_mount.display();
        if let Err(reason) = written {
            cowshed_os::eprintln!(
                "cowshed: the workspace shell's export is not left for clones of {mount} ({reason}); \
                 each clone evaluates its own"
            );
        }
    }

    /// Hand `host` the verified inherited export. `Ok(Err(reason))` is a refusal the host made
    /// with its environment untouched: the caller evaluates on the same host.
    async fn adopt_host(
        &self,
        host: &mut ExecHost,
        owner: TreeOwner,
        envrc_directory: &Path,
        verified: &VerifiedActivation,
        stderr: &OwnedFd,
    ) -> Result<std::result::Result<(), String>> {
        let inherited = serde_json::to_vec(&Inherited::of(verified))
            .map_err(|error| protocol_error("request", error))?;
        let request = FrameWriter::new(REQUEST_ADOPT)
            .tree_owner(owner)
            .bytes(envrc_directory.as_os_str().as_bytes())
            .and_then(|frame| frame.bytes(&inherited))
            .and_then(FrameWriter::finish)
            .map_err(|error| protocol_error("request", error))?;
        host.send(request, &[stderr.as_raw_fd()]).await?;
        let payload = host.receive().await?;
        let (tag, mut fields) =
            FrameReader::new(&payload).map_err(|error| protocol_error("reply", error))?;
        let outcome = match tag {
            REPLY_ACTIVATED => {
                let echoed = match fields
                    .u32()
                    .map_err(|error| protocol_error("reply", error))?
                {
                    0 => None,
                    _ => Some(
                        fields
                            .bytes()
                            .map_err(|error| protocol_error("reply", error))?
                            .to_vec(),
                    ),
                };
                fields
                    .bytes()
                    .map_err(|error| protocol_error("reply", error))?;
                // The host reports the watch list it now holds: anything but the one it was sent
                // is a host that applied the export wrongly, and its shell is not the verified one.
                let sent = verified
                    .environment()
                    .get("DIRENV_WATCHES")
                    .cloned()
                    .flatten()
                    .map(String::into_bytes);
                if echoed != sent {
                    return Err(protocol_error(
                        "reply",
                        "the adopted shell holds another watch list than the one it was sent",
                    ));
                }
                Ok(())
            }
            REPLY_ADOPTION_REFUSED => Err(String::from_utf8_lossy(
                fields
                    .bytes()
                    .map_err(|error| protocol_error("reply", error))?,
            )
            .into_owned()),
            other => return Err(protocol_error("reply", format!("unexpected tag {other}"))),
        };
        fields
            .finish()
            .map_err(|error| protocol_error("reply", error))?;
        Ok(outcome)
    }
}

/// Write one diagnostic line to a job's stderr through its off-runtime writer lane.
async fn report_on(stderr: Option<&JobStderr>, line: &str) {
    if let Some(stderr) = stderr {
        stderr.write_line(line).await;
    }
}

enum ActivateReply {
    Exited(RawWaitStatus),
    Unusable(String),
    Activated(Option<String>, Vec<u8>),
}

async fn expect_status(host: &mut ExecHost, expected: u8) -> Result<RawWaitStatus> {
    let payload = host.receive().await?;
    let (tag, mut fields) =
        FrameReader::new(&payload).map_err(|error| protocol_error("reply", error))?;
    if tag != expected {
        return Err(protocol_error("reply", format!("unexpected tag {tag}")));
    }
    let status = fields
        .i32()
        .map_err(|error| protocol_error("reply", error))?;
    fields
        .finish()
        .map_err(|error| protocol_error("reply", error))?;
    Ok(status)
}

#[async_trait]
impl Activator for HostActivator {
    type Host = ExecHost;
    type Output = (JobId, (OwnedFd, OwnedFd), JobStderr);

    /// A spare's activation output has no job to belong to and is discarded; its failure only
    /// means no spare exists, and the next command activates for itself.
    async fn activate(
        &self,
        predicted: Vec<PathBuf>,
        output: Option<Self::Output>,
    ) -> Activation<ExecHost> {
        let (owner, output, stderr_lane) = match output {
            Some((job_id, output, lane)) => (TreeOwner::Job(job_id), output, Some(lane)),
            None => match (null_device(), null_device()) {
                (Ok(stdout), Ok(stderr)) => (TreeOwner::Spare, (stdout, stderr), None),
                (Err(error), _) | (_, Err(error)) => {
                    return Activation::Broken {
                        error: pipe_error(error),
                    };
                }
            },
        };
        let mut host = match self.spawn_host(stderr_lane.as_ref()).await {
            Ok(host) => host,
            Err(error) => return Activation::Broken { error },
        };
        match self
            .activate_host(&mut host, owner, predicted, output, stderr_lane)
            .await
        {
            HostActivation::Ready(evidence) => Activation::Ready { host, evidence },
            HostActivation::Failed { status } => Activation::Failed { status },
            HostActivation::Broken(error) => Activation::Broken { error },
        }
    }
}

/// Write the first `length` bytes of the bound program `source` to a new file at `destination`:
/// a clone of the descriptor's file where its volume allows (`platform::clone_bound`), else
/// [`copy_at_offsets`]. Neither reads the descriptor's offset, which every staging of the program
/// shares, so concurrent stagings each copy the whole file.
fn copy_bound(source: &std::fs::File, length: u64, destination: &Path) -> io::Result<()> {
    if platform::clone_bound(source, destination)? {
        let copied = std::fs::symlink_metadata(destination)?.len();
        if copied != length {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("the clone holds {copied} bytes of the program's {length}"),
            ));
        }
        return Ok(());
    }
    copy_at_offsets(source, length, destination)
}

/// Write the first `length` bytes of `source` to a new file at `destination` by positioned reads
/// (`pread`), which leave the descriptor's shared offset alone. A file that ends short of
/// `length` fails the copy.
fn copy_at_offsets(source: &std::fs::File, length: u64, destination: &Path) -> io::Result<()> {
    use std::io::Write as _;
    use std::os::unix::fs::FileExt as _;
    let mut written = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(destination)?;
    let mut buffer = vec![0_u8; 1 << 20];
    let mut offset = 0_u64;
    while offset < length {
        let want = usize::try_from(length - offset)
            .unwrap_or(usize::MAX)
            .min(buffer.len());
        let read = match source.read_at(&mut buffer[..want], offset) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    format!("the program ended after {offset} of its {length} bytes"),
                ));
            }
            Ok(read) => read,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        };
        written.write_all(&buffer[..read])?;
        offset += read as u64;
    }
    Ok(())
}

/// Copy the host program into the workspace's protected host directory, content-addressed by
/// the bound file's identity, and drop every other version there. The bytes come from the file
/// the program was bound to ([`ShellHostProgram`]), never from its path, which a build or an
/// install may have unlinked or published another file at since.
///
/// The program is copied rather than run in place because the executed-child profile may deny
/// reading where the controller's binary lives (the project root and every workspace mount are
/// denied to a sibling workspace).
pub(super) fn stage_host_executable(mount: &Path, program: &ShellHostProgram) -> Result<PathBuf> {
    use std::os::unix::fs::MetadataExt as _;
    let staging_error = |what: &str, error: io::Error| {
        CowshedError::environment_missing(
            format!("cannot stage the workspace exec host ({what}): {error}"),
            "check the controller's cowshed binary and the workspace metadata directory",
        )
    };
    let source = program.file();
    let metadata = source
        .metadata()
        .map_err(|error| staging_error("inspect", error))?;
    let name = staged_name(&metadata);
    let directory = mount.join(SHELL_HOST_DIRECTORY);
    crate::storage::verify_no_symlinks(mount, &mount.join(".cowshed")).map_err(|error| {
        CowshedError::integrity(
            format!("unsafe workspace metadata directory: {error}"),
            "repair the workspace metadata directory and reattach",
        )
    })?;
    std::fs::create_dir_all(&directory).map_err(|error| staging_error("directory", error))?;
    let target = directory.join(&name);
    if std::fs::symlink_metadata(&target)
        .is_ok_and(|staged| staged.is_file() && staged.size() == metadata.size())
    {
        return Ok(target);
    }
    let temporary = directory.join(format!(".{name}.{}", uuid::Uuid::new_v4().simple()));
    copy_bound(source, metadata.len(), &temporary).map_err(|error| staging_error("copy", error))?;
    std::fs::set_permissions(&temporary, std::fs::Permissions::from_mode(0o555))
        .map_err(|error| staging_error("mode", error))?;
    std::fs::rename(&temporary, &target).map_err(|error| staging_error("publish", error))?;
    // Only earlier staged programs are swept: the directory also holds the activation record
    // clones inherit (`shell_inherit::RECORD_FILE`).
    if let Ok(entries) = std::fs::read_dir(&directory) {
        for entry in entries.flatten() {
            let file_name = entry.file_name();
            if file_name != target.file_name().unwrap_or_default()
                && is_staged_name(&file_name.to_string_lossy())
                && let Err(error) = std::fs::remove_file(entry.path())
            {
                cowshed_os::eprintln!(
                    "cowshed: cannot remove the superseded exec host {}: {error}",
                    entry.path().display()
                );
            }
        }
    }
    Ok(target)
}

/// A staged host program's file name: the source file's identity, so a rebuilt binary stages
/// beside the old one and a host already running keeps its own.
fn staged_name(metadata: &std::fs::Metadata) -> String {
    use std::os::unix::fs::MetadataExt as _;
    format!(
        "{:x}-{:x}-{:x}-{:x}.{:x}",
        metadata.dev(),
        metadata.ino(),
        metadata.size(),
        metadata.mtime(),
        metadata.mtime_nsec()
    )
}

/// Whether `name` is one [`staged_name`] writes: four `-`-separated hex fields, a `.`, one more.
fn is_staged_name(name: &str) -> bool {
    let hex = |field: &str| !field.is_empty() && field.bytes().all(|byte| byte.is_ascii_hexdigit());
    name.split_once('.').is_some_and(|(identity, nanoseconds)| {
        hex(nanoseconds) && {
            let fields: Vec<&str> = identity.split('-').collect();
            fields.len() == 4 && fields.iter().all(|field| hex(field))
        }
    })
}

#[cfg(test)]
mod tests {
    use cowshed_os::test_backstop::ChildBackstop as _;
    use std::io::{BufRead as _, BufReader, Read as _};
    use std::os::fd::{AsRawFd as _, RawFd};
    use std::process::{Command, Stdio};
    use std::sync::mpsc;

    use super::pipe_with;
    use cowshed_os::fork_lock::{Spawn as _, held_exclusive};

    /// The kernel's identity of pipe end `descriptor` in process `pid`: the pipe's inode, which
    /// both ends share.
    #[cfg(target_os = "linux")]
    fn pipe_end(pid: u32, descriptor: RawFd) -> Option<u64> {
        let link = std::fs::read_link(format!("/proc/{pid}/fd/{descriptor}")).ok()?;
        link.to_str()?
            .strip_prefix("pipe:[")?
            .strip_suffix(']')?
            .parse()
            .ok()
    }

    /// Every descriptor of process `pid`, as the kernel lists it.
    #[cfg(target_os = "linux")]
    fn descriptors(pid: u32) -> Vec<RawFd> {
        std::fs::read_dir(format!("/proc/{pid}/fd"))
            .unwrap()
            .map(|entry| {
                entry
                    .unwrap()
                    .file_name()
                    .to_str()
                    .unwrap()
                    .parse()
                    .unwrap()
            })
            .collect()
    }

    /// `struct pipe_fdinfo` of `<sys/proc_info.h>`, which the libc crate does not declare.
    #[cfg(target_os = "macos")]
    #[repr(C)]
    struct PipeFdInfo {
        fi_openflags: u32,
        fi_status: u32,
        fi_offset: libc::off_t,
        fi_type: i32,
        fi_guardflags: u32,
        pipe_stat: libc::vinfo_stat,
        pipe_handle: u64,
        pipe_peerhandle: u64,
        pipe_status: libc::c_int,
        rfu_1: libc::c_int,
    }

    /// `PROC_PIDFDPIPEINFO` of `<sys/proc_info.h>`.
    #[cfg(target_os = "macos")]
    const PROC_PIDFDPIPEINFO: libc::c_int = 6;

    /// The kernel's identity of pipe end `descriptor` in process `pid`: its pipe handle.
    #[cfg(target_os = "macos")]
    fn pipe_end(pid: u32, descriptor: RawFd) -> Option<u64> {
        let mut info = std::mem::MaybeUninit::<PipeFdInfo>::uninit();
        let size = libc::c_int::try_from(size_of::<PipeFdInfo>()).unwrap();
        // SAFETY: `info` provides `size` writable bytes.
        let written = unsafe {
            libc::proc_pidfdinfo(
                libc::pid_t::try_from(pid).unwrap(),
                descriptor,
                PROC_PIDFDPIPEINFO,
                info.as_mut_ptr().cast(),
                size,
            )
        };
        // SAFETY: proc_pidfdinfo filled all `size` bytes.
        (written == size).then(|| unsafe { info.assume_init() }.pipe_handle)
    }

    /// Every descriptor of process `pid`, as the kernel lists it.
    #[cfg(target_os = "macos")]
    fn descriptors(pid: u32) -> Vec<RawFd> {
        let pid = libc::pid_t::try_from(pid).unwrap();
        let entry = size_of::<libc::proc_fdinfo>();
        let mut listed = vec![
            libc::proc_fdinfo {
                proc_fd: 0,
                proc_fdtype: 0
            };
            256
        ];
        let capacity = libc::c_int::try_from(listed.len() * entry).unwrap();
        // SAFETY: `listed` provides `capacity` writable bytes.
        let written = unsafe {
            libc::proc_pidinfo(
                pid,
                libc::PROC_PIDLISTFDS,
                0,
                listed.as_mut_ptr().cast(),
                capacity,
            )
        };
        assert!(
            written > 0 && written < capacity,
            "list the descriptors of {pid}"
        );
        listed.truncate(usize::try_from(written).unwrap() / entry);
        listed.into_iter().map(|listed| listed.proc_fd).collect()
    }

    /// A child spawned while [`pipe`](super::pipe) stands between creating a job's pair and
    /// marking it close-on-exec inherits no end of it, so the job's stream ends the moment the
    /// supervisor closes its writer, not when that unrelated child exits.
    ///
    /// Both oracles wait for an event, never probe at the spawn's return
    /// ([`cowshed_os::fork_lock`]): Linux wakes a `CLONE_VFORK` spawner (glibc's `posix_spawn`)
    /// from `exec_mmap`, before `exec` closes the close-on-exec descriptors, so the child
    /// still lists them when the spawn returns. The child's line on stdout proves its command
    /// runs, so its `exec` has closed every close-on-exec copy and only an inherited end is left;
    /// end of stream read while the child lives proves no process holds the writer.
    #[test]
    fn a_child_spawned_while_a_job_pipe_is_born_inherits_no_end_of_it() {
        let (spawned, spawn_returned) = mpsc::channel();
        let mut spawn = None;
        let (read, write) = pipe_with(|| {
            // A fenced window makes the spawn wait for it; an open one lets it fork right here,
            // and the test waits for that fork to exec before the pair is marked.
            let fenced = held_exclusive();
            spawn = Some(std::thread::spawn(move || {
                // Says it runs, then blocks reading its stdin, which the test holds, until the
                // test ends it.
                let child = Command::new("/bin/sh")
                    .args(["-c", "echo running; read -r line || :"])
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::null())
                    .spawn_locked();
                spawned.send(()).unwrap();
                child
            }));
            if !fenced {
                spawn_returned.recv().unwrap();
            }
        })
        .unwrap();
        let mut child = spawn.unwrap().join().unwrap().unwrap();
        let mut running = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut running)
            .unwrap();
        let ours = [
            pipe_end(std::process::id(), read.as_raw_fd()).unwrap(),
            pipe_end(std::process::id(), write.as_raw_fd()).unwrap(),
        ];
        let inherited: Vec<RawFd> = descriptors(child.id())
            .into_iter()
            .filter(|&descriptor| {
                pipe_end(child.id(), descriptor).is_some_and(|end| ours.contains(&end))
            })
            .collect();
        drop(write);
        // Only a child holding no end lets this read end before the child does.
        let ended =
            inherited.is_empty() && std::fs::File::from(read).read(&mut [0_u8]).unwrap() == 0;
        drop(child.stdin.take());
        assert!(child.wait_bounded().unwrap().success());
        assert_eq!(running, "running\n", "the child's command runs");
        assert_eq!(
            inherited,
            Vec::<RawFd>::new(),
            "the unrelated child holds these ends of the job's pipe"
        );
        assert!(
            ended,
            "the job's stream ends once the supervisor closes its writer"
        );
    }

    /// Staging a new host program sweeps the superseded one and nothing else: the directory
    /// also holds the activation record clones inherit.
    #[test]
    fn staging_sweeps_only_superseded_programs() {
        use super::super::shell_host::{SHELL_HOST_DIRECTORY, ShellHostProgram};
        use super::super::shell_inherit::RECORD_FILE;
        use super::{is_staged_name, stage_host_executable};

        assert!(is_staged_name("1000010-5133953f-2bce010-6ad85d6c.19a6f68b"));
        assert!(!is_staged_name(RECORD_FILE));
        assert!(!is_staged_name(
            ".1000010-5133953f-2bce010-6ad85d6c.19a6f68b.tmp"
        ));

        let root = std::env::temp_dir().join(format!(
            "cowshed-stage-sweep-{}",
            uuid::Uuid::new_v4().simple()
        ));
        let mount = root.join("mount");
        std::fs::create_dir_all(mount.join(".cowshed")).unwrap();
        let program = root.join("host");
        std::fs::write(&program, b"first").unwrap();
        let first =
            stage_host_executable(&mount, &ShellHostProgram::dedicated(&program).unwrap()).unwrap();
        std::fs::write(mount.join(SHELL_HOST_DIRECTORY).join(RECORD_FILE), b"{}").unwrap();
        std::fs::remove_file(&program).unwrap();
        std::fs::write(&program, b"second build").unwrap();
        let second =
            stage_host_executable(&mount, &ShellHostProgram::dedicated(&program).unwrap()).unwrap();
        assert_ne!(first, second);
        assert!(!first.exists(), "the superseded program is swept");
        assert!(second.exists());
        assert!(
            mount.join(SHELL_HOST_DIRECTORY).join(RECORD_FILE).exists(),
            "the activation record survives staging"
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    /// A scratch mount with its `.cowshed` directory, and the path a host program is written at.
    fn staging_fixture(
        label: &str,
    ) -> (std::path::PathBuf, std::path::PathBuf, std::path::PathBuf) {
        let root = std::env::temp_dir().join(format!(
            "cowshed-stage-{label}-{}",
            uuid::Uuid::new_v4().simple()
        ));
        let mount = root.join("mount");
        std::fs::create_dir_all(mount.join(".cowshed")).unwrap();
        let program = root.join("host");
        (root, mount, program)
    }

    /// The host program is the file its registration named: staging copies that file though its
    /// path has since been removed, as a build that re-links its output removes it for a moment
    /// (11_shell.md, "Exec hosts").
    #[test]
    fn staging_copies_the_registered_program_after_its_path_is_removed() {
        use super::super::shell_host::ShellHostProgram;
        use super::stage_host_executable;
        let (root, mount, program) = staging_fixture("removed");
        std::fs::write(&program, b"registered bytes").unwrap();
        let registered = ShellHostProgram::dedicated(&program).unwrap();
        std::fs::remove_file(&program).unwrap();
        let staged = stage_host_executable(&mount, &registered).unwrap();
        assert_eq!(std::fs::read(&staged).unwrap(), b"registered bytes");
        std::fs::remove_dir_all(root).unwrap();
    }

    /// Another file published over the registered program's path, by rename as an install or a
    /// build does, is not the host: staging still copies the file the registration named.
    #[test]
    fn staging_copies_the_registered_program_after_another_replaces_its_path() {
        use super::super::shell_host::ShellHostProgram;
        use super::stage_host_executable;
        let (root, mount, program) = staging_fixture("replaced");
        std::fs::write(&program, b"registered bytes").unwrap();
        let registered = ShellHostProgram::dedicated(&program).unwrap();
        let next = root.join("host.next");
        std::fs::write(&next, b"another build").unwrap();
        std::fs::rename(&next, &program).unwrap();
        let staged = stage_host_executable(&mount, &registered).unwrap();
        assert_eq!(std::fs::read(&staged).unwrap(), b"registered bytes");
        std::fs::remove_dir_all(root).unwrap();
    }

    /// Concurrent stagings of one program each publish the whole of it, and so do concurrent
    /// positioned copies of its one descriptor: none reads an offset another moves.
    #[test]
    fn concurrent_stagings_of_one_program_each_copy_all_of_it() {
        use super::super::shell_host::ShellHostProgram;
        use super::{copy_at_offsets, stage_host_executable};
        let (root, _, program) = staging_fixture("concurrent");
        // Several reads' worth, so an interleaving would show.
        let bytes: Vec<u8> = (0..3_u32 << 20).map(|index| (index % 251) as u8).collect();
        std::fs::write(&program, &bytes).unwrap();
        let registered = ShellHostProgram::dedicated(&program).unwrap();
        let length = u64::try_from(bytes.len()).unwrap();
        let copies: Vec<std::path::PathBuf> = std::thread::scope(|scope| {
            let mut handles = Vec::new();
            for index in 0..8 {
                let registered = &registered;
                let mount = root.join(format!("mount-{index}"));
                std::fs::create_dir_all(mount.join(".cowshed")).unwrap();
                handles
                    .push(scope.spawn(move || stage_host_executable(&mount, registered).unwrap()));
                let destination = root.join(format!("copy-{index}"));
                handles.push(scope.spawn(move || {
                    copy_at_offsets(registered.file(), length, &destination).unwrap();
                    destination
                }));
            }
            handles
                .into_iter()
                .map(|handle| handle.join().unwrap())
                .collect()
        });
        for copy in copies {
            assert!(
                std::fs::read(&copy).unwrap() == bytes,
                "{} is the whole program",
                copy.display()
            );
        }
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(test)]
mod identity_tests {
    use super::*;
    use proptest::prelude::*;

    /// One spawn's shell identity, drawn from small alphabets so equal and unequal pairs both occur.
    #[derive(Clone, Debug, Eq, PartialEq)]
    struct Identity {
        profile: u8,
        environment: BTreeMap<OsString, OsString>,
        envrc: Option<u8>,
        grant_revision: u64,
        program: u8,
    }

    fn identity() -> impl Strategy<Value = Identity> {
        (
            0_u8..3,
            proptest::collection::btree_map(0_u8..3, 0_u8..3, 0..3),
            proptest::option::of(0_u8..2),
            0_u64..3,
            0_u8..2,
        )
            .prop_map(
                |(profile, environment, envrc, grant_revision, program)| Identity {
                    profile,
                    environment: environment
                        .into_iter()
                        .map(|(name, value)| (format!("V{name}").into(), format!("{value}").into()))
                        .collect(),
                    envrc,
                    grant_revision,
                    program,
                },
            )
    }

    fn key(identity: &Identity) -> Sha256Digest {
        let profile = crate::sandbox::SeatbeltProfile::unparameterized(&format!(
            "(version 1) ; profile {}",
            identity.profile
        ));
        let envrc = identity
            .envrc
            .map(|directory| PathBuf::from(format!("/w/{directory}")));
        pool_key(
            &ProfileLaunch::planned(Path::new("/store/run/profiles"), &profile),
            &identity.environment,
            envrc.as_deref(),
            identity.grant_revision,
            &ShellHostProgram::dedicated(if identity.program == 0 {
                PathBuf::from("/bin/sh")
            } else {
                std::env::current_exe().unwrap()
            })
            .unwrap(),
        )
    }

    proptest! {
        /// Two spawns share a pool exactly when their whole shell identity is equal: a host
        /// activated under one grant revision, environment, profile, `.envrc` or host program
        /// never serves a command of another (11_shell.md, "One spare and a SIEVE cache";
        /// "Grant-change propagation").
        #[test]
        fn no_host_serves_another_shell_identity(a in identity(), b in identity()) {
            prop_assert_eq!(key(&a) == key(&b), a == b);
        }
    }
}

#[cfg(test)]
#[path = "shell_job_diagnostics_tests.rs"]
mod diagnostics_tests;

#[cfg(test)]
#[path = "shell_job_stall_tests.rs"]
mod stall_tests;
