//! A `SpawnSink` for supervisor/gateway tests that run real host child processes (such as
//! jobserver FIFO clients) without requiring Linux cgroup v2 delegation (`Delegate=yes`).
//!
//! Cgroup containment itself is tested by `job_cgroup_linux.rs`; tests of jobserver FIFO token
//! withdrawal and `gate-watch` coordination use this sink so they run identically on unprivileged
//! Linux CI runners and macOS hosts.

use std::os::unix::process::{CommandExt as _, ExitStatusExt as _};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use bytes::Bytes;
use cowshed_core::api::ExitStatus;
use cowshed_core::error::{CowshedError, Result};
use cowshed_core::runtime::process_monitor::ProcessMonitor;
use cowshed_core::runtime::supervisor::{
    OwnedProcess, ProcessEvent, ProcessSignal, ProcessSpawnRequest, RunningProcess, SpawnCommand,
    SpawnSink,
};
use cowshed_core::storage::job_artifact::StreamKind;
use cowshed_os::fork_lock::Spawn as _;
use cowshed_os::test_backstop::ChildBackstop as _;
use tokio::sync::mpsc;

pub struct HostProcessSpawnSink;

struct HostRunningProcess {
    pgid: i32,
    reaped: Arc<AtomicBool>,
}

impl RunningProcess for HostRunningProcess {
    fn process(&self) -> Option<&OwnedProcess> {
        None
    }

    fn nice(&self) -> Option<i32> {
        None
    }

    fn observations(&self) -> Option<&ProcessMonitor> {
        None
    }

    fn try_write_stdin(&mut self, _: Bytes) -> Result<bool> {
        Ok(true)
    }

    fn close_stdin(&mut self) -> bool {
        true
    }

    fn end_stdin(&mut self) {}

    fn signal_process_tree(&mut self, signal: ProcessSignal) -> Result<()> {
        if !self.reaped.load(Ordering::Acquire) {
            let sig = match signal {
                ProcessSignal::Term => libc::SIGTERM,
                ProcessSignal::Kill => libc::SIGKILL,
            };
            // SAFETY: `self.pgid` is our live child's process group, held unreaped.
            let _ = unsafe { libc::kill(-self.pgid, sig) };
        }
        Ok(())
    }
}

impl Drop for HostRunningProcess {
    fn drop(&mut self) {
        if !self.reaped.load(Ordering::Acquire) {
            // SAFETY: best-effort cleanup on test panic/drop of our owned process group.
            let _ = unsafe { libc::kill(-self.pgid, libc::SIGKILL) };
        }
    }
}

#[async_trait]
impl SpawnSink for HostProcessSpawnSink {
    async fn spawn(
        &mut self,
        request: ProcessSpawnRequest,
        events: mpsc::Sender<ProcessEvent>,
    ) -> Result<Box<dyn RunningProcess>> {
        let SpawnCommand::Argv(argv) = &request.command else {
            return Err(CowshedError::internal("HostProcessSpawnSink expects Argv"));
        };
        let Some((program, arguments)) = argv.split_first() else {
            return Err(CowshedError::internal(
                "HostProcessSpawnSink expects non-empty Argv",
            ));
        };
        let mbx = request
            .policy
            .ceiling()
            .capabilities
            .active
            .contains(&cowshed_core::capabilities::CapabilityId::Mbx);
        let cpu_env = request.cpu.environment(
            &request.authority.workspace_incarnation,
            request.job_id,
            &request.env,
            mbx,
        );
        let mut command = std::process::Command::new(program);
        command
            .args(arguments)
            .env_clear()
            .envs(&request.env)
            .envs(cpu_env)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .process_group(0);
        let mut child = command
            .spawn_locked()
            .map_err(|error| CowshedError::internal(format!("spawn failed: {error}")))?;
        let pgid = i32::try_from(child.id())
            .map_err(|error| CowshedError::internal(format!("pid fits i32: {error}")))?;
        let reaped = Arc::new(AtomicBool::new(false));
        let reaped_wait = Arc::clone(&reaped);
        let job_id = request.job_id;
        tokio::task::spawn_blocking(move || {
            let exit = match child.wait_bounded() {
                Ok(status) => {
                    reaped_wait.store(true, Ordering::Release);
                    if let Some(code) = status.code() {
                        ExitStatus::Exited { code }
                    } else if let Some(signal) = status.signal() {
                        ExitStatus::Signaled {
                            signal,
                            core_dumped: false,
                        }
                    } else {
                        ExitStatus::Exited { code: 1 }
                    }
                }
                Err(_) => {
                    reaped_wait.store(true, Ordering::Release);
                    ExitStatus::Exited { code: 1 }
                }
            };
            let _ = events.blocking_send(ProcessEvent::OutputEof {
                job_id,
                stream: StreamKind::Stdout,
            });
            let _ = events.blocking_send(ProcessEvent::OutputEof {
                job_id,
                stream: StreamKind::Stderr,
            });
            let _ = events.blocking_send(ProcessEvent::Exited { job_id, exit });
        });
        Ok(Box::new(HostRunningProcess { pgid, reaped }))
    }
}
