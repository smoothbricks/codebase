use std::{
    collections::{HashMap, VecDeque},
    fmt,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use cowshed_os::fork_lock::{self, Fenced};
use http::{Method, StatusCode};
use thiserror::Error;
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
    time::timeout,
};

use cowshed_gateway_types::{
    CanonicalHost, CanonicalTarget, ConfigError, DaemonStatus, EgressMode, MirrorProtocol,
    PolicyDenial, SessionStatus, TargetScheme, WorkspaceEndpoint, WorkspacePolicy,
    WorkspaceSession, WorkspaceToken,
};

use crate::{
    cache::{Cache, CacheError},
    config::{ControlTcpConfig, GatewayConfig, GatewayLimits},
    control::ControlError,
    interfaces::{
        AuditError, AuditEvent, AuditKind, AuditSink, AuditStatus, ConnectError, CredentialError,
        CredentialProvider, SystemConnector, UpstreamConnector,
    },
    mirror::{MirrorCacheStatus, MirrorService},
    nx_cache::{NxCacheBackend, NxCacheClearRefusal, NxCacheUse},
    proxy,
    repo_mirror::{Git2RepoTransport, RepoMirrorError, RepoMirrorHandle, RepoTransport},
    sim_broker::{SimBrokerError, SimBrokerHandle, SimRunner, XcrunSimRunner},
    telemetry::{ArrowAuditConfig, ArrowAuditSink, AuditTailHandle, validate_event_shape},
    tls::{CaSigner, LeafCache, TlsError},
};

#[cfg(target_os = "macos")]
use crate::platform::KeychainCredentialProvider;
#[cfg(target_os = "linux")]
use crate::platform::SystemdCredentialProvider;

#[derive(Clone)]
pub struct GatewayHandle {
    pub(crate) commands: mpsc::Sender<Command>,
}

impl fmt::Debug for GatewayHandle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("GatewayHandle")
            .finish_non_exhaustive()
    }
}
#[derive(Clone, Debug)]
pub(crate) struct BrokerAuditEvent {
    pub workspace_id: String,
    pub kind: AuditKind,
    pub method: Option<String>,
    pub path: Option<String>,
    pub status: AuditStatus,
    pub classification: Option<String>,
    pub bytes: u64,
}

#[async_trait::async_trait]
pub(crate) trait BrokerAuditor: Send + Sync {
    async fn record_broker(&self, event: BrokerAuditEvent) -> Result<(), AuditError>;
}

impl GatewayHandle {
    pub async fn configure_nx_cache(&self, backend: NxCacheBackend) -> Result<(), GatewayError> {
        let (reply, receive) = oneshot::channel();
        self.send(Command::ConfigureNxCache { backend, reply })
            .await?;
        receive.await.map_err(|_| GatewayError::Stopped)?
    }

    /// Clear the project's Nx accepted-task store, answering the archives deleted (03_caches.md,
    /// "Nx accepted-task artifact service"). Refused while the project's Nx work is in flight.
    pub async fn clear_nx_cache(&self, repo_id: String) -> Result<u64, GatewayError> {
        let (reply, receive) = oneshot::channel();
        self.send(Command::ClearNxCache { repo_id, reply }).await?;
        receive.await.map_err(|_| GatewayError::Stopped)?
    }

    pub async fn install(&self, session: WorkspaceSession) -> Result<(), GatewayError> {
        let (reply, receive) = oneshot::channel();
        self.send(Command::Install { session, reply }).await?;
        receive.await.map_err(|_| GatewayError::Stopped)?
    }

    pub async fn remove(
        &self,
        workspace_id: impl Into<String>,
        expected_revision: u64,
    ) -> Result<(), GatewayError> {
        let (reply, receive) = oneshot::channel();
        self.send(Command::Remove {
            workspace_id: workspace_id.into(),
            expected_revision,
            reply,
        })
        .await?;
        receive.await.map_err(|_| GatewayError::Stopped)?
    }

    pub async fn status(&self) -> Result<DaemonStatus, GatewayError> {
        let (reply, receive) = oneshot::channel();
        self.send(Command::Status { reply }).await?;
        receive.await.map_err(|_| GatewayError::Stopped)
    }

    /// Whether this exact workspace revision is installed now. Like status, this is an
    /// observation, not a reservation against a later install or removal.
    pub async fn session_current(
        &self,
        workspace_id: impl Into<String>,
        revision: u64,
    ) -> Result<bool, GatewayError> {
        let (reply, receive) = oneshot::channel();
        self.send(Command::SessionCurrent {
            workspace_id: workspace_id.into(),
            revision,
            reply,
        })
        .await?;
        receive.await.map_err(|_| GatewayError::Stopped)
    }

    /// Close every listener an install carried across the restart that no restored session
    /// claimed; how many. The daemon calls this once its startup pass has restored every session
    /// (05_gateway.md "Startup contract" step 4): a connection queued on a listener nobody will
    /// accept would wait forever, so it is reset instead, as it was when nothing was carried.
    /// One round trip through the actor, for a control connection's heartbeat (05_gateway.md,
    /// "Deadlines"): an actor that stopped turning answers no ping, and the heartbeat stops.
    pub async fn ping(&self) -> Result<(), GatewayError> {
        let (reply, receive) = oneshot::channel();
        self.send(Command::Ping { reply }).await?;
        receive.await.map_err(|_| GatewayError::Stopped)
    }

    pub async fn release_unclaimed_listeners(&self) -> Result<usize, GatewayError> {
        let (reply, receive) = oneshot::channel();
        self.send(Command::ReleaseUnclaimedListeners { reply })
            .await?;
        receive.await.map_err(|_| GatewayError::Stopped)
    }

    async fn send(&self, command: Command) -> Result<(), GatewayError> {
        self.commands
            .send(command)
            .await
            .map_err(|_| GatewayError::Stopped)
    }
    async fn record_broker_event(&self, event: BrokerAuditEvent) -> Result<(), AuditError> {
        let (reply, receive) = oneshot::channel();
        self.send(Command::BrokerAudit { event, reply })
            .await
            .map_err(|error| AuditError(error.to_string()))?;
        receive
            .await
            .map_err(|_| AuditError("gateway actor stopped".to_owned()))?
    }
}

#[async_trait::async_trait]
impl BrokerAuditor for GatewayHandle {
    async fn record_broker(&self, event: BrokerAuditEvent) -> Result<(), AuditError> {
        self.record_broker_event(event).await
    }
}

/// Owning daemon object. Dropping it force-closes listeners and active streams.
pub struct Gateway {
    handle: GatewayHandle,
    actor: Option<JoinHandle<Result<(), GatewayError>>>,
    control: Option<ControlRuntime>,
    drain_timeout: Duration,
    repo_mirror: RepoMirrorHandle,
    sim_broker: SimBrokerHandle,
    repo_mirror_task: Option<JoinHandle<()>>,
    sim_broker_task: Option<JoinHandle<()>>,
    /// The released-image cleanup, once [`Gateway::clean_up_released_images`] started it.
    cleanup: Arc<std::sync::OnceLock<crate::cleanup::ImageCleanup>>,
}

impl Gateway {
    /// Starts the production host daemon with the platform credential provider,
    /// platform-verifying upstream TLS, durable Arrow telemetry, and native
    /// repository/simulator broker adapters.
    pub async fn start_host(
        config: GatewayConfig,
        telemetry: ArrowAuditConfig,
    ) -> Result<Self, GatewayError> {
        #[cfg(not(any(target_os = "macos", target_os = "linux")))]
        {
            let _ = (config, telemetry);
            return Err(GatewayError::UnsupportedProductionPlatform);
        }
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        {
            crate::session_endpoint::prepare(&config)?;
            config.validate()?;
            config.validate_host_cache_layout()?;
            let connector: Arc<dyn UpstreamConnector> = Arc::new(SystemConnector::new(
                config.timeouts.connect,
                config.timeouts.tls_handshake,
            )?);
            let audit = ArrowAuditSink::start(telemetry)?;
            #[cfg(target_os = "macos")]
            let credentials: Arc<dyn CredentialProvider> =
                Arc::new(KeychainCredentialProvider::new());
            #[cfg(target_os = "linux")]
            let credentials: Arc<dyn CredentialProvider> =
                Arc::new(SystemdCredentialProvider::from_environment()?);
            let tail = audit.tail_handle();
            let repo_transport: Arc<dyn RepoTransport> = Arc::new(Git2RepoTransport::new(
                config.git_helper_executable.clone(),
                Arc::clone(&connector),
                config.timeouts.connect,
                config.timeouts.response_headers,
            ));
            Self::start_runtime(
                config,
                credentials,
                connector,
                Arc::new(audit),
                repo_transport,
                Arc::new(XcrunSimRunner),
                Some(tail),
            )
            .await
        }
    }

    pub async fn start(
        config: GatewayConfig,
        credentials: Arc<dyn CredentialProvider>,
        connector: Arc<dyn UpstreamConnector>,
        audit: Arc<dyn AuditSink>,
    ) -> Result<Self, GatewayError> {
        let repo_transport: Arc<dyn RepoTransport> = Arc::new(Git2RepoTransport::new(
            config.git_helper_executable.clone(),
            Arc::clone(&connector),
            config.timeouts.connect,
            config.timeouts.response_headers,
        ));
        Self::start_runtime(
            config,
            credentials,
            connector,
            audit,
            repo_transport,
            Arc::new(XcrunSimRunner),
            None,
        )
        .await
    }

    pub async fn start_with_brokers(
        config: GatewayConfig,
        credentials: Arc<dyn CredentialProvider>,
        connector: Arc<dyn UpstreamConnector>,
        audit: Arc<dyn AuditSink>,
        repo_transport: Arc<dyn RepoTransport>,
        sim_runner: Arc<dyn SimRunner>,
    ) -> Result<Self, GatewayError> {
        Self::start_runtime(
            config,
            credentials,
            connector,
            audit,
            repo_transport,
            sim_runner,
            None,
        )
        .await
    }

    async fn start_runtime(
        config: GatewayConfig,
        credentials: Arc<dyn CredentialProvider>,
        connector: Arc<dyn UpstreamConnector>,
        audit: Arc<dyn AuditSink>,
        repo_transport: Arc<dyn RepoTransport>,
        sim_runner: Arc<dyn SimRunner>,
        audit_tail: Option<AuditTailHandle>,
    ) -> Result<Self, GatewayError> {
        crate::session_endpoint::prepare(&config)?;
        config.validate()?;
        // Before anything binds: a session restored later claims its carried listener rather
        // than racing the connections queued on it with a bind of its own.
        let carried = take_carried_listeners(&config).await;
        let mirror_service =
            MirrorService::new(Cache::open(config.mirror_cache.cache_config()).await?);
        let (completions, completion_receiver) =
            mpsc::channel(active_permit_capacity(&config.limits));
        let (cancellations, cancellation_receiver) = mpsc::channel(config.limits.global_queued);
        let (commands, receiver) = mpsc::channel(config.command_capacity.get());
        let handle = GatewayHandle { commands };
        let auditor: Arc<dyn BrokerAuditor> = Arc::new(handle.clone());
        let repo_root = config.mirror_cache.cache_root.join("repo");
        let (repo_mirror, repo_mirror_task) = RepoMirrorHandle::start(
            repo_root,
            config.command_capacity.get(),
            Arc::clone(&credentials),
            repo_transport,
            Arc::clone(&auditor),
            config.timeouts.response_headers,
            config.timeouts.request_total,
        )?;
        let (sim_broker, sim_broker_task) = match SimBrokerHandle::start(
            config.simulator_drop_root.clone(),
            config.command_capacity.get(),
            sim_runner,
            auditor,
        ) {
            Ok(runtime) => runtime,
            Err(error) => {
                repo_mirror.shutdown().await;
                let _ = repo_mirror_task.await;
                return Err(error.into());
            }
        };
        let state = Actor {
            carried,
            ..Actor::new(
                config.clone(),
                ActorChannels {
                    receiver,
                    commands: handle.commands.clone(),
                    completions,
                    completion_receiver,
                    cancellations,
                    cancellation_receiver,
                },
                credentials,
                connector,
                audit,
                mirror_service,
                BrokerHandles {
                    repo_mirror: repo_mirror.clone(),
                    sim_broker: sim_broker.clone(),
                },
            )
        };
        let actor = tokio::spawn(state.run());
        let cleanup = Arc::new(std::sync::OnceLock::new());
        let control = match &config.control_socket {
            Some(path) => {
                let handoff = path
                    .parent()
                    .map(|dir| dir.join(crate::land_turn::HANDOFF_FILE_NAME));
                let land_turns = crate::land_turn::LandTurns::start_adopted(
                    handoff.as_deref(),
                    config.bounded_turn_deadline,
                );
                match ControlRuntime::start(
                    path,
                    config.authorized_control_uid,
                    crate::control::ControlServices {
                        handle: handle.clone(),
                        repo_mirror: repo_mirror.clone(),
                        sim_broker: sim_broker.clone(),
                        audit_tail: audit_tail.clone(),
                        startup: config.startup.clone(),
                        ram_disks: config.ram_disks.clone(),
                        ram_leases: crate::ram_lease::Records::beside(path),
                        first_launch: config.first_launch.clone(),
                        disk_leases: crate::disk_lease::DiskLeases::start(config.disk_lease),
                        land_turns,
                        gate_watch: crate::gate_watch::GateWatch::new(),
                        run_root: path.parent().map(|store| store.join("run")),
                        task_server: crate::task_server::TaskServer::start(config.task_server),
                        cleanup: Arc::clone(&cleanup),
                    },
                    config.control_tcp.as_ref(),
                )
                .await
                {
                    Ok(control) => Some(control),
                    Err(error) => {
                        let _ = handle.send(Command::ForceStop).await;
                        let _ = actor.await;
                        repo_mirror.shutdown().await;
                        sim_broker.shutdown().await;
                        let _ = repo_mirror_task.await;
                        let _ = sim_broker_task.await;
                        return Err(error);
                    }
                }
            }
            None => None,
        };
        Ok(Self {
            handle,
            actor: Some(actor),
            control,
            // Not `request_total` (15 min): launchd SIGKILLs a draining daemon at its agent's
            // `ExitTimeOut`, so a drain past that bound is cut mid-way instead of finishing.
            drain_timeout: cowshed_gateway_types::GATEWAY_DRAIN_WITHIN,
            repo_mirror,
            sim_broker,
            repo_mirror_task: Some(repo_mirror_task),
            sim_broker_task: Some(sim_broker_task),
            cleanup,
        })
    }

    /// Start freeing the released images of the store at `store` (05_gateway.md, "Deleting
    /// released images"): one thread lists the store's `.deleting` directories and frees what they
    /// hold, one at a time, then lists again at every nudge. The handle is published before the
    /// thread's first listing, so no nudge it refuses names an entry that listing missed. A second
    /// call starts nothing.
    pub fn clean_up_released_images(&self, store: std::path::PathBuf) -> std::io::Result<()> {
        let (cleanup, heard) = crate::cleanup::ImageCleanup::new();
        if self.cleanup.set(cleanup).is_err() {
            return Ok(());
        }
        crate::cleanup::ImageCleanup::start(store, heard)
    }

    pub fn handle(&self) -> GatewayHandle {
        self.handle.clone()
    }

    /// Resolves when the actor stops without being asked to — after an audit failure closed the
    /// gateway and its drain completed — with the error that stopped it. A daemon waits on this
    /// beside its shutdown signal so a gateway that can no longer serve exits and is restarted.
    /// Once it has resolved, the actor is gone and later calls answer [`GatewayError::Stopped`].
    pub async fn stopped(&mut self) -> Result<(), GatewayError> {
        let Some(actor) = self.actor.as_mut() else {
            return Err(GatewayError::Stopped);
        };
        let joined = actor.await;
        self.actor = None;
        joined.map_err(|error| GatewayError::Task(error.to_string()))?
    }

    pub async fn drain(mut self) -> Result<(), GatewayError> {
        if let Some(control) = self.control.take() {
            control.stop().await;
        }
        let (reply, receive) = oneshot::channel();
        self.handle.send(Command::BeginDrain { reply }).await?;
        if timeout(self.drain_timeout, receive).await.is_err() {
            let _ = self.handle.send(Command::ForceStop).await;
        }
        if let Some(actor) = self.actor.take() {
            actor
                .await
                .map_err(|error| GatewayError::Task(error.to_string()))??;
        }
        self.repo_mirror.shutdown().await;
        self.sim_broker.shutdown().await;
        if let Some(task) = self.repo_mirror_task.take() {
            let _ = task.await;
        }
        if let Some(task) = self.sim_broker_task.take() {
            let _ = task.await;
        }
        Ok(())
    }
}

impl Drop for Gateway {
    fn drop(&mut self) {
        let _ = self.handle.commands.try_send(Command::ForceStop);
        if let Some(actor) = &self.actor {
            actor.abort();
        }
        if let Some(control) = &self.control {
            for task in &control.tasks {
                task.abort();
            }
            let _ = std::fs::remove_file(&control.path);
        }
        if let Some(task) = &self.repo_mirror_task {
            task.abort();
        }
        if let Some(task) = &self.sim_broker_task {
            task.abort();
        }
    }
}

pub(crate) enum Command {
    ConfigureNxCache {
        backend: NxCacheBackend,
        reply: oneshot::Sender<Result<(), GatewayError>>,
    },
    NxBackendStarted {
        repo_id: String,
        result: Result<(NxCacheBackend, tokio::process::Child), String>,
    },
    ClearNxCache {
        repo_id: String,
        reply: oneshot::Sender<Result<u64, GatewayError>>,
    },
    NxCacheCleared {
        repo_id: String,
        result: Result<u64, NxCacheClearRefusal>,
        reply: oneshot::Sender<Result<u64, GatewayError>>,
    },
    Install {
        session: WorkspaceSession,
        reply: oneshot::Sender<Result<(), GatewayError>>,
    },
    Remove {
        workspace_id: String,
        expected_revision: u64,
        reply: oneshot::Sender<Result<(), GatewayError>>,
    },
    Admit {
        workspace_id: String,
        authentication: Authentication,
        intent: RequestIntent,
        reply: oneshot::Sender<Result<Admission, AdmissionError>>,
        cancelled: oneshot::Receiver<()>,
    },
    AuditDenial {
        workspace_id: String,
        attempt: AuditAttempt,
        reply: oneshot::Sender<bool>,
    },
    BrokerAudit {
        event: BrokerAuditEvent,
        reply: oneshot::Sender<Result<(), AuditError>>,
    },
    QueueExpired {
        queue_id: u64,
    },
    MintLeaf {
        workspace_id: String,
        generation: u64,
        host: String,
        reply: oneshot::Sender<Result<Arc<rustls::ServerConfig>, GatewayError>>,
    },
    SessionCurrent {
        workspace_id: String,
        revision: u64,
        reply: oneshot::Sender<bool>,
    },
    Status {
        reply: oneshot::Sender<DaemonStatus>,
    },
    BeginDrain {
        reply: oneshot::Sender<()>,
    },
    ReleaseUnclaimedListeners {
        reply: oneshot::Sender<usize>,
    },
    /// Answer at once: a control connection's heartbeat proves the actor still turns.
    Ping {
        reply: oneshot::Sender<()>,
    },
    ForceStop,
}

#[derive(Clone, Debug)]
pub(crate) enum Authentication {
    Bearer(Option<String>),
    Generation(u64),
}

#[derive(Clone, Debug)]
pub(crate) enum RequestTarget {
    Generic(CanonicalTarget),
    LocalSim,
    LocalNx,
    LocalHostService,
}

#[derive(Clone, Debug)]
pub(crate) struct RequestIntent {
    pub target: RequestTarget,
    pub method: Method,
    pub path: String,
    pub audit_kind: AuditKind,
    pub trace_id: Option<String>,
    pub npm_mirror: bool,
}

impl RequestIntent {
    /// The status this request hears when the gateway refuses it. The Nx cache route never blocks
    /// a build (05_gateway.md "`/nx/v1/cache/{hash}`"): every refusal there is its method's miss or
    /// not-stored answer, because stock Nx fails a task on any other status. Other routes keep
    /// `otherwise`.
    pub(crate) fn refusal_status(&self, otherwise: StatusCode) -> StatusCode {
        match self.target {
            RequestTarget::LocalNx => crate::nx_cache::unavailable_status(&self.method),
            RequestTarget::Generic(_)
            | RequestTarget::LocalSim
            | RequestTarget::LocalHostService => otherwise,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct AuditAttempt {
    pub kind: AuditKind,
    pub host: Option<String>,
    pub method: String,
    pub path: String,
    pub status: AuditStatus,
    pub http_status: StatusCode,
    pub classification: &'static str,
}

pub(crate) struct Admission {
    pub permit_id: u64,
    pub workspace_id: String,
    pub repo_id: String,
    pub revision: u64,
    pub endpoint: String,
    pub generation: u64,
    pub target: CanonicalTarget,
    pub mode: EgressMode,
    pub protocol: Option<MirrorProtocol>,
    pub credential_allowed: bool,
    pub private_network_authorized: bool,
    /// Whether this request is the project Nx cache route's.
    pub nx: bool,
    /// Whether this request targets a configured host loopback service (`/svc/<name>`).
    pub host_service: bool,
    /// Optional host file carrying a bearer token injected on upstream requests for this service.
    pub host_service_bearer_file: Option<PathBuf>,
    pub audit_kind: AuditKind,
    pub method: Method,
    pub request_path: String,
    pub upstream_path: String,
    pub trace_id: Option<String>,
    pub span_id: u64,
    pub trace_flags: u8,
    pub parent_span_id: Option<u64>,
    pub upstream_span_id: Option<u64>,
    pub tracestate: Option<String>,
    pub trace_classification: Option<String>,
    completion: Option<CompletionLease>,
}

impl Admission {
    /// `RequestIntent::refusal_status` for an admitted request.
    pub(crate) fn refusal_status(&self, otherwise: StatusCode) -> StatusCode {
        if self.nx {
            crate::nx_cache::unavailable_status(&self.method)
        } else {
            otherwise
        }
    }
}

#[derive(Clone, Debug)]
struct AdmissionSeed {
    workspace_id: String,
    repo_id: String,
    revision: u64,
    endpoint: String,
    generation: u64,
    target: CanonicalTarget,
    mode: EgressMode,
    protocol: Option<MirrorProtocol>,
    credential_allowed: bool,
    private_network_authorized: bool,
    nx: bool,
    host_service: bool,
    host_service_bearer_file: Option<PathBuf>,
    audit_kind: AuditKind,
    method: Method,
    request_path: String,
    upstream_path: String,
    trace_id: Option<String>,
}

impl AdmissionSeed {
    /// `RequestIntent::refusal_status` for a queued request.
    fn refusal_status(&self, otherwise: StatusCode) -> StatusCode {
        if self.nx {
            crate::nx_cache::unavailable_status(&self.method)
        } else {
            otherwise
        }
    }

    fn activate(self, permit_id: u64, completion: CompletionLease) -> Admission {
        Admission {
            permit_id,
            workspace_id: self.workspace_id,
            repo_id: self.repo_id,
            revision: self.revision,
            endpoint: self.endpoint,
            generation: self.generation,
            target: self.target,
            mode: self.mode,
            protocol: self.protocol,
            credential_allowed: self.credential_allowed,
            private_network_authorized: self.private_network_authorized,
            nx: self.nx,
            host_service: self.host_service,
            host_service_bearer_file: self.host_service_bearer_file,
            audit_kind: self.audit_kind,
            method: self.method,
            request_path: self.request_path,
            upstream_path: self.upstream_path,
            trace_id: self.trace_id,
            span_id: (permit_id << 1) | 1,
            trace_flags: 1,
            parent_span_id: None,
            upstream_span_id: None,
            tracestate: None,
            trace_classification: None,
            completion: Some(completion),
        }
    }

    /// The pool this admission is charged to. Only an intercepted CONNECT is a tunnel: it
    /// terminates TLS locally and opens no upstream connection of its own. An opaque CONNECT
    /// is the upstream TCP connection, so it is origin-limited work like any request.
    fn class(&self) -> PermitClass {
        match self.mode {
            EgressMode::Intercept if self.method == Method::CONNECT => PermitClass::InterceptTunnel,
            EgressMode::Intercept | EgressMode::Opaque => PermitClass::Request {
                origin: self.target.origin(),
            },
        }
    }
}

pub(crate) struct CompletionMessage {
    permit_id: u64,
    draft: AuditDraft,
}

pub(crate) struct CompletionLease {
    permit: Option<mpsc::OwnedPermit<CompletionMessage>>,
    permit_id: u64,
    cancelled: Option<AuditDraft>,
}

impl CompletionLease {
    fn new(
        permit: mpsc::OwnedPermit<CompletionMessage>,
        permit_id: u64,
        cancelled: AuditDraft,
    ) -> Self {
        Self {
            permit: Some(permit),
            permit_id,
            cancelled: Some(cancelled),
        }
    }

    pub(crate) fn finish(mut self, draft: AuditDraft) {
        self.cancelled = None;
        if let Some(permit) = self.permit.take() {
            permit.send(CompletionMessage {
                permit_id: self.permit_id,
                draft,
            });
        }
    }
}

impl Drop for CompletionLease {
    fn drop(&mut self) {
        let (Some(permit), Some(draft)) = (self.permit.take(), self.cancelled.take()) else {
            return;
        };
        permit.send(CompletionMessage {
            permit_id: self.permit_id,
            draft,
        });
    }
}

impl Admission {
    pub(crate) fn finish(mut self, draft: AuditDraft) {
        if let Some(completion) = self.completion.take() {
            completion.finish(draft);
        }
    }

    pub(crate) fn take_completion(&mut self) -> CompletionLease {
        self.completion
            .take()
            .expect("admission completion lease is owned exactly once")
    }
}

#[derive(Clone, Debug)]
pub(crate) struct AuditDraft {
    pub workspace_id: String,
    pub repo_id: String,
    pub revision: u64,
    pub endpoint: String,
    pub kind: AuditKind,
    pub host: Option<String>,
    pub method: Option<String>,
    pub path: Option<String>,
    pub status: AuditStatus,
    pub http_status: Option<u16>,
    pub bytes: u64,
    pub trace_id: Option<String>,
    pub span_id: u64,
    pub parent_span_id: Option<u64>,
    pub upstream_span_id: Option<u64>,
    pub tracestate: Option<String>,
    pub grant_hint: Option<String>,
    pub classification: Option<String>,
    pub mirror_cache_status: Option<MirrorCacheStatus>,
}

impl AuditDraft {
    fn into_event(self, sequence: u64) -> AuditEvent {
        AuditEvent {
            sequence,
            timestamp_unix_ms: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis()
                .try_into()
                .unwrap_or(u64::MAX),
            workspace_id: self.workspace_id,
            repo_id: self.repo_id,
            revision: self.revision,
            endpoint: self.endpoint,
            kind: self.kind,
            host: self.host,
            method: self.method,
            path: self.path,
            status: self.status,
            http_status: self.http_status,
            bytes: self.bytes,
            trace_id: self.trace_id,
            span_id: if self.span_id == 0 {
                sequence
            } else {
                self.span_id
            },
            parent_span_id: self.parent_span_id,
            upstream_span_id: self.upstream_span_id,
            tracestate: self.tracestate,
            grant_hint: self.grant_hint,
            classification: self.classification,
            mirror_cache_status: self.mirror_cache_status,
        }
    }
}

#[derive(Clone, Debug, Error)]
#[error("{message}")]
pub(crate) struct AdmissionError {
    pub status: StatusCode,
    pub message: &'static str,
    pub hint: Option<String>,
    pub audit_status: AuditStatus,
}

struct Pending {
    queue_id: u64,
    seed: AdmissionSeed,
    reply: oneshot::Sender<Result<Admission, AdmissionError>>,
    timer: Option<JoinHandle<()>>,
    cancellation: Option<JoinHandle<()>>,
}

/// A request waiting for its project's standalone Nx backend to start. It keeps the original
/// request rather than an admission seed, since the backend that seed needs does not exist yet.
/// It is charged to the same session and global queued counters as any queued request.
struct NxPending {
    queue_id: u64,
    workspace_id: String,
    repo_id: String,
    generation: u64,
    intent: RequestIntent,
    reply: oneshot::Sender<Result<Admission, AdmissionError>>,
    timer: Option<JoinHandle<()>>,
    cancellation: Option<JoinHandle<()>>,
}

/// The reporting supervisor owns this worker even before its first poll.
struct NxStartWorker(JoinHandle<Result<(NxCacheBackend, tokio::process::Child), String>>);

impl Drop for NxStartWorker {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn supervise_nx_start(
    repo_id: String,
    commands: mpsc::Sender<Command>,
    worker: JoinHandle<Result<(NxCacheBackend, tokio::process::Child), String>>,
) -> JoinHandle<()> {
    let mut worker = NxStartWorker(worker);
    tokio::spawn(async move {
        let result = match (&mut worker.0).await {
            Ok(result) => result,
            Err(error) => Err(format!("Nx backend start task failed: {error}")),
        };
        let _ = commands
            .send(Command::NxBackendStarted { repo_id, result })
            .await;
    })
}

/// A project's standalone Nx cache backend, owned by the actor. `Starting` holds the one task
/// that reports its start; every removal aborts that task explicitly, because dropping a
/// `JoinHandle` does not abort it.
enum NxBackendState {
    Starting {
        task: JoinHandle<()>,
    },
    Ready {
        backend: NxCacheBackend,
        /// `None` only for a backend the host configured directly. A started server's child keeps
        /// its stdin lease, and its death closes that lease.
        process: Option<Box<tokio::process::Child>>,
    },
    Failed {
        reason: String,
        retry_after: std::time::Instant,
    },
    /// The project's store is being cleared: its backend has stopped and no new one starts until
    /// the clear reports, so every request meanwhile is the method's miss or refusal.
    Clearing,
}

/// One request's Nx backend admission: serve now, wait for the start, or refuse as an outage.
enum NxAdmission {
    Ready,
    Starting,
    Unavailable(NxRefusal),
}

/// Why an Nx request is refused before it is admitted: the audit status and classification, the
/// optional diagnostic, and the reply's message.
struct NxRefusal {
    status: AuditStatus,
    classification: &'static str,
    detail: Option<String>,
    message: &'static str,
}

impl NxRefusal {
    /// The refusal of a project backend that is down, cooling down, or failed to start.
    fn outage(reason: String) -> Self {
        Self {
            status: AuditStatus::Failed,
            classification: "nx-backend-unavailable",
            detail: Some(reason),
            message: "project Nx cache backend is unavailable",
        }
    }

    /// A full queue, whether the project's backend is starting or Ready. Stock Nx 24.0.3 retries
    /// no `GET` and reads any status but 200/404 as a fatal misconfiguration, so a busy gateway
    /// answers the method's miss or refusal (05_gateway.md "Busy gateway"), never 429.
    fn queue_limited() -> Self {
        Self {
            status: AuditStatus::Limited,
            classification: "nx-queue-limited",
            detail: None,
            message: "gateway queue is full",
        }
    }

    /// A startup-queue wait that reached its deadline: like a full queue, the method's miss or
    /// refusal, never 504.
    fn queue_timeout() -> Self {
        Self {
            status: AuditStatus::TimedOut,
            classification: "queue-timeout",
            detail: None,
            message: "gateway queue wait timed out",
        }
    }
}

/// Which bounded active pool a permit is charged to.
///
/// An intercepted CONNECT is a downstream TLS transport: every HTTP request it carries is
/// admitted separately as a [`PermitClass::Request`]. Charging the tunnel to the origin pool its
/// own inner requests need would let `origin_active` live tunnels starve every inner request
/// until the client gives up. Tunnels therefore draw from their own pool, bounded by the same
/// workspace and global limits, and never hold an origin slot; only requests carry one.
#[derive(Clone, Debug, PartialEq, Eq)]
enum PermitClass {
    InterceptTunnel,
    Request { origin: String },
}

/// Active permits per pool. Each pool is bounded independently by `workspace_active` and
/// `global_active`, so the active total is at most twice either limit.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct ActiveCounts {
    tunnels: usize,
    requests: usize,
}

impl ActiveCounts {
    fn of(self, class: &PermitClass) -> usize {
        match class {
            PermitClass::InterceptTunnel => self.tunnels,
            PermitClass::Request { .. } => self.requests,
        }
    }

    fn slot(&mut self, class: &PermitClass) -> &mut usize {
        match class {
            PermitClass::InterceptTunnel => &mut self.tunnels,
            PermitClass::Request { .. } => &mut self.requests,
        }
    }

    fn charge(&mut self, class: &PermitClass) {
        *self.slot(class) += 1;
    }

    fn release(&mut self, class: &PermitClass) {
        let slot = self.slot(class);
        *slot = slot.saturating_sub(1);
    }

    fn total(self) -> usize {
        self.tunnels + self.requests
    }
}

/// Every active permit owns one reserved completion slot until the actor receives its
/// completion, so the channel holds both pools' global bounds.
/// [`GatewayLimits::validate`] keeps this product within the channel's permit range.
fn active_permit_capacity(limits: &GatewayLimits) -> usize {
    limits.global_active * 2
}

/// Whether one more permit of `class` fits its pool. `origin_active` is consulted only for
/// requests, the sole class holding an upstream origin slot.
fn pool_admits(
    limits: &GatewayLimits,
    session: ActiveCounts,
    global: ActiveCounts,
    class: &PermitClass,
    origin_active: impl FnOnce(&str) -> usize,
) -> bool {
    session.of(class) < limits.workspace_active
        && global.of(class) < limits.global_active
        && match class {
            PermitClass::InterceptTunnel => true,
            PermitClass::Request { origin } => origin_active(origin) < limits.origin_active,
        }
}

struct PermitState {
    workspace_id: String,
    class: PermitClass,
    generation: u64,
    /// The project whose Nx backend this permit's request is served by; `None` for every other
    /// request.
    nx_repo: Option<String>,
}

struct SessionState {
    repo_id: String,
    revision: u64,
    endpoint: WorkspaceEndpoint,
    endpoint_label: String,
    token: WorkspaceToken,
    policy: WorkspacePolicy,
    signer: CaSigner,
    generation: u64,
    active: ActiveCounts,
    queued: usize,
    accept_stop: watch::Sender<bool>,
    connection_stop: watch::Sender<bool>,
    audit_stop: watch::Sender<bool>,
    listener_task: JoinHandle<()>,
    /// A duplicate of a TCP session listener, which a draining gateway gives the install
    /// restarting it ([`Actor::give_listeners`]) and which a same-endpoint rotation takes before
    /// [`Self::quiesce`] so the bound port stays continuously open. Closed with the listener in
    /// [`Self::quiesce`] otherwise: a copy that outlived it would keep the port listening for
    /// nobody, or refuse a rebind.
    handoff: Option<Fenced<std::os::fd::OwnedFd>>,
}

impl SessionState {
    async fn quiesce(&mut self) {
        let _ = self.accept_stop.send(true);
        let _ = self.connection_stop.send(true);
        let _ = self.audit_stop.send(true);
        let _ = (&mut self.listener_task).await;
        self.handoff = None;
        unlink_endpoint(&self.endpoint);
    }

    async fn stop(mut self) {
        self.quiesce().await;
    }
}

struct ActorChannels {
    receiver: mpsc::Receiver<Command>,
    commands: mpsc::Sender<Command>,
    completions: mpsc::Sender<CompletionMessage>,
    completion_receiver: mpsc::Receiver<CompletionMessage>,
    cancellations: mpsc::Sender<u64>,
    cancellation_receiver: mpsc::Receiver<u64>,
}
struct BrokerHandles {
    repo_mirror: RepoMirrorHandle,
    sim_broker: SimBrokerHandle,
}

struct Actor {
    config: GatewayConfig,
    receiver: mpsc::Receiver<Command>,
    commands: mpsc::Sender<Command>,
    completions: mpsc::Sender<CompletionMessage>,
    completion_receiver: mpsc::Receiver<CompletionMessage>,
    cancellations: mpsc::Sender<u64>,
    cancellation_receiver: mpsc::Receiver<u64>,
    credentials: Arc<dyn CredentialProvider>,
    connector: Arc<dyn UpstreamConnector>,
    audit: Arc<dyn AuditSink>,
    mirror_service: MirrorService,
    repo_mirror: RepoMirrorHandle,
    sim_broker: SimBrokerHandle,
    sessions: HashMap<String, SessionState>,
    nx_backends: HashMap<String, NxBackendState>,
    nx_queue: VecDeque<NxPending>,
    /// The revision each removed identity last held (05_gateway.md, "Control plane"): an install
    /// of a buried identity must exceed it, as an install of an installed one must exceed its
    /// session's. An identity is installed or buried, never both. Tombstones count against no
    /// limit and die with the process.
    tombstones: HashMap<String, u64>,
    permits: HashMap<u64, PermitState>,
    origins: HashMap<(String, String), usize>,
    queue: VecDeque<Pending>,
    global_active: ActiveCounts,
    global_queued: usize,
    next_generation: u64,
    next_permit: u64,
    next_queue: u64,
    next_audit: u64,
    leaf_cache: LeafCache,
    draining: bool,
    /// The drain's bound on the exit of the Nx backends it signalled: the reap class
    /// (05_gateway.md "Deadlines"), injected so a test passes a short one the same way.
    nx_backend_reap: cowshed_os::deadline::Bound,
    drain_reply: Option<oneshot::Sender<()>>,
    audit_failure: Option<AuditError>,
    /// The workspace listeners an install carried across the restart, by address, until a
    /// restored session claims each ([`Actor::bind_endpoint`]). Fenced: a peer observes their
    /// release, since the connections queued on one are reset when it closes.
    carried: HashMap<std::net::SocketAddr, Fenced<std::net::TcpListener>>,
}

impl Actor {
    fn new(
        config: GatewayConfig,
        channels: ActorChannels,
        credentials: Arc<dyn CredentialProvider>,
        connector: Arc<dyn UpstreamConnector>,
        audit: Arc<dyn AuditSink>,
        mirror_service: MirrorService,
        brokers: BrokerHandles,
    ) -> Self {
        let ActorChannels {
            receiver,
            commands,
            completions,
            completion_receiver,
            cancellations,
            cancellation_receiver,
        } = channels;
        let BrokerHandles {
            repo_mirror,
            sim_broker,
        } = brokers;
        Self {
            leaf_cache: LeafCache::new(config.limits, config.timeouts),
            tombstones: HashMap::new(),
            commands,
            completions,
            completion_receiver,
            cancellations,
            cancellation_receiver,
            config,
            receiver,
            credentials,
            connector,
            audit,
            mirror_service,
            repo_mirror,
            sim_broker,
            sessions: HashMap::new(),
            nx_backends: HashMap::new(),
            nx_queue: VecDeque::new(),
            permits: HashMap::new(),
            origins: HashMap::new(),
            queue: VecDeque::new(),
            global_active: ActiveCounts::default(),
            global_queued: 0,
            next_generation: 1,
            next_permit: 1,
            next_queue: 1,
            next_audit: 1,
            draining: false,
            nx_backend_reap: cowshed_os::deadline::REAP,
            drain_reply: None,
            audit_failure: None,
            carried: HashMap::new(),
        }
    }

    async fn run(mut self) -> Result<(), GatewayError> {
        loop {
            tokio::select! {
                Some(completion) = self.completion_receiver.recv() => {
                    self.record(completion.draft).await;
                    self.complete(completion.permit_id);
                }
                Some(queue_id) = self.cancellation_receiver.recv() => {
                    self.cancel_queued_request(queue_id).await;
                }
                command = self.receiver.recv() => {
                    let Some(command) = command else {
                        self.force_stop().await?;
                        return Ok(());
                    };
                    match command {
                        Command::ConfigureNxCache { backend, reply } => {
                            let _ = reply.send(self.configure_nx_cache(backend));
                        }
                        Command::NxBackendStarted { repo_id, result } => {
                            self.nx_backend_started(repo_id, result).await;
                        }
                        Command::ClearNxCache { repo_id, reply } => {
                            self.clear_nx_cache(repo_id, reply);
                        }
                        Command::NxCacheCleared { repo_id, result, reply } => {
                            self.nx_cache_cleared(&repo_id, result, reply);
                        }
                        Command::Install { session, reply } => {
                            let result = self.install(session).await;
                            let _ = reply.send(result);
                        }
                        Command::Remove {
                            workspace_id,
                            expected_revision,
                            reply,
                        } => {
                            let result = self.remove(&workspace_id, expected_revision).await;
                            let _ = reply.send(result);
                        }
                        Command::Admit {
                            workspace_id,
                            authentication,
                            intent,
                            reply,
                            cancelled,
                        } => {
                            self.admit(workspace_id, authentication, intent, reply, cancelled)
                                .await;
                        }
                        Command::AuditDenial {
                            workspace_id,
                            attempt,
                            reply,
                        } => {
                            let recorded = self.audit_denial(&workspace_id, attempt).await;
                            let _ = reply.send(recorded);
                        }
                        Command::BrokerAudit { event, reply } => {
                            let result = self.broker_audit(event).await;
                            let _ = reply.send(result);
                        }
                        Command::QueueExpired { queue_id } => {
                            self.expire_queued(queue_id).await;
                        }
                        Command::MintLeaf {
                            workspace_id,
                            generation,
                            host,
                            reply,
                        } => {
                            let result = self.mint_leaf(&workspace_id, generation, &host);
                            let _ = reply.send(result);
                        }
                        Command::SessionCurrent { workspace_id, revision, reply } => {
                            let current = self.sessions.get(&workspace_id)
                                .is_some_and(|session| session.revision == revision);
                            let _ = reply.send(current);
                        }
                        Command::Status { reply } => {
                            let _ = reply.send(self.status());
                        }
                        Command::Ping { reply } => {
                            let _ = reply.send(());
                        }
                        Command::ReleaseUnclaimedListeners { reply } => {
                            let released = self.carried.len();
                            self.carried.clear();
                            let _ = reply.send(released);
                        }
                        Command::BeginDrain { reply } => {
                            self.begin_drain(reply).await;
                            if self.finish_drain().await? {
                                return Ok(());
                            }
                        }
                        Command::ForceStop => {
                            self.force_stop().await?;
                            return Ok(());
                        }
                    }
                }
            }
            // An audit failure drains exactly like a requested shutdown, and has to finish like
            // one: once the in-flight work is gone the actor stops with that failure, so the
            // daemon exits and its supervisor restarts it, instead of refusing every session
            // forever behind a control socket that still answers.
            if (self.drain_reply.is_some() || self.audit_failure.is_some())
                && self.finish_drain().await?
            {
                return Ok(());
            }
        }
    }

    /// An install that fails after taking down its identity's installed session buries that
    /// session's revision, so the identity stays fenced at it.
    async fn install(&mut self, session: WorkspaceSession) -> Result<(), GatewayError> {
        let workspace_id = session.workspace_id.clone();
        let held = self
            .sessions
            .get(&workspace_id)
            .map(|current| current.revision);
        let installed = self.install_session(session).await;
        if let Some(revision) =
            held.filter(|_| installed.is_err() && !self.sessions.contains_key(&workspace_id))
        {
            self.tombstones.insert(workspace_id, revision);
        }
        installed
    }

    async fn install_session(&mut self, session: WorkspaceSession) -> Result<(), GatewayError> {
        if self.draining {
            return Err(GatewayError::Draining);
        }
        session.validate()?;
        crate::session_endpoint::validate_session(&self.config, &session)?;
        let signer = CaSigner::parse(&session.ca)?;
        if !self.sessions.contains_key(&session.workspace_id)
            && self.sessions.len() >= self.config.limits.max_sessions
        {
            return Err(GatewayError::SessionCapacity);
        }
        let fence = self
            .sessions
            .get(&session.workspace_id)
            .map(|current| current.revision)
            .or_else(|| self.tombstones.get(&session.workspace_id).copied());
        if fence.is_some_and(|revision| session.revision <= revision) {
            return Err(GatewayError::StaleRevision);
        }
        if self.sessions.iter().any(|(workspace_id, current)| {
            workspace_id != &session.workspace_id && current.endpoint == session.endpoint
        }) {
            return Err(GatewayError::EndpointInUse);
        }

        let workspace_id = session.workspace_id.clone();
        let same_endpoint = self
            .sessions
            .get(&workspace_id)
            .is_some_and(|current| current.endpoint == session.endpoint);
        let mut previous = self.sessions.remove(&workspace_id);
        let listener = if same_endpoint {
            // Take the duplicated TCP listener before quiescing the old accept loop so the bound
            // port stays continuously open across same-endpoint rotation, closing the release/rebind
            // TOCTOU window (AddrInUse) and preventing client ECONNREFUSED gaps.
            let preserved_tcp = if matches!(session.endpoint, WorkspaceEndpoint::Tcp { .. }) {
                previous.as_mut().and_then(|current| current.handoff.take())
            } else {
                None
            };
            if let Some(current) = previous.as_mut() {
                current.quiesce().await;
            }
            match preserved_tcp.and_then(reuse_tcp_handoff) {
                Some(tcp) => BoundListener::Tcp(tcp),
                None => match self.bind_endpoint(&session.endpoint).await {
                    Ok(listener) => listener,
                    Err(error) => {
                        if let Some(mut current) = previous.take() {
                            let restored = self.bind_endpoint(&current.endpoint).await?;
                            self.attach_listener(&workspace_id, &mut current, restored);
                            self.sessions.insert(workspace_id, current);
                        }
                        return Err(error);
                    }
                },
            }
        } else {
            match self.bind_endpoint(&session.endpoint).await {
                Ok(listener) => listener,
                Err(error) => {
                    if let Some(current) = previous.take() {
                        self.sessions.insert(workspace_id, current);
                    }
                    return Err(error);
                }
            }
        };

        if let Some(mut current) = previous {
            if !same_endpoint {
                current.quiesce().await;
            }
            self.leaf_cache.drop_workspace(&workspace_id);
            self.cancel_queued(&workspace_id).await;
        }
        if self.draining {
            drop(listener);
            unlink_endpoint(&session.endpoint);
            return Err(GatewayError::Draining);
        }

        self.repo_mirror
            .bind_session(
                workspace_id.clone(),
                session.repo_id.clone(),
                session.policy.clone(),
            )
            .await?;
        self.sim_broker
            .bind_session(workspace_id.clone(), session.repo_id.clone())
            .await?;

        let generation = self.next_generation;
        self.next_generation = self.next_generation.wrapping_add(1).max(1);
        let endpoint_label = session.endpoint.to_string();
        let (accept_stop, accept_rx) = watch::channel(false);
        let (connection_stop, connection_rx) = watch::channel(false);
        let (audit_stop, audit_rx) = watch::channel(false);
        let (listener_task, handoff) = self.spawn_listener(
            workspace_id.clone(),
            listener,
            accept_rx,
            connection_rx.clone(),
            audit_rx.clone(),
        );
        let revision = session.revision;
        self.sessions.insert(
            workspace_id.clone(),
            SessionState {
                repo_id: session.repo_id,
                revision,
                endpoint: session.endpoint,
                endpoint_label,
                token: session.token,
                policy: session.policy,
                signer,
                generation,
                active: ActiveCounts::default(),
                queued: 0,
                accept_stop,
                connection_stop,
                audit_stop,
                listener_task,
                handoff,
            },
        );
        self.tombstones.remove(&workspace_id);
        Ok(())
    }

    async fn remove(
        &mut self,
        workspace_id: &str,
        expected_revision: u64,
    ) -> Result<(), GatewayError> {
        let session = self
            .sessions
            .get(workspace_id)
            .ok_or(GatewayError::UnknownWorkspace)?;
        if session.revision != expected_revision {
            return Err(GatewayError::RevisionMismatch {
                expected: expected_revision,
                actual: session.revision,
            });
        }
        let session = self
            .sessions
            .remove(workspace_id)
            .expect("session was checked");
        self.tombstones
            .insert(workspace_id.to_owned(), session.revision);
        let repo_id = session.repo_id.clone();
        session.stop().await;
        self.repo_mirror
            .unbind_session(workspace_id.to_owned())
            .await?;
        self.sim_broker
            .unbind_session(workspace_id.to_owned())
            .await?;
        self.leaf_cache.drop_workspace(workspace_id);
        self.cancel_queued(workspace_id).await;
        self.release_nx_backend(&repo_id).await;
        Ok(())
    }

    /// Stops the Nx cache server the gateway started for `repo_id` once no session of that
    /// project is left: the server exists for the project's workspaces, so it ends with the last
    /// of them (05_gateway.md "`/nx/v1/cache/{hash}`"). A backend still starting is aborted; a
    /// running one's child is killed as it drops. A backend the gateway was handed, not started,
    /// owns no process and stays. Measured 2026-10-19: every scratch project a test adopted and
    /// discarded left its server running until the gateway restarted, seven of nine at once.
    async fn release_nx_backend(&mut self, repo_id: &str) {
        if self
            .sessions
            .values()
            .any(|session| session.repo_id == repo_id)
        {
            return;
        }
        match self.nx_backends.get(repo_id) {
            Some(NxBackendState::Starting { task }) => task.abort(),
            Some(
                NxBackendState::Ready {
                    process: Some(_), ..
                }
                | NxBackendState::Failed { .. },
            ) => {}
            Some(NxBackendState::Ready { process: None, .. } | NxBackendState::Clearing) | None => {
                return;
            }
        }
        cowshed_os::eprintln!(
            "cowshed: Nx cache backend for {repo_id} stopped: its project has no session left"
        );
        self.drop_nx_backend(repo_id);
    }

    /// Serve `listener` for `workspace_id`; the task, and for a TCP listener a duplicate a
    /// draining gateway can give an install ([`SessionState::handoff`]). A duplicate the kernel
    /// refuses (no descriptor left) leaves that one listener uncarried, and says so: across a
    /// restart it is refused as before the handoff existed.
    fn spawn_listener(
        &self,
        workspace_id: String,
        listener: BoundListener,
        accept_rx: watch::Receiver<bool>,
        connection_rx: watch::Receiver<bool>,
        audit_rx: watch::Receiver<bool>,
    ) -> (JoinHandle<()>, Option<Fenced<std::os::fd::OwnedFd>>) {
        let handoff = match &listener {
            BoundListener::Tcp(tcp) => {
                use std::os::fd::AsFd as _;
                match tcp.as_fd().try_clone_to_owned() {
                    Ok(copy) => Some(Fenced::new(copy)),
                    Err(error) => {
                        cowshed_os::eprintln!(
                            "cowshed: workspace {workspace_id}'s listener is not carried across a \
                         gateway restart: duplicating it failed: {error}"
                        );
                        None
                    }
                }
            }
            BoundListener::Unix(_) => None,
        };
        let context = proxy::AcceptContext {
            workspace_id,
            commands: self.commands.clone(),
            credentials: Arc::clone(&self.credentials),
            connector: Arc::clone(&self.connector),
            timeouts: self.config.timeouts,
            connection_stop: connection_rx.clone(),
            audit_stop: audit_rx.clone(),
            mirror_service: self.mirror_service.clone(),
            repo_mirror: self.repo_mirror.clone(),
            sim_broker: self.sim_broker.clone(),
        };
        let task = tokio::spawn(proxy::accept_loop(
            listener,
            context,
            accept_rx,
            connection_rx,
            audit_rx,
        ));
        (task, handoff)
    }

    /// A session's listener: the one an install carried across the restart for its address,
    /// when there is one, so the connections queued on it meanwhile are served; else a fresh
    /// bind (05_gateway.md "An install never refuses a client connection").
    async fn bind_endpoint(
        &mut self,
        endpoint: &WorkspaceEndpoint,
    ) -> Result<BoundListener, GatewayError> {
        if let WorkspaceEndpoint::Tcp { address, .. } = endpoint
            && let Some(carried) = self.carried.remove(address)
        {
            return Ok(BoundListener::Tcp(carried));
        }
        bind_endpoint(endpoint).await
    }

    /// As a drain begins, give the install restarting this gateway a duplicate of every TCP
    /// workspace listener, while this gateway still holds them: from then on the install's
    /// copies keep each port listening until the next gateway takes them. Nothing is given when
    /// no install serves the handoff socket, and a failed give is said and changes nothing else:
    /// the restart then refuses connections as it did before.
    #[cfg(target_os = "macos")]
    async fn give_listeners(&self) {
        let Some(path) = self.config.listener_handoff.clone() else {
            return;
        };
        let path_for_message = path.clone();
        let mut listeners = Vec::new();
        for session in self.sessions.values() {
            let (WorkspaceEndpoint::Tcp { address, .. }, Some(copy)) =
                (&session.endpoint, &session.handoff)
            else {
                continue;
            };
            use std::os::fd::AsFd as _;
            match copy.as_fd().try_clone_to_owned() {
                Ok(copy) => listeners.push((*address, copy)),
                Err(error) => cowshed_os::eprintln!(
                    "cowshed: the listener at {address} is not carried across this restart: {error}"
                ),
            }
        }
        let carried = listeners.len();
        let given = tokio::task::spawn_blocking(move || {
            use std::os::fd::AsFd as _;
            let borrowed: Vec<_> = listeners
                .iter()
                .map(|(address, copy)| (*address, copy.as_fd()))
                .collect();
            crate::listener_handoff::give(&path, &borrowed)
        })
        .await;
        match given {
            Ok(Ok(0)) if carried == 0 => {}
            // A stop, or a start onto a gateway nothing replaces: no install served the handoff,
            // so the workspace listeners close with this gateway, as designed. Said, so the
            // refused connections that follow read as that, not as a failed handoff.
            Ok(Ok(0)) => cowshed_os::eprintln!(
                "cowshed: {carried} workspace listener(s) not carried across this restart: no \
             install was serving the handoff socket {}; their clients are refused until the \
             next gateway binds",
                path_for_message.display()
            ),
            Ok(Ok(given)) => cowshed_os::eprintln!(
                "cowshed: gave {given} workspace listener(s) to the install restarting this gateway"
            ),
            Ok(Err(error)) => cowshed_os::eprintln!(
                "cowshed: could not give the workspace listeners to the install restarting this \
             gateway; its clients are refused until the next gateway binds: {error}"
            ),
            Err(error) => {
                cowshed_os::eprintln!("cowshed: the listener handoff task failed: {error}")
            }
        }
    }

    fn attach_listener(
        &self,
        workspace_id: &str,
        session: &mut SessionState,
        listener: BoundListener,
    ) {
        let (accept_stop, accept_rx) = watch::channel(false);
        let (connection_stop, connection_rx) = watch::channel(false);
        let (audit_stop, audit_rx) = watch::channel(false);
        let (listener_task, handoff) = self.spawn_listener(
            workspace_id.to_owned(),
            listener,
            accept_rx,
            connection_rx.clone(),
            audit_rx.clone(),
        );
        session.accept_stop = accept_stop;
        session.connection_stop = connection_stop;
        session.audit_stop = audit_stop;
        session.listener_task = listener_task;
        session.handoff = handoff;
    }

    fn configure_nx_cache(&mut self, backend: NxCacheBackend) -> Result<(), GatewayError> {
        if matches!(
            self.nx_backends.get(&backend.repo_id),
            Some(
                NxBackendState::Starting { .. }
                    | NxBackendState::Clearing
                    | NxBackendState::Ready {
                        process: Some(_),
                        ..
                    }
            )
        ) {
            return Err(GatewayError::NxBackend(
                "the project's Nx cache backend is managed by the gateway".to_owned(),
            ));
        }
        backend
            .validate()
            .map_err(|reason| GatewayError::NxBackend(reason.to_owned()))?;
        self.nx_backends.insert(
            backend.repo_id.clone(),
            NxBackendState::Ready {
                backend,
                process: None,
            },
        );
        Ok(())
    }

    /// The project's Ready backend: the only backend state a request may use.
    fn nx_backend(&self, repo_id: &str) -> Option<&NxCacheBackend> {
        match self.nx_backends.get(repo_id) {
            Some(NxBackendState::Ready { backend, .. }) => Some(backend),
            _ => None,
        }
    }

    /// Starts the project's backend in its own task. The task owns a copy of the config and the
    /// repo, and reports through `NxBackendStarted`; the actor never awaits readiness.
    fn start_nx_backend(&mut self, repo_id: &str) -> Result<(), String> {
        let config = self
            .config
            .nx_cache
            .clone()
            .ok_or_else(|| "the installed Nx cache service is unavailable".to_owned())?;
        let repo = repo_id.to_owned();
        let worker_repo = repo.clone();
        let worker =
            tokio::spawn(
                async move { crate::nx_cache::start_backend(&config, &worker_repo).await },
            );
        let task = supervise_nx_start(repo, self.commands.clone(), worker);
        self.nx_backends
            .insert(repo_id.to_owned(), NxBackendState::Starting { task });
        Ok(())
    }

    /// The project backend's state for one request. A started child that has exited is replaced
    /// by a fresh start in this same call, and its writers are revoked. A failed start is an
    /// outage until its cooldown ends, after which one new start is attempted.
    async fn nx_admission(&mut self, repo_id: &str) -> NxAdmission {
        let exited = match self.nx_backends.get_mut(repo_id) {
            Some(NxBackendState::Ready {
                process: Some(process),
                ..
            }) => match process.try_wait() {
                Ok(None) => false,
                Ok(Some(status)) => {
                    cowshed_os::eprintln!(
                        "cowshed: Nx cache backend for {repo_id} exited {status}; starting a replacement"
                    );
                    true
                }
                Err(error) => {
                    cowshed_os::eprintln!(
                        "cowshed: cannot inspect the Nx cache backend for {repo_id}: {error}; starting a replacement"
                    );
                    true
                }
            },
            _ => false,
        };
        if exited {
            self.drop_nx_backend(repo_id);
        }
        match self.nx_backends.get(repo_id) {
            Some(NxBackendState::Ready { .. }) => return NxAdmission::Ready,
            Some(NxBackendState::Starting { .. }) => return NxAdmission::Starting,
            Some(NxBackendState::Clearing) => {
                return NxAdmission::Unavailable(NxRefusal::outage(
                    "the project's Nx cache store is being cleared".to_owned(),
                ));
            }
            Some(NxBackendState::Failed {
                reason,
                retry_after,
            }) if std::time::Instant::now() < *retry_after => {
                return NxAdmission::Unavailable(NxRefusal::outage(reason.clone()));
            }
            Some(NxBackendState::Failed { .. }) | None => {}
        }
        match self.start_nx_backend(repo_id) {
            Ok(()) => NxAdmission::Starting,
            Err(reason) => NxAdmission::Unavailable(NxRefusal::outage(reason)),
        }
    }

    /// The Nx work of `repo_id` this gateway serves now, by workspace: admitted and queued
    /// requests. Clearing the store under any of it would cut it off.
    fn nx_cache_use(&self, repo_id: &str) -> NxCacheUse {
        let mut usage = NxCacheUse::default();
        for permit in self.permits.values() {
            if permit.nx_repo.as_deref() == Some(repo_id) {
                *usage
                    .in_flight
                    .entry(permit.workspace_id.clone())
                    .or_default() += 1;
            }
        }
        for pending in &self.queue {
            if pending.seed.nx && pending.seed.repo_id == repo_id {
                *usage
                    .queued
                    .entry(pending.seed.workspace_id.clone())
                    .or_default() += 1;
            }
        }
        for pending in &self.nx_queue {
            if pending.repo_id == repo_id {
                *usage
                    .queued
                    .entry(pending.workspace_id.clone())
                    .or_default() += 1;
            }
        }
        usage
    }

    /// Clear `repo_id`'s accepted-task store (03_caches.md, "Nx accepted-task artifact service").
    /// Refused, with what is running named, while the project's Nx work is in flight, its backend
    /// is starting, or the host configured that backend. Otherwise the backend stops, the store is
    /// emptied under its own lease, and the next Nx request starts a fresh backend; requests
    /// meanwhile are misses, as in any backend outage. The work runs in its own task and reports
    /// through `NxCacheCleared`, so the actor never waits on it.
    fn clear_nx_cache(
        &mut self,
        repo_id: String,
        reply: oneshot::Sender<Result<u64, GatewayError>>,
    ) {
        if self.draining {
            let _ = reply.send(Err(GatewayError::Draining));
            return;
        }
        let Some(directory) = self
            .config
            .nx_cache
            .as_ref()
            .map(|config| config.directory.clone())
        else {
            let _ = reply.send(Err(NxCacheClearRefusal::Unconfigured.into()));
            return;
        };
        let usage = self.nx_cache_use(&repo_id);
        let refusal = if usage.is_idle() {
            match self.nx_backends.get(&repo_id) {
                Some(NxBackendState::Starting { .. }) => Some(NxCacheClearRefusal::Starting),
                Some(NxBackendState::Clearing) => Some(NxCacheClearRefusal::Clearing),
                Some(NxBackendState::Ready { process: None, .. }) => {
                    Some(NxCacheClearRefusal::HostConfigured)
                }
                Some(
                    NxBackendState::Ready {
                        process: Some(_), ..
                    }
                    | NxBackendState::Failed { .. },
                )
                | None => None,
            }
        } else {
            Some(NxCacheClearRefusal::Busy(usage))
        };
        if let Some(refusal) = refusal {
            let _ = reply.send(Err(refusal.into()));
            return;
        }
        // Only a backend the gateway started, a failed start or none is left: the states above
        // were refused.
        let process = match self.nx_backends.remove(&repo_id) {
            Some(NxBackendState::Ready { process, .. }) => process,
            _ => None,
        };
        self.nx_backends
            .insert(repo_id.clone(), NxBackendState::Clearing);
        let store = crate::nx_cache::project_store(&directory, &repo_id);
        let commands = self.commands.clone();
        tokio::spawn(async move {
            let result = async {
                if let Some(process) = process {
                    crate::nx_cache::stop_backend(&repo_id, *process).await?;
                }
                tokio::task::spawn_blocking(move || crate::nx_cache::clear_store(&store))
                    .await
                    .map_err(|error| {
                        NxCacheClearRefusal::Failed(format!(
                            "the Nx cache store clear task failed: {error}"
                        ))
                    })?
            }
            .await;
            let _ = commands
                .send(Command::NxCacheCleared {
                    repo_id,
                    result,
                    reply,
                })
                .await;
        });
    }

    /// The end of a clear: the project has no backend until its next Nx request starts one.
    fn nx_cache_cleared(
        &mut self,
        repo_id: &str,
        result: Result<u64, NxCacheClearRefusal>,
        reply: oneshot::Sender<Result<u64, GatewayError>>,
    ) {
        if matches!(
            self.nx_backends.get(repo_id),
            Some(NxBackendState::Clearing)
        ) {
            self.nx_backends.remove(repo_id);
        }
        match &result {
            Ok(entries) => {
                cowshed_os::eprintln!(
                    "cowshed: Nx cache store for {repo_id} cleared: {entries} entries deleted"
                );
            }
            Err(refusal) => {
                cowshed_os::eprintln!(
                    "cowshed: Nx cache store for {repo_id} was not cleared: {refusal}"
                );
            }
        }
        let _ = reply.send(result.map_err(GatewayError::from));
    }

    /// Removes a backend -- its child gone, or its project's last session. A child it still owns
    /// is killed as it drops.
    fn drop_nx_backend(&mut self, repo_id: &str) {
        self.nx_backends.remove(repo_id);
    }

    /// Installs the outcome of a start. Ready resumes this repo's queued requests; a failure
    /// becomes a cooldown, and its queued requests are refused as an outage.
    async fn nx_backend_started(
        &mut self,
        repo_id: String,
        result: Result<(NxCacheBackend, tokio::process::Child), String>,
    ) {
        if self.draining || self.audit_failure.is_some() {
            // A start that finishes while the gateway fails closed installs nothing: its child is
            // killed on drop, and its Starting state is removed and aborted if it still matches.
            if matches!(
                self.nx_backends.get(&repo_id),
                Some(NxBackendState::Starting { .. })
            ) && let Some(NxBackendState::Starting { task }) = self.nx_backends.remove(&repo_id)
            {
                task.abort();
            }
            return;
        }
        if !matches!(
            self.nx_backends.get(&repo_id),
            Some(NxBackendState::Starting { .. })
        ) {
            return;
        }
        match result {
            Ok((backend, process)) => {
                cowshed_os::eprintln!(
                    "cowshed: Nx cache backend ready repo={} address={} reclaimed_staging_files={}",
                    backend.repo_id,
                    backend.address,
                    backend.reclaimed_staging_files,
                );
                self.nx_backends.insert(
                    repo_id.clone(),
                    NxBackendState::Ready {
                        backend,
                        process: Some(Box::new(process)),
                    },
                );
                self.resume_nx_pending(&repo_id).await;
            }
            Err(reason) => {
                cowshed_os::eprintln!(
                    "cowshed: Nx cache backend for {repo_id} did not start: {reason}"
                );
                let retry_after = std::time::Instant::now() + self.config.timeouts.connect;
                self.nx_backends.insert(
                    repo_id.clone(),
                    NxBackendState::Failed {
                        reason: reason.clone(),
                        retry_after,
                    },
                );
                self.fail_nx_pending(&repo_id, &reason).await;
            }
        }
    }

    /// Refuses one Nx request with the status its method owns: GET is 404, every non-GET is 403. The audit
    /// names the classification; the reply names the outcome.
    async fn refuse_nx(
        &mut self,
        workspace_id: &str,
        intent: &RequestIntent,
        refusal: NxRefusal,
        reply: oneshot::Sender<Result<Admission, AdmissionError>>,
    ) {
        let NxRefusal {
            status,
            classification,
            detail,
            message,
        } = refusal;
        let http_status = crate::nx_cache::unavailable_status(&intent.method);
        if let Some(detail) = &detail {
            cowshed_os::eprintln!(
                "cowshed: Nx cache {} for workspace {workspace_id} refused ({classification}): {detail}",
                intent.method
            );
        }
        let recorded = self
            .audit_denial(
                workspace_id,
                AuditAttempt {
                    kind: intent.audit_kind,
                    host: None,
                    method: intent.method.to_string(),
                    path: intent.path.clone(),
                    status,
                    http_status,
                    classification,
                },
            )
            .await;
        let _ = reply.send(Err(if recorded {
            admission_error(http_status, message, status, detail)
        } else {
            audit_unavailable(http_status)
        }));
    }

    async fn admit(
        &mut self,
        workspace_id: String,
        authentication: Authentication,
        intent: RequestIntent,
        reply: oneshot::Sender<Result<Admission, AdmissionError>>,
        cancelled: oneshot::Receiver<()>,
    ) {
        if self.draining {
            let _ = reply.send(Err(admission_error(
                intent.refusal_status(StatusCode::SERVICE_UNAVAILABLE),
                "gateway is draining",
                AuditStatus::Cancelled,
                None,
            )));
            return;
        }
        let Some(session) = self.sessions.get(&workspace_id) else {
            let _ = reply.send(Err(audit_unavailable(
                intent.refusal_status(StatusCode::SERVICE_UNAVAILABLE),
            )));
            return;
        };
        let is_nx = matches!(intent.target, RequestTarget::LocalNx);
        let is_host_service = matches!(intent.target, RequestTarget::LocalHostService);
        // The selected listener or socket already named this workspace, and with it the project.
        // Local origin routes (`/nx/*`, `/svc/*`) take no proxy credential (05_gateway.md).
        let authenticated = match &authentication {
            Authentication::Bearer(_) if is_nx || is_host_service => true,
            Authentication::Bearer(Some(token)) => session.token.matches_encoded(token),
            Authentication::Bearer(None) => false,
            Authentication::Generation(generation) => {
                *generation == session.generation && !is_nx && !is_host_service
            }
        };
        if !authenticated {
            let status = intent.refusal_status(StatusCode::PROXY_AUTHENTICATION_REQUIRED);
            let draft = denial_draft(
                &workspace_id,
                session,
                &intent,
                AuditStatus::Unauthorized,
                status,
                None,
            );
            let recorded = self.record(draft).await;
            let _ = reply.send(Err(if recorded {
                admission_error(
                    status,
                    "missing or invalid gateway credential",
                    AuditStatus::Unauthorized,
                    None,
                )
            } else {
                audit_unavailable(intent.refusal_status(StatusCode::SERVICE_UNAVAILABLE))
            }));
            return;
        }
        let repo_id = session.repo_id.clone();
        if is_nx && !crate::nx_cache::serves(&intent.method) {
            self.refuse_nx(
                &workspace_id,
                &intent,
                NxRefusal {
                    status: AuditStatus::Denied,
                    classification: "nx-method-denied",
                    detail: None,
                    message: "Nx cache accepts only GET, HEAD and PUT",
                },
                reply,
            )
            .await;
            return;
        }
        if is_nx {
            match self.nx_admission(&repo_id).await {
                NxAdmission::Ready => {}
                NxAdmission::Starting => {
                    self.enqueue_nx(workspace_id, repo_id, intent, reply, cancelled)
                        .await;
                    return;
                }
                NxAdmission::Unavailable(refusal) => {
                    self.refuse_nx(&workspace_id, &intent, refusal, reply).await;
                    return;
                }
            }
        }
        let Some(session) = self.sessions.get(&workspace_id) else {
            let _ = reply.send(Err(audit_unavailable(
                intent.refusal_status(StatusCode::SERVICE_UNAVAILABLE),
            )));
            return;
        };
        let seed = match build_seed(
            &workspace_id,
            session,
            &intent,
            if is_nx {
                self.nx_backend(&repo_id)
            } else {
                None
            },
        ) {
            Ok(seed) => seed,
            Err((denial, hint)) => {
                let draft = denial_draft(
                    &workspace_id,
                    session,
                    &intent,
                    AuditStatus::Denied,
                    StatusCode::FORBIDDEN,
                    hint.clone(),
                );
                let recorded = self.record(draft).await;
                let _ = reply.send(Err(if recorded {
                    admission_error(StatusCode::FORBIDDEN, denial, AuditStatus::Denied, hint)
                } else {
                    audit_unavailable(intent.refusal_status(StatusCode::SERVICE_UNAVAILABLE))
                }));
                return;
            }
        };
        let class = seed.class();
        if self.can_activate(&workspace_id, &class) {
            let admission = self.activate(seed, class);
            let _ = reply.send(Ok(admission));
            return;
        }
        if session.queued >= self.config.limits.workspace_queued
            || self.global_queued >= self.config.limits.global_queued
        {
            if is_nx {
                self.refuse_nx(&workspace_id, &intent, NxRefusal::queue_limited(), reply)
                    .await;
                return;
            }
            let draft = denial_draft(
                &workspace_id,
                session,
                &intent,
                AuditStatus::Limited,
                StatusCode::TOO_MANY_REQUESTS,
                None,
            );
            let recorded = self.record(draft).await;
            let _ = reply.send(Err(if recorded {
                admission_error(
                    StatusCode::TOO_MANY_REQUESTS,
                    "gateway queue is full",
                    AuditStatus::Limited,
                    None,
                )
            } else {
                audit_unavailable(StatusCode::SERVICE_UNAVAILABLE)
            }));
            return;
        }
        if let Some(session) = self.sessions.get_mut(&workspace_id) {
            session.queued += 1;
        }
        self.global_queued += 1;
        let queue_id = self.next_queue;
        self.next_queue = self.next_queue.wrapping_add(1).max(1);
        let (timer, cancellation) = self.spawn_queue_handles(queue_id, cancelled);
        self.queue.push_back(Pending {
            queue_id,
            seed,
            reply,
            timer: Some(timer),
            cancellation: Some(cancellation),
        });
    }

    fn can_activate(&self, workspace_id: &str, class: &PermitClass) -> bool {
        let Some(session) = self.sessions.get(workspace_id) else {
            return false;
        };
        pool_admits(
            &self.config.limits,
            session.active,
            self.global_active,
            class,
            |origin| {
                self.origins
                    .get(&(workspace_id.to_owned(), origin.to_owned()))
                    .copied()
                    .unwrap_or(0)
            },
        )
    }

    fn activate(&mut self, seed: AdmissionSeed, class: PermitClass) -> Admission {
        let permit_id = self.next_permit;
        self.next_permit = self.next_permit.wrapping_add(1).max(1);
        let workspace_id = seed.workspace_id.clone();
        let cancelled =
            pending_audit_draft(&seed, AuditStatus::Cancelled, None, Some("request-dropped"));
        let completion = self
            .completions
            .clone()
            .try_reserve_owned()
            .expect("completion capacity covers both active pools' global bounds");
        self.global_active.charge(&class);
        if let Some(session) = self.sessions.get_mut(&workspace_id) {
            session.active.charge(&class);
        }
        if let PermitClass::Request { origin } = &class {
            *self
                .origins
                .entry((workspace_id.clone(), origin.clone()))
                .or_default() += 1;
        }
        self.permits.insert(
            permit_id,
            PermitState {
                workspace_id,
                class,
                generation: seed.generation,
                nx_repo: seed.nx.then(|| seed.repo_id.clone()),
            },
        );
        seed.activate(
            permit_id,
            CompletionLease::new(completion, permit_id, cancelled),
        )
    }

    fn complete(&mut self, permit_id: u64) {
        let Some(permit) = self.permits.remove(&permit_id) else {
            return;
        };
        self.global_active.release(&permit.class);
        if let Some(session) = self.sessions.get_mut(&permit.workspace_id)
            && session.generation == permit.generation
        {
            session.active.release(&permit.class);
        }
        if let PermitClass::Request { origin } = permit.class {
            let origin_key = (permit.workspace_id, origin);
            if let Some(active) = self.origins.get_mut(&origin_key) {
                *active = active.saturating_sub(1);
                if *active == 0 {
                    self.origins.remove(&origin_key);
                }
            }
        }
        self.promote();
    }

    fn promote(&mut self) {
        let mut inspected = 0;
        while inspected < self.queue.len() {
            let Some(mut pending) = self.queue.pop_front() else {
                break;
            };
            let workspace_id = pending.seed.workspace_id.clone();
            if let Some(session) = self.sessions.get_mut(&workspace_id) {
                session.queued = session.queued.saturating_sub(1);
            }
            self.global_queued = self.global_queued.saturating_sub(1);
            if !self.sessions.contains_key(&workspace_id) {
                if let Some(timer) = pending.timer.take() {
                    timer.abort();
                }
                if let Some(cancellation) = pending.cancellation.take() {
                    cancellation.abort();
                }
                continue;
            }
            let class = pending.seed.class();
            if self.can_activate(&workspace_id, &class) {
                if let Some(timer) = pending.timer.take() {
                    timer.abort();
                }
                if let Some(cancellation) = pending.cancellation.take() {
                    cancellation.abort();
                }
                let admission = self.activate(pending.seed, class);
                let _ = pending.reply.send(Ok(admission));
                inspected = 0;
            } else {
                if let Some(session) = self.sessions.get_mut(&workspace_id) {
                    session.queued += 1;
                }
                self.global_queued += 1;
                self.queue.push_back(pending);
                inspected += 1;
            }
        }
    }

    /// Shares the timer and cancellation watch between ordinary and Nx-startup queues.
    /// Both report back through the actor's own channels.
    fn spawn_queue_handles(
        &self,
        queue_id: u64,
        cancelled: oneshot::Receiver<()>,
    ) -> (JoinHandle<()>, JoinHandle<()>) {
        let commands = self.commands.clone();
        let queue_timeout = self.config.timeouts.request_total;
        let timer = tokio::spawn(async move {
            tokio::time::sleep(queue_timeout).await;
            let _ = commands.send(Command::QueueExpired { queue_id }).await;
        });
        let cancellations = self.cancellations.clone();
        let cancellation = tokio::spawn(async move {
            let _ = cancelled.await;
            let _ = cancellations.send(queue_id).await;
        });
        (timer, cancellation)
    }

    /// Queues one request while its project backend starts. It is charged to the same session and
    /// global counters, and bounded by the same limits, as any queued request.
    async fn enqueue_nx(
        &mut self,
        workspace_id: String,
        repo_id: String,
        intent: RequestIntent,
        reply: oneshot::Sender<Result<Admission, AdmissionError>>,
        cancelled: oneshot::Receiver<()>,
    ) {
        let Some(session) = self.sessions.get(&workspace_id) else {
            let _ = reply.send(Err(audit_unavailable(
                intent.refusal_status(StatusCode::SERVICE_UNAVAILABLE),
            )));
            return;
        };
        let generation = session.generation;
        if session.queued >= self.config.limits.workspace_queued
            || self.global_queued >= self.config.limits.global_queued
        {
            self.refuse_nx(&workspace_id, &intent, NxRefusal::queue_limited(), reply)
                .await;
            return;
        }
        if let Some(session) = self.sessions.get_mut(&workspace_id) {
            session.queued += 1;
        }
        self.global_queued += 1;
        let queue_id = self.next_queue;
        self.next_queue = self.next_queue.wrapping_add(1).max(1);
        let (timer, cancellation) = self.spawn_queue_handles(queue_id, cancelled);
        self.nx_queue.push_back(NxPending {
            queue_id,
            workspace_id,
            repo_id,
            generation,
            intent,
            reply,
            timer: Some(timer),
            cancellation: Some(cancellation),
        });
    }

    /// Releases one queued Nx request's handles and its charge to the shared queued counters.
    fn take_nx_pending(&mut self, mut pending: NxPending) -> NxPending {
        if let Some(timer) = pending.timer.take() {
            timer.abort();
        }
        if let Some(cancellation) = pending.cancellation.take() {
            cancellation.abort();
        }
        if let Some(session) = self.sessions.get_mut(&pending.workspace_id) {
            session.queued = session.queued.saturating_sub(1);
        }
        self.global_queued = self.global_queued.saturating_sub(1);
        pending
    }

    /// Releases one queued Nx request and refuses it with the outcome its method owns.
    async fn refuse_nx_pending(&mut self, pending: NxPending, refusal: NxRefusal) {
        let pending = self.take_nx_pending(pending);
        self.refuse_nx(
            &pending.workspace_id,
            &pending.intent,
            refusal,
            pending.reply,
        )
        .await;
    }

    /// Resumes this repo's queued Nx requests once its backend is Ready. Each is revalidated, then
    /// seeded against the Ready backend, then either activated or moved to the ordinary queue.
    async fn resume_nx_pending(&mut self, repo_id: &str) {
        let mut waiting = VecDeque::new();
        let mut resumed = Vec::new();
        while let Some(pending) = self.nx_queue.pop_front() {
            if pending.repo_id == repo_id {
                resumed.push(pending);
            } else {
                waiting.push_back(pending);
            }
        }
        self.nx_queue = waiting;
        for pending in resumed {
            self.resume_one(pending).await;
        }
        self.promote();
    }

    /// Revalidates one resumed Nx request against its session, then seeds it. A request whose
    /// session rotated while it waited is refused.
    async fn resume_one(&mut self, pending: NxPending) {
        let Some(session) = self.sessions.get(&pending.workspace_id) else {
            self.refuse_nx_pending(
                pending,
                NxRefusal {
                    status: AuditStatus::Cancelled,
                    classification: "session-rotated",
                    detail: None,
                    message: "workspace session rotated",
                },
            )
            .await;
            return;
        };
        if session.generation != pending.generation || session.repo_id != pending.repo_id {
            self.refuse_nx_pending(
                pending,
                NxRefusal {
                    status: AuditStatus::Cancelled,
                    classification: "session-rotated",
                    detail: None,
                    message: "workspace session rotated",
                },
            )
            .await;
            return;
        }
        let seed = match build_seed(
            &pending.workspace_id,
            session,
            &pending.intent,
            self.nx_backend(&pending.repo_id),
        ) {
            Ok(seed) => seed,
            Err((denial, hint)) => {
                self.refuse_nx_pending(
                    pending,
                    NxRefusal {
                        status: AuditStatus::Denied,
                        classification: "nx-denied",
                        detail: hint,
                        message: denial,
                    },
                )
                .await;
                return;
            }
        };
        let class = seed.class();
        let NxPending {
            queue_id,
            workspace_id,
            reply,
            timer,
            cancellation,
            ..
        } = pending;
        let converted = Pending {
            queue_id,
            seed,
            reply,
            timer,
            cancellation,
        };
        if self.can_activate(&workspace_id, &class) {
            let converted = self.take_pending(converted);
            let admission = self.activate(converted.seed, class);
            let _ = converted.reply.send(Ok(admission));
        } else {
            // The charge stays with the request: it moves to the ordinary queue, counters unchanged.
            self.queue.push_back(converted);
        }
    }

    /// A failed start refuses every queued request for its project as an outage, releasing each.
    async fn fail_nx_pending(&mut self, repo_id: &str, reason: &str) {
        let mut waiting = VecDeque::new();
        let mut failed = Vec::new();
        while let Some(pending) = self.nx_queue.pop_front() {
            if pending.repo_id == repo_id {
                failed.push(pending);
            } else {
                waiting.push_back(pending);
            }
        }
        self.nx_queue = waiting;
        for pending in failed {
            self.refuse_nx_pending(pending, NxRefusal::outage(reason.to_owned()))
                .await;
        }
    }

    async fn cancel_queued(&mut self, workspace_id: &str) {
        let mut waiting = VecDeque::new();
        let mut rotated = Vec::new();
        while let Some(pending) = self.nx_queue.pop_front() {
            if pending.workspace_id == workspace_id {
                rotated.push(pending);
            } else {
                waiting.push_back(pending);
            }
        }
        self.nx_queue = waiting;
        for pending in rotated {
            self.refuse_nx_pending(
                pending,
                NxRefusal {
                    status: AuditStatus::Cancelled,
                    classification: "session-rotated",
                    detail: None,
                    message: "workspace session rotated",
                },
            )
            .await;
        }
        let mut retained = VecDeque::new();
        while let Some(pending) = self.queue.pop_front() {
            if pending.seed.workspace_id == workspace_id {
                let pending = self.take_pending(pending);
                let http_status = pending.seed.refusal_status(StatusCode::SERVICE_UNAVAILABLE);
                let draft = pending_audit_draft(
                    &pending.seed,
                    AuditStatus::Cancelled,
                    Some(http_status),
                    Some("session-rotated"),
                );
                let recorded = self.record(draft).await;
                let _ = pending.reply.send(Err(if recorded {
                    admission_error(
                        http_status,
                        "workspace session rotated",
                        AuditStatus::Cancelled,
                        None,
                    )
                } else {
                    audit_unavailable(http_status)
                }));
            } else {
                retained.push_back(pending);
            }
        }
        self.queue = retained;
    }

    async fn cancel_queued_request(&mut self, queue_id: u64) {
        if let Some(position) = self
            .nx_queue
            .iter()
            .position(|pending| pending.queue_id == queue_id)
        {
            let pending = self
                .nx_queue
                .remove(position)
                .expect("queued position exists");
            self.refuse_nx_pending(
                pending,
                NxRefusal {
                    status: AuditStatus::Cancelled,
                    classification: "queue-cancelled",
                    detail: None,
                    message: "queued request was cancelled",
                },
            )
            .await;
            return;
        }
        let Some(position) = self
            .queue
            .iter()
            .position(|pending| pending.queue_id == queue_id)
        else {
            return;
        };
        let pending = self.queue.remove(position).expect("queued position exists");
        let pending = self.take_pending(pending);
        let draft = pending_audit_draft(
            &pending.seed,
            AuditStatus::Cancelled,
            None,
            Some("queue-cancelled"),
        );
        self.record(draft).await;
        self.promote();
    }

    async fn expire_queued(&mut self, queue_id: u64) {
        if let Some(position) = self
            .nx_queue
            .iter()
            .position(|pending| pending.queue_id == queue_id)
        {
            let pending = self
                .nx_queue
                .remove(position)
                .expect("queued position exists");
            self.refuse_nx_pending(pending, NxRefusal::queue_timeout())
                .await;
            return;
        }
        let Some(position) = self
            .queue
            .iter()
            .position(|pending| pending.queue_id == queue_id)
        else {
            return;
        };
        let pending = self.queue.remove(position).expect("queued position exists");
        let pending = self.take_pending(pending);
        // Its deadline is an Nx seed's method miss or refusal, as in the startup queue
        // (`NxRefusal::queue_timeout`); every other request's is 504.
        let http_status = pending.seed.refusal_status(StatusCode::GATEWAY_TIMEOUT);
        let draft = pending_audit_draft(
            &pending.seed,
            AuditStatus::TimedOut,
            Some(http_status),
            Some("queue-timeout"),
        );
        let recorded = self.record(draft).await;
        let _ = pending.reply.send(Err(if recorded {
            admission_error(
                http_status,
                "gateway queue wait timed out",
                AuditStatus::TimedOut,
                None,
            )
        } else {
            audit_unavailable(http_status)
        }));
    }

    fn take_pending(&mut self, mut pending: Pending) -> Pending {
        if let Some(timer) = pending.timer.take() {
            timer.abort();
        }
        if let Some(cancellation) = pending.cancellation.take() {
            cancellation.abort();
        }
        if let Some(session) = self.sessions.get_mut(&pending.seed.workspace_id) {
            session.queued = session.queued.saturating_sub(1);
        }
        self.global_queued = self.global_queued.saturating_sub(1);
        pending
    }

    async fn audit_denial(&mut self, workspace_id: &str, attempt: AuditAttempt) -> bool {
        let Some(session) = self.sessions.get(workspace_id) else {
            return false;
        };
        let draft = AuditDraft {
            workspace_id: workspace_id.to_owned(),
            repo_id: session.repo_id.clone(),
            revision: session.revision,
            endpoint: session.endpoint_label.clone(),
            kind: attempt.kind,
            host: attempt.host,
            method: Some(attempt.method),
            path: Some(attempt.path),
            status: attempt.status,
            http_status: Some(attempt.http_status.as_u16()),
            bytes: 0,
            trace_id: None,
            span_id: 0,
            parent_span_id: None,
            upstream_span_id: None,
            tracestate: None,
            grant_hint: None,
            classification: Some(attempt.classification.to_owned()),
            mirror_cache_status: None,
        };
        self.record(draft).await
    }

    async fn broker_audit(&mut self, event: BrokerAuditEvent) -> Result<(), AuditError> {
        let Some(session) = self.sessions.get(&event.workspace_id) else {
            return Err(AuditError("broker workspace is not installed".to_owned()));
        };
        let (repo_id, revision, endpoint) = (
            session.repo_id.clone(),
            session.revision,
            session.endpoint_label.clone(),
        );
        let draft = AuditDraft {
            workspace_id: event.workspace_id,
            repo_id,
            revision,
            endpoint,
            kind: event.kind,
            host: None,
            method: event.method,
            path: event.path,
            status: event.status,
            http_status: None,
            bytes: event.bytes,
            trace_id: None,
            span_id: 0,
            parent_span_id: None,
            upstream_span_id: None,
            tracestate: None,
            grant_hint: None,
            classification: event.classification,
            mirror_cache_status: None,
        };
        if self.record(draft).await {
            Ok(())
        } else {
            Err(AuditError("gateway audit is unavailable".to_owned()))
        }
    }

    fn mint_leaf(
        &mut self,
        workspace_id: &str,
        generation: u64,
        host: &str,
    ) -> Result<Arc<rustls::ServerConfig>, GatewayError> {
        let session = self
            .sessions
            .get(workspace_id)
            .ok_or(GatewayError::UnknownWorkspace)?;
        if generation != session.generation {
            return Err(GatewayError::SessionRotated);
        }
        self.leaf_cache
            .get_or_mint(workspace_id, host, &session.signer)
            .map_err(GatewayError::Tls)
    }

    async fn record(&mut self, draft: AuditDraft) -> bool {
        if self.audit_failure.is_some() {
            return false;
        }
        let sequence = self.next_audit;
        let event = draft.into_event(sequence);
        if validate_event_shape(&event).is_err() {
            return false;
        }
        self.next_audit = self.next_audit.wrapping_add(1).max(1);
        match self.audit.record(event).await {
            Ok(()) => true,
            Err(error) => {
                self.fail_closed(error);
                false
            }
        }
    }

    fn fail_closed(&mut self, error: AuditError) {
        if self.audit_failure.is_some() {
            return;
        }
        self.audit_failure = Some(error);
        self.draining = true;
        for session in self.sessions.values() {
            let _ = session.accept_stop.send(true);
            let _ = session.audit_stop.send(true);
        }
        while let Some(pending) = self.queue.pop_front() {
            let pending = self.take_pending(pending);
            let status = pending.seed.refusal_status(StatusCode::SERVICE_UNAVAILABLE);
            let _ = pending.reply.send(Err(audit_unavailable(status)));
        }
        while let Some(pending) = self.nx_queue.pop_front() {
            let pending = self.take_nx_pending(pending);
            let status = pending
                .intent
                .refusal_status(StatusCode::SERVICE_UNAVAILABLE);
            let _ = pending.reply.send(Err(audit_unavailable(status)));
        }
        let starting: Vec<String> = self
            .nx_backends
            .iter()
            .filter(|(_, state)| matches!(state, NxBackendState::Starting { .. }))
            .map(|(repo_id, _)| repo_id.clone())
            .collect();
        for repo_id in starting {
            if let Some(NxBackendState::Starting { task }) = self.nx_backends.remove(&repo_id) {
                task.abort();
            }
        }
    }

    fn status(&self) -> DaemonStatus {
        let mut sessions: Vec<_> = self
            .sessions
            .iter()
            .map(|(workspace_id, session)| SessionStatus {
                workspace_id: workspace_id.clone(),
                revision: session.revision,
                endpoint: session.endpoint_label.clone(),
                active: session.active.total(),
                queued: session.queued,
            })
            .collect();
        sessions.sort_by(|left, right| left.workspace_id.cmp(&right.workspace_id));
        DaemonStatus {
            version: env!("CARGO_PKG_VERSION").to_owned(),
            draining: self.draining,
            drain_cause: self.draining.then(|| match &self.audit_failure {
                Some(error) => format!("audit sink failed, so the gateway fails closed: {error}"),
                None => "the gateway is shutting down".to_owned(),
            }),
            executable_sha256: self.config.executable_sha256.clone(),
            healing: self
                .config
                .startup
                .as_ref()
                .and_then(|probe| probe.healing()),
            recovering: self
                .config
                .startup
                .as_ref()
                .and_then(|probe| probe.recovering()),
            sessions,
            active: self.global_active.total(),
            queued: self.global_queued,
        }
    }

    async fn begin_drain(&mut self, reply: oneshot::Sender<()>) {
        #[cfg(target_os = "macos")]
        self.give_listeners().await;
        self.draining = true;
        self.drain_reply = Some(reply);
        for session in self.sessions.values() {
            let _ = session.accept_stop.send(true);
            let _ = session.connection_stop.send(true);
        }
        while let Some(pending) = self.queue.pop_front() {
            let pending = self.take_pending(pending);
            let http_status = pending.seed.refusal_status(StatusCode::SERVICE_UNAVAILABLE);
            let draft = pending_audit_draft(
                &pending.seed,
                AuditStatus::Cancelled,
                Some(http_status),
                Some("gateway-draining"),
            );
            let recorded = self.record(draft).await;
            let _ = pending.reply.send(Err(if recorded {
                admission_error(
                    http_status,
                    "gateway is draining",
                    AuditStatus::Cancelled,
                    None,
                )
            } else {
                audit_unavailable(http_status)
            }));
        }
        while let Some(pending) = self.nx_queue.pop_front() {
            self.refuse_nx_pending(
                pending,
                NxRefusal {
                    status: AuditStatus::Cancelled,
                    classification: "gateway-draining",
                    detail: None,
                    message: "gateway is draining",
                },
            )
            .await;
        }
    }

    /// Ends a drain once nothing is in flight: every Nx backend it started is signalled `SIGTERM`
    /// and waited for within one reap bound, the sessions stop and the audit is flushed. A
    /// backend still running past the bound fails the drain naming its pid and state, and is
    /// left running: its stdin closes, which asks it to drain and exit, and a task collects it.
    async fn finish_drain(&mut self) -> Result<bool, GatewayError> {
        if !self.draining || self.global_active.total() != 0 {
            return Ok(false);
        }
        let mut signalled = Vec::new();
        for (_, state) in self.nx_backends.drain() {
            match state {
                NxBackendState::Starting { task } => task.abort(),
                NxBackendState::Ready {
                    process: Some(process),
                    ..
                } => {
                    if let Some(pid) = process.id() {
                        // The actor owns this child; SIGTERM lets its existing server drain.
                        let pid = libc::pid_t::try_from(pid).map_err(|_| {
                            std::io::Error::other("Nx cache child pid is out of range")
                        })?;
                        let result = unsafe { libc::kill(pid, libc::SIGTERM) };
                        if result != 0 {
                            return Err(std::io::Error::last_os_error().into());
                        }
                    }
                    signalled.push(process);
                }
                NxBackendState::Ready { process: None, .. }
                | NxBackendState::Failed { .. }
                | NxBackendState::Clearing => {}
            }
        }
        // One budget for all of them: they were signalled together, so they drain together, and
        // the drain stays inside launchd's exit timeout however many there are.
        let deadline = cowshed_os::deadline::start("drain nx cache backend", self.nx_backend_reap);
        let mut stuck = None;
        for mut process in signalled {
            if let Err(failure) = cowshed_os::deadline::reap_async(
                "nx cache backend",
                &mut process,
                &deadline,
                cowshed_os::deadline::Progress::Signalled {
                    signal: libc::SIGTERM,
                },
            )
            .await
            {
                cowshed_os::eprintln!("cowshed: {failure}");
                stuck.get_or_insert(failure);
                // Expiry ends the wait, never the backend: dropped, its `kill_on_drop` would kill it.
                // Its stdin closes, which asks it to drain and exit (`--exit-on-stdin-eof`).
                drop(process.stdin.take());
                cowshed_os::deadline::collect_later_async("nx cache backend", *process);
            }
        }
        let sessions = std::mem::take(&mut self.sessions);
        for (_, session) in sessions {
            session.stop().await;
        }
        self.audit.flush().await?;
        if let Some(error) = self.audit_failure.take() {
            return Err(GatewayError::Audit(error));
        }
        if let Some(failure) = stuck {
            return Err(GatewayError::NxBackendExit(failure));
        }
        if let Some(reply) = self.drain_reply.take() {
            let _ = reply.send(());
        }
        Ok(true)
    }

    async fn force_stop(&mut self) -> Result<(), GatewayError> {
        for (_, state) in self.nx_backends.drain() {
            if let NxBackendState::Starting { task } = state {
                task.abort();
            }
        }
        while let Some(pending) = self.nx_queue.pop_front() {
            self.take_nx_pending(pending);
        }
        let sessions = std::mem::take(&mut self.sessions);
        for (_, session) in sessions {
            session.stop().await;
        }
        while let Some(mut pending) = self.queue.pop_front() {
            if let Some(timer) = pending.timer.take() {
                timer.abort();
            }
            if let Some(cancellation) = pending.cancellation.take() {
                cancellation.abort();
            }
        }
        self.permits.clear();
        self.origins.clear();
        self.global_active = ActiveCounts::default();
        self.global_queued = 0;
        self.audit.flush().await?;
        if let Some(error) = self.audit_failure.take() {
            return Err(GatewayError::Audit(error));
        }
        Ok(())
    }
}

fn build_seed(
    workspace_id: &str,
    session: &SessionState,
    intent: &RequestIntent,
    nx_backend: Option<&NxCacheBackend>,
) -> Result<AdmissionSeed, (&'static str, Option<String>)> {
    let (
        target,
        mode,
        protocol,
        credential_allowed,
        private_network_authorized,
        upstream_path,
        host_service_bearer_file,
    ) = match &intent.target {
        RequestTarget::Generic(target) => {
            let grant = session
                .policy
                .authorize(target, &intent.method, &intent.path)
                .map_err(|denial| match denial {
                    PolicyDenial::InvalidPath => ("request path is ambiguous", None),
                    PolicyDenial::NotGranted { hint } => ("destination is not granted", Some(hint)),
                })?;
            let npm = if grant.mode == EgressMode::Intercept && intent.npm_mirror {
                session.policy.resolve_npm_registry(target, &intent.path)
            } else {
                None
            };
            (
                target.clone(),
                grant.mode,
                npm.as_ref().map(|_| MirrorProtocol::Npm),
                npm.as_ref()
                    .map_or(grant.mode == EgressMode::Intercept, |route| {
                        route.credentialed
                    }),
                grant.host.is_exact(),
                intent.path.clone(),
                None,
            )
        }
        RequestTarget::LocalNx => {
            let hash = crate::nx_cache::route_hash(&intent.path)
                .ok_or(("Nx cache path is invalid", None))?;
            let backend = nx_backend.ok_or(("project Nx cache backend is unavailable", None))?;
            if !crate::nx_cache::serves(&intent.method) {
                return Err(("Nx cache accepts only GET, HEAD and PUT", None));
            }
            (
                backend.target(),
                EgressMode::Intercept,
                None,
                false,
                true,
                format!("/v1/cache/{hash}"),
                None,
            )
        }
        RequestTarget::LocalSim => {
            if intent.method != Method::POST || intent.path != "/sim" {
                return Err(("simulator broker accepts only POST /sim", None));
            }
            (
                CanonicalTarget {
                    scheme: TargetScheme::Http,
                    host: CanonicalHost::Dns("simulator.local".to_owned()),
                    port: 80,
                },
                EgressMode::Intercept,
                None,
                false,
                false,
                intent.path.clone(),
                None,
            )
        }
        RequestTarget::LocalHostService => {
            let (route, upstream_path) = session
                .policy
                .resolve_host_service(&intent.path)
                .ok_or(("host service is not configured", None))?;
            (
                route.target.clone(),
                EgressMode::Intercept,
                None,
                false,
                true,
                upstream_path,
                route.bearer_token_file.clone(),
            )
        }
    };
    Ok(AdmissionSeed {
        workspace_id: workspace_id.to_owned(),
        repo_id: session.repo_id.clone(),
        revision: session.revision,
        endpoint: session.endpoint_label.clone(),
        generation: session.generation,
        target,
        mode,
        protocol,
        credential_allowed,
        private_network_authorized,
        nx: matches!(intent.target, RequestTarget::LocalNx),
        host_service: matches!(intent.target, RequestTarget::LocalHostService),
        host_service_bearer_file,
        audit_kind: match protocol {
            Some(MirrorProtocol::Npm) => AuditKind::Npm,
            None => intent.audit_kind,
        },
        method: intent.method.clone(),
        request_path: intent.path.clone(),
        upstream_path,
        trace_id: intent.trace_id.clone(),
    })
}

fn pending_audit_draft(
    seed: &AdmissionSeed,
    status: AuditStatus,
    http_status: Option<StatusCode>,
    classification: Option<&str>,
) -> AuditDraft {
    AuditDraft {
        workspace_id: seed.workspace_id.clone(),
        repo_id: seed.repo_id.clone(),
        revision: seed.revision,
        endpoint: seed.endpoint.clone(),
        kind: seed.audit_kind,
        host: Some(seed.target.authority()),
        method: Some(seed.method.to_string()),
        path: Some(seed.request_path.clone()),
        status,
        http_status: http_status.map(|status| status.as_u16()),
        bytes: 0,
        trace_id: seed.trace_id.clone(),
        span_id: 0,
        parent_span_id: None,
        upstream_span_id: None,
        tracestate: None,
        grant_hint: None,
        classification: classification.map(str::to_owned),
        mirror_cache_status: None,
    }
}

fn denial_draft(
    workspace_id: &str,
    session: &SessionState,
    intent: &RequestIntent,
    status: AuditStatus,
    http_status: StatusCode,
    hint: Option<String>,
) -> AuditDraft {
    let host = match &intent.target {
        RequestTarget::Generic(target) => Some(target.authority()),
        RequestTarget::LocalSim | RequestTarget::LocalNx | RequestTarget::LocalHostService => None,
    };
    AuditDraft {
        workspace_id: workspace_id.to_owned(),
        repo_id: session.repo_id.clone(),
        revision: session.revision,
        endpoint: session.endpoint_label.clone(),
        kind: intent.audit_kind,
        host,
        method: Some(intent.method.to_string()),
        path: Some(intent.path.clone()),
        status,
        http_status: Some(http_status.as_u16()),
        bytes: 0,
        trace_id: intent.trace_id.clone(),
        span_id: 0,
        parent_span_id: None,
        upstream_span_id: None,
        tracestate: None,
        grant_hint: hint,
        classification: None,
        mirror_cache_status: None,
    }
}

fn admission_error(
    status: StatusCode,
    message: &'static str,
    audit_status: AuditStatus,
    hint: Option<String>,
) -> AdmissionError {
    AdmissionError {
        status,
        message,
        hint,
        audit_status,
    }
}

/// The audit sink failed, so the gateway refuses without recording. `status` is the refused
/// request's route status (`RequestIntent::refusal_status`), so an Nx request still hears its
/// method's miss or not-stored answer.
fn audit_unavailable(status: StatusCode) -> AdmissionError {
    admission_error(
        status,
        "audit service is unavailable",
        AuditStatus::Failed,
        None,
    )
}

/// The workspace listeners the install restarting this host's gateway carried across the
/// restart, by address; empty when none was carried. A failed take is said and leaves every
/// session binding fresh, as before the handoff existed: `take` returns only once the install
/// has closed its copies, so no fresh bind meets them.
async fn take_carried_listeners(
    config: &GatewayConfig,
) -> HashMap<std::net::SocketAddr, Fenced<std::net::TcpListener>> {
    #[cfg(target_os = "macos")]
    if let Some(path) = config.listener_handoff.clone() {
        let taken = tokio::task::spawn_blocking(move || crate::listener_handoff::take(&path))
            .await
            .map_err(std::io::Error::other)
            .and_then(|taken| taken);
        let taken = match taken {
            Ok(taken) => taken,
            Err(error) => {
                cowshed_os::eprintln!(
                    "cowshed: could not take the workspace listeners the install carried; every \
                 session binds afresh: {error}"
                );
                return HashMap::new();
            }
        };
        let mut carried = HashMap::new();
        for (address, listener) in taken {
            // Already close-on-exec: the handoff received it under the fork lock.
            match listener.set_nonblocking(true) {
                Ok(()) => {
                    carried.insert(address, Fenced::new(listener));
                }
                Err(error) => cowshed_os::eprintln!(
                    "cowshed: the carried listener at {address} is closed, and its session binds \
                 afresh: {error}"
                ),
            }
        }
        if !carried.is_empty() {
            cowshed_os::eprintln!(
                "cowshed: took {} workspace listener(s) the install carried across the restart",
                carried.len()
            );
        }
        return carried;
    }
    let _ = config;
    HashMap::new()
}

/// Reuses a session's duplicated TCP listener descriptor across a same-endpoint rotation so the
/// kernel listen socket remains continuously bound while the old accept loop quiesces.
fn reuse_tcp_handoff(
    handoff: Fenced<std::os::fd::OwnedFd>,
) -> Option<Fenced<std::net::TcpListener>> {
    let Ok(listener) =
        handoff.try_map(|fd| Ok::<_, std::convert::Infallible>(std::net::TcpListener::from(fd)));
    match listener.set_nonblocking(true) {
        Ok(()) => Some(listener),
        Err(error) => {
            cowshed_os::eprintln!(
                "cowshed: could not reuse the TCP listener across rotation; binding afresh: {error}"
            );
            None
        }
    }
}

async fn bind_tcp(address: std::net::SocketAddr) -> std::io::Result<Fenced<std::net::TcpListener>> {
    tokio::task::spawn_blocking(move || {
        Fenced::create(|| {
            let listener = std::net::TcpListener::bind(address)?;
            listener.set_nonblocking(true)?;
            Ok(listener)
        })
    })
    .await
    .map_err(|error| std::io::Error::other(format!("tcp bind task failed: {error}")))?
}

async fn bind_unix(path: &Path) -> std::io::Result<Fenced<std::os::unix::net::UnixListener>> {
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        Fenced::create(|| {
            let listener = std::os::unix::net::UnixListener::bind(&path)?;
            listener.set_nonblocking(true)?;
            Ok(listener)
        })
    })
    .await
    .map_err(|error| std::io::Error::other(format!("unix bind task failed: {error}")))?
}

struct SharedListener<L>(Arc<Fenced<L>>);

impl<L: std::os::fd::AsRawFd> std::os::fd::AsRawFd for SharedListener<L> {
    fn as_raw_fd(&self) -> std::os::fd::RawFd {
        self.0.as_raw_fd()
    }
}

pub(crate) trait StdAccept: std::os::fd::AsRawFd + Send + Sync + 'static {
    type StdStream: Send + 'static;
    type AsyncStream;
    type Addr: Send + 'static;

    fn accept_std(&self) -> std::io::Result<(Self::StdStream, Self::Addr)>;
    fn set_nonblocking(stream: &Self::StdStream) -> std::io::Result<()>;
    fn into_async(stream: Self::StdStream) -> std::io::Result<Self::AsyncStream>;
}

impl StdAccept for std::net::TcpListener {
    type StdStream = std::net::TcpStream;
    type AsyncStream = tokio::net::TcpStream;
    type Addr = std::net::SocketAddr;

    fn accept_std(&self) -> std::io::Result<(Self::StdStream, Self::Addr)> {
        self.accept()
    }

    fn set_nonblocking(stream: &Self::StdStream) -> std::io::Result<()> {
        stream.set_nonblocking(true)
    }

    fn into_async(stream: Self::StdStream) -> std::io::Result<Self::AsyncStream> {
        tokio::net::TcpStream::from_std(stream)
    }
}

impl StdAccept for std::os::unix::net::UnixListener {
    type StdStream = std::os::unix::net::UnixStream;
    type AsyncStream = tokio::net::UnixStream;
    type Addr = std::os::unix::net::SocketAddr;

    fn accept_std(&self) -> std::io::Result<(Self::StdStream, Self::Addr)> {
        self.accept()
    }

    fn set_nonblocking(stream: &Self::StdStream) -> std::io::Result<()> {
        stream.set_nonblocking(true)
    }

    fn into_async(stream: Self::StdStream) -> std::io::Result<Self::AsyncStream> {
        tokio::net::UnixStream::from_std(stream)
    }
}

struct Accepted<L: StdAccept> {
    stream: L::StdStream,
    addr: L::Addr,
}

/// Keeps listener readiness on the runtime thread while running the `accept` syscall and its
/// close-on-exec marking under `fork_lock::create` on the blocking pool. Retaining the in-flight
/// `JoinHandle` across `tokio::select!` turns keeps [`Self::accept`] cancel-safe when another
/// select arm fires mid-accept.
pub(crate) struct AsyncAccept<L: StdAccept> {
    listener: tokio::io::unix::AsyncFd<SharedListener<L>>,
    pending: Option<JoinHandle<std::io::Result<Accepted<L>>>>,
}

impl<L: StdAccept> AsyncAccept<L> {
    pub(crate) fn new(listener: Fenced<L>) -> std::io::Result<Self> {
        Ok(Self {
            listener: tokio::io::unix::AsyncFd::with_interest(
                SharedListener(Arc::new(listener)),
                tokio::io::Interest::READABLE,
            )?,
            pending: None,
        })
    }

    pub(crate) async fn accept(&mut self) -> std::io::Result<(L::AsyncStream, L::Addr)> {
        loop {
            // Hold the readiness guard that motivated spawning `pending` across the blocking
            // accept (disjoint borrows of `self.listener` and `self.pending`). On WouldBlock,
            // clearing that guard only clears its pre-accept tick and preserves any newer
            // connection event the I/O driver recorded while the blocking accept ran.
            //
            // Cancellation safety: if `tokio::select!` cancels `accept` while `pending` is Some,
            // the prior call dropped its guard without clearing readiness. A re-entered `accept`
            // resumes that same `pending` task without taking a post-spawn guard (which could
            // carry a newer tick than `pending`'s syscall); if the resumed task returns
            // WouldBlock, readiness is left untouched so the next iteration gets `readable()` at
            // once with a fresh pre-accept guard and either accepts a waiting connection or clears
            // that guard on a genuine WouldBlock.
            let ready = if self.pending.is_none() {
                let guard = self.listener.readable().await?;
                let shared = Arc::clone(&self.listener.get_ref().0);
                self.pending = Some(tokio::task::spawn_blocking(move || {
                    let (stream, addr) = fork_lock::create(|| shared.accept_std())?;
                    L::set_nonblocking(&stream)?;
                    Ok(Accepted { stream, addr })
                }));
                Some(guard)
            } else {
                None
            };
            let outcome = self
                .pending
                .as_mut()
                .expect("pending accept task was installed")
                .await
                .map_err(|error| std::io::Error::other(format!("accept task failed: {error}")))?;
            self.pending = None;
            match outcome {
                Ok(Accepted { stream, addr }) => return Ok((L::into_async(stream)?, addr)),
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    if let Some(mut guard) = ready {
                        guard.clear_ready();
                    }
                }
                Err(error) => return Err(error),
            }
        }
    }
}

pub(crate) enum BoundListener {
    Tcp(Fenced<std::net::TcpListener>),
    Unix(Fenced<std::os::unix::net::UnixListener>),
}

async fn bind_endpoint(endpoint: &WorkspaceEndpoint) -> Result<BoundListener, GatewayError> {
    match endpoint {
        WorkspaceEndpoint::Tcp { address, .. } => Ok(BoundListener::Tcp(bind_tcp(*address).await?)),
        WorkspaceEndpoint::Unix(path) => Ok(BoundListener::Unix(
            bind_data_socket(path).await.map_err(|error| {
                std::io::Error::new(
                    error.kind(),
                    format!(
                        "cannot bind the workspace data socket {}: {error}",
                        path.display()
                    ),
                )
            })?,
        )),
    }
}

/// Bind a workspace's data socket for its owner alone, replacing a stale socket of the user's
/// at `path`.
async fn bind_data_socket(
    path: &Path,
) -> std::io::Result<Fenced<std::os::unix::net::UnixListener>> {
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        remove_stale_socket(&path)?;
        let listener = Fenced::create(|| {
            let listener = std::os::unix::net::UnixListener::bind(&path)?;
            listener.set_nonblocking(true)?;
            Ok(listener)
        })?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;
        }
        Ok(listener)
    })
    .await
    .map_err(|error| std::io::Error::other(format!("data socket bind task failed: {error}")))?
}

fn remove_stale_socket(path: &Path) -> Result<(), std::io::Error> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::{FileTypeExt as _, MetadataExt as _};

                if !metadata.file_type().is_socket()
                    || metadata.file_type().is_symlink()
                    || metadata.uid() != unsafe { libc::geteuid() }
                {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "workspace socket path is not an owned stale socket",
                    ));
                }
            }
            std::fs::remove_file(path)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

fn unlink_endpoint(endpoint: &WorkspaceEndpoint) {
    if let WorkspaceEndpoint::Unix(path) = endpoint {
        let _ = std::fs::remove_file(path);
    }
}

struct ControlRuntime {
    path: std::path::PathBuf,
    land_turns: crate::land_turn::LandTurns,
    stop: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
}

impl ControlRuntime {
    async fn start(
        path: &Path,
        authorized_uid: u32,
        services: crate::control::ControlServices,
        tcp: Option<&ControlTcpConfig>,
    ) -> Result<Self, GatewayError> {
        use std::os::unix::fs::{FileTypeExt as _, MetadataExt as _, PermissionsExt as _};

        let parent = path.parent().ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "control socket has no parent",
            )
        })?;
        let metadata = std::fs::symlink_metadata(parent)?;
        if !metadata.is_dir()
            || metadata.file_type().is_symlink()
            || metadata.uid() != authorized_uid
            || metadata.permissions().mode() & 0o022 != 0
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "control socket parent must be an owned, non-writable real directory",
            )
            .into());
        }
        match std::fs::symlink_metadata(path) {
            Ok(existing)
                if existing.file_type().is_socket() && existing.uid() == authorized_uid =>
            {
                std::fs::remove_file(path)?;
            }
            Ok(_) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "control socket path is not an owned Unix socket",
                )
                .into());
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let listener = bind_unix(path).await?;
        if let Err(error) = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)) {
            let _ = std::fs::remove_file(path);
            return Err(error.into());
        }
        let tcp_runtime = if let Some(tcp) = tcp {
            let credential =
                match crate::control::ControllerCredential::from_file(&tcp.credential_file) {
                    Ok(credential) => Arc::new(credential),
                    Err(error) => {
                        let _ = std::fs::remove_file(path);
                        return Err(GatewayError::Control(error));
                    }
                };
            let listener = match bind_tcp(tcp.address).await {
                Ok(listener) => listener,
                Err(error) => {
                    let _ = std::fs::remove_file(path);
                    return Err(error.into());
                }
            };
            Some((listener, credential))
        } else {
            None
        };

        // What a previous gateway left is read before this one serves, so none of this gateway's
        // own leases is among it; the detaches run on in the background (05_gateway.md, "RAM disks").
        drop(crate::ram_lease::sweep(
            services.ram_disks.clone(),
            &services.ram_leases,
        ));
        let capacity = 1024;
        let (stop, stopped) = watch::channel(false);
        let land_turns = services.land_turns.clone();
        let unix_services = services.clone();
        let unix_stopped = stopped.clone();
        let unix_task = tokio::spawn(async move {
            run_unix_control(
                listener,
                authorized_uid,
                capacity,
                unix_services,
                unix_stopped,
            )
            .await;
        });
        let mut tasks = vec![unix_task];
        if let Some((listener, credential)) = tcp_runtime {
            let tcp_task = tokio::spawn(async move {
                run_tcp_control(listener, credential, capacity, services, stopped).await;
            });
            tasks.push(tcp_task);
        }
        Ok(Self {
            path: path.to_path_buf(),
            land_turns,
            stop,
            tasks,
        })
    }

    /// Stop serving: freeze land turns and write any fenced handoff snapshot before ending control
    /// connections, then remove the socket.
    async fn stop(mut self) {
        if let Some(parent) = self.path.parent() {
            let handoff = parent.join(crate::land_turn::HANDOFF_FILE_NAME);
            if let Err(error) = self.land_turns.freeze_and_snapshot(handoff).await {
                cowshed_os::eprintln!(
                    "cowshed: land turns: could not write handoff snapshot during drain: {error}"
                );
            }
        }
        let _ = self.stop.send(true);
        for task in self.tasks.drain(..) {
            let _ = task.await;
        }
        let _ = std::fs::remove_file(self.path);
    }
}

async fn run_unix_control(
    listener: Fenced<std::os::unix::net::UnixListener>,
    authorized_uid: u32,
    capacity: usize,
    services: crate::control::ControlServices,
    mut stopped: watch::Receiver<bool>,
) {
    let mut listener = match AsyncAccept::new(listener) {
        Ok(listener) => listener,
        Err(error) => {
            cowshed_os::eprintln!(
                "cowshed: gateway control socket could not register for readiness: {error}"
            );
            return;
        }
    };
    let mut connections = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            result = listener.accept() => {
                let (stream, _) = match result {
                    Ok(accepted) => accepted,
                    Err(error) => {
                        cowshed_os::eprintln!("cowshed: gateway control socket stopped accepting: {error}");
                        break;
                    }
                };
                let credentials = match stream.peer_cred() {
                    Ok(credentials) => credentials,
                    Err(error) => {
                        cowshed_os::eprintln!("cowshed: gateway control connection dropped unanswered: its peer credentials could not be read: {error}");
                        continue;
                    }
                };
                if credentials.uid() != authorized_uid || connections.len() >= capacity {
                    cowshed_os::eprintln!(
                        "cowshed: gateway control connection dropped unanswered: uid {} (authorized {authorized_uid}), {} of {capacity} connections",
                        credentials.uid(),
                        connections.len()
                    );
                    continue;
                }
                let services = services.clone();
                connections.spawn(async move {
                    crate::control::serve_control_unix(stream, services).await;
                });
            }
            ended = connections.join_next(), if !connections.is_empty() => {
                if let Some(Err(error)) = ended {
                    cowshed_os::eprintln!("cowshed: gateway control connection task failed: {error}");
                }
            }
            changed = stopped.changed() => {
                if changed.is_err() || *stopped.borrow() {
                    let reason = if changed.is_err() { "shutdown sender dropped" } else { "shutdown requested" };
                    cowshed_os::eprintln!("cowshed: gateway control listener stopping: {reason}; closing {} connections", connections.len());
                    break;
                }
            }
        }
    }
    connections.abort_all();
    while connections.join_next().await.is_some() {}
}

async fn run_tcp_control(
    listener: Fenced<std::net::TcpListener>,
    credential: Arc<crate::control::ControllerCredential>,
    capacity: usize,
    services: crate::control::ControlServices,
    mut stopped: watch::Receiver<bool>,
) {
    let Ok(mut listener) = AsyncAccept::new(listener) else {
        return;
    };
    let mut connections = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            result = listener.accept() => {
                let Ok((stream, peer)) = result else { break };
                if peer.ip() != std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)
                    || connections.len() >= capacity
                {
                    continue;
                }
                let services = services.clone();
                let credential = Arc::clone(&credential);
                connections.spawn(async move {
                    crate::control::serve_control_tcp(stream, credential, services).await;
                });
            }
            _ = connections.join_next(), if !connections.is_empty() => {}
            changed = stopped.changed() => {
                if changed.is_err() || *stopped.borrow() { break; }
            }
        }
    }
    connections.abort_all();
    while connections.join_next().await.is_some() {}
}

#[derive(Debug, Error)]
pub enum GatewayError {
    #[error(transparent)]
    Config(#[from] ConfigError),
    #[error(transparent)]
    Cache(#[from] CacheError),
    #[error(transparent)]
    Tls(#[from] TlsError),
    #[error(transparent)]
    Audit(#[from] AuditError),
    #[error(transparent)]
    Connector(#[from] ConnectError),
    #[error(transparent)]
    Credential(#[from] CredentialError),
    #[error(transparent)]
    Control(#[from] ControlError),
    #[error(transparent)]
    RepoMirror(#[from] RepoMirrorError),
    #[error(transparent)]
    SimBroker(#[from] SimBrokerError),
    #[error("Nx cache backend refused: {0}")]
    NxBackend(String),
    #[error("Nx cache store not cleared: {0}")]
    NxCacheClear(#[from] NxCacheClearRefusal),
    /// An Nx backend the drain signalled did not exit within the reap bound (code `TIMEOUT`), or
    /// waiting for it failed: its op, pid and the state the kernel showed it in.
    #[error(transparent)]
    NxBackendExit(cowshed_os::deadline::ReapError),
    #[error("gateway session capacity is exhausted")]
    SessionCapacity,
    #[error("gateway I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("gateway is draining")]
    Draining,
    #[error("workspace session revision did not advance")]
    StaleRevision,
    #[error("workspace endpoint is already owned by another session")]
    EndpointInUse,
    #[error("workspace is not installed")]
    UnknownWorkspace,
    #[error("workspace revision fence mismatch: expected {expected}, current {actual}")]
    RevisionMismatch { expected: u64, actual: u64 },
    #[error("workspace session rotated")]
    SessionRotated,
    #[error("production gateway credentials are unsupported on this host platform")]
    UnsupportedProductionPlatform,
    #[error("gateway actor stopped")]
    Stopped,
    #[error("gateway task failed: {0}")]
    Task(String),
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(target_os = "macos")]
    use cowshed_os::test_backstop::AsyncChildBackstop as _;

    fn seed(method: Method, mode: EgressMode) -> AdmissionSeed {
        AdmissionSeed {
            workspace_id: "workspace".to_owned(),
            repo_id: "repo".to_owned(),
            revision: 1,
            endpoint: "endpoint".to_owned(),
            generation: 1,
            target: CanonicalTarget {
                scheme: TargetScheme::Https,
                host: CanonicalHost::Dns("registry.example.test".to_owned()),
                port: 443,
            },
            mode,
            protocol: None,
            credential_allowed: false,
            private_network_authorized: false,
            nx: false,
            host_service: false,
            host_service_bearer_file: None,
            audit_kind: AuditKind::Connect,
            method,
            request_path: "/".to_owned(),
            upstream_path: "/".to_owned(),
            trace_id: None,
        }
    }

    /// Charges `class` the way `Actor::activate` does, after checking it fits.
    fn admit(
        limits: &GatewayLimits,
        session: &mut ActiveCounts,
        global: &mut ActiveCounts,
        origin_active: &mut usize,
        class: &PermitClass,
    ) -> bool {
        if !pool_admits(limits, *session, *global, class, |_| *origin_active) {
            return false;
        }
        session.charge(class);
        global.charge(class);
        if let PermitClass::Request { .. } = class {
            *origin_active += 1;
        }
        true
    }

    #[test]
    fn only_intercepted_connect_is_a_tunnel() {
        let origin = seed(Method::GET, EgressMode::Intercept).target.origin();
        assert_eq!(
            seed(Method::CONNECT, EgressMode::Intercept).class(),
            PermitClass::InterceptTunnel
        );
        assert_eq!(
            seed(Method::CONNECT, EgressMode::Opaque).class(),
            PermitClass::Request {
                origin: origin.clone()
            }
        );
        assert_eq!(
            seed(Method::GET, EgressMode::Intercept).class(),
            PermitClass::Request { origin }
        );
    }

    #[test]
    fn origin_limit_of_intercept_tunnels_leaves_inner_requests_admissible() {
        let limits = GatewayLimits::default();
        let tunnel = seed(Method::CONNECT, EgressMode::Intercept).class();
        let request = seed(Method::GET, EgressMode::Intercept).class();
        let (mut session, mut global, mut origin_active) =
            (ActiveCounts::default(), ActiveCounts::default(), 0_usize);
        for _ in 0..limits.origin_active {
            assert!(admit(
                &limits,
                &mut session,
                &mut global,
                &mut origin_active,
                &tunnel
            ));
        }
        assert_eq!(origin_active, 0, "tunnels never hold an origin slot");
        for _ in 0..limits.origin_active {
            assert!(admit(
                &limits,
                &mut session,
                &mut global,
                &mut origin_active,
                &request
            ));
        }
        assert!(
            !admit(
                &limits,
                &mut session,
                &mut global,
                &mut origin_active,
                &request
            ),
            "requests stay origin-limited"
        );
        assert_eq!(session.total(), limits.origin_active * 2);
    }

    #[test]
    fn single_active_limit_admits_one_tunnel_and_its_inner_request() {
        let limits = GatewayLimits {
            workspace_active: 1,
            global_active: 1,
            origin_active: 1,
            ..GatewayLimits::default()
        };
        let tunnel = seed(Method::CONNECT, EgressMode::Intercept).class();
        let request = seed(Method::GET, EgressMode::Intercept).class();
        let opaque = seed(Method::CONNECT, EgressMode::Opaque).class();
        let (mut session, mut global, mut origin_active) =
            (ActiveCounts::default(), ActiveCounts::default(), 0_usize);
        assert!(admit(
            &limits,
            &mut session,
            &mut global,
            &mut origin_active,
            &tunnel
        ));
        assert!(!pool_admits(&limits, session, global, &tunnel, |_| 0));
        assert!(admit(
            &limits,
            &mut session,
            &mut global,
            &mut origin_active,
            &request
        ));
        assert!(!pool_admits(&limits, session, global, &request, |_| 0));
        assert!(!pool_admits(&limits, session, global, &opaque, |_| {
            origin_active
        }));
        session.release(&request);
        global.release(&request);
        origin_active -= 1;
        assert!(pool_admits(&limits, session, global, &request, |_| {
            origin_active
        }));
        assert!(!pool_admits(&limits, session, global, &tunnel, |_| 0));
    }

    /// A private directory under the system temporary root, removed when the guard drops.
    #[cfg(target_os = "macos")]
    struct TestRoot(std::path::PathBuf);

    #[cfg(target_os = "macos")]
    impl TestRoot {
        fn new(tag: &str) -> Self {
            use std::os::unix::fs::DirBuilderExt as _;
            static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
            let index = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "cowshed-actor-{tag}-{}-{index}",
                std::process::id()
            ));
            std::fs::DirBuilder::new()
                .mode(0o700)
                .recursive(true)
                .create(&path)
                .expect("create the actor fixture root");
            Self(path)
        }
    }

    #[cfg(target_os = "macos")]
    impl Drop for TestRoot {
        fn drop(&mut self) {
            if let Err(error) = std::fs::remove_dir_all(&self.0)
                && error.kind() != std::io::ErrorKind::NotFound
            {
                cowshed_os::eprintln!("remove actor fixture {}: {error}", self.0.display());
            }
        }
    }

    /// Records the actual actor audit events without changing its admission decisions.
    #[cfg(target_os = "macos")]
    #[derive(Default)]
    struct UnitAudit {
        events: std::sync::Mutex<Vec<crate::interfaces::AuditEvent>>,
    }

    #[cfg(target_os = "macos")]
    #[async_trait::async_trait]
    impl crate::interfaces::AuditSink for UnitAudit {
        async fn record(
            &self,
            event: crate::interfaces::AuditEvent,
        ) -> Result<(), crate::interfaces::AuditError> {
            self.events.lock().expect("unit audit").push(event);
            Ok(())
        }

        async fn flush(&self) -> Result<(), crate::interfaces::AuditError> {
            Ok(())
        }
    }

    /// The credential store for unit fixtures: every lookup finds no record.
    #[cfg(target_os = "macos")]
    struct NoCredentials;

    #[cfg(target_os = "macos")]
    #[async_trait::async_trait]
    impl crate::interfaces::CredentialProvider for NoCredentials {
        async fn lookup(
            &self,
            _query: &crate::interfaces::CredentialQuery,
        ) -> Result<Option<crate::interfaces::CredentialRecord>, crate::interfaces::CredentialError>
        {
            Ok(None)
        }
    }

    /// A self-signed CA for one fixture session, as the gateway's own tests make theirs.
    #[cfg(target_os = "macos")]
    fn fixture_ca() -> cowshed_gateway_types::WorkspaceCa {
        let key = rcgen::KeyPair::generate().expect("fixture CA key");
        let mut params = rcgen::CertificateParams::default();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "cowshed actor fixture CA");
        let certificate = params.self_signed(&key).expect("fixture CA certificate");
        cowshed_gateway_types::WorkspaceCa::new(certificate.pem(), key.serialize_pem())
            .expect("valid fixture CA")
    }

    /// The actor built the way `start_runtime` builds it, plus the brokers' tasks, which `finish`
    /// stops. The claimed loopback listeners are held until then, so no other claimant takes them.
    #[cfg(target_os = "macos")]
    struct TestActor {
        actor: Actor,
        audit: Arc<UnitAudit>,
        repo_task: JoinHandle<()>,
        sim_task: JoinHandle<()>,
        claims: Vec<Fenced<std::net::TcpListener>>,
    }

    #[cfg(target_os = "macos")]
    impl TestActor {
        async fn new(root: &TestRoot) -> Self {
            use std::os::unix::fs::DirBuilderExt as _;
            let mut config = GatewayConfig::default();
            config.mirror_cache = crate::config::MirrorCacheConfig::new(root.0.join("mirror"));
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(&config.mirror_cache.cache_root)
                .expect("create the private test mirror cache");
            config
                .validate()
                .expect("default test configuration is valid");
            let credentials: Arc<dyn crate::interfaces::CredentialProvider> =
                Arc::new(NoCredentials);
            let connector: Arc<dyn crate::interfaces::UpstreamConnector> = Arc::new(
                crate::interfaces::SystemConnector::new(
                    config.timeouts.connect,
                    config.timeouts.tls_handshake,
                )
                .expect("test connector"),
            );
            let audit = Arc::new(UnitAudit::default());
            let mirror_service = MirrorService::new(
                Cache::open(config.mirror_cache.cache_config())
                    .await
                    .expect("open the test mirror cache"),
            );
            let (completions, completion_receiver) =
                mpsc::channel(active_permit_capacity(&config.limits));
            let (cancellations, cancellation_receiver) = mpsc::channel(config.limits.global_queued);
            let (commands, receiver) = mpsc::channel(config.command_capacity.get());
            let handle = GatewayHandle {
                commands: commands.clone(),
            };
            let auditor: Arc<dyn BrokerAuditor> = Arc::new(handle.clone());
            let repo_transport: Arc<dyn RepoTransport> = Arc::new(Git2RepoTransport::new(
                config.git_helper_executable.clone(),
                Arc::clone(&connector),
                config.timeouts.connect,
                config.timeouts.response_headers,
            ));
            let (repo_mirror, repo_task) = RepoMirrorHandle::start(
                config.mirror_cache.cache_root.join("repo"),
                config.command_capacity.get(),
                Arc::clone(&credentials),
                repo_transport,
                Arc::clone(&auditor),
                config.timeouts.response_headers,
                config.timeouts.request_total,
            )
            .expect("start the test repo mirror");
            let (sim_broker, sim_task) = SimBrokerHandle::start(
                config.simulator_drop_root.clone(),
                config.command_capacity.get(),
                Arc::new(XcrunSimRunner),
                auditor,
            )
            .expect("start the test simulator broker");
            let actor = Actor::new(
                config,
                ActorChannels {
                    receiver,
                    commands,
                    completions,
                    completion_receiver,
                    cancellations,
                    cancellation_receiver,
                },
                credentials,
                connector,
                audit.clone(),
                mirror_service,
                BrokerHandles {
                    repo_mirror,
                    sim_broker,
                },
            );
            Self {
                actor,
                audit,
                repo_task,
                sim_task,
                claims: Vec::new(),
            }
        }

        /// Claims the adjacent service port first, then the session port in the same fork-lock
        /// creation step. The service claim reserves this candidate across installer processes,
        /// including the session port's release/rebind handoff, until its listener is quiesced.
        fn claim_ports(
            base: u16,
        ) -> std::io::Result<(Fenced<std::net::TcpListener>, Fenced<std::net::TcpListener>)>
        {
            fork_lock::create(|| {
                let loopback = std::net::Ipv4Addr::LOCALHOST;
                let service = std::net::TcpListener::bind((loopback, base + 1))?;
                let session = std::net::TcpListener::bind((loopback, base))?;
                Ok((session, service))
            })
            .map(|(session, service)| (Fenced::new(session), Fenced::new(service)))
        }

        /// Claims a two-port subblock for one installed session: inside the port block the workspace
        /// running the tests exported, or, outside a workspace, inside the fixture partition, which is a
        /// port block of its own, so a test never claims a port the host partition lends production's
        /// workspaces (specs/cowshed/08_testing.md, "Fixtures").
        fn claim_endpoint(&mut self) -> (Fenced<std::net::TcpListener>, u16) {
            use cowshed_gateway_types::{
                MACOS_FIXTURE_PORT_MIN, MACOS_FIXTURE_PORTS as FIXTURE_PORTS,
            };
            let (base, size) = match (
                std::env::var("COWSHED_PORT_BASE").ok(),
                std::env::var("COWSHED_PORT_BLOCK_SIZE").ok(),
            ) {
                (Some(base), Some(size)) => (
                    base.parse::<u16>().expect("COWSHED_PORT_BASE is a port"),
                    size.parse::<u16>()
                        .expect("COWSHED_PORT_BLOCK_SIZE is a size"),
                ),
                _ => (MACOS_FIXTURE_PORT_MIN, FIXTURE_PORTS),
            };
            assert!(size >= 4, "a port block needs room for a 2-port session");
            for offset in (2..size - 1).step_by(2) {
                let subblock = base + offset;
                match Self::claim_ports(subblock) {
                    Ok((session, service)) => {
                        self.claims.push(service);
                        return (session, 2);
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => {}
                    Err(error) => {
                        panic!("claim subblock {subblock}+2 of port block {base}+{size}: {error}")
                    }
                }
            }
            panic!("port block {base}+{size} has no free two-port subblock");
        }

        /// Installs one session through the actor's own install path, and returns its encoded token.
        async fn install(
            &mut self,
            workspace_id: &str,
            repo_id: &str,
            token_byte: u8,
            revision: u64,
        ) -> String {
            let (endpoint_claim, block_size) = self.claim_endpoint();
            let address = endpoint_claim
                .local_addr()
                .expect("claimed session address");
            let token = cowshed_gateway_types::WorkspaceToken::from_bytes([token_byte; 32]);
            let encoded = token.encode();
            let session = cowshed_gateway_types::WorkspaceSession {
                workspace_id: workspace_id.to_owned(),
                repo_id: repo_id.to_owned(),
                revision,
                endpoint: cowshed_gateway_types::WorkspaceEndpoint::Tcp {
                    address,
                    block_size,
                },
                token,
                ca: fixture_ca(),
                policy: cowshed_gateway_types::WorkspacePolicy::default(),
            };
            drop(endpoint_claim);
            self.actor.install(session).await.unwrap_or_else(|error| {
                panic!(
                    "install fixture {workspace_id} at {address}: {error:?}; installed={:?}",
                    self.actor.status().sessions
                )
            });
            encoded
        }

        /// Stops both brokers, waits for their tasks, and releases the claimed endpoints.
        async fn finish(mut self) {
            for state in self.actor.nx_backends.values_mut() {
                match state {
                    NxBackendState::Starting { task } => task.abort(),
                    NxBackendState::Ready {
                        process: Some(process),
                        ..
                    } => {
                        if process.try_wait().expect("fixture child status").is_none() {
                            process.start_kill().expect("kill fixture child");
                            process.wait_bounded().await.expect("reap fixture child");
                        }
                    }
                    NxBackendState::Ready { process: None, .. }
                    | NxBackendState::Failed { .. }
                    | NxBackendState::Clearing => {}
                }
            }
            for session in self.actor.sessions.values_mut() {
                session.quiesce().await;
            }
            self.actor.repo_mirror.shutdown().await;
            self.actor.sim_broker.shutdown().await;
            let _ = self.repo_task.await;
            let _ = self.sim_task.await;
            self.claims.clear();
        }
    }

    /// An Nx request intent for one hash.
    #[cfg(target_os = "macos")]
    fn nx_intent(method: Method, path: &str) -> RequestIntent {
        RequestIntent {
            target: RequestTarget::LocalNx,
            method,
            path: path.to_owned(),
            audit_kind: AuditKind::Http,
            trace_id: None,
            npm_mirror: false,
        }
    }

    #[cfg(target_os = "macos")]
    fn unit_backend(repo_id: &str) -> NxCacheBackend {
        NxCacheBackend {
            repo_id: repo_id.to_owned(),
            address: std::net::SocketAddr::from(([127, 0, 0, 1], 9)),
            reclaimed_staging_files: 3,
        }
    }

    #[cfg(target_os = "macos")]
    fn unit_starting(actor: &mut Actor, repo_id: &str) {
        actor.nx_backends.insert(
            repo_id.to_owned(),
            NxBackendState::Starting {
                task: tokio::spawn(async {}),
            },
        );
    }

    #[cfg(target_os = "macos")]
    async fn unit_child() -> tokio::process::Child {
        use cowshed_os::fork_lock::Spawn as _;
        tokio::process::Command::new("/bin/cat")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::null())
            .kill_on_drop(true)
            .spawn_locked()
            .expect("start the fixture child")
    }

    #[cfg(target_os = "macos")]
    async fn unit_queued_get(
        fixture: &mut TestActor,
        workspace: &str,
        token: String,
    ) -> (
        oneshot::Receiver<Result<Admission, AdmissionError>>,
        oneshot::Sender<()>,
    ) {
        let (reply, receive) = oneshot::channel();
        let (cancel, cancelled) = oneshot::channel();
        fixture
            .actor
            .admit(
                workspace.to_owned(),
                Authentication::Bearer(Some(token)),
                nx_intent(Method::GET, "/nx/v1/cache/42"),
                reply,
                cancelled,
            )
            .await;
        (receive, cancel)
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn nx_ready_resumes_a_queued_authenticated_get() {
        let root = TestRoot::new("ready-resume");
        let mut fixture = TestActor::new(&root).await;
        let token = fixture.install("nx-ready", "owner/nx-ready", 91, 1).await;
        unit_starting(&mut fixture.actor, "owner/nx-ready");
        let (mut receive, _cancel) = unit_queued_get(&mut fixture, "nx-ready", token).await;
        assert!(matches!(
            receive.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        fixture
            .actor
            .nx_backend_started(
                "owner/nx-ready".to_owned(),
                Ok((unit_backend("owner/nx-ready"), unit_child().await)),
            )
            .await;
        let admission = receive
            .try_recv()
            .expect("Ready answers immediately")
            .expect("the authenticated GET activates");
        assert_eq!(admission.upstream_path, "/v1/cache/42");
        assert!(admission.nx);
        assert_eq!(fixture.actor.nx_queue.len(), 0);
        assert_eq!(fixture.actor.global_queued, 0);
        assert_eq!(fixture.actor.sessions["nx-ready"].queued, 0);
        assert_eq!(fixture.actor.global_active.requests, 1);
        fixture.actor.complete(admission.permit_id);
        drop(admission);
        fixture.finish().await;
    }

    /// The Nx route takes no credential (05_gateway.md "`/nx/v1/cache/{hash}`"): the selected
    /// endpoint names the workspace, so a PUT that presents nothing reaches its project's backend.
    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn nx_put_without_a_credential_reaches_the_backend() {
        let root = TestRoot::new("put-open");
        let mut fixture = TestActor::new(&root).await;
        fixture.install("nx-put", "owner/nx-put", 92, 1).await;
        unit_ready(&mut fixture.actor, "owner/nx-put");
        let (reply, mut receive) = oneshot::channel();
        let (_cancel, cancelled) = oneshot::channel();
        fixture
            .actor
            .admit(
                "nx-put".to_owned(),
                Authentication::Bearer(None),
                nx_intent(Method::PUT, "/nx/v1/cache/42"),
                reply,
                cancelled,
            )
            .await;
        let admission = receive
            .try_recv()
            .expect("a Ready backend answers at once")
            .expect("an uncredentialed PUT activates");
        assert_eq!(admission.method, Method::PUT);
        assert_eq!(admission.upstream_path, "/v1/cache/42");
        assert!(admission.nx);
        fixture.actor.complete(admission.permit_id);
        drop(admission);
        fixture.finish().await;
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn nx_exited_child_restarts_and_queues_in_the_same_admission() {
        let root = TestRoot::new("exit-restart");
        let mut fixture = TestActor::new(&root).await;
        let token = fixture.install("nx-exit", "owner/nx-exit", 94, 1).await;
        let mut child = unit_child().await;
        child.start_kill().expect("kill fixture child");
        child.wait_bounded().await.expect("reap fixture child");
        fixture.actor.nx_backends.insert(
            "owner/nx-exit".to_owned(),
            NxBackendState::Ready {
                backend: unit_backend("owner/nx-exit"),
                process: Some(Box::new(child)),
            },
        );
        fixture.actor.config.nx_cache = Some(crate::nx_cache::NxCacheServiceConfig {
            script: root.0.join("unavailable-server"),
            path: std::ffi::OsString::new(),
            directory: root.0.join("nx"),
            max_bytes: 1024,
            cap_bytes: 4096,
        });
        let (mut receive, _cancel) = unit_queued_get(&mut fixture, "nx-exit", token).await;
        assert!(matches!(
            fixture.actor.nx_backends.get("owner/nx-exit"),
            Some(NxBackendState::Starting { .. })
        ));
        assert_eq!(fixture.actor.nx_queue.len(), 1);
        assert_eq!(fixture.actor.global_queued, 1);
        assert!(
            matches!(receive.try_recv(), Err(oneshot::error::TryRecvError::Empty)),
            "the exiting child's request must wait for its replacement, not be refused"
        );
        fixture.finish().await;
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn nx_failed_start_enforces_the_configured_cooldown() {
        let root = TestRoot::new("cooldown");
        let mut fixture = TestActor::new(&root).await;
        unit_starting(&mut fixture.actor, "owner/nx-cooldown");
        let before = std::time::Instant::now();
        fixture
            .actor
            .nx_backend_started(
                "owner/nx-cooldown".to_owned(),
                Err("failed start".to_owned()),
            )
            .await;
        let Some(NxBackendState::Failed { retry_after, .. }) =
            fixture.actor.nx_backends.get("owner/nx-cooldown")
        else {
            panic!("failure must be retained")
        };
        assert!(*retry_after >= before + fixture.actor.config.timeouts.connect);
        assert!(matches!(
            fixture.actor.nx_admission("owner/nx-cooldown").await,
            NxAdmission::Unavailable(_)
        ));
        assert!(matches!(
            fixture.actor.nx_backends.get("owner/nx-cooldown"),
            Some(NxBackendState::Failed { .. })
        ));
        fixture.finish().await;
    }

    #[tokio::test]
    async fn nx_start_supervisor_abort_drops_its_owned_worker() {
        let (held, closed) = oneshot::channel::<()>();
        let worker = tokio::spawn(async move {
            let _held = held;
            std::future::pending::<Result<(NxCacheBackend, tokio::process::Child), String>>().await
        });
        let (commands, _receive) = mpsc::channel(1);
        let task = supervise_nx_start("owner/nx-abort".to_owned(), commands, worker);
        // Abort before the reporting task's first poll as well as before readiness.
        task.abort();
        assert!(
            task.await
                .expect_err("the supervisor is cancelled")
                .is_cancelled()
        );
        assert!(
            closed.await.is_err(),
            "aborting the supervisor must abort its worker"
        );
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn nx_start_worker_panic_is_reported_and_enters_cooldown() {
        let root = TestRoot::new("start-panic");
        let mut fixture = TestActor::new(&root).await;
        let worker = tokio::spawn(async { panic!("planted startup panic") });
        let task = supervise_nx_start(
            "owner/nx-panic".to_owned(),
            fixture.actor.commands.clone(),
            worker,
        );
        fixture.actor.nx_backends.insert(
            "owner/nx-panic".to_owned(),
            NxBackendState::Starting { task },
        );
        let command = fixture
            .actor
            .receiver
            .recv()
            .await
            .expect("completion command");
        let Command::NxBackendStarted { repo_id, result } = command else {
            panic!("expected startup completion")
        };
        assert!(
            result
                .as_ref()
                .expect_err("panic is a failure")
                .contains("planted startup panic")
        );
        fixture.actor.nx_backend_started(repo_id, result).await;
        assert!(matches!(
            fixture.actor.nx_admission("owner/nx-panic").await,
            NxAdmission::Unavailable(_)
        ));
        fixture.finish().await;
    }

    /// 05_gateway.md "Deadlines": the drain waits for an Nx backend it signalled within the reap
    /// bound. A backend that ignores `SIGTERM` fails the drain naming its pid at that bound, the
    /// actor turns again, so it is never parked past launchd's exit timeout, and the backend is
    /// left running. Paused time: the stand-in never exits, so nothing real ends the wait before
    /// its bound, and the drain's deadline runs on tokio's clock, so the wait lasts the injected
    /// bound exactly. A drain parked on the backend is a hang the no-progress bound names.
    #[cfg(target_os = "macos")]
    #[tokio::test(start_paused = true)]
    async fn drain_names_an_nx_backend_that_ignores_sigterm() {
        use cowshed_os::deadline::{Bound, LatencyClass, Progress, ReapError};
        use cowshed_os::fork_lock::Spawn as _;
        use tokio::io::AsyncBufReadExt as _;
        let root = TestRoot::new("drain-stuck");
        let mut fixture = TestActor::new(&root).await;
        let mut process = tokio::process::Command::new("/bin/sh")
            .args([
                "-c",
                "trap '' TERM; echo trapped; while :; do sleep 1; done",
            ])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true)
            .spawn_locked()
            .expect("start the backend that ignores SIGTERM");
        // Signalled before its trap is set, the shell would end on SIGTERM, as a backend does.
        let mut trapped = String::new();
        tokio::io::BufReader::new(process.stdout.take().expect("the stand-in's stdout"))
            .read_line(&mut trapped)
            .await
            .expect("read the stand-in's trap line");
        assert_eq!(trapped, "trapped\n");
        let pid = process.id().expect("the stand-in's pid");
        fixture.actor.nx_backends.insert(
            "owner/nx-stuck".to_owned(),
            NxBackendState::Ready {
                backend: unit_backend("owner/nx-stuck"),
                process: Some(Box::new(process)),
            },
        );
        let bound = Duration::from_millis(500);
        fixture.actor.nx_backend_reap = Bound::new(LatencyClass::Reap, bound);
        fixture.actor.draining = true;
        let started = tokio::time::Instant::now();
        let drained = fixture.actor.finish_drain().await;
        let waited = started.elapsed();
        let Err(GatewayError::NxBackendExit(ReapError::Expired(expired))) = &drained else {
            panic!("the drain fails with the backend's reap expiry: {drained:?}");
        };
        assert_eq!(expired.op, "drain nx cache backend");
        assert_eq!(expired.peer.role, "nx cache backend");
        assert_eq!(expired.peer.pid, pid);
        assert_eq!(expired.bound, bound);
        assert_eq!(
            expired.last,
            Progress::Signalled {
                signal: libc::SIGTERM
            }
        );
        assert_eq!(
            waited, bound,
            "the drain gives up at its bound, neither before nor after it"
        );
        let said = drained.expect_err("matched above").to_string();
        assert!(said.contains(&format!("pid {pid}")), "{said}");
        assert!(fixture.actor.nx_backends.is_empty());
        let pid = libc::pid_t::try_from(pid).expect("a pid_t");
        let state = procinfo::run_state(pid);
        assert!(
            matches!(
                state,
                procinfo::RunState::Running
                    | procinfo::RunState::Sleeping
                    | procinfo::RunState::Uninterruptible
            ),
            "the expiry leaves the backend running: {state}"
        );
        // SAFETY: `pid` is this test's own stand-in, still unreaped (its collector holds it).
        assert_eq!(
            unsafe { libc::kill(pid, libc::SIGKILL) },
            0,
            "kill the stand-in"
        );
        fixture.finish().await;
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn nx_managed_child_cannot_be_replaced_by_configuration() {
        let root = TestRoot::new("managed-config");
        let mut fixture = TestActor::new(&root).await;
        fixture.actor.nx_backends.insert(
            "owner/nx-managed".to_owned(),
            NxBackendState::Ready {
                backend: unit_backend("owner/nx-managed"),
                process: Some(Box::new(unit_child().await)),
            },
        );
        let mut replacement = unit_backend("owner/nx-managed");
        replacement.address.set_port(10);
        assert!(fixture.actor.configure_nx_cache(replacement).is_err());
        assert_eq!(
            fixture
                .actor
                .nx_backend("owner/nx-managed")
                .expect("managed backend")
                .address
                .port(),
            9
        );
        fixture.finish().await;
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn nx_unsupported_methods_never_start_a_backend() {
        let root = TestRoot::new("method-order");
        let mut fixture = TestActor::new(&root).await;
        let token = fixture.install("nx-method", "owner/nx-method", 95, 1).await;
        for method in [Method::POST, Method::DELETE, Method::PATCH] {
            let (reply, mut receive) = oneshot::channel();
            let (_cancel, cancelled) = oneshot::channel();
            fixture
                .actor
                .admit(
                    "nx-method".to_owned(),
                    Authentication::Bearer(Some(token.clone())),
                    nx_intent(method, "/nx/v1/cache/42"),
                    reply,
                    cancelled,
                )
                .await;
            let error = receive
                .try_recv()
                .expect("method refusal is immediate")
                .err()
                .expect("unsupported method");
            assert_eq!(error.status, StatusCode::FORBIDDEN);
            assert_eq!(error.audit_status, AuditStatus::Denied);
            assert!(fixture.actor.nx_backends.is_empty());
            assert!(fixture.actor.nx_queue.is_empty());
        }
        fixture.finish().await;
    }

    /// Stock Nx 24.0.3 reads every GET status but 200/404 as a fatal misconfiguration and retries
    /// no GET, so a full queue answers its method's miss/refusal whether the backend is starting
    /// or Ready: a 429 here ends the caller's whole run.
    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn nx_queue_capacity_is_a_cache_miss_not_429() {
        let root = TestRoot::new("queue-capacity");
        let mut fixture = TestActor::new(&root).await;
        for (index, ready) in [false, true].into_iter().enumerate() {
            let workspace = format!("nx-limited-{index}");
            let repo = format!("owner/nx-limited-{index}");
            let token = fixture
                .install(&workspace, &repo, 96 + index as u8, 1)
                .await;
            if ready {
                unit_ready(&mut fixture.actor, &repo);
            } else {
                unit_starting(&mut fixture.actor, &repo);
            }
            // The backend's origin pool and the global queue are both full: a Ready request can
            // neither activate nor wait.
            let origin = (workspace.clone(), unit_backend(&repo).target().origin());
            let origin_active = fixture.actor.config.limits.origin_active;
            fixture.actor.origins.insert(origin.clone(), origin_active);
            fixture.actor.global_queued = fixture.actor.config.limits.global_queued;
            let (mut receive, _cancel) = unit_queued_get(&mut fixture, &workspace, token).await;
            let error = receive
                .try_recv()
                .expect("capacity refusal is immediate")
                .err()
                .expect("queue capacity");
            assert_eq!(error.status, StatusCode::NOT_FOUND, "ready={ready}");
            assert_eq!(error.audit_status, AuditStatus::Limited);
            assert!(fixture.actor.nx_queue.is_empty());
            assert!(fixture.actor.queue.is_empty());
            assert!(unit_audited(
                &fixture,
                &workspace,
                404,
                AuditStatus::Limited,
                "nx-queue-limited"
            ));
            let (reply, mut receive) = oneshot::channel();
            let (_cancel, cancelled) = oneshot::channel();
            fixture
                .actor
                .admit(
                    workspace.clone(),
                    Authentication::Bearer(None),
                    nx_intent(Method::PUT, "/nx/v1/cache/42"),
                    reply,
                    cancelled,
                )
                .await;
            let error = receive
                .try_recv()
                .expect("PUT capacity refusal")
                .err()
                .expect("capacity is bounded");
            assert_eq!(error.status, StatusCode::FORBIDDEN, "ready={ready}");
            assert_eq!(error.audit_status, AuditStatus::Limited);
            assert!(unit_audited(
                &fixture,
                &workspace,
                403,
                AuditStatus::Limited,
                "nx-queue-limited"
            ));
            fixture.actor.global_queued = 0;
            fixture.actor.origins.remove(&origin);
        }
        fixture.finish().await;
    }

    /// A Ready backend's request that waits out its queue deadline is a miss, not a 504 the
    /// stock client cannot survive; the startup queue already answers its deadline this way.
    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn nx_ready_queue_deadline_is_a_cache_miss_not_504() {
        let root = TestRoot::new("ready-deadline");
        let mut fixture = TestActor::new(&root).await;
        let token = fixture
            .install("nx-deadline", "owner/nx-deadline", 98, 1)
            .await;
        unit_ready(&mut fixture.actor, "owner/nx-deadline");
        let origin = unit_backend("owner/nx-deadline").target().origin();
        let origin_active = fixture.actor.config.limits.origin_active;
        fixture
            .actor
            .origins
            .insert(("nx-deadline".to_owned(), origin.clone()), origin_active);
        let (mut receive, _cancel) = unit_queued_get(&mut fixture, "nx-deadline", token).await;
        assert!(matches!(
            receive.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        let queue_id = fixture.actor.queue.front().expect("queued Nx GET").queue_id;
        fixture.actor.expire_queued(queue_id).await;
        let error = receive
            .try_recv()
            .expect("deadline refusal")
            .err()
            .expect("queue deadline");
        assert_eq!(error.status, StatusCode::NOT_FOUND);
        assert_eq!(error.audit_status, AuditStatus::TimedOut);
        assert!(unit_audited(
            &fixture,
            "nx-deadline",
            404,
            AuditStatus::TimedOut,
            "queue-timeout"
        ));
        assert!(fixture.actor.queue.is_empty());
        assert_eq!(fixture.actor.global_queued, 0);
        assert_eq!(fixture.actor.sessions["nx-deadline"].queued, 0);
        fixture
            .actor
            .origins
            .remove(&("nx-deadline".to_owned(), origin));
        fixture.finish().await;
    }

    /// The Nx cache never blocks a build (05_gateway.md): a draining gateway answers a queued or
    /// fresh Nx request with its method's miss or not-stored answer, never a 503 the stock client
    /// would turn into a failed task.
    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn nx_refusals_while_draining_are_a_miss_or_not_stored() {
        let root = TestRoot::new("nx-draining");
        let mut fixture = TestActor::new(&root).await;
        let token = fixture
            .install("nx-draining", "owner/nx-draining", 99, 1)
            .await;
        unit_ready(&mut fixture.actor, "owner/nx-draining");
        let origin = (
            "nx-draining".to_owned(),
            unit_backend("owner/nx-draining").target().origin(),
        );
        let origin_active = fixture.actor.config.limits.origin_active;
        fixture.actor.origins.insert(origin.clone(), origin_active);
        let (mut queued, _cancel) =
            unit_queued_get(&mut fixture, "nx-draining", token.clone()).await;
        let (drained, _drained) = oneshot::channel();
        fixture.actor.begin_drain(drained).await;
        let error = queued
            .try_recv()
            .expect("drain refuses the queued GET")
            .err()
            .expect("a draining gateway admits nothing");
        assert_eq!(error.status, StatusCode::NOT_FOUND);
        assert!(unit_audited(
            &fixture,
            "nx-draining",
            404,
            AuditStatus::Cancelled,
            "gateway-draining"
        ));
        for (method, status) in [
            (Method::GET, StatusCode::NOT_FOUND),
            (Method::HEAD, StatusCode::NOT_FOUND),
            (Method::PUT, StatusCode::FORBIDDEN),
        ] {
            let (reply, mut receive) = oneshot::channel();
            let (_cancel, cancelled) = oneshot::channel();
            fixture
                .actor
                .admit(
                    "nx-draining".to_owned(),
                    Authentication::Bearer(Some(token.clone())),
                    nx_intent(method.clone(), "/nx/v1/cache/42"),
                    reply,
                    cancelled,
                )
                .await;
            let error = receive
                .try_recv()
                .expect("draining refusal is immediate")
                .err()
                .expect("a draining gateway admits nothing");
            assert_eq!(error.status, status, "{method}");
        }
        fixture.actor.origins.remove(&origin);
        fixture.finish().await;
    }

    /// A failed audit sink closes the gateway, and a queued Nx request still hears its method's
    /// miss rather than a 503.
    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn nx_requests_refused_by_a_failed_audit_are_a_miss() {
        let root = TestRoot::new("nx-audit-failed");
        let mut fixture = TestActor::new(&root).await;
        let ready_token = fixture
            .install("nx-audit-ready", "owner/nx-audit-ready", 100, 1)
            .await;
        let starting_token = fixture
            .install("nx-audit-starting", "owner/nx-audit-starting", 101, 1)
            .await;
        unit_ready(&mut fixture.actor, "owner/nx-audit-ready");
        unit_starting(&mut fixture.actor, "owner/nx-audit-starting");
        let origin = (
            "nx-audit-ready".to_owned(),
            unit_backend("owner/nx-audit-ready").target().origin(),
        );
        let origin_active = fixture.actor.config.limits.origin_active;
        fixture.actor.origins.insert(origin.clone(), origin_active);
        let (mut ready, _ready_cancel) =
            unit_queued_get(&mut fixture, "nx-audit-ready", ready_token).await;
        let (mut starting, _starting_cancel) =
            unit_queued_get(&mut fixture, "nx-audit-starting", starting_token).await;
        fixture
            .actor
            .fail_closed(AuditError("unit audit sink failed".to_owned()));
        for receive in [&mut ready, &mut starting] {
            let error = receive
                .try_recv()
                .expect("a failed audit refuses every queued request")
                .err()
                .expect("nothing is admitted unaudited");
            assert_eq!(error.status, StatusCode::NOT_FOUND);
            assert_eq!(error.audit_status, AuditStatus::Failed);
        }
        fixture.actor.origins.remove(&origin);
        fixture.finish().await;
    }

    #[cfg(target_os = "macos")]
    fn unit_ready(actor: &mut Actor, repo_id: &str) {
        actor.nx_backends.insert(
            repo_id.to_owned(),
            NxBackendState::Ready {
                backend: unit_backend(repo_id),
                process: None,
            },
        );
    }

    /// Whether the audit trail holds one refusal of this workspace with exactly this outcome.
    #[cfg(target_os = "macos")]
    fn unit_audited(
        fixture: &TestActor,
        workspace: &str,
        http_status: u16,
        status: AuditStatus,
        classification: &str,
    ) -> bool {
        fixture
            .audit
            .events
            .lock()
            .expect("unit audit")
            .iter()
            .any(|event| {
                event.workspace_id == workspace
                    && event.http_status == Some(http_status)
                    && event.status == status
                    && event.classification.as_deref() == Some(classification)
            })
    }

    /// A failed single-flight start refuses only its own waiters. Another project's authenticated
    /// GET stays queued through that failure, then activates when its own backend becomes Ready.
    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn nx_single_flight_shares_one_start_and_leaves_other_repos_responsive() {
        let root = TestRoot::new("single-flight");
        let mut fixture = TestActor::new(&root).await;
        let encoded = fixture.install("nx-unit-a", "owner/nx-unit", 91, 1).await;
        let other_encoded = fixture
            .install("nx-unit-other", "owner/nx-other", 92, 1)
            .await;
        let actor = &mut fixture.actor;

        // The one start in flight, held by a task that finishes only when released.
        let (release, gate) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let _ = gate.await;
        });
        actor.nx_backends.insert(
            "owner/nx-unit".to_owned(),
            NxBackendState::Starting { task },
        );

        unit_starting(actor, "owner/nx-other");
        let (other_reply, mut other_receive) = oneshot::channel();
        let (_other_cancel, other_cancelled) = oneshot::channel();
        actor
            .admit(
                "nx-unit-other".to_owned(),
                Authentication::Bearer(Some(other_encoded)),
                nx_intent(Method::GET, "/nx/v1/cache/44"),
                other_reply,
                other_cancelled,
            )
            .await;

        let mut receivers = Vec::new();
        let mut cancels = Vec::new();
        for hash in ["42", "43"] {
            let (reply, receive) = tokio::sync::oneshot::channel();
            let (cancel, cancelled) = tokio::sync::oneshot::channel::<()>();
            actor
                .admit(
                    "nx-unit-a".to_owned(),
                    Authentication::Bearer(Some(encoded.clone())),
                    nx_intent(Method::GET, &format!("/nx/v1/cache/{hash}")),
                    reply,
                    cancelled,
                )
                .await;
            receivers.push(receive);
            cancels.push(cancel);
        }
        // Two same-repo requests share one start; the other project's start and charge are separate.
        assert_eq!(actor.nx_queue.len(), 3);
        assert_eq!(actor.global_queued, 3);
        assert_eq!(actor.sessions["nx-unit-a"].queued, 2);
        assert!(matches!(
            actor.nx_backends.get("owner/nx-unit"),
            Some(NxBackendState::Starting { .. })
        ));

        // Release the start's completion: it fails, and every waiter is refused once as an outage.
        let _ = release.send(());
        actor
            .nx_backend_started(
                "owner/nx-unit".to_owned(),
                Err("unit start failure".to_owned()),
            )
            .await;
        for receive in receivers {
            let refused = receive.await.expect("each waiter is answered");
            let error = refused.err().expect("a failed start refuses the waiter");
            assert_eq!(error.status, StatusCode::NOT_FOUND);
            assert_eq!(error.audit_status, AuditStatus::Failed);
        }
        assert!(matches!(
            other_receive.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert_eq!(actor.nx_queue.len(), 1);
        assert_eq!(actor.global_queued, 1);
        assert_eq!(actor.sessions["nx-unit-a"].queued, 0);
        assert_eq!(actor.sessions["nx-unit-other"].queued, 1);
        actor
            .nx_backend_started(
                "owner/nx-other".to_owned(),
                Ok((unit_backend("owner/nx-other"), unit_child().await)),
            )
            .await;
        let other = other_receive
            .try_recv()
            .expect("the other project's Ready transition answers its waiter")
            .expect("the other project's authenticated GET activates");
        assert_eq!(other.upstream_path, "/v1/cache/44");
        assert!(other.nx);
        assert_eq!(actor.nx_queue.len(), 0);
        assert_eq!(actor.global_queued, 0);
        assert_eq!(actor.sessions["nx-unit-other"].queued, 0);
        actor.complete(other.permit_id);
        drop(other);
        drop(cancels);
        fixture.finish().await;
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn nx_ready_resumes_only_its_project_waiters() {
        let root = TestRoot::new("ready-isolation");
        let mut fixture = TestActor::new(&root).await;
        let first_token = fixture.install("nx-first", "owner/nx-first", 91, 1).await;
        let other_token = fixture.install("nx-other", "owner/nx-other", 92, 1).await;
        unit_starting(&mut fixture.actor, "owner/nx-first");
        unit_starting(&mut fixture.actor, "owner/nx-other");
        let (mut first_receive, _first_cancel) =
            unit_queued_get(&mut fixture, "nx-first", first_token).await;
        let (mut other_receive, _other_cancel) =
            unit_queued_get(&mut fixture, "nx-other", other_token).await;
        fixture
            .actor
            .nx_backend_started(
                "owner/nx-first".to_owned(),
                Ok((unit_backend("owner/nx-first"), unit_child().await)),
            )
            .await;
        let first = first_receive
            .try_recv()
            .expect("Ready answers its own project")
            .expect("the first project's authenticated GET activates");
        assert!(matches!(
            other_receive.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert_eq!(fixture.actor.nx_queue.len(), 1);
        assert_eq!(fixture.actor.global_queued, 1);
        assert_eq!(fixture.actor.sessions["nx-first"].queued, 0);
        assert_eq!(fixture.actor.sessions["nx-other"].queued, 1);
        fixture.actor.complete(first.permit_id);
        drop(first);
        fixture
            .actor
            .nx_backend_started(
                "owner/nx-other".to_owned(),
                Err("other start failed".to_owned()),
            )
            .await;
        assert!(
            other_receive
                .try_recv()
                .expect("the other failure is answered")
                .is_err()
        );
        assert_eq!(fixture.actor.nx_queue.len(), 0);
        assert_eq!(fixture.actor.global_queued, 0);
        assert_eq!(fixture.actor.sessions["nx-other"].queued, 0);
        fixture.finish().await;
    }

    /// One authenticated Nx GET from `workspace`, answered as the actor answers it at once.
    #[cfg(target_os = "macos")]
    async fn unit_admitted_get(
        fixture: &mut TestActor,
        workspace: &str,
        token: &str,
    ) -> Result<Admission, AdmissionError> {
        let (reply, receive) = oneshot::channel();
        let (cancel, cancelled) = oneshot::channel();
        fixture
            .actor
            .admit(
                workspace.to_owned(),
                Authentication::Bearer(Some(token.to_owned())),
                nx_intent(Method::GET, "/nx/v1/cache/101"),
                reply,
                cancelled,
            )
            .await;
        let answer = receive.await.expect("answered");
        drop(cancel);
        answer
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn nx_cache_clear_refuses_in_flight_work_and_then_clears_the_store() {
        let root = TestRoot::new("nx-clear");
        let mut fixture = TestActor::new(&root).await;
        let repo = "owner/nx-clear";
        let token = fixture.install("nx-clear", repo, 95, 1).await;
        fixture.actor.config.nx_cache = Some(crate::nx_cache::NxCacheServiceConfig {
            script: root.0.join("unavailable-server"),
            path: std::ffi::OsString::new(),
            directory: root.0.join("nx"),
            max_bytes: 1024,
            cap_bytes: 4096,
        });
        let project = crate::nx_cache::project_store(&root.0.join("nx"), repo);
        let entries = project.join("entries");
        std::fs::create_dir_all(entries.join(".staging")).expect("store fixture");
        for key in ["101", "202", "abc_-9"] {
            std::fs::write(entries.join(key), b"archive").expect("archive fixture");
        }
        std::fs::write(entries.join(".owner.lock"), b"").expect("lease fixture");
        std::fs::write(project.join("sieve.hand"), b"1\n").expect("cursor fixture");
        fixture.actor.nx_backends.insert(
            repo.to_owned(),
            NxBackendState::Ready {
                backend: unit_backend(repo),
                process: Some(Box::new(unit_child().await)),
            },
        );

        // An admitted Nx request is in flight: refused, naming its workspace; nothing changes.
        let admission = unit_admitted_get(&mut fixture, "nx-clear", &token)
            .await
            .expect("the GET activates");
        let (reply, refused) = oneshot::channel();
        fixture.actor.clear_nx_cache(repo.to_owned(), reply);
        let error = refused
            .await
            .expect("answered")
            .expect_err("in-flight work refuses");
        assert!(
            matches!(
                &error,
                GatewayError::NxCacheClear(NxCacheClearRefusal::Busy(usage))
                    if usage.in_flight.get("nx-clear") == Some(&1)
            ),
            "{error}"
        );
        assert!(
            error
                .to_string()
                .contains("1 Nx request(s) in flight from workspace nx-clear"),
            "{error}"
        );
        assert!(matches!(
            fixture.actor.nx_backends.get(repo),
            Some(NxBackendState::Ready { .. })
        ));
        assert!(entries.join("101").exists());
        fixture.actor.complete(admission.permit_id);
        drop(admission);

        // Idle: the backend stops and the store is cleared; a request meanwhile is a miss.
        let (reply, cleared) = oneshot::channel();
        fixture.actor.clear_nx_cache(repo.to_owned(), reply);
        assert!(matches!(
            fixture.actor.nx_backends.get(repo),
            Some(NxBackendState::Clearing)
        ));
        let miss = unit_admitted_get(&mut fixture, "nx-clear", &token)
            .await
            .err()
            .expect("a request while the store clears is refused");
        assert_eq!(miss.status, StatusCode::NOT_FOUND);
        let (repo_id, result, reply) = loop {
            match fixture.actor.receiver.recv().await {
                Some(Command::NxCacheCleared {
                    repo_id,
                    result,
                    reply,
                }) => break (repo_id, result, reply),
                Some(_) => {}
                None => panic!("the actor's command channel closed"),
            }
        };
        fixture.actor.nx_cache_cleared(&repo_id, result, reply);
        assert_eq!(cleared.await.expect("answered").expect("cleared"), 3);
        for key in ["101", "202", "abc_-9"] {
            assert!(!entries.join(key).exists(), "{key} is deleted");
        }
        assert!(
            entries.join(".owner.lock").exists(),
            "the lease is never unlinked"
        );
        assert!(entries.join(".staging").exists());
        assert!(!project.join("sieve.hand").exists());
        assert!(!fixture.actor.nx_backends.contains_key(repo));
        fixture.finish().await;
    }

    /// Same-endpoint TCP session rotation must keep the bound listening socket continuously open
    /// across the old accept loop's quiesce so no peer can steal the port (`AddrInUse`) and no
    /// client connecting during rotation sees `ECONNREFUSED`.
    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn same_endpoint_tcp_rotation_keeps_listener_continuously_bound() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let root = TestRoot::new("same-endpoint-rotate");
        let mut fixture = TestActor::new(&root).await;
        let _token = fixture
            .install("rotate-tcp", "owner/rotate-tcp", 41, 1)
            .await;
        let endpoint = fixture.actor.sessions["rotate-tcp"].endpoint.clone();
        let address = match endpoint {
            cowshed_gateway_types::WorkspaceEndpoint::Tcp { address, .. } => address,
            cowshed_gateway_types::WorkspaceEndpoint::Unix(_) => {
                panic!("TestActor installs TCP endpoints on macOS")
            }
        };

        // Deterministically pause `install(rev 2)` right after the old accept loop has exited and
        // dropped its listener descriptor, before `install_session` installs the rotated session.
        let (quiesced_tx, quiesced_rx) = oneshot::channel();
        let (resume_tx, resume_rx) = oneshot::channel();
        let session_state = fixture
            .actor
            .sessions
            .get_mut("rotate-tcp")
            .expect("rev 1 installed");
        let placeholder = tokio::spawn(async {});
        let original_task = std::mem::replace(&mut session_state.listener_task, placeholder);
        session_state.listener_task = tokio::spawn(async move {
            let _ = original_task.await;
            let _ = quiesced_tx.send(());
            let _ = resume_rx.await;
        });

        let rev2 = cowshed_gateway_types::WorkspaceSession {
            workspace_id: "rotate-tcp".to_owned(),
            repo_id: "owner/rotate-tcp".to_owned(),
            revision: 2,
            endpoint: endpoint.clone(),
            token: cowshed_gateway_types::WorkspaceToken::from_bytes([42; 32]),
            ca: fixture_ca(),
            policy: cowshed_gateway_types::WorkspacePolicy::default(),
        };
        let mut client = {
            let install_fut = fixture.actor.install(rev2);
            tokio::pin!(install_fut);
            tokio::select! {
                biased;
                res = &mut install_fut => panic!("install completed before quiesce barrier: {res:?}"),
                waited = quiesced_rx => waited.expect("quiesce barrier signaled"),
            }

            // Inside the former release/rebind window: the port is still held, so a competing bind
            // fails with AddrInUse rather than stealing the port, and a client connects cleanly.
            let steal = std::net::TcpListener::bind(address);
            assert_eq!(
                steal
                    .expect_err("port must remain bound across same-endpoint quiesce")
                    .kind(),
                std::io::ErrorKind::AddrInUse,
                "a competing bind during same-endpoint rotation must see AddrInUse"
            );
            let mut client = tokio::net::TcpStream::connect(address).await.expect(
                "client connecting during same-endpoint rotation must not see ECONNREFUSED",
            );
            client
                .write_all(
                    b"GET /nx/v1/cache/42 HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n",
                )
                .await
                .expect("write request on queued connection");

            resume_tx.send(()).expect("release quiesce barrier");
            install_fut
                .await
                .expect("same-endpoint TCP rotation succeeds without rebinding");
            client
        };

        let rotated = fixture
            .actor
            .sessions
            .get("rotate-tcp")
            .expect("rev 2 installed");
        assert_eq!(rotated.revision, 2);
        assert!(
            rotated.handoff.is_some(),
            "rotated session must keep a fresh handoff descriptor for later rotations"
        );

        // The connection queued during quiesce is accepted and served by the rotated rev 2 loop.
        let (workspace_id, authentication, intent, reply, cancelled) = loop {
            match fixture.actor.receiver.recv().await {
                Some(Command::Admit {
                    workspace_id,
                    authentication,
                    intent,
                    reply,
                    cancelled,
                }) => break (workspace_id, authentication, intent, reply, cancelled),
                Some(_) => {}
                None => panic!("the actor's command channel closed"),
            }
        };
        assert_eq!(workspace_id, "rotate-tcp");
        assert_eq!(intent.path, "/nx/v1/cache/42");
        fixture
            .actor
            .admit(workspace_id, authentication, intent, reply, cancelled)
            .await;

        let mut response = Vec::new();
        let mut buf = [0u8; 256];
        loop {
            tokio::select! {
                read = client.read(&mut buf) => {
                    let count = read.expect("read response from rotated listener");
                    if count == 0 {
                        break;
                    }
                    response.extend_from_slice(&buf[..count]);
                }
                cmd = fixture.actor.receiver.recv() => {
                    if let Some(Command::AuditDenial { reply, .. }) = cmd {
                        let _ = reply.send(true);
                    }
                }
            }
        }
        let response = String::from_utf8_lossy(&response);
        assert!(
            response.starts_with("HTTP/1.1 404"),
            "connection queued during rotation must be answered by the rotated session, got: {response}"
        );

        // A subsequent same-endpoint rotation also succeeds via the fresh handoff descriptor.
        let rev3 = cowshed_gateway_types::WorkspaceSession {
            workspace_id: "rotate-tcp".to_owned(),
            repo_id: "owner/rotate-tcp".to_owned(),
            revision: 3,
            endpoint,
            token: cowshed_gateway_types::WorkspaceToken::from_bytes([43; 32]),
            ca: fixture_ca(),
            policy: cowshed_gateway_types::WorkspacePolicy::default(),
        };
        fixture
            .actor
            .install(rev3)
            .await
            .expect("chained same-endpoint TCP rotation succeeds");
        assert_eq!(fixture.actor.sessions["rotate-tcp"].revision, 3);
        fixture.finish().await;
    }

    #[test]
    fn completion_capacity_covers_both_full_pools() {
        let limits = GatewayLimits::default();
        let full = ActiveCounts {
            tunnels: limits.global_active,
            requests: limits.global_active,
        };
        assert_eq!(active_permit_capacity(&limits), full.total());
        let oversized = GatewayLimits {
            global_active: tokio::sync::Semaphore::MAX_PERMITS / 2 + 1,
            ..limits
        };
        assert!(oversized.validate().is_err());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn async_accept_does_not_lose_connection_arriving_before_would_block() {
        struct ArrivingMidAccept {
            inner: std::net::TcpListener,
            addr: std::net::SocketAddr,
            calls: std::sync::atomic::AtomicUsize,
            client_b: Arc<std::sync::Mutex<Option<std::net::TcpStream>>>,
        }

        impl std::os::fd::AsFd for ArrivingMidAccept {
            fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
                self.inner.as_fd()
            }
        }

        impl std::os::fd::AsRawFd for ArrivingMidAccept {
            fn as_raw_fd(&self) -> std::os::fd::RawFd {
                self.inner.as_raw_fd()
            }
        }

        impl StdAccept for ArrivingMidAccept {
            type StdStream = std::net::TcpStream;
            type AsyncStream = tokio::net::TcpStream;
            type Addr = std::net::SocketAddr;

            fn accept_std(&self) -> std::io::Result<(Self::StdStream, Self::Addr)> {
                let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                if call == 1 {
                    // Second accept models a syscall that saw an empty backlog just before client B
                    // arrived: connect B, wait long enough for the parked current_thread runtime's
                    // I/O driver to observe B and advance the listener's readiness tick, then
                    // return WouldBlock.
                    let client = std::net::TcpStream::connect_timeout(
                        &self.addr,
                        cowshed_os::test_backstop::NO_PROGRESS,
                    )?;
                    *self.client_b.lock().expect("client B slot") = Some(client);
                    std::thread::sleep(Duration::from_millis(200));
                    return Err(std::io::Error::from(std::io::ErrorKind::WouldBlock));
                }
                self.inner.accept()
            }

            fn set_nonblocking(stream: &Self::StdStream) -> std::io::Result<()> {
                stream.set_nonblocking(true)
            }

            fn into_async(stream: Self::StdStream) -> std::io::Result<Self::AsyncStream> {
                tokio::net::TcpStream::from_std(stream)
            }
        }

        let client_b_slot = Arc::new(std::sync::Mutex::new(None));
        let client_b_for_listener = Arc::clone(&client_b_slot);
        let listener = Fenced::create(|| {
            let inner = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))?;
            inner.set_nonblocking(true)?;
            let addr = inner.local_addr()?;
            Ok(ArrivingMidAccept {
                inner,
                addr,
                calls: std::sync::atomic::AtomicUsize::new(0),
                client_b: client_b_for_listener,
            })
        })
        .expect("bind test listener");
        let addr = listener.addr;

        let mut accept = AsyncAccept::new(listener).expect("register test listener");

        // Connect client A first so the listener becomes readable (tick 1) and the first accept
        // returns A while leaving readiness set at tick 1.
        let client_a =
            std::net::TcpStream::connect_timeout(&addr, cowshed_os::test_backstop::NO_PROGRESS)
                .expect("connect client A");
        let (stream_a, peer_a) =
            tokio::time::timeout(cowshed_os::test_backstop::NO_PROGRESS, accept.accept())
                .await
                .expect("accept client A before backstop")
                .expect("accept client A");
        let client_a_addr = client_a.local_addr().expect("client A local addr");
        assert_eq!(peer_a, client_a_addr);
        assert_eq!(
            stream_a.peer_addr().expect("accepted A peer addr"),
            client_a_addr
        );

        // Second accept starts from tick 1, hits the injected WouldBlock after client B arrives
        // (tick 2), and must still wake and accept client B.
        let (stream_b, peer_b) = tokio::time::timeout(
            cowshed_os::test_backstop::NO_PROGRESS,
            accept.accept(),
        )
        .await
        .expect(
            "accept must not lose the readiness wakeup for a connection arriving during WouldBlock",
        )
        .expect("accept client B");

        let client_b = client_b_slot
            .lock()
            .expect("client B slot")
            .take()
            .expect("second accept_std connected client B");
        let client_b_addr = client_b.local_addr().expect("client B local addr");
        assert_eq!(peer_b, client_b_addr);
        assert_eq!(
            stream_b.peer_addr().expect("accepted B peer addr"),
            client_b_addr
        );
    }
}
