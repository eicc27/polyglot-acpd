//! Full Polyglot Node/Hub Protocol v1 engine (`AcpdEngine`).
//!
//! Shared identically by:
//! - `acpd-daemon` (headless UDS / loopback WS backend for `polyglot-server`)
//! - `acpd-ffi` (zero-IPC-hop embedded engine for `polyglot-client` Desktop)

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::sync::{broadcast, mpsc, Mutex};
use tracing::{debug, warn};
use uuid::Uuid;

use crate::acp::{
    encode_grok_ask_user_response, error_codes, normalize_grok_ask_user_question,
    parse_session_update, ContentBlock, ElicitationRequest, ElicitationResponse,
    GrokAskUserQuestionParams, InitializeResult, JsonRpcError, PermissionRequest,
    SessionUpdateNotification,
};
use crate::client::AcpClient;
use crate::coalescer::DeltaCoalescer;
use crate::error::{AcpdError, Result};
use crate::hub::{
    AckPayload, AgentActivityState, AgentAuthStatus, AgentDescriptor, ApprovalDecideRequest,
    ApprovalKind, ApprovalOutcome, ApprovalRequestedEvent, ApprovalResolvedEvent, Envelope,
    ErrorPayload, NodeCapabilities, NodeHeartbeat, NodeInventory, NodeKind, NodeRegister,
    NodeStatus, PendingPermissionPayload, PlatformKind, ProjectAddRequest, ProjectRecord,
    ProjectRemoveRequest, PromptCancelRequest, PromptDispatchMode, PromptSendRequest,
    SendToSessionRequest, SessionConfigSetRequest, SessionCreateRequest, SessionHeader,
    SessionSearchRequest, SessionSearchResult, SessionSnapshotEvent, SessionStatus,
    SessionSubscribeRequest, SessionUnsubscribeRequest, TranscriptDeltaOp, TranscriptEntry,
};
use crate::process::{resolve_executable, ManagedChild, SpawnConfig};
use crate::provider::{load_providers_from_dir, ProviderManifest};
use crate::reducer::SessionState;
use crate::store::{ProviderAffinity, SqliteStore};
use crate::sync::{DeltaRingBuffer, IdempotencyWindow, ReplayDecision};
use crate::transport::{JsonRpcPeer, PeerEvent, RequestResponder};
use crate::{now_rfc3339, DEFAULT_DELTA_COALESCE_WINDOW_MS, HUB_PROTOCOL_VERSION};

const MAX_DELEGATION_DEPTH: usize = 5;

/// Result of opening a live ACP transport connection for a provider.
pub struct ConnectedTransport {
    pub peer: JsonRpcPeer,
    pub events: mpsc::Receiver<PeerEvent>,
    pub child: Option<ManagedChild>,
}

/// Pluggable transport factory allowing real OS subprocesses in production and in-memory duplex
/// agents in deterministic tests.
pub trait AgentTransportFactory: Send + Sync {
    fn connect<'a>(
        &'a self,
        manifest: &'a ProviderManifest,
        working_dir: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>>;
}

/// Production transport factory spawning provider CLIs via [`ManagedChild`] (Win32 Job Objects / Unix pgid).
pub struct ProcessTransportFactory;

impl AgentTransportFactory for ProcessTransportFactory {
    fn connect<'a>(
        &'a self,
        manifest: &'a ProviderManifest,
        working_dir: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
        Box::pin(async move {
            let fallback_paths = if cfg!(windows) {
                manifest.fallback_search_paths.windows.clone()
            } else {
                manifest.fallback_search_paths.unix.clone()
            };
            let config = SpawnConfig {
                command: manifest.launch.command.clone(),
                args: manifest.launch.args.clone(),
                working_dir: (!working_dir.trim().is_empty()).then(|| PathBuf::from(working_dir)),
                env: manifest.launch.env_templates.clone(),
                fallback_search_paths: fallback_paths,
            };
            let mut child = ManagedChild::spawn(&config)?;
            let stdin = child
                .take_stdin()
                .ok_or_else(|| AcpdError::Transport("child stdin unavailable".to_string()))?;
            let stdout = child
                .take_stdout()
                .ok_or_else(|| AcpdError::Transport("child stdout unavailable".to_string()))?;
            if let Some(stderr) = child.take_stderr() {
                let provider_id = manifest.id.clone();
                tokio::spawn(async move {
                    use tokio::io::{AsyncBufReadExt, BufReader};
                    let mut reader = BufReader::new(stderr);
                    let mut line = String::new();
                    while let Ok(n) = reader.read_line(&mut line).await {
                        if n == 0 {
                            break;
                        }
                        debug!(provider = %provider_id, stderr = %line.trim_end(), "agent stderr");
                        line.clear();
                    }
                });
            }
            let (peer, events) = JsonRpcPeer::spawn(stdout, stdin);
            Ok(ConnectedTransport {
                peer,
                events,
                child: Some(child),
            })
        })
    }
}

/// Configuration for creating an [`AcpdEngine`].
#[derive(Clone)]
pub struct EngineConfig {
    pub node_id: String,
    pub node_name: String,
    pub node_kind: NodeKind,
    pub providers_dir: Option<PathBuf>,
    pub manifests: Vec<ProviderManifest>,
    pub data_dir: Option<PathBuf>,
    pub coalesce_window_ms: u32,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            node_id: "acpd-local".to_string(),
            node_name: "Polyglot ACP Daemon".to_string(),
            node_kind: NodeKind::AcpdDaemon,
            providers_dir: None,
            manifests: Vec::new(),
            data_dir: None,
            coalesce_window_ms: DEFAULT_DELTA_COALESCE_WINDOW_MS,
        }
    }
}

#[derive(Debug, Clone)]
struct QueuedPrompt {
    prompt: String,
    source_session_id: Option<String>,
    source_session_title: Option<String>,
    delegation_depth: Option<u32>,
}

enum ApprovalResponderKind {
    Permission,
    Elicitation,
    GrokAskUser { question_keys: Vec<String> },
}

struct PendingApprovalEntry {
    event: ApprovalRequestedEvent,
    responder: RequestResponder,
    kind: ApprovalResponderKind,
}

struct LiveAgentHandle {
    client: AcpClient,
    #[allow(dead_code)]
    init_result: InitializeResult,
    child: Option<ManagedChild>,
}

struct ManagedSession {
    state: SessionState,
    live: Option<LiveAgentHandle>,
    coalescer: DeltaCoalescer,
    delta_ring: DeltaRingBuffer,
    idempotency: IdempotencyWindow,
    queued_prompts: VecDeque<QueuedPrompt>,
    pending_handoff_context: Option<String>,
    replaying_load: bool,
    subscribers: u32,
}

struct EngineInner {
    config: EngineConfig,
    started_at: Instant,
    store: SqliteStore,
    manifests: Vec<ProviderManifest>,
    agents: Vec<AgentDescriptor>,
    transport_factory: Arc<dyn AgentTransportFactory>,
    outbound_tx: broadcast::Sender<Envelope>,
    projects: Mutex<Vec<ProjectRecord>>,
    sessions: Mutex<HashMap<String, ManagedSession>>,
    approvals: Mutex<HashMap<String, PendingApprovalEntry>>,
}

/// Unified Rust ACP Engine speaking Polyglot Node/Hub Protocol v1.
#[derive(Clone)]
pub struct AcpdEngine {
    inner: Arc<EngineInner>,
}

impl AcpdEngine {
    /// Initializes an [`AcpdEngine`] with the production process transport factory.
    pub async fn new(config: EngineConfig) -> Result<Self> {
        Self::with_transport_factory(config, Arc::new(ProcessTransportFactory)).await
    }

    /// Initializes an [`AcpdEngine`] with a custom [`AgentTransportFactory`].
    pub async fn with_transport_factory(
        config: EngineConfig,
        transport_factory: Arc<dyn AgentTransportFactory>,
    ) -> Result<Self> {
        let manifests = if !config.manifests.is_empty() {
            config.manifests.clone()
        } else if let Some(dir) = &config.providers_dir {
            load_providers_from_dir(dir)?
        } else {
            Vec::new()
        };

        let agents = probe_agents(&manifests);
        let store = match &config.data_dir {
            Some(dir) => SqliteStore::open(&dir.join("acpd.db"))?,
            None => SqliteStore::in_memory()?,
        };

        // Cold-restore projects and sessions from SQLite WAL at 0% idle CPU.
        let projects = store.list_projects().await.unwrap_or_default();
        let cold_headers = store.list_session_headers().await.unwrap_or_default();
        let mut sessions = HashMap::new();
        for header in cold_headers {
            if let Ok(Some(mut state)) = store.load_session_state(header.id.clone()).await {
                state.header.is_connected = false;
                state.header.is_cold_restored = true;
                state.header.node_id = Some(config.node_id.clone());
                sessions.insert(
                    state.header.id.clone(),
                    ManagedSession {
                        state,
                        live: None,
                        coalescer: DeltaCoalescer::new(config.coalesce_window_ms),
                        delta_ring: DeltaRingBuffer::default(),
                        idempotency: IdempotencyWindow::default(),
                        queued_prompts: VecDeque::new(),
                        pending_handoff_context: None,
                        replaying_load: false,
                        subscribers: 0,
                    },
                );
            }
        }

        let (outbound_tx, _) = broadcast::channel(512);
        let engine = Self {
            inner: Arc::new(EngineInner {
                config,
                started_at: Instant::now(),
                store,
                manifests,
                agents,
                transport_factory,
                outbound_tx,
                projects: Mutex::new(projects),
                sessions: Mutex::new(sessions),
                approvals: Mutex::new(HashMap::new()),
            }),
        };

        // Background 16 ms coalescer flusher (sleeps lazily unless deltas are queued).
        let flusher = engine.clone();
        let window_ms = flusher.inner.config.coalesce_window_ms.max(4) as u64;
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(window_ms));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                flusher.flush_due_deltas().await;
            }
        });

        Ok(engine)
    }

    /// Subscribes to outbound Node/Hub Protocol v1 [`Envelope`] events emitted by this engine.
    pub fn subscribe_events(&self) -> broadcast::Receiver<Envelope> {
        self.inner.outbound_tx.subscribe()
    }

    pub fn node_id(&self) -> &str {
        &self.inner.config.node_id
    }

    pub fn manifests(&self) -> &[ProviderManifest] {
        &self.inner.manifests
    }

    pub fn store(&self) -> &SqliteStore {
        &self.inner.store
    }

    /// Builds the `node.register` envelope including agents, projects, and cold/warm session headers.
    pub async fn build_node_register_envelope(&self) -> Envelope {
        let projects = self.inner.projects.lock().await.clone();
        let sessions: Vec<SessionHeader> = self
            .inner
            .sessions
            .lock()
            .await
            .values()
            .map(|s| s.state.header.clone())
            .collect();

        let mut capabilities = NodeCapabilities::default();
        if self.inner.config.node_kind == NodeKind::AcpdDaemon {
            capabilities.supports_local_shell = false;
        }
        let payload = NodeRegister {
            node_id: self.inner.config.node_id.clone(),
            name: self.inner.config.node_name.clone(),
            kind: self.inner.config.node_kind,
            platform: current_platform(),
            arch: Some(std::env::consts::ARCH.to_string()),
            hostname: std::env::var("COMPUTERNAME")
                .or_else(|_| std::env::var("HOSTNAME"))
                .ok(),
            app_version: env!("CARGO_PKG_VERSION").to_string(),
            protocol_version: HUB_PROTOCOL_VERSION,
            capabilities,
            agents: self.inner.agents.clone(),
            active_workspace_path: None,
            active_session_id: None,
            projects,
            sessions,
        };
        let mut env = Envelope::new(
            new_msg_id(),
            "node.register",
            now_rfc3339(),
            serde_json::to_value(payload).unwrap_or_else(|_| json!({})),
        );
        env.node_id = Some(self.inner.config.node_id.clone());
        env
    }

    /// Builds a `node.inventory` envelope reflecting current projects, sessions, and agents.
    pub async fn build_node_inventory_envelope(&self) -> Envelope {
        let projects = self.inner.projects.lock().await.clone();
        let sessions: Vec<SessionHeader> = self
            .inner
            .sessions
            .lock()
            .await
            .values()
            .map(|s| s.state.header.clone())
            .collect();
        let payload = NodeInventory {
            node_id: self.inner.config.node_id.clone(),
            active_workspace_path: None,
            active_session_id: None,
            projects,
            sessions,
            agents: self.inner.agents.clone(),
        };
        let mut env = Envelope::new(
            new_msg_id(),
            "node.inventory",
            now_rfc3339(),
            serde_json::to_value(payload).unwrap_or_else(|_| json!({})),
        );
        env.node_id = Some(self.inner.config.node_id.clone());
        env
    }

    /// Builds a `node.heartbeat` envelope with live session and approval counters.
    pub async fn build_node_heartbeat_envelope(&self) -> Envelope {
        let (active_count, running_count) = {
            let map = self.inner.sessions.lock().await;
            let running = map
                .values()
                .filter(|s| {
                    matches!(
                        s.state.header.status,
                        SessionStatus::Running
                            | SessionStatus::Connecting
                            | SessionStatus::NeedsPermission
                    )
                })
                .count() as u32;
            (map.len() as u32, running)
        };
        let pending_approvals = self.inner.approvals.lock().await.len() as u32;
        let payload = NodeHeartbeat {
            node_id: self.inner.config.node_id.clone(),
            status: NodeStatus::Online,
            uptime_seconds: Some(self.inner.started_at.elapsed().as_secs()),
            active_session_count: active_count,
            running_session_count: running_count,
            pending_approval_count: pending_approvals,
            rss_bytes: None,
        };
        let mut env = Envelope::new(
            new_msg_id(),
            "node.heartbeat",
            now_rfc3339(),
            serde_json::to_value(payload).unwrap_or_else(|_| json!({})),
        );
        env.node_id = Some(self.inner.config.node_id.clone());
        env
    }

    /// Handles an incoming Polyglot Node/Hub Protocol v1 [`Envelope`] and emits any correlated
    /// replies, snapshots, deltas, or inventory broadcasts to subscribers.
    pub async fn handle_envelope(&self, env: Envelope) {
        let corr_id = env
            .correlation_id
            .clone()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| env.id.clone());

        match env.message_type.as_str() {
            "ack" | "node.presence" | "node.heartbeat" | "approval.resolved" => {
                // Control/echo frames from Hub require no further action.
            }
            "projects.list" => {
                let projects = self.inner.projects.lock().await.clone();
                let mut reply = Envelope::new(
                    new_msg_id(),
                    "projects.list.result",
                    now_rfc3339(),
                    json!({ "projects": projects }),
                );
                reply.node_id = Some(self.inner.config.node_id.clone());
                reply.correlation_id = Some(corr_id);
                self.emit(reply);
            }
            "projects.add" => match serde_json::from_value::<ProjectAddRequest>(env.payload) {
                Ok(req) => {
                    let display = req.name.clone().unwrap_or_else(|| {
                        PathBuf::from(&req.root_path)
                            .file_name()
                            .and_then(|n| n.to_str())
                            .unwrap_or(&req.root_path)
                            .to_string()
                    });
                    let project = ProjectRecord {
                        id: format!("proj_{}", Uuid::new_v4().simple()),
                        root_path: req.root_path.clone(),
                        name: req.name,
                        display_name: display,
                        git_common_dir: None,
                        is_git_repo: PathBuf::from(&req.root_path).join(".git").exists(),
                        pinned: false,
                        exists: PathBuf::from(&req.root_path).exists(),
                        session_count: 0,
                        workspaces: Vec::new(),
                        created_at_ms: Some(chrono::Utc::now().timestamp_millis() as u64),
                    };
                    if let Err(err) = self.inner.store.upsert_project(project.clone()).await {
                        self.emit_error(corr_id, "database_error", err.to_string());
                        return;
                    }
                    self.inner.projects.lock().await.push(project);
                    self.emit_ack(corr_id, Some("project_added".to_string()), None);
                    self.emit(self.build_node_inventory_envelope().await);
                }
                Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
            },
            "projects.remove" => {
                match serde_json::from_value::<ProjectRemoveRequest>(env.payload) {
                    Ok(req) => {
                        let _ = self
                            .inner
                            .store
                            .remove_project(req.project_id.clone())
                            .await;
                        self.inner
                            .projects
                            .lock()
                            .await
                            .retain(|p| p.id != req.project_id);
                        self.emit_ack(corr_id, Some("project_removed".to_string()), None);
                        self.emit(self.build_node_inventory_envelope().await);
                    }
                    Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
                }
            }
            "session.list" => {
                let sessions: Vec<SessionHeader> = self
                    .inner
                    .sessions
                    .lock()
                    .await
                    .values()
                    .map(|s| s.state.header.clone())
                    .collect();
                let mut reply = Envelope::new(
                    new_msg_id(),
                    "session.list.result",
                    now_rfc3339(),
                    json!({ "sessions": sessions }),
                );
                reply.node_id = Some(self.inner.config.node_id.clone());
                reply.correlation_id = Some(corr_id);
                self.emit(reply);
            }
            "session.create" => match serde_json::from_value::<SessionCreateRequest>(env.payload) {
                Ok(req) => self.handle_session_create(corr_id, req).await,
                Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
            },
            "session.subscribe" => {
                match serde_json::from_value::<SessionSubscribeRequest>(env.payload) {
                    Ok(req) => self.handle_session_subscribe(corr_id, req).await,
                    Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
                }
            }
            "session.unsubscribe" => {
                match serde_json::from_value::<SessionUnsubscribeRequest>(env.payload) {
                    Ok(req) => {
                        let mut map = self.inner.sessions.lock().await;
                        if let Some(sess) = map.get_mut(&req.session_id) {
                            sess.subscribers = sess.subscribers.saturating_sub(1);
                        }
                    }
                    Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
                }
            }
            "session.config.set" => {
                match serde_json::from_value::<SessionConfigSetRequest>(env.payload) {
                    Ok(req) => self.handle_session_config_set(corr_id, req).await,
                    Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
                }
            }
            "prompt.send" | "session.prompt" => {
                match serde_json::from_value::<PromptSendRequest>(env.payload) {
                    Ok(req) => self.handle_prompt_send(corr_id, req).await,
                    Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
                }
            }
            "prompt.cancel" => match serde_json::from_value::<PromptCancelRequest>(env.payload) {
                Ok(req) => self.handle_prompt_cancel(corr_id, req).await,
                Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
            },
            "approval.decide" | "approval.decision" => {
                match serde_json::from_value::<ApprovalDecideRequest>(env.payload) {
                    Ok(req) => self.handle_approval_decide(corr_id, req).await,
                    Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
                }
            }
            "orchestration.send_to_session" | "session.dispatch" => {
                match serde_json::from_value::<SendToSessionRequest>(env.payload) {
                    Ok(req) => self.handle_send_to_session(corr_id, req).await,
                    Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
                }
            }
            "session.search" => match serde_json::from_value::<SessionSearchRequest>(env.payload) {
                Ok(req) => match self
                    .inner
                    .store
                    .search_fts(req.query.clone(), req.limit)
                    .await
                {
                    Ok(hits) => {
                        let result = SessionSearchResult {
                            query: req.query,
                            hits,
                        };
                        let mut reply = Envelope::new(
                            new_msg_id(),
                            "session.search.result",
                            now_rfc3339(),
                            serde_json::to_value(result).unwrap_or_else(|_| json!({})),
                        );
                        reply.node_id = Some(self.inner.config.node_id.clone());
                        reply.correlation_id = Some(corr_id);
                        self.emit(reply);
                    }
                    Err(err) => self.emit_error(corr_id, "search_error", err.to_string()),
                },
                Err(err) => self.emit_error(corr_id, "invalid_payload", err.to_string()),
            },
            "session.shell" | "shell.highlight" | "shell.complete" | "node.skills.list"
            | "node.file.read" | "node.file.write" | "node.mcp.call" => {
                self.emit_error(
                    corr_id,
                    "unsupported_in_headless_acpd",
                    format!(
                        "headless acpd does not implement desktop host RPC \"{}\"",
                        env.message_type
                    ),
                );
            }
            other => {
                self.emit_error(
                    corr_id,
                    "unsupported_type",
                    format!("acpd does not handle message type \"{other}\""),
                );
            }
        }
    }

    /// Cleanly terminates all running child agent subprocesses and closes SQLite WAL handles.
    pub async fn shutdown(&self) {
        let mut sessions = self.inner.sessions.lock().await;
        for sess in sessions.values_mut() {
            if let Some(mut live) = sess.live.take() {
                live.client.close().await;
                if let Some(mut child) = live.child.take() {
                    child.kill_tree().await;
                }
            }
        }
        drop(sessions);
        self.inner.store.shutdown().await;
    }

    async fn handle_session_create(&self, corr_id: String, req: SessionCreateRequest) {
        let agent_id = req
            .agent_id
            .filter(|s| !s.trim().is_empty())
            .or_else(|| self.inner.manifests.first().map(|m| m.id.clone()))
            .unwrap_or_else(|| "agy".to_string());
        let workspace_path = req.workspace_path.unwrap_or_default();
        if req.create_folder_if_missing && !workspace_path.trim().is_empty() {
            let _ = std::fs::create_dir_all(&workspace_path);
        }
        let title = req
            .title
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "New Session".to_string());
        let session_id = format!("sess_{}", Uuid::new_v4().simple());
        let now = now_rfc3339();

        let state = SessionState::new(
            session_id.clone(),
            Some(self.inner.config.node_id.clone()),
            req.project_id,
            workspace_path,
            agent_id,
            title,
            &now,
        );
        let header = state.header.clone();

        if let Err(err) = self.inner.store.save_session(state.clone()).await {
            self.emit_error(corr_id, "database_error", err.to_string());
            return;
        }

        {
            let mut map = self.inner.sessions.lock().await;
            map.insert(
                session_id,
                ManagedSession {
                    state,
                    live: None,
                    coalescer: DeltaCoalescer::new(self.inner.config.coalesce_window_ms),
                    delta_ring: DeltaRingBuffer::default(),
                    idempotency: IdempotencyWindow::default(),
                    queued_prompts: VecDeque::new(),
                    pending_handoff_context: None,
                    replaying_load: false,
                    subscribers: 0,
                },
            );
        }

        self.emit_ack(corr_id, Some("session_created".to_string()), Some(header));
        self.emit(self.build_node_inventory_envelope().await);
    }

    async fn handle_session_subscribe(&self, corr_id: String, req: SessionSubscribeRequest) {
        enum SubReply {
            UpToDate,
            Replay(Vec<crate::hub::SessionDelta>),
            Snapshot(Box<SessionSnapshotEvent>),
        }

        let reply = {
            let mut map = self.inner.sessions.lock().await;
            let Some(sess) = map.get_mut(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            sess.subscribers = sess.subscribers.saturating_add(1);

            if let Some(from_seq) = req.from_seq {
                match sess.delta_ring.replay_since(from_seq) {
                    ReplayDecision::UpToDate if from_seq == sess.state.seq => SubReply::UpToDate,
                    ReplayDecision::Deltas(missed) => SubReply::Replay(missed),
                    ReplayDecision::UpToDate | ReplayDecision::NeedSnapshot => {
                        let pending = self.pending_approvals_for(&req.session_id).await;
                        SubReply::Snapshot(Box::new(build_session_snapshot(sess, pending)))
                    }
                }
            } else {
                let pending = self.pending_approvals_for(&req.session_id).await;
                SubReply::Snapshot(Box::new(build_session_snapshot(sess, pending)))
            }
        };

        match reply {
            SubReply::UpToDate => {
                self.emit_ack(corr_id, Some("up_to_date".to_string()), None);
            }
            SubReply::Replay(deltas) => {
                self.emit_ack(corr_id, Some("replayed".to_string()), None);
                for delta in deltas {
                    self.emit_delta(delta);
                }
            }
            SubReply::Snapshot(snapshot) => {
                let mut env = Envelope::new(
                    new_msg_id(),
                    "session.snapshot",
                    now_rfc3339(),
                    serde_json::to_value(snapshot).unwrap_or_else(|_| json!({})),
                );
                env.node_id = Some(self.inner.config.node_id.clone());
                env.correlation_id = Some(corr_id);
                self.emit(env);
            }
        }
    }

    async fn pending_approvals_for(&self, session_id: &str) -> Vec<ApprovalRequestedEvent> {
        self.inner
            .approvals
            .lock()
            .await
            .values()
            .filter(|a| a.event.session_id == session_id)
            .map(|a| a.event.clone())
            .collect()
    }

    async fn handle_session_config_set(&self, corr_id: String, req: SessionConfigSetRequest) {
        let (live_client, acp_sid) = {
            let map = self.inner.sessions.lock().await;
            let Some(sess) = map.get(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            (
                sess.live.as_ref().map(|l| l.client.clone()),
                sess.state.acp_session_id.clone(),
            )
        };

        if let (Some(client), Some(acp_sid)) = (live_client, acp_sid) {
            match client
                .set_config_option(&acp_sid, &req.config_id, &req.value)
                .await
            {
                Ok(res) => {
                    let mut map = self.inner.sessions.lock().await;
                    if let Some(sess) = map.get_mut(&req.session_id) {
                        let now = now_rfc3339();
                        let ops = sess.state.apply_update(
                            &crate::acp::ParsedSessionUpdate::ConfigOptionUpdate {
                                config_options: res.config_options,
                            },
                            &now,
                        );
                        self.push_ops_and_maybe_flush(sess, ops);
                        let state_clone = sess.state.clone();
                        let header = sess.state.header.clone();
                        drop(map);
                        let _ = self.inner.store.save_session(state_clone).await;
                        self.emit_ack(corr_id, Some("config_updated".to_string()), Some(header));
                        self.emit(self.build_node_inventory_envelope().await);
                        return;
                    }
                }
                Err(err) => {
                    self.emit_error(corr_id, "config_update_failed", err.to_string());
                    return;
                }
            }
        }

        // Cold session fallback: record selected value locally and persist.
        let mut map = self.inner.sessions.lock().await;
        if let Some(sess) = map.get_mut(&req.session_id) {
            for opt in &mut sess.state.config_options {
                if opt.id == req.config_id {
                    opt.current_value = req.value.clone();
                }
            }
            if req.config_id == "model" {
                sess.state.header.current_model_id = Some(req.value.clone());
            } else if req.config_id == "mode" {
                sess.state.header.current_mode_id = Some(req.value.clone());
            }
            let header = sess.state.header.clone();
            let state_clone = sess.state.clone();
            drop(map);
            let _ = self.inner.store.save_session(state_clone).await;
            self.emit_ack(corr_id, Some("config_updated".to_string()), Some(header));
        }
    }

    async fn handle_prompt_send(&self, corr_id: String, req: PromptSendRequest) {
        let is_running = {
            let mut map = self.inner.sessions.lock().await;
            let Some(sess) = map.get_mut(&req.session_id) else {
                self.emit_error(
                    corr_id,
                    "session_not_found",
                    format!("session \"{}\" not found", req.session_id),
                );
                return;
            };
            if let Some(cmid) = req.client_message_id.as_deref() {
                if !sess.idempotency.check_and_record(cmid) {
                    drop(map);
                    self.emit_ack(corr_id, Some("duplicate_ignored".to_string()), None);
                    return;
                }
            }
            matches!(
                sess.state.header.status,
                SessionStatus::Running | SessionStatus::Connecting | SessionStatus::NeedsPermission
            )
        };

        if is_running {
            match req.dispatch_mode {
                PromptDispatchMode::Steer => {
                    let (client_opt, acp_sid_opt, steer_method) = {
                        let map = self.inner.sessions.lock().await;
                        let sess = map.get(&req.session_id).unwrap();
                        let method = self
                            .find_manifest(&sess.state.header.agent_id)
                            .map(|m| m.extensions.default_steer_method.clone())
                            .unwrap_or_else(|| "session/steer".to_string());
                        (
                            sess.live.as_ref().map(|l| l.client.clone()),
                            sess.state.acp_session_id.clone(),
                            method,
                        )
                    };
                    if let (Some(client), Some(acp_sid)) = (client_opt, acp_sid_opt) {
                        let blocks = vec![ContentBlock::Text {
                            text: req.prompt.clone(),
                        }];
                        match client.steer_prompt(&acp_sid, blocks, &steer_method).await {
                            Ok(true) => {
                                let mut map = self.inner.sessions.lock().await;
                                if let Some(sess) = map.get_mut(&req.session_id) {
                                    let ops = sess.state.apply_user_prompt(
                                        req.prompt,
                                        &now_rfc3339(),
                                        true,
                                        None,
                                        None,
                                        None,
                                    );
                                    self.push_ops_and_maybe_flush(sess, ops);
                                }
                                self.emit_ack(corr_id, Some("steered".to_string()), None);
                                return;
                            }
                            Ok(false) => {
                                // Universal fallback: cancel current turn & push to front of FIFO queue.
                                let _ = client.cancel(&acp_sid).await;
                                let mut map = self.inner.sessions.lock().await;
                                if let Some(sess) = map.get_mut(&req.session_id) {
                                    sess.queued_prompts.push_front(QueuedPrompt {
                                        prompt: req.prompt,
                                        source_session_id: None,
                                        source_session_title: None,
                                        delegation_depth: None,
                                    });
                                    sess.state.header.queued_prompt_count =
                                        sess.queued_prompts.len() as u32;
                                }
                                self.emit_ack(
                                    corr_id,
                                    Some("steer_fallback_queued".to_string()),
                                    None,
                                );
                                return;
                            }
                            Err(err) => {
                                self.emit_error(corr_id, "steer_failed", err.to_string());
                                return;
                            }
                        }
                    }
                }
                PromptDispatchMode::Enqueue | PromptDispatchMode::Normal => {
                    let mut map = self.inner.sessions.lock().await;
                    if let Some(sess) = map.get_mut(&req.session_id) {
                        sess.queued_prompts.push_back(QueuedPrompt {
                            prompt: req.prompt,
                            source_session_id: None,
                            source_session_title: None,
                            delegation_depth: None,
                        });
                        sess.state.header.queued_prompt_count = sess.queued_prompts.len() as u32;
                    }
                    self.emit_ack(corr_id, Some("queued".to_string()), None);
                    return;
                }
            }
        }

        self.emit_ack(corr_id, Some("accepted".to_string()), None);
        let engine = self.clone();
        let session_id = req.session_id;
        let prompt = req.prompt;
        tokio::spawn(async move {
            engine
                .run_prompt_turn(session_id, prompt, None, None, None)
                .await;
        });
    }

    async fn handle_prompt_cancel(&self, corr_id: String, req: PromptCancelRequest) {
        let (client_opt, acp_sid_opt) = {
            let map = self.inner.sessions.lock().await;
            match map.get(&req.session_id) {
                Some(sess) => (
                    sess.live.as_ref().map(|l| l.client.clone()),
                    sess.state.acp_session_id.clone(),
                ),
                None => (None, None),
            }
        };
        if let (Some(client), Some(acp_sid)) = (client_opt, acp_sid_opt) {
            let _ = client.cancel(&acp_sid).await;
        }
        self.emit_ack(corr_id, Some("cancel_sent".to_string()), None);
    }

    async fn handle_approval_decide(&self, corr_id: String, req: ApprovalDecideRequest) {
        let pending = { self.inner.approvals.lock().await.remove(&req.approval_id) };
        let Some(entry) = pending else {
            self.emit_error(
                corr_id,
                "approval_already_resolved",
                format!(
                    "approval \"{}\" is unknown or already resolved",
                    req.approval_id
                ),
            );
            return;
        };

        let wire_result = match (&entry.kind, &req.outcome) {
            (
                ApprovalResponderKind::Permission,
                ApprovalOutcome::PermissionSelected { option_id },
            ) => {
                json!({ "outcome": { "outcome": "selected", "optionId": option_id } })
            }
            (ApprovalResponderKind::Permission, _) => {
                json!({ "outcome": { "outcome": "cancelled" } })
            }
            (
                ApprovalResponderKind::Elicitation,
                ApprovalOutcome::ElicitationAccept { content },
            ) => {
                let mut obj = json!({ "action": "accept" });
                if let Some(c) = content {
                    obj["content"] = serde_json::to_value(c).unwrap_or_else(|_| json!({}));
                }
                obj
            }
            (ApprovalResponderKind::Elicitation, ApprovalOutcome::ElicitationDecline) => {
                json!({ "action": "decline" })
            }
            (ApprovalResponderKind::Elicitation, _) => {
                json!({ "action": "cancel" })
            }
            (
                ApprovalResponderKind::GrokAskUser { question_keys },
                ApprovalOutcome::ElicitationAccept { content },
            ) => {
                let resp = ElicitationResponse {
                    action: "accept".to_string(),
                    content: content.clone(),
                    meta: None,
                };
                serde_json::to_value(encode_grok_ask_user_response(&resp, question_keys))
                    .unwrap_or_else(|_| json!({ "outcome": "cancelled" }))
            }
            (ApprovalResponderKind::GrokAskUser { .. }, _) => {
                json!({ "outcome": "cancelled" })
            }
        };

        if let Err(err) = entry.responder.reply_result(wire_result).await {
            self.emit_error(corr_id, "approval_reply_failed", err.to_string());
            return;
        }

        // Restore session running status.
        {
            let mut map = self.inner.sessions.lock().await;
            if let Some(sess) = map.get_mut(&entry.event.session_id) {
                sess.state.header.has_pending_permission = false;
                sess.state.header.has_pending_question = false;
                if sess.state.header.status == SessionStatus::NeedsPermission {
                    sess.state.header.status = SessionStatus::Running;
                    sess.state.header.activity_state = AgentActivityState::Working;
                    self.push_ops_and_maybe_flush(
                        sess,
                        vec![TranscriptDeltaOp::StatusUpdate {
                            status: SessionStatus::Running,
                            activity_state: AgentActivityState::Working,
                            detail: None,
                            last_stop_reason: None,
                        }],
                    );
                }
            }
        }

        let resolved = ApprovalResolvedEvent {
            approval_id: entry.event.approval_id,
            node_id: Some(self.inner.config.node_id.clone()),
            session_id: entry.event.session_id,
            winner_device_id: req.decided_by_device_id,
            resolved_at: now_rfc3339(),
            outcome: req.outcome,
            already_resolved: false,
        };
        let mut env = Envelope::new(
            new_msg_id(),
            "approval.resolved",
            now_rfc3339(),
            serde_json::to_value(resolved).unwrap_or_else(|_| json!({})),
        );
        env.node_id = Some(self.inner.config.node_id.clone());
        env.correlation_id = Some(corr_id);
        self.emit(env);
    }

    async fn handle_send_to_session(&self, corr_id: String, req: SendToSessionRequest) {
        if req.delegation_chain.len() >= MAX_DELEGATION_DEPTH {
            self.emit_error(
                corr_id,
                "max_depth_exceeded",
                format!("maximum delegation depth ({MAX_DELEGATION_DEPTH}) exceeded"),
            );
            return;
        }
        if let Some(target_sid) = &req.session_id {
            if req.delegation_chain.iter().any(|id| id == target_sid) {
                self.emit_error(
                    corr_id,
                    "cycle_detected",
                    format!("cross-session cycle detected for \"{target_sid}\""),
                );
                return;
            }
        }

        let target_session_id = if let Some(sid) = req.session_id.filter(|s| !s.trim().is_empty()) {
            sid
        } else {
            let sid = format!("sess_{}", Uuid::new_v4().simple());
            let agent_id = req.agent_id.unwrap_or_else(|| {
                self.inner
                    .manifests
                    .first()
                    .map(|m| m.id.clone())
                    .unwrap_or_else(|| "agy".to_string())
            });
            let state = SessionState::new(
                sid.clone(),
                Some(self.inner.config.node_id.clone()),
                req.project_id,
                req.workspace_path.unwrap_or_default(),
                agent_id,
                req.title.unwrap_or_else(|| "Delegated Session".to_string()),
                &now_rfc3339(),
            );
            let _ = self.inner.store.save_session(state.clone()).await;
            self.inner.sessions.lock().await.insert(
                sid.clone(),
                ManagedSession {
                    state,
                    live: None,
                    coalescer: DeltaCoalescer::new(self.inner.config.coalesce_window_ms),
                    delta_ring: DeltaRingBuffer::default(),
                    idempotency: IdempotencyWindow::default(),
                    queued_prompts: VecDeque::new(),
                    pending_handoff_context: None,
                    replaying_load: false,
                    subscribers: 0,
                },
            );
            sid
        };

        let depth = (req.delegation_chain.len() as u32) + 1;
        let caller_node = req.caller_node_id.clone();
        let caller_sid = req.caller_session_id.clone();
        let wait_for_turn = req.wait_for_turn;
        let engine = self.clone();
        let sid_clone = target_session_id.clone();
        let prompt = req.prompt;

        if wait_for_turn {
            tokio::spawn(async move {
                engine
                    .run_prompt_turn(sid_clone.clone(), prompt, caller_sid, None, Some(depth))
                    .await;
                let last_text = {
                    let map = engine.inner.sessions.lock().await;
                    map.get(&sid_clone).and_then(|s| {
                        s.state.entries.iter().rev().find_map(|e| match e {
                            TranscriptEntry::AssistantMessage { text, .. } => Some(text.clone()),
                            _ => None,
                        })
                    })
                };
                let mut res_env = Envelope::new(
                    new_msg_id(),
                    "orchestration.send_to_session.result",
                    now_rfc3339(),
                    json!({
                        "ok": true,
                        "sessionId": sid_clone,
                        "assistantText": last_text.unwrap_or_default(),
                    }),
                );
                res_env.node_id = caller_node.or_else(|| Some(engine.inner.config.node_id.clone()));
                res_env.correlation_id = Some(corr_id);
                engine.emit(res_env);
            });
        } else {
            self.emit_ack(corr_id, Some(target_session_id.clone()), None);
            tokio::spawn(async move {
                engine
                    .run_prompt_turn(sid_clone, prompt, caller_sid, None, Some(depth))
                    .await;
            });
        }
    }

    async fn run_prompt_turn(
        &self,
        session_id: String,
        prompt: String,
        source_session_id: Option<String>,
        source_session_title: Option<String>,
        delegation_depth: Option<u32>,
    ) {
        let mut next_item = Some(QueuedPrompt {
            prompt,
            source_session_id,
            source_session_title,
            delegation_depth,
        });

        while let Some(item) = next_item.take() {
            // 1. Apply user prompt into state & emit delta.
            let handoff_prefix = {
                let mut map = self.inner.sessions.lock().await;
                let Some(sess) = map.get_mut(&session_id) else {
                    return;
                };
                let ops = sess.state.apply_user_prompt(
                    item.prompt.clone(),
                    &now_rfc3339(),
                    false,
                    item.source_session_id,
                    item.source_session_title,
                    item.delegation_depth,
                );
                self.push_ops_and_maybe_flush(sess, ops);
                sess.pending_handoff_context.take()
            };

            // 2. Ensure live ACP connection via 3-tier cold resume.
            let (client, acp_sid) = match self.ensure_connected(&session_id).await {
                Ok(pair) => pair,
                Err(err) => {
                    self.mark_session_error(&session_id, err.to_string()).await;
                    return;
                }
            };

            // 3. Build prompt blocks (prepending delta handoff preamble if Tier 3 fallback occurred).
            let full_text = match handoff_prefix {
                Some(prefix) => format!("{prefix}\n\n{prompt}", prompt = item.prompt),
                None => item.prompt,
            };
            let turn_start = Instant::now();
            let prompt_res = client
                .prompt(&acp_sid, vec![ContentBlock::Text { text: full_text }])
                .await;

            // 4. Finalize turn & persist to SQLite WAL + update provider affinity.
            match prompt_res {
                Ok(res) => {
                    let duration_ms = turn_start.elapsed().as_millis() as u64;
                    let (state_to_save, affinity_to_save, queued_next) = {
                        let mut map = self.inner.sessions.lock().await;
                        let Some(sess) = map.get_mut(&session_id) else {
                            return;
                        };
                        let ops =
                            sess.state
                                .apply_turn_result(&res, &now_rfc3339(), Some(duration_ms));
                        self.push_ops_and_maybe_flush(sess, ops);
                        if let Some(batch) =
                            sess.coalescer.flush(&session_id, sess.state.next_seq())
                        {
                            sess.delta_ring.push(batch.clone());
                            self.emit_delta(batch);
                        }
                        let aff = sess
                            .state
                            .acp_session_id
                            .as_ref()
                            .map(|aid| ProviderAffinity {
                                session_id: session_id.clone(),
                                agent_id: sess.state.header.agent_id.clone(),
                                acp_session_id: aid.clone(),
                                synced_entry_count: sess.state.entries.len() as u64,
                            });
                        let popped = if res.stop_reason == crate::acp::StopReason::Cancelled {
                            None
                        } else {
                            let item = sess.queued_prompts.pop_front();
                            sess.state.header.queued_prompt_count =
                                sess.queued_prompts.len() as u32;
                            item
                        };
                        (sess.state.clone(), aff, popped)
                    };
                    let _ = self.inner.store.save_session(state_to_save).await;
                    if let Some(aff) = affinity_to_save {
                        let _ = self.inner.store.save_affinity(aff).await;
                    }
                    next_item = queued_next;
                }
                Err(err) => {
                    self.mark_session_error(&session_id, err.to_string()).await;
                    return;
                }
            }
        }
    }

    /// Lazily connects a cold session using 3-tier recovery:
    /// 1. `session/resume` (no replay)
    /// 2. `session/load` (with replay dedup)
    /// 3. `session/new` + compact delta handoff preamble
    async fn ensure_connected(&self, session_id: &str) -> Result<(AcpClient, String)> {
        let (agent_id, workspace_path, existing_entries_summary) = {
            let mut map = self.inner.sessions.lock().await;
            let sess = map
                .get_mut(session_id)
                .ok_or_else(|| AcpdError::NotFound(format!("session \"{session_id}\"")))?;
            if let (Some(live), Some(acp_sid)) = (&sess.live, &sess.state.acp_session_id) {
                if !live.client.peer().is_closed() {
                    return Ok((live.client.clone(), acp_sid.clone()));
                }
            }
            sess.state.header.status = SessionStatus::Connecting;
            let summary = build_handoff_summary(&sess.state.entries);
            (
                sess.state.header.agent_id.clone(),
                sess.state.header.workspace_path.clone(),
                summary,
            )
        };

        let manifest = self.find_manifest(&agent_id).cloned().ok_or_else(|| {
            AcpdError::NotFound(format!("provider manifest \"{agent_id}\" not loaded"))
        })?;

        let connected = self
            .inner
            .transport_factory
            .connect(&manifest, &workspace_path)
            .await?;
        let client = AcpClient::new(connected.peer);

        // Spawn inbound event pump BEFORE initialize/load so notifications arrive in order.
        self.spawn_peer_event_pump(session_id.to_string(), connected.events);

        let client_meta = if manifest.capabilities.client_initialize_meta.is_null() {
            None
        } else {
            Some(manifest.capabilities.client_initialize_meta.clone())
        };
        let init_timeout = Duration::from_secs(manifest.launch.connect_timeout_secs.max(5));
        let init_result = tokio::time::timeout(
            init_timeout,
            client.initialize("polyglot-acpd", env!("CARGO_PKG_VERSION"), client_meta),
        )
        .await
        .map_err(|_| AcpdError::Timeout(format!("{} initialize timed out", manifest.name)))??;

        let affinity = self
            .inner
            .store
            .load_affinity(session_id.to_string(), agent_id.clone())
            .await
            .ok()
            .flatten();

        // 3-Tier Resume Ladder.
        let mut handoff_needed = false;
        let session_result = 'resume: {
            if let Some(aff) = &affinity {
                // Tier 1: session/resume
                if init_result.has_session_capability("resume") {
                    if let Ok(res) = client
                        .resume_session(&aff.acp_session_id, &workspace_path, Vec::new())
                        .await
                    {
                        break 'resume res;
                    }
                }
                // Tier 2: session/load with replay deduplication
                if init_result.supports_load_session() {
                    {
                        let mut map = self.inner.sessions.lock().await;
                        if let Some(sess) = map.get_mut(session_id) {
                            sess.replaying_load = true;
                        }
                    }
                    let load_res = client
                        .load_session(&aff.acp_session_id, &workspace_path, Vec::new())
                        .await;
                    {
                        let mut map = self.inner.sessions.lock().await;
                        if let Some(sess) = map.get_mut(session_id) {
                            sess.replaying_load = false;
                        }
                    }
                    if let Ok(res) = load_res {
                        break 'resume res;
                    }
                }
            }
            // Tier 3: fresh session/new + delta handoff if prior entries exist
            if existing_entries_summary.is_some() {
                handoff_needed = true;
            }
            client
                .new_session(&workspace_path, Vec::new(), None)
                .await?
        };

        let acp_sid = session_result.session_id.clone();
        {
            let mut map = self.inner.sessions.lock().await;
            if let Some(sess) = map.get_mut(session_id) {
                let ops = sess
                    .state
                    .apply_session_new(&session_result, &now_rfc3339());
                self.push_ops_and_maybe_flush(sess, ops);
                if handoff_needed {
                    sess.pending_handoff_context = existing_entries_summary;
                }
                sess.live = Some(LiveAgentHandle {
                    client: client.clone(),
                    init_result,
                    child: connected.child,
                });
            }
        }
        Ok((client, acp_sid))
    }

    fn spawn_peer_event_pump(&self, session_id: String, mut events: mpsc::Receiver<PeerEvent>) {
        let engine = self.clone();
        tokio::spawn(async move {
            while let Some(ev) = events.recv().await {
                match ev {
                    PeerEvent::Notification { method, params } => {
                        if matches!(
                            method.as_str(),
                            "session/update"
                                | "_x.ai/session/update"
                                | "_x.ai/session_notification"
                        ) {
                            let Some(val) = params else { continue };
                            let Ok(notif) =
                                serde_json::from_value::<SessionUpdateNotification>(val)
                            else {
                                continue;
                            };
                            let parsed = parse_session_update(&notif.update);
                            let mut map = engine.inner.sessions.lock().await;
                            if let Some(sess) = map.get_mut(&session_id) {
                                // During Tier-2 `session/load`, suppress replayed chat entries that
                                // are already persisted in SQLite while still accepting metadata/config.
                                if sess.replaying_load
                                    && matches!(
                                        parsed,
                                        crate::acp::ParsedSessionUpdate::AgentMessageChunk { .. }
                                            | crate::acp::ParsedSessionUpdate::AgentThoughtChunk { .. }
                                            | crate::acp::ParsedSessionUpdate::ToolCall { .. }
                                            | crate::acp::ParsedSessionUpdate::ToolCallUpdate { .. }
                                    )
                                {
                                    continue;
                                }
                                let ops = sess.state.apply_update(&parsed, &now_rfc3339());
                                engine.push_ops_and_maybe_flush(sess, ops);
                            }
                        }
                    }
                    PeerEvent::IncomingRequest(req) => {
                        engine.handle_agent_incoming_request(&session_id, req).await;
                    }
                    PeerEvent::ProtocolError(msg) => {
                        warn!(session_id = %session_id, error = %msg, "ACP protocol error");
                    }
                    PeerEvent::Closed => {
                        let mut map = engine.inner.sessions.lock().await;
                        if let Some(sess) = map.get_mut(&session_id) {
                            sess.state.header.is_connected = false;
                            sess.live = None;
                        }
                        break;
                    }
                    PeerEvent::WireLog(_) => {}
                }
            }
        });
    }

    async fn handle_agent_incoming_request(
        &self,
        session_id: &str,
        req: crate::transport::IncomingRequest,
    ) {
        let approval_id = format!("apr_{}", Uuid::new_v4().simple());
        let now = now_rfc3339();

        match req.method.as_str() {
            "session/request_permission" => {
                let Some(params) = req.params else {
                    let _ = req
                        .responder
                        .reply_error(JsonRpcError {
                            code: error_codes::INVALID_PARAMS,
                            message: "Missing params for session/request_permission".to_string(),
                            data: None,
                        })
                        .await;
                    return;
                };
                let parsed: PermissionRequest = match serde_json::from_value(params) {
                    Ok(p) => p,
                    Err(err) => {
                        let _ = req
                            .responder
                            .reply_error(JsonRpcError {
                                code: error_codes::INVALID_PARAMS,
                                message: err.to_string(),
                                data: None,
                            })
                            .await;
                        return;
                    }
                };
                let tc_title = parsed
                    .tool_call
                    .get("title")
                    .and_then(Value::as_str)
                    .map(ToString::to_string);
                let tc_id = parsed
                    .tool_call
                    .get("toolCallId")
                    .and_then(Value::as_str)
                    .map(ToString::to_string);
                let tc_kind = parsed
                    .tool_call
                    .get("kind")
                    .and_then(Value::as_str)
                    .map(ToString::to_string);
                let event = ApprovalRequestedEvent {
                    approval_id: approval_id.clone(),
                    node_id: Some(self.inner.config.node_id.clone()),
                    session_id: session_id.to_string(),
                    kind: ApprovalKind::Permission,
                    received_at: now,
                    expires_at: None,
                    permission: Some(PendingPermissionPayload {
                        tool_call_id: tc_id,
                        tool_name: tc_title.clone(),
                        title: tc_title,
                        kind: tc_kind,
                        command_preview: None,
                        tool_call: parsed.tool_call,
                        options: parsed.options,
                    }),
                    question: None,
                };
                self.register_and_emit_approval(
                    session_id,
                    approval_id,
                    event,
                    req.responder,
                    ApprovalResponderKind::Permission,
                )
                .await;
            }
            "elicitation/create" => {
                let parsed: ElicitationRequest = match req
                    .params
                    .ok_or_else(|| "missing params".to_string())
                    .and_then(|v| serde_json::from_value(v).map_err(|e| e.to_string()))
                {
                    Ok(p) => p,
                    Err(msg) => {
                        let _ = req
                            .responder
                            .reply_error(JsonRpcError {
                                code: error_codes::INVALID_PARAMS,
                                message: msg,
                                data: None,
                            })
                            .await;
                        return;
                    }
                };
                let event = ApprovalRequestedEvent {
                    approval_id: approval_id.clone(),
                    node_id: Some(self.inner.config.node_id.clone()),
                    session_id: session_id.to_string(),
                    kind: ApprovalKind::Question,
                    received_at: now,
                    expires_at: None,
                    permission: None,
                    question: serde_json::to_value(parsed).ok(),
                };
                self.register_and_emit_approval(
                    session_id,
                    approval_id,
                    event,
                    req.responder,
                    ApprovalResponderKind::Elicitation,
                )
                .await;
            }
            "_x.ai/ask_user_question" => {
                let parsed: GrokAskUserQuestionParams = match req
                    .params
                    .ok_or_else(|| "missing params".to_string())
                    .and_then(|v| serde_json::from_value(v).map_err(|e| e.to_string()))
                {
                    Ok(p) => p,
                    Err(msg) => {
                        let _ = req
                            .responder
                            .reply_error(JsonRpcError {
                                code: error_codes::INVALID_PARAMS,
                                message: msg,
                                data: None,
                            })
                            .await;
                        return;
                    }
                };
                let (elicit, question_keys) = normalize_grok_ask_user_question(&parsed);
                let event = ApprovalRequestedEvent {
                    approval_id: approval_id.clone(),
                    node_id: Some(self.inner.config.node_id.clone()),
                    session_id: session_id.to_string(),
                    kind: ApprovalKind::Question,
                    received_at: now,
                    expires_at: None,
                    permission: None,
                    question: serde_json::to_value(elicit).ok(),
                };
                self.register_and_emit_approval(
                    session_id,
                    approval_id,
                    event,
                    req.responder,
                    ApprovalResponderKind::GrokAskUser { question_keys },
                )
                .await;
            }
            other => {
                let _ = req
                    .responder
                    .reply_error(JsonRpcError {
                        code: error_codes::METHOD_NOT_FOUND,
                        message: format!("Client does not implement method \"{other}\"."),
                        data: None,
                    })
                    .await;
            }
        }
    }

    async fn register_and_emit_approval(
        &self,
        session_id: &str,
        approval_id: String,
        event: ApprovalRequestedEvent,
        responder: RequestResponder,
        kind: ApprovalResponderKind,
    ) {
        {
            let mut map = self.inner.sessions.lock().await;
            if let Some(sess) = map.get_mut(session_id) {
                match event.kind {
                    ApprovalKind::Permission => sess.state.header.has_pending_permission = true,
                    ApprovalKind::Question => sess.state.header.has_pending_question = true,
                    ApprovalKind::CrossSessionDispatch => {}
                }
                sess.state.header.status = SessionStatus::NeedsPermission;
                sess.state.header.activity_state = AgentActivityState::NeedsPermission;
                self.push_ops_and_maybe_flush(
                    sess,
                    vec![TranscriptDeltaOp::StatusUpdate {
                        status: SessionStatus::NeedsPermission,
                        activity_state: AgentActivityState::NeedsPermission,
                        detail: None,
                        last_stop_reason: None,
                    }],
                );
            }
        }

        let mut env = Envelope::new(
            new_msg_id(),
            "approval.requested",
            now_rfc3339(),
            serde_json::to_value(&event).unwrap_or_else(|_| json!({})),
        );
        env.node_id = Some(self.inner.config.node_id.clone());

        self.inner.approvals.lock().await.insert(
            approval_id,
            PendingApprovalEntry {
                event,
                responder,
                kind,
            },
        );
        self.emit(env);
    }

    async fn mark_session_error(&self, session_id: &str, message: String) {
        let mut map = self.inner.sessions.lock().await;
        if let Some(sess) = map.get_mut(session_id) {
            sess.state.header.status = SessionStatus::Error;
            sess.state.header.activity_state = AgentActivityState::Error;
            self.push_ops_and_maybe_flush(
                sess,
                vec![TranscriptDeltaOp::StatusUpdate {
                    status: SessionStatus::Error,
                    activity_state: AgentActivityState::Error,
                    detail: Some(message),
                    last_stop_reason: None,
                }],
            );
        }
    }

    fn push_ops_and_maybe_flush(&self, sess: &mut ManagedSession, ops: Vec<TranscriptDeltaOp>) {
        if ops.is_empty() {
            return;
        }
        let mut should_flush = false;
        for op in ops {
            if sess.coalescer.push(op) {
                should_flush = true;
            }
        }
        if should_flush {
            let sid = sess.state.header.id.clone();
            let seq = sess.state.next_seq();
            if let Some(batch) = sess.coalescer.flush(&sid, seq) {
                sess.delta_ring.push(batch.clone());
                self.emit_delta(batch);
            }
        }
    }

    async fn flush_due_deltas(&self) {
        let now = Instant::now();
        let mut map = self.inner.sessions.lock().await;
        for (sid, sess) in map.iter_mut() {
            if sess.coalescer.should_flush(now) {
                let seq = sess.state.next_seq();
                if let Some(batch) = sess.coalescer.flush(sid, seq) {
                    sess.delta_ring.push(batch.clone());
                    self.emit_delta(batch);
                }
            }
        }
    }

    fn emit_delta(&self, delta: crate::hub::SessionDelta) {
        let mut env = Envelope::new(
            new_msg_id(),
            "session.delta",
            now_rfc3339(),
            serde_json::to_value(delta).unwrap_or_else(|_| json!({})),
        );
        env.node_id = Some(self.inner.config.node_id.clone());
        self.emit(env);
    }

    fn emit_ack(
        &self,
        correlation_id: String,
        detail: Option<String>,
        session: Option<SessionHeader>,
    ) {
        let payload = AckPayload {
            ok: true,
            detail,
            session,
        };
        let mut env = Envelope::new(
            new_msg_id(),
            "ack",
            now_rfc3339(),
            serde_json::to_value(payload).unwrap_or_else(|_| json!({})),
        );
        env.node_id = Some(self.inner.config.node_id.clone());
        env.correlation_id = Some(correlation_id);
        self.emit(env);
    }

    fn emit_error(&self, correlation_id: String, code: &str, message: String) {
        let payload = ErrorPayload {
            code: code.to_string(),
            message,
            retryable: false,
            details: None,
        };
        let mut env = Envelope::new(
            new_msg_id(),
            "error",
            now_rfc3339(),
            serde_json::to_value(payload).unwrap_or_else(|_| json!({})),
        );
        env.node_id = Some(self.inner.config.node_id.clone());
        env.correlation_id = Some(correlation_id);
        self.emit(env);
    }

    fn emit(&self, env: Envelope) {
        let _ = self.inner.outbound_tx.send(env);
    }

    fn find_manifest(&self, agent_id: &str) -> Option<&ProviderManifest> {
        self.inner.manifests.iter().find(|m| m.id == agent_id)
    }
}

fn build_session_snapshot(
    sess: &ManagedSession,
    pending_approvals: Vec<ApprovalRequestedEvent>,
) -> SessionSnapshotEvent {
    SessionSnapshotEvent {
        header: sess.state.header.clone(),
        seq: sess.state.seq,
        entries: sess.state.entries.clone(),
        plan: sess.state.plan.clone(),
        usage: Some(sess.state.usage.clone()),
        goal: sess.state.goal.clone(),
        config_options: sess.state.config_options.clone(),
        available_commands: sess.state.available_commands.clone(),
        pending_approvals,
    }
}

fn probe_agents(manifests: &[ProviderManifest]) -> Vec<AgentDescriptor> {
    let empty_env = BTreeMap::new();
    manifests
        .iter()
        .map(|m| {
            let fallbacks = if cfg!(windows) {
                &m.fallback_search_paths.windows
            } else {
                &m.fallback_search_paths.unix
            };
            let installed =
                resolve_executable(&m.launch.command, fallbacks, Some(&empty_env)).is_some();
            AgentDescriptor {
                id: m.id.clone(),
                name: m.name.clone(),
                provider_kind: m.provider_kind,
                is_built_in: m.is_built_in,
                installed,
                version: None,
                auth_status: AgentAuthStatus::Unknown,
                tier_label: None,
                supports_subscription_quota: m.capabilities.supports_subscription_quota,
                supports_native_steer: false,
                config_options: Vec::new(),
                available_commands: Vec::new(),
            }
        })
        .collect()
}

fn build_handoff_summary(entries: &[TranscriptEntry]) -> Option<String> {
    if entries.is_empty() {
        return None;
    }
    let mut lines = vec!["[Polyglot Session Handoff Context]".to_string()];
    for entry in entries.iter().rev().take(8).rev() {
        match entry {
            TranscriptEntry::UserPrompt { text, .. } => {
                lines.push(format!("User: {}", truncate_chars(text, 240)));
            }
            TranscriptEntry::AssistantMessage { text, .. } => {
                lines.push(format!("Assistant: {}", truncate_chars(text, 320)));
            }
            _ => {}
        }
    }
    Some(lines.join("\n"))
}

fn truncate_chars(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        s.to_string()
    } else {
        let mut out: String = s.chars().take(max_chars).collect();
        out.push_str("...");
        out
    }
}

fn current_platform() -> PlatformKind {
    if cfg!(target_os = "windows") {
        PlatformKind::Windows
    } else if cfg!(target_os = "macos") {
        PlatformKind::Macos
    } else {
        PlatformKind::Linux
    }
}

fn new_msg_id() -> String {
    format!("msg_{}", Uuid::new_v4().simple())
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    use super::*;
    use crate::acp::JsonRpcFrame;
    use crate::provider::load_provider_manifest_str;

    struct MockAcpFactory;

    impl AgentTransportFactory for MockAcpFactory {
        fn connect<'a>(
            &'a self,
            _manifest: &'a ProviderManifest,
            _working_dir: &'a str,
        ) -> Pin<Box<dyn Future<Output = Result<ConnectedTransport>> + Send + 'a>> {
            Box::pin(async move {
                let (client_read, mut server_write) = tokio::io::duplex(16384);
                let (server_read, client_write) = tokio::io::duplex(16384);

                tokio::spawn(async move {
                    let mut reader = BufReader::new(server_read);
                    let mut line = String::new();
                    while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                        let frame: JsonRpcFrame = match serde_json::from_str(line.trim()) {
                            Ok(f) => f,
                            Err(_) => {
                                line.clear();
                                continue;
                            }
                        };
                        line.clear();
                        match frame.method.as_deref() {
                            Some("initialize") => {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": frame.id,
                                    "result": {
                                        "protocolVersion": 1,
                                        "agentCapabilities": {
                                            "loadSession": true,
                                            "sessionCapabilities": { "resume": {} }
                                        },
                                        "agentInfo": { "name": "MockAgent", "version": "1.0.0" }
                                    }
                                });
                                server_write
                                    .write_all(format!("{resp}\n").as_bytes())
                                    .await
                                    .unwrap();
                            }
                            Some("session/new") => {
                                let resp = json!({
                                    "jsonrpc": "2.0",
                                    "id": frame.id,
                                    "result": { "sessionId": "acp-mock-1" }
                                });
                                server_write
                                    .write_all(format!("{resp}\n").as_bytes())
                                    .await
                                    .unwrap();
                            }
                            Some("session/prompt") => {
                                // Emit permission request first.
                                let perm = json!({
                                    "jsonrpc": "2.0",
                                    "id": 77,
                                    "method": "session/request_permission",
                                    "params": {
                                        "sessionId": "acp-mock-1",
                                        "toolCall": { "toolCallId": "tc1", "title": "Run tests", "kind": "execute" },
                                        "options": [
                                            { "optionId": "allow_once", "name": "Allow once", "kind": "allow_once" }
                                        ]
                                    }
                                });
                                server_write
                                    .write_all(format!("{perm}\n").as_bytes())
                                    .await
                                    .unwrap();
                                server_write.flush().await.unwrap();

                                // Wait for permission decision reply from engine.
                                let mut perm_reply = String::new();
                                reader.read_line(&mut perm_reply).await.unwrap();
                                let reply_frame: JsonRpcFrame =
                                    serde_json::from_str(perm_reply.trim()).unwrap();
                                assert_eq!(
                                    reply_frame.result.unwrap()["outcome"]["optionId"],
                                    "allow_once"
                                );

                                // Stream assistant chunks and finish turn.
                                let chunk1 = json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": "acp-mock-1",
                                        "update": {
                                            "sessionUpdate": "agent_message_chunk",
                                            "content": { "type": "text", "text": "All tests " }
                                        }
                                    }
                                });
                                let chunk2 = json!({
                                    "jsonrpc": "2.0",
                                    "method": "session/update",
                                    "params": {
                                        "sessionId": "acp-mock-1",
                                        "update": {
                                            "sessionUpdate": "agent_message_chunk",
                                            "content": { "type": "text", "text": "passed!" }
                                        }
                                    }
                                });
                                let done = json!({
                                    "jsonrpc": "2.0",
                                    "id": frame.id,
                                    "result": { "stopReason": "end_turn" }
                                });
                                server_write
                                    .write_all(format!("{chunk1}\n{chunk2}\n{done}\n").as_bytes())
                                    .await
                                    .unwrap();
                            }
                            _ => {}
                        }
                        server_write.flush().await.unwrap();
                    }
                });

                let (peer, events) = JsonRpcPeer::spawn(client_read, client_write);
                Ok(ConnectedTransport {
                    peer,
                    events,
                    child: None,
                })
            })
        }
    }

    #[tokio::test]
    async fn full_engine_session_prompt_approval_delta_and_fts() {
        let yaml = include_str!("../../../spec/providers/antigravity.yaml");
        let manifest = load_provider_manifest_str(yaml, "antigravity.yaml").unwrap();
        let config = EngineConfig {
            node_id: "node-test-1".to_string(),
            node_name: "Test Daemon".to_string(),
            manifests: vec![manifest],
            ..Default::default()
        };
        let engine = AcpdEngine::with_transport_factory(config, Arc::new(MockAcpFactory))
            .await
            .expect("create engine");
        let mut rx = engine.subscribe_events();

        // 1. Create session via Hub Protocol v1 envelope.
        let create_env = Envelope::new(
            "req-create",
            "session.create",
            now_rfc3339(),
            json!({ "workspacePath": "/repo", "agentId": "agy", "title": "Engine E2E" }),
        );
        engine.handle_envelope(create_env).await;

        let session_id = loop {
            let ev = rx.recv().await.unwrap();
            if ev.message_type == "ack" && ev.correlation_id.as_deref() == Some("req-create") {
                break ev.payload["session"]["id"].as_str().unwrap().to_string();
            }
        };

        // 2. Send prompt -> engine spawns mock ACP -> emits approval.requested.
        let prompt_env = Envelope::new(
            "req-prompt",
            "prompt.send",
            now_rfc3339(),
            json!({ "sessionId": session_id, "prompt": "Run cargo test" }),
        );
        engine.handle_envelope(prompt_env).await;

        let approval_id = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let ev = rx.recv().await.unwrap();
                if ev.message_type == "approval.requested" {
                    break ev.payload["approvalId"].as_str().unwrap().to_string();
                }
            }
        })
        .await
        .expect("approval requested");

        // 3. Approve permission -> agent finishes turn -> deltas stream -> SQLite persists!
        let decide_env = Envelope::new(
            "req-approve",
            "approval.decide",
            now_rfc3339(),
            json!({
                "approvalId": approval_id,
                "sessionId": session_id,
                "decidedByDeviceId": "dev-phone",
                "outcome": { "kind": "permission_selected", "optionId": "allow_once" }
            }),
        );
        engine.handle_envelope(decide_env).await;

        let mut saw_done = false;
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Ok(ev) = rx.recv().await {
                if ev.message_type == "session.delta" {
                    if let Some(ops) = ev.payload["ops"].as_array() {
                        for op in ops {
                            if op["op"] == "status_update" && op["activityState"] == "done" {
                                saw_done = true;
                            }
                        }
                    }
                    if saw_done {
                        break;
                    }
                }
            }
        })
        .await
        .expect("turn finished");
        assert!(saw_done);

        // 4. Subscribe -> snapshot contains full normalized transcript.
        let sub_env = Envelope::new(
            "req-sub",
            "session.subscribe",
            now_rfc3339(),
            json!({ "sessionId": session_id }),
        );
        engine.handle_envelope(sub_env).await;
        let snap = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let ev = rx.recv().await.unwrap();
                if ev.message_type == "session.snapshot" {
                    break ev;
                }
            }
        })
        .await
        .expect("snapshot");
        let entries = snap.payload["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0]["type"], "user_prompt");
        assert_eq!(entries[1]["type"], "assistant_message");
        assert_eq!(entries[1]["text"], "All tests passed!");

        // 5. FTS5 search finds persisted assistant transcript!
        let hits = engine
            .store()
            .search_fts("passed".to_string(), 10)
            .await
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].session_id, session_id);
    }

    #[tokio::test]
    async fn engine_recognizes_desktop_host_rpcs_with_structured_error() {
        let engine = AcpdEngine::new(EngineConfig::default())
            .await
            .expect("engine");
        let mut rx = engine.subscribe_events();

        for msg_type in [
            "session.shell",
            "shell.highlight",
            "shell.complete",
            "node.skills.list",
            "node.file.read",
            "node.file.write",
            "node.mcp.call",
        ] {
            let req_id = format!("req-{msg_type}");
            let env = Envelope::new(req_id.clone(), msg_type, now_rfc3339(), json!({}));
            engine.handle_envelope(env).await;

            let reply = tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    let ev = rx.recv().await.unwrap();
                    if ev.correlation_id.as_deref() == Some(req_id.as_str()) {
                        break ev;
                    }
                }
            })
            .await
            .expect("error reply");
            assert_eq!(reply.message_type, "error");
            assert_eq!(reply.payload["code"], "unsupported_in_headless_acpd");
        }
    }
}
