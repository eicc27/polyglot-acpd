//! Dual-surface C-ABI FFI boundary for embedding `acpd-core` into `polyglot-client` Desktop.
//!
//! Exposes two complementary zero-IPC-hop surfaces over a single embedded Tokio runtime:
//! 1. **Low-level ACP Connection Transport (`acpd_conn_*`):** Drop-in native replacement for
//!    Flutter's `packages/acp` + `AgentConnection` (Win32 Job Objects / Unix process groups,
//!    streaming NDJSON JSON-RPC 2.0 peer, wire logs, stderr streaming, and zero-polling push
//!    callbacks via Dart `NativeCallable.listener`).
//! 2. **High-level Node/Hub Protocol v1 Engine (`acpd_engine_*`):** Stateless-disk ACP runtime
//!    (3-tier cold resume via `session.hydrate`, 16 ms coalesced deltas, in-memory sync ring,
//!    single-winner approvals) matching `acpd-daemon` 1:1.

#![deny(unsafe_op_in_unsafe_fn)]

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::ffi::{c_char, c_void, CStr, CString};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use acpd_core::acp::{JsonRpcError, JsonRpcId};
use acpd_core::engine::{AcpdEngine, EngineConfig};
use acpd_core::error::AcpdError;
use acpd_core::hub::{Envelope, NodeKind};
use acpd_core::process::{resolve_executable, ManagedChild, SpawnConfig};
use acpd_core::provider::{load_provider_manifest_str, ProviderManifest};
use acpd_core::transport::{JsonRpcPeer, PeerEvent, RequestResponder};
use acpd_core::HUB_PROTOCOL_VERSION;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::runtime::Runtime;
use tokio::sync::Mutex as AsyncMutex;

/// Asynchronous event callback pushed from Rust worker tasks to the host (e.g. Dart
/// `NativeCallable.listener`).
///
/// Ownership rule: `event_json` is a freshly allocated UTF-8 C string that the receiver MUST
/// release by calling [`acpd_free_string`] once read.
pub type AcpdEventCallback = extern "C" fn(event_json: *mut c_char, user_data: *mut c_void);

#[derive(Clone, Copy)]
struct CallbackTarget {
    callback: AcpdEventCallback,
    user_data: usize,
}

impl CallbackTarget {
    fn invoke(self, json_text: String) {
        let ptr = into_c_string(json_text);
        (self.callback)(ptr, self.user_data as *mut c_void);
    }
}

struct EventSink {
    target: Mutex<Option<CallbackTarget>>,
    queue: Mutex<VecDeque<String>>,
    notify: Condvar,
}

impl EventSink {
    fn new(target: Option<CallbackTarget>) -> Arc<Self> {
        Arc::new(Self {
            target: Mutex::new(target),
            queue: Mutex::new(VecDeque::new()),
            notify: Condvar::new(),
        })
    }

    fn set_target(&self, target: Option<CallbackTarget>) {
        if let Ok(mut guard) = self.target.lock() {
            *guard = target;
        }
    }

    fn clear_target(&self) {
        self.set_target(None);
    }

    fn emit(&self, json_text: String) {
        let target = self.target.lock().ok().and_then(|g| *g);
        if let Some(cb) = target {
            cb.invoke(json_text);
            return;
        }
        if let Ok(mut q) = self.queue.lock() {
            if q.len() >= 2048 {
                q.pop_front();
            }
            q.push_back(json_text);
            self.notify.notify_one();
        }
    }

    fn poll(&self, timeout_ms: u32) -> Option<String> {
        let Ok(mut q) = self.queue.lock() else {
            return None;
        };
        if let Some(item) = q.pop_front() {
            return Some(item);
        }
        if timeout_ms == 0 {
            return None;
        }
        let (mut q, _) = self
            .notify
            .wait_timeout(q, Duration::from_millis(timeout_ms as u64))
            .ok()?;
        q.pop_front()
    }
}

struct ManagedConnection {
    peer: JsonRpcPeer,
    child: Arc<AsyncMutex<Option<ManagedChild>>>,
    pending_incoming: Arc<AsyncMutex<HashMap<String, RequestResponder>>>,
    sink: Arc<EventSink>,
}

/// Opaque handle representing an embedded `polyglot-acpd` runtime + engine + connection registry.
pub struct AcpdHandle {
    pub protocol_version: u32,
    runtime: Runtime,
    engine: AcpdEngine,
    engine_sink: Arc<EventSink>,
    next_conn_id: AtomicU64,
    connections: Mutex<HashMap<u64, Arc<ManagedConnection>>>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FfiEngineConfig {
    #[serde(default)]
    node_id: Option<String>,
    #[serde(default)]
    node_name: Option<String>,
    #[serde(default)]
    providers_dir: Option<String>,
    #[serde(default)]
    data_dir: Option<String>,
    #[serde(default)]
    manifests_yaml: Vec<String>,
    #[serde(default)]
    coalesce_window_ms: Option<u32>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FfiSpawnConfig {
    command: String,
    #[serde(default)]
    args: Vec<String>,
    #[serde(default)]
    working_directory: Option<String>,
    #[serde(default)]
    env: BTreeMap<String, String>,
    #[serde(default)]
    fallback_search_paths: Vec<String>,
}

fn into_c_string(s: String) -> *mut c_char {
    CString::new(s)
        .unwrap_or_else(|_| {
            CString::new(r#"{"ok":false,"error":"interior nul byte"}"#)
                .expect("static fallback has no nul byte")
        })
        .into_raw()
}

fn json_c_string(val: Value) -> *mut c_char {
    into_c_string(val.to_string())
}

unsafe fn read_optional_c_str(ptr: *const c_char) -> Result<Option<String>, String> {
    if ptr.is_null() {
        return Ok(None);
    }
    let s = unsafe { CStr::from_ptr(ptr) }
        .to_str()
        .map_err(|e| format!("invalid UTF-8: {e}"))?;
    Ok(Some(s.to_string()))
}

fn create_handle_internal(cfg: FfiEngineConfig) -> Result<AcpdHandle, String> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(32)
        .thread_keep_alive(Duration::from_secs(3))
        .thread_name("acpd-ffi-rt")
        .enable_all()
        .build()
        .map_err(|e| format!("failed to build tokio runtime: {e}"))?;

    let mut manifests: Vec<ProviderManifest> = Vec::new();
    for (idx, yaml) in cfg.manifests_yaml.iter().enumerate() {
        let parsed = load_provider_manifest_str(yaml, &format!("<ffi-manifest-{idx}>"))
            .map_err(|e| e.to_string())?;
        manifests.push(parsed);
    }

    let _ = cfg.data_dir;
    let engine_config = EngineConfig {
        node_id: cfg.node_id.unwrap_or_else(|| "desktop-ffi".to_string()),
        node_name: cfg
            .node_name
            .unwrap_or_else(|| "Polyglot Desktop FFI".to_string()),
        node_kind: NodeKind::Desktop,
        providers_dir: cfg.providers_dir.map(PathBuf::from),
        manifests,
        coalesce_window_ms: cfg
            .coalesce_window_ms
            .unwrap_or(acpd_core::DEFAULT_DELTA_COALESCE_WINDOW_MS),
    };

    let engine = runtime
        .block_on(AcpdEngine::new(engine_config))
        .map_err(|e| e.to_string())?;

    let engine_sink = EventSink::new(None);
    let mut rx = engine.subscribe_events();
    let sink_for_task = Arc::clone(&engine_sink);
    runtime.spawn(async move {
        loop {
            match rx.recv().await {
                Ok(env) => {
                    if let Ok(encoded) = serde_json::to_string(&env) {
                        sink_for_task.emit(encoded);
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                    let lagged = json!({
                        "v": HUB_PROTOCOL_VERSION,
                        "type": "engine.lagged",
                        "payload": { "skipped": skipped },
                    });
                    sink_for_task.emit(lagged.to_string());
                    continue;
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            }
        }
    });

    Ok(AcpdHandle {
        protocol_version: HUB_PROTOCOL_VERSION,
        runtime,
        engine,
        engine_sink,
        next_conn_id: AtomicU64::new(1),
        connections: Mutex::new(HashMap::new()),
    })
}

/// Returns the supported Polyglot Node/Hub Protocol version (`1`).
#[no_mangle]
pub extern "C" fn acpd_protocol_version() -> u32 {
    HUB_PROTOCOL_VERSION
}

/// Allocates a new embedded [`AcpdHandle`] with default in-memory settings.
/// Caller owns the pointer and must release it via [`acpd_destroy`].
#[no_mangle]
pub extern "C" fn acpd_create() -> *mut AcpdHandle {
    match create_handle_internal(FfiEngineConfig::default()) {
        Ok(handle) => Box::into_raw(Box::new(handle)),
        Err(_) => std::ptr::null_mut(),
    }
}

/// Allocates a new embedded [`AcpdHandle`] configured via JSON (`FfiEngineConfig`).
/// Returns null if configuration or initialization fails.
///
/// # Safety
/// `config_json` must be null or a valid, null-terminated UTF-8 C string.
#[no_mangle]
pub unsafe extern "C" fn acpd_create_with_config(config_json: *const c_char) -> *mut AcpdHandle {
    let cfg = match unsafe { read_optional_c_str(config_json) } {
        Ok(Some(raw)) if !raw.trim().is_empty() => {
            match serde_json::from_str::<FfiEngineConfig>(&raw) {
                Ok(c) => c,
                Err(_) => return std::ptr::null_mut(),
            }
        }
        Ok(_) => FfiEngineConfig::default(),
        Err(_) => return std::ptr::null_mut(),
    };
    match create_handle_internal(cfg) {
        Ok(handle) => Box::into_raw(Box::new(handle)),
        Err(_) => std::ptr::null_mut(),
    }
}

/// Releases an [`AcpdHandle`] created by [`acpd_create`] or [`acpd_create_with_config`],
/// terminating all active child process trees and clearing all callbacks before returning.
///
/// # Safety
/// `handle` must be either null or a valid pointer previously returned by
/// [`acpd_create`] / [`acpd_create_with_config`] that has not already been destroyed.
#[no_mangle]
pub unsafe extern "C" fn acpd_destroy(handle: *mut AcpdHandle) {
    if handle.is_null() {
        return;
    }
    let handle = unsafe { Box::from_raw(handle) };
    let AcpdHandle {
        runtime,
        engine,
        engine_sink,
        connections,
        ..
    } = *handle;
    engine_sink.clear_target();

    let conns: Vec<Arc<ManagedConnection>> = connections
        .lock()
        .map(|mut map| map.drain().map(|(_, v)| v).collect())
        .unwrap_or_default();

    runtime.block_on(async move {
        for conn in conns {
            conn.sink.clear_target();
            conn.peer.close().await;
            let mut child_guard = conn.child.lock().await;
            if let Some(mut child) = child_guard.take() {
                child.kill_tree().await;
            }
        }
        engine.shutdown().await;
    });

    runtime.shutdown_timeout(Duration::from_secs(2));
}

/// Parses a YAML provider manifest string and returns a newly allocated UTF-8
/// JSON representation (`{"ok":true,"manifest":...}` or `{"ok":false,"error":...}`).
///
/// Caller must free the returned pointer using [`acpd_free_string`].
///
/// # Safety
/// `yaml` must be a valid, null-terminated UTF-8 C string pointer (or null).
#[no_mangle]
pub unsafe extern "C" fn acpd_parse_provider_manifest_json(yaml: *const c_char) -> *mut c_char {
    let payload = match unsafe { read_optional_c_str(yaml) } {
        Ok(Some(text)) => match load_provider_manifest_str(&text, "<ffi>") {
            Ok(manifest) => json!({ "ok": true, "manifest": manifest }),
            Err(err) => json!({ "ok": false, "error": err.to_string() }),
        },
        Ok(None) => json!({ "ok": false, "error": "yaml pointer was null" }),
        Err(err) => json!({ "ok": false, "error": err }),
    };
    json_c_string(payload)
}

/// Resolves an executable path using Rust `acpd-core` PATH + fallback-template rules.
/// Returns `{"ok":true,"path":"..."}` or `{"ok":true,"path":null}`.
///
/// # Safety
/// `command` and `fallbacks_json` must be null or valid null-terminated UTF-8 C strings.
#[no_mangle]
pub unsafe extern "C" fn acpd_resolve_executable_json(
    command: *const c_char,
    fallbacks_json: *const c_char,
) -> *mut c_char {
    let cmd = match unsafe { read_optional_c_str(command) } {
        Ok(Some(c)) => c,
        Ok(None) => return json_c_string(json!({ "ok": false, "error": "command was null" })),
        Err(err) => return json_c_string(json!({ "ok": false, "error": err })),
    };
    let fallbacks: Vec<String> = match unsafe { read_optional_c_str(fallbacks_json) } {
        Ok(Some(raw)) if !raw.trim().is_empty() => serde_json::from_str(&raw).unwrap_or_default(),
        _ => Vec::new(),
    };
    let resolved =
        resolve_executable(&cmd, &fallbacks, None).map(|p| p.to_string_lossy().to_string());
    json_c_string(json!({ "ok": true, "path": resolved }))
}

// ---------------------------------------------------------------------------
// Surface 1: Low-Level ACP Connection Transport (`acpd_conn_*`)
// ---------------------------------------------------------------------------

/// Spawns a supervised ACP agent subprocess (Win32 Job Object / Unix process group) and attaches
/// a Rust Tokio NDJSON [`JsonRpcPeer`].
///
/// Returns `{"ok":true,"connId":<u64>,"pid":<u32>,"resolvedExecutable":"..."}` or an error JSON.
///
/// # Safety
/// `handle` must be a valid [`AcpdHandle`] pointer. `config_json` must be a valid null-terminated
/// UTF-8 C string. If `callback` is `Some`, it must remain valid until `acpd_conn_close` or
/// `acpd_destroy` completes.
#[no_mangle]
pub unsafe extern "C" fn acpd_conn_spawn(
    handle: *mut AcpdHandle,
    config_json: *const c_char,
    callback: Option<AcpdEventCallback>,
    user_data: *mut c_void,
) -> *mut c_char {
    let Some(handle) = (unsafe { handle.as_ref() }) else {
        return json_c_string(json!({ "ok": false, "error": "handle was null" }));
    };
    let raw_cfg = match unsafe { read_optional_c_str(config_json) } {
        Ok(Some(s)) => s,
        Ok(None) => return json_c_string(json!({ "ok": false, "error": "config_json was null" })),
        Err(e) => return json_c_string(json!({ "ok": false, "error": e })),
    };
    let cfg: FfiSpawnConfig = match serde_json::from_str(&raw_cfg) {
        Ok(c) => c,
        Err(e) => {
            return json_c_string(
                json!({ "ok": false, "error": format!("invalid config_json: {e}") }),
            )
        }
    };

    let spawn_cfg = SpawnConfig {
        command: cfg.command,
        args: cfg.args,
        working_dir: cfg.working_directory.map(PathBuf::from),
        env: cfg.env,
        fallback_search_paths: cfg.fallback_search_paths,
    };

    let target = callback.map(|cb| CallbackTarget {
        callback: cb,
        user_data: user_data as usize,
    });
    let sink = EventSink::new(target);

    let spawn_res = handle.runtime.block_on(async {
        let mut child = ManagedChild::spawn(&spawn_cfg)?;
        let resolved_exec = child.resolved_executable().to_string_lossy().to_string();
        let pid = child.id().unwrap_or(0);
        let stdin = child
            .take_stdin()
            .ok_or_else(|| AcpdError::Transport("child stdin unavailable".to_string()))?;
        let stdout = child
            .take_stdout()
            .ok_or_else(|| AcpdError::Transport("child stdout unavailable".to_string()))?;
        let stderr = child.take_stderr();
        let (peer, events) = JsonRpcPeer::spawn(stdout, stdin);
        Ok::<_, AcpdError>((child, resolved_exec, pid, peer, events, stderr))
    });

    let (child, resolved_exec, pid, peer, mut events, stderr) = match spawn_res {
        Ok(tuple) => tuple,
        Err(err) => {
            let not_found = matches!(err, AcpdError::NotFound(_));
            return json_c_string(json!({
                "ok": false,
                "error": err.to_string(),
                "notFound": not_found,
            }));
        }
    };

    let conn_id = handle.next_conn_id.fetch_add(1, Ordering::Relaxed);
    let child_arc = Arc::new(AsyncMutex::new(Some(child)));
    let pending_incoming = Arc::new(AsyncMutex::new(HashMap::<String, RequestResponder>::new()));

    // Spawn stderr reader task.
    if let Some(stderr_stream) = stderr {
        let stderr_sink = Arc::clone(&sink);
        handle.runtime.spawn(async move {
            let mut reader = BufReader::new(stderr_stream);
            let mut line = String::new();
            loop {
                line.clear();
                match reader.read_line(&mut line).await {
                    Ok(0) => break,
                    Ok(_) => {
                        let clean = line.trim_end_matches(&['\r', '\n'][..]);
                        stderr_sink.emit(
                            json!({
                                "type": "stderr_line",
                                "line": clean,
                            })
                            .to_string(),
                        );
                    }
                    Err(_) => break,
                }
            }
        });
    }

    // Spawn peer event forwarder + child exit watcher.
    let ev_sink = Arc::clone(&sink);
    let ev_pending = Arc::clone(&pending_incoming);
    let ev_child = Arc::clone(&child_arc);
    handle.runtime.spawn(async move {
        while let Some(ev) = events.recv().await {
            match ev {
                PeerEvent::WireLog(wl) => {
                    ev_sink.emit(
                        json!({
                            "type": "wire_log",
                            "direction": wl.direction,
                            "timestamp": wl.timestamp,
                            "rawLine": wl.raw_line,
                        })
                        .to_string(),
                    );
                }
                PeerEvent::Notification { method, params } => {
                    ev_sink.emit(
                        json!({
                            "type": "notification",
                            "method": method,
                            "params": params,
                        })
                        .to_string(),
                    );
                }
                PeerEvent::IncomingRequest(req) => {
                    let id_key = serde_json::to_string(&req.id).unwrap_or_default();
                    let id_val = serde_json::to_value(&req.id).unwrap_or(Value::Null);
                    ev_pending.lock().await.insert(id_key, req.responder);
                    ev_sink.emit(
                        json!({
                            "type": "incoming_request",
                            "id": id_val,
                            "method": req.method,
                            "params": req.params,
                        })
                        .to_string(),
                    );
                }
                PeerEvent::ProtocolError(msg) => {
                    ev_sink.emit(
                        json!({
                            "type": "protocol_error",
                            "message": msg,
                        })
                        .to_string(),
                    );
                }
                PeerEvent::Closed => {
                    ev_sink.emit(json!({ "type": "closed" }).to_string());
                    break;
                }
            }
        }

        // Wait for process exit code after stdout closes.
        let exit_code = {
            let mut guard = ev_child.lock().await;
            if let Some(child) = guard.as_mut() {
                child.wait().await.unwrap_or(-1)
            } else {
                0
            }
        };
        ev_sink.emit(
            json!({
                "type": "exited",
                "exitCode": exit_code,
            })
            .to_string(),
        );
    });

    let managed = Arc::new(ManagedConnection {
        peer,
        child: child_arc,
        pending_incoming,
        sink,
    });
    if let Ok(mut map) = handle.connections.lock() {
        map.insert(conn_id, managed);
    }

    json_c_string(json!({
        "ok": true,
        "connId": conn_id,
        "pid": pid,
        "resolvedExecutable": resolved_exec,
    }))
}

/// Sends an asynchronous JSON-RPC 2.0 request on `conn_id`. The correlated result/error is
/// emitted as an event (`rpc_response`, `rpc_error`, or `rpc_transport_error`) carrying `callId`.
///
/// # Safety
/// `handle` must be valid. `method` must be a valid UTF-8 C string; `params_json` may be null.
#[no_mangle]
pub unsafe extern "C" fn acpd_conn_rpc_request(
    handle: *mut AcpdHandle,
    conn_id: u64,
    call_id: u64,
    method: *const c_char,
    params_json: *const c_char,
) -> *mut c_char {
    let Some(handle) = (unsafe { handle.as_ref() }) else {
        return json_c_string(json!({ "ok": false, "error": "handle was null" }));
    };
    let method = match unsafe { read_optional_c_str(method) } {
        Ok(Some(m)) => m,
        Ok(None) => return json_c_string(json!({ "ok": false, "error": "method was null" })),
        Err(e) => return json_c_string(json!({ "ok": false, "error": e })),
    };
    let params: Option<Value> = match unsafe { read_optional_c_str(params_json) } {
        Ok(Some(raw)) if !raw.trim().is_empty() => match serde_json::from_str(&raw) {
            Ok(v) => Some(v),
            Err(e) => {
                return json_c_string(
                    json!({ "ok": false, "error": format!("invalid params_json: {e}") }),
                )
            }
        },
        Ok(_) => None,
        Err(e) => return json_c_string(json!({ "ok": false, "error": e })),
    };

    let conn = handle
        .connections
        .lock()
        .ok()
        .and_then(|map| map.get(&conn_id).cloned());
    let Some(conn) = conn else {
        return json_c_string(json!({ "ok": false, "error": format!("unknown connId {conn_id}") }));
    };

    let peer = conn.peer.clone();
    let sink = Arc::clone(&conn.sink);
    handle.runtime.spawn(async move {
        match peer.send_request(&method, params).await {
            Ok(result) => {
                sink.emit(
                    json!({
                        "type": "rpc_response",
                        "callId": call_id,
                        "result": result,
                    })
                    .to_string(),
                );
            }
            Err(AcpdError::Rpc {
                code,
                message,
                data,
                ..
            }) => {
                sink.emit(
                    json!({
                        "type": "rpc_error",
                        "callId": call_id,
                        "code": code,
                        "message": message,
                        "data": data,
                    })
                    .to_string(),
                );
            }
            Err(err) => {
                sink.emit(
                    json!({
                        "type": "rpc_transport_error",
                        "callId": call_id,
                        "message": err.to_string(),
                    })
                    .to_string(),
                );
            }
        }
    });

    json_c_string(json!({ "ok": true }))
}

/// Sends a fire-and-forget JSON-RPC 2.0 notification (`session/cancel`, etc.) on `conn_id`.
///
/// # Safety
/// `handle` must be valid. `method` must be a valid UTF-8 C string; `params_json` may be null.
#[no_mangle]
pub unsafe extern "C" fn acpd_conn_rpc_notify(
    handle: *mut AcpdHandle,
    conn_id: u64,
    method: *const c_char,
    params_json: *const c_char,
) -> *mut c_char {
    let Some(handle) = (unsafe { handle.as_ref() }) else {
        return json_c_string(json!({ "ok": false, "error": "handle was null" }));
    };
    let method = match unsafe { read_optional_c_str(method) } {
        Ok(Some(m)) => m,
        Ok(None) => return json_c_string(json!({ "ok": false, "error": "method was null" })),
        Err(e) => return json_c_string(json!({ "ok": false, "error": e })),
    };
    let params: Option<Value> = match unsafe { read_optional_c_str(params_json) } {
        Ok(Some(raw)) if !raw.trim().is_empty() => match serde_json::from_str(&raw) {
            Ok(v) => Some(v),
            Err(e) => {
                return json_c_string(
                    json!({ "ok": false, "error": format!("invalid params_json: {e}") }),
                )
            }
        },
        Ok(_) => None,
        Err(e) => return json_c_string(json!({ "ok": false, "error": e })),
    };

    let conn = handle
        .connections
        .lock()
        .ok()
        .and_then(|map| map.get(&conn_id).cloned());
    let Some(conn) = conn else {
        return json_c_string(json!({ "ok": false, "error": format!("unknown connId {conn_id}") }));
    };

    let res = handle
        .runtime
        .block_on(conn.peer.send_notification(&method, params));
    match res {
        Ok(()) => json_c_string(json!({ "ok": true })),
        Err(err) => json_c_string(json!({ "ok": false, "error": err.to_string() })),
    }
}

/// Replies to an incoming agent JSON-RPC request (`session/request_permission`, `elicitation/create`,
/// `_x.ai/ask_user_question`). Pass either `result_json` or `error_json`.
///
/// # Safety
/// `handle` must be valid; non-null C string pointers must be valid UTF-8.
#[no_mangle]
pub unsafe extern "C" fn acpd_conn_respond_incoming(
    handle: *mut AcpdHandle,
    conn_id: u64,
    rpc_id_json: *const c_char,
    result_json: *const c_char,
    error_json: *const c_char,
) -> *mut c_char {
    let Some(handle) = (unsafe { handle.as_ref() }) else {
        return json_c_string(json!({ "ok": false, "error": "handle was null" }));
    };
    let id_raw = match unsafe { read_optional_c_str(rpc_id_json) } {
        Ok(Some(s)) => s,
        Ok(None) => return json_c_string(json!({ "ok": false, "error": "rpc_id_json was null" })),
        Err(e) => return json_c_string(json!({ "ok": false, "error": e })),
    };
    let rpc_id: JsonRpcId = match serde_json::from_str(&id_raw) {
        Ok(id) => id,
        Err(e) => {
            return json_c_string(
                json!({ "ok": false, "error": format!("invalid rpc_id_json: {e}") }),
            )
        }
    };
    let id_key = serde_json::to_string(&rpc_id).unwrap_or_default();

    let result_val: Option<Value> = match unsafe { read_optional_c_str(result_json) } {
        Ok(Some(raw)) if !raw.trim().is_empty() => match serde_json::from_str(&raw) {
            Ok(v) => Some(v),
            Err(e) => return json_c_string(json!({ "ok": false, "error": e.to_string() })),
        },
        Ok(_) => None,
        Err(e) => return json_c_string(json!({ "ok": false, "error": e })),
    };
    let error_val: Option<JsonRpcError> = match unsafe { read_optional_c_str(error_json) } {
        Ok(Some(raw)) if !raw.trim().is_empty() => match serde_json::from_str(&raw) {
            Ok(v) => Some(v),
            Err(e) => return json_c_string(json!({ "ok": false, "error": e.to_string() })),
        },
        Ok(_) => None,
        Err(e) => return json_c_string(json!({ "ok": false, "error": e })),
    };

    let conn = handle
        .connections
        .lock()
        .ok()
        .and_then(|map| map.get(&conn_id).cloned());
    let Some(conn) = conn else {
        return json_c_string(json!({ "ok": false, "error": format!("unknown connId {conn_id}") }));
    };

    let res = handle.runtime.block_on(async {
        let responder = conn.pending_incoming.lock().await.remove(&id_key);
        if let Some(resp) = responder {
            if let Some(err) = error_val {
                resp.reply_error(err).await
            } else {
                resp.reply_result(result_val.unwrap_or_else(|| json!({})))
                    .await
            }
        } else {
            conn.peer
                .send_raw_response(rpc_id, result_val, error_val)
                .await
        }
    });

    match res {
        Ok(()) => json_c_string(json!({ "ok": true })),
        Err(err) => json_c_string(json!({ "ok": false, "error": err.to_string() })),
    }
}

/// Polls the next queued connection event when no callback was registered on [`acpd_conn_spawn`].
/// Returns null if no event arrives within `timeout_ms`. Caller frees non-null strings with
/// [`acpd_free_string`].
///
/// # Safety
/// `handle` must be null or a valid [`AcpdHandle`] pointer.
#[no_mangle]
pub unsafe extern "C" fn acpd_conn_poll_event(
    handle: *mut AcpdHandle,
    conn_id: u64,
    timeout_ms: u32,
) -> *mut c_char {
    let Some(handle) = (unsafe { handle.as_ref() }) else {
        return std::ptr::null_mut();
    };
    let conn = handle
        .connections
        .lock()
        .ok()
        .and_then(|map| map.get(&conn_id).cloned());
    let Some(conn) = conn else {
        return std::ptr::null_mut();
    };
    match conn.sink.poll(timeout_ms) {
        Some(ev) => into_c_string(ev),
        None => std::ptr::null_mut(),
    }
}

/// Closes a spawned ACP connection, clears its callback, and kills its entire subprocess tree.
///
/// # Safety
/// `handle` must be null or a valid [`AcpdHandle`] pointer.
#[no_mangle]
pub unsafe extern "C" fn acpd_conn_close(handle: *mut AcpdHandle, conn_id: u64) -> *mut c_char {
    let Some(handle) = (unsafe { handle.as_ref() }) else {
        return json_c_string(json!({ "ok": false, "error": "handle was null" }));
    };
    let conn = handle
        .connections
        .lock()
        .ok()
        .and_then(|mut map| map.remove(&conn_id));
    let Some(conn) = conn else {
        return json_c_string(json!({ "ok": true, "alreadyClosed": true }));
    };
    conn.sink.clear_target();
    handle.runtime.block_on(async move {
        conn.peer.close().await;
        let mut guard = conn.child.lock().await;
        if let Some(mut child) = guard.take() {
            child.kill_tree().await;
        }
    });
    json_c_string(json!({ "ok": true }))
}

// ---------------------------------------------------------------------------
// Surface 2: High-Level Node/Hub Protocol v1 Engine (`acpd_engine_*`)
// ---------------------------------------------------------------------------

/// Installs or clears the zero-polling push callback for outgoing Hub Protocol v1 envelopes
/// emitted by the embedded [`AcpdEngine`].
///
/// # Safety
/// `handle` must be valid. If `callback` is `Some`, it must remain valid until cleared or
/// [`acpd_destroy`] completes.
#[no_mangle]
pub unsafe extern "C" fn acpd_engine_set_event_callback(
    handle: *mut AcpdHandle,
    callback: Option<AcpdEventCallback>,
    user_data: *mut c_void,
) -> *mut c_char {
    let Some(handle) = (unsafe { handle.as_ref() }) else {
        return json_c_string(json!({ "ok": false, "error": "handle was null" }));
    };
    handle
        .engine_sink
        .set_target(callback.map(|cb| CallbackTarget {
            callback: cb,
            user_data: user_data as usize,
        }));
    json_c_string(json!({ "ok": true }))
}

/// Returns the embedded engine's `node.register` Hub Protocol v1 envelope JSON.
///
/// # Safety
/// `handle` must be null or a valid [`AcpdHandle`] pointer.
#[no_mangle]
pub unsafe extern "C" fn acpd_engine_register_json(handle: *mut AcpdHandle) -> *mut c_char {
    let Some(handle) = (unsafe { handle.as_ref() }) else {
        return json_c_string(json!({ "ok": false, "error": "handle was null" }));
    };
    let env = handle
        .runtime
        .block_on(handle.engine.build_node_register_envelope());
    match serde_json::to_string(&env) {
        Ok(s) => into_c_string(s),
        Err(e) => json_c_string(json!({ "ok": false, "error": e.to_string() })),
    }
}

/// Returns the embedded engine's current `node.inventory` Hub Protocol v1 envelope JSON.
///
/// # Safety
/// `handle` must be null or a valid [`AcpdHandle`] pointer.
#[no_mangle]
pub unsafe extern "C" fn acpd_engine_inventory_json(handle: *mut AcpdHandle) -> *mut c_char {
    let Some(handle) = (unsafe { handle.as_ref() }) else {
        return json_c_string(json!({ "ok": false, "error": "handle was null" }));
    };
    let env = handle
        .runtime
        .block_on(handle.engine.build_node_inventory_envelope());
    match serde_json::to_string(&env) {
        Ok(s) => into_c_string(s),
        Err(e) => json_c_string(json!({ "ok": false, "error": e.to_string() })),
    }
}

/// Submits a Polyglot Node/Hub Protocol v1 [`Envelope`] JSON string into the embedded [`AcpdEngine`].
///
/// # Safety
/// `handle` must be valid; `envelope_json` must be a valid null-terminated UTF-8 C string.
#[no_mangle]
pub unsafe extern "C" fn acpd_engine_send_envelope(
    handle: *mut AcpdHandle,
    envelope_json: *const c_char,
) -> *mut c_char {
    let Some(handle) = (unsafe { handle.as_ref() }) else {
        return json_c_string(json!({ "ok": false, "error": "handle was null" }));
    };
    let raw = match unsafe { read_optional_c_str(envelope_json) } {
        Ok(Some(s)) => s,
        Ok(None) => {
            return json_c_string(json!({ "ok": false, "error": "envelope_json was null" }))
        }
        Err(e) => return json_c_string(json!({ "ok": false, "error": e })),
    };
    let env: Envelope = match serde_json::from_str(&raw) {
        Ok(e) => e,
        Err(e) => {
            return json_c_string(json!({ "ok": false, "error": format!("invalid envelope: {e}") }))
        }
    };
    let engine = handle.engine.clone();
    handle.runtime.spawn(async move {
        engine.handle_envelope(env).await;
    });
    json_c_string(json!({ "ok": true }))
}

/// Polls the next queued outgoing Hub Protocol v1 [`Envelope`] JSON from the embedded engine
/// when no push callback is installed. Returns null on timeout.
///
/// # Safety
/// `handle` must be null or a valid [`AcpdHandle`] pointer.
#[no_mangle]
pub unsafe extern "C" fn acpd_engine_poll_event(
    handle: *mut AcpdHandle,
    timeout_ms: u32,
) -> *mut c_char {
    let Some(handle) = (unsafe { handle.as_ref() }) else {
        return std::ptr::null_mut();
    };
    match handle.engine_sink.poll(timeout_ms) {
        Some(ev) => into_c_string(ev),
        None => std::ptr::null_mut(),
    }
}

/// Frees a UTF-8 C string previously allocated by an `acpd_*` FFI call or pushed to an
/// [`AcpdEventCallback`].
///
/// # Safety
/// `ptr` must be either null or a pointer returned by an `acpd_*` function
/// documented as freeing via `acpd_free_string`.
#[no_mangle]
pub unsafe extern "C" fn acpd_free_string(ptr: *mut c_char) {
    if !ptr.is_null() {
        drop(unsafe { CString::from_raw(ptr) });
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::{CStr, CString};

    use super::*;

    unsafe fn take_c_string(ptr: *mut c_char) -> String {
        assert!(!ptr.is_null());
        let s = unsafe { CStr::from_ptr(ptr) }
            .to_str()
            .expect("valid UTF-8")
            .to_string();
        unsafe { acpd_free_string(ptr) };
        s
    }

    #[test]
    fn handle_lifecycle_and_version() {
        assert_eq!(acpd_protocol_version(), 1);
        let handle = acpd_create();
        assert!(!handle.is_null());
        unsafe { acpd_destroy(handle) };
    }

    #[test]
    fn parses_yaml_manifest_over_c_abi() {
        let yaml = include_str!("../../../spec/providers/antigravity.yaml");
        let input = CString::new(yaml).expect("valid CString");
        let json_str = unsafe { take_c_string(acpd_parse_provider_manifest_json(input.as_ptr())) };
        let parsed: Value = serde_json::from_str(&json_str).expect("valid JSON");
        assert_eq!(parsed["ok"], true);
        assert_eq!(parsed["manifest"]["id"], "agy");
    }

    #[test]
    fn engine_surface_creates_and_subscribes_session_over_c_abi() {
        let yaml = include_str!("../../../spec/providers/antigravity.yaml");
        let cfg = CString::new(
            json!({
                "nodeId": "ffi-desktop-1",
                "nodeName": "Desktop FFI Test",
                "manifestsYaml": [yaml]
            })
            .to_string(),
        )
        .unwrap();
        let handle = unsafe { acpd_create_with_config(cfg.as_ptr()) };
        assert!(!handle.is_null());

        let reg_str = unsafe { take_c_string(acpd_engine_register_json(handle)) };
        let reg: Value = serde_json::from_str(&reg_str).unwrap();
        assert_eq!(reg["type"], "node.register");
        assert_eq!(reg["payload"]["nodeId"], "ffi-desktop-1");
        assert_eq!(reg["payload"]["kind"], "desktop");

        let create_env = CString::new(
            json!({
                "version": 1,
                "id": "ffi-create-1",
                "type": "session.create",
                "timestamp": "2026-12-11T00:00:00Z",
                "payload": { "workspacePath": "/repo", "agentId": "agy", "title": "FFI Session" }
            })
            .to_string(),
        )
        .unwrap();
        let send_ack =
            unsafe { take_c_string(acpd_engine_send_envelope(handle, create_env.as_ptr())) };
        assert_eq!(
            serde_json::from_str::<Value>(&send_ack).unwrap()["ok"],
            true
        );

        let mut created_session_id = None;
        for _ in 0..5 {
            let ptr = unsafe { acpd_engine_poll_event(handle, 2000) };
            assert!(!ptr.is_null());
            let ev_str = unsafe { take_c_string(ptr) };
            let ev: Value = serde_json::from_str(&ev_str).unwrap();
            if ev["type"] == "ack" && ev["correlationId"] == "ffi-create-1" {
                created_session_id = ev["payload"]["session"]["id"]
                    .as_str()
                    .map(ToString::to_string);
                break;
            }
        }
        assert!(created_session_id.is_some());

        unsafe { acpd_destroy(handle) };
    }
}
