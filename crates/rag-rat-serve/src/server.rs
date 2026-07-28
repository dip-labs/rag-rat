//! The loopback-only TCP daemon.
//!
//! ONE process, MANY repositories. A connection is persistent and full-duplex: a client may have
//! any number of request ids in flight at once, and responses come back in whatever order the work
//! finishes. Response integrity comes from the shape of the connection, not from locking: each
//! connection has exactly ONE writer task, and a frame is written with a single buffered
//! `write_all`, so two concurrent results can never interleave their bytes.

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc};

use crate::frame::{self, FrameRead};
use crate::methods::{self, MethodContext};
use crate::params::{self, CancelParams};
use crate::protocol::{
    ErrorCode, MAX_REQUEST_FRAME_BYTES, MAX_RESPONSE_FRAME_BYTES, Method, PROTOCOL_VERSION,
    RawRequest, RequestId, Response, ServeError, protocol_version_supported,
};
use crate::store::Store;
use crate::task::{Cancel, TaskTracker};

/// Tuning knobs. Defaults are sized for an interactive agent fleet on one workstation: enough
/// connections for every editor/agent session, a small per-connection in-flight window so one
/// client cannot monopolise the blocking pool, and a deadline short enough that a wedged query
/// surfaces instead of hanging a client forever.
#[derive(Debug, Clone)]
pub struct ServeOptions {
    pub addr: SocketAddr,
    pub database: PathBuf,
    pub auth_token: Option<String>,
    pub allow_unauthenticated_for_testing: bool,
    pub ready_file: Option<PathBuf>,
    /// Concurrent accepted connections. Beyond this the listener stops accepting (kernel backlog
    /// applies backpressure) rather than accepting-and-dropping.
    pub max_connections: usize,
    /// Concurrent in-flight requests per connection. A request arriving over the cap is answered
    /// immediately with the retryable `overloaded`, so `cancel` stays responsive under load.
    pub max_inflight_per_connection: usize,
    /// Default per-request deadline when the request does not carry `deadline_ms`.
    pub request_deadline: Duration,
    /// Ceiling a request's own `deadline_ms` is clamped to.
    pub max_request_deadline: Duration,
    pub max_request_frame_bytes: u32,
    pub max_response_frame_bytes: usize,
    /// How long a connection waits for the REST of a frame after its length prefix arrived. Bounds
    /// the trivially-reachable park a client causes by declaring more bytes than it sends. It does
    /// NOT bound idle time between frames — a persistent connection is meant to sit idle.
    pub frame_completion_timeout: Duration,
    /// How long graceful shutdown waits for in-flight work before reporting what is still live.
    pub shutdown_drain: Duration,
    /// Idle read handles kept per repository.
    pub max_idle_handles_per_repo: usize,
}

impl Default for ServeOptions {
    fn default() -> Self {
        Self {
            addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            database: rag_rat_base::data_dir::global_database_path()
                .unwrap_or_else(|| PathBuf::from("rag-rat-serve.sqlite")),
            auth_token: None,
            allow_unauthenticated_for_testing: false,
            ready_file: None,
            max_connections: 64,
            max_inflight_per_connection: 32,
            request_deadline: Duration::from_secs(30),
            max_request_deadline: Duration::from_secs(300),
            max_request_frame_bytes: MAX_REQUEST_FRAME_BYTES,
            max_response_frame_bytes: MAX_RESPONSE_FRAME_BYTES,
            frame_completion_timeout: Duration::from_secs(15),
            shutdown_drain: Duration::from_secs(20),
            max_idle_handles_per_repo: 8,
        }
    }
}

/// Parse a bind address. NUMERIC LOOPBACK ONLY, by construction: `SocketAddr::from_str` accepts no
/// hostname, so `localhost:9000` is refused along with `0.0.0.0:9000` and any routable address.
/// The daemon serves whole-filesystem repository content with no authentication, so a wildcard bind
/// would expose every indexed repo on the box to the network — it is refused, never warned about.
pub fn parse_loopback_addr(value: &str) -> anyhow::Result<SocketAddr> {
    let addr = SocketAddr::from_str(value.trim()).map_err(|_| {
        anyhow::anyhow!(
            "`{value}` is not a numeric ip:port; rag-rat serve binds only numeric loopback \
             addresses (127.0.0.1:PORT or [::1]:PORT)"
        )
    })?;
    ensure_loopback(addr.ip())?;
    Ok(addr)
}

fn ensure_loopback(ip: IpAddr) -> anyhow::Result<()> {
    let unspecified = match ip {
        IpAddr::V4(v4) => v4.is_unspecified(),
        IpAddr::V6(v6) => v6.is_unspecified(),
    };
    if unspecified {
        anyhow::bail!("refusing to bind the wildcard address {ip}; rag-rat serve is loopback-only");
    }
    if !ip.is_loopback() {
        anyhow::bail!("refusing to bind non-loopback address {ip}; rag-rat serve is loopback-only");
    }
    Ok(())
}

pub(crate) fn constant_time_eq(a: &str, b: &str) -> bool {
    use sha2::{Digest, Sha256};
    let hash_a = Sha256::digest(a.as_bytes());
    let hash_b = Sha256::digest(b.as_bytes());
    let mut diff = 0u8;
    for (x, y) in hash_a.iter().zip(hash_b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

struct TempCleanup<'a>(&'a std::path::Path, bool);
impl Drop for TempCleanup<'_> {
    fn drop(&mut self) {
        if self.1 {
            let _ = std::fs::remove_file(self.0);
        }
    }
}

pub(crate) fn write_ready_file(
    ready_path: &std::path::Path,
    addr: SocketAddr,
) -> anyhow::Result<()> {
    let parent = ready_path.parent().unwrap_or_else(|| std::path::Path::new("."));
    let parent_meta = std::fs::symlink_metadata(parent).map_err(|e| {
        anyhow::anyhow!("ready_file parent directory {} check failed: {e}", parent.display())
    })?;
    if parent_meta.file_type().is_symlink() {
        anyhow::bail!("ready_file parent directory {} must not be a symlink", parent.display());
    }
    if !parent_meta.is_dir() {
        anyhow::bail!("ready_file parent {} is not a directory", parent.display());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let current_uid = unsafe { libc::getuid() };
        if parent_meta.uid() != current_uid {
            anyhow::bail!(
                "ready_file parent directory {} is owned by a foreign user",
                parent.display()
            );
        }
    }

    if let Ok(meta) = std::fs::symlink_metadata(ready_path) {
        if meta.file_type().is_symlink() {
            anyhow::bail!("ready_file destination {} must not be a symlink", ready_path.display());
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let current_uid = unsafe { libc::getuid() };
            if meta.uid() != current_uid {
                anyhow::bail!(
                    "ready_file destination {} is owned by a foreign user",
                    ready_path.display()
                );
            }
        }
    }

    let record = serde_json::json!({
        "address": addr.to_string(),
        "port": addr.port(),
        "pid": std::process::id(),
        "protocol_version": PROTOCOL_VERSION,
    });
    let payload = serde_json::to_vec_pretty(&record)?;

    static TEMP_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let counter = TEMP_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let tmp_path = ready_path.with_extension(format!("tmp.{}.{}", std::process::id(), counter));
    let mut cleanup = TempCleanup(&tmp_path, true);

    {
        use std::fs::OpenOptions;
        #[cfg(unix)]
        use std::os::unix::fs::OpenOptionsExt;

        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        options.mode(0o600);

        let mut file = options.open(&tmp_path)?;
        use std::io::Write;
        file.write_all(&payload)?;
        file.flush()?;
        file.sync_all()?;
    }

    if let Ok(meta) = std::fs::symlink_metadata(ready_path) {
        if meta.file_type().is_symlink() {
            anyhow::bail!("ready_file destination {} must not be a symlink", ready_path.display());
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let current_uid = unsafe { libc::getuid() };
            if meta.uid() != current_uid {
                anyhow::bail!(
                    "ready_file destination {} is owned by a foreign user",
                    ready_path.display()
                );
            }
        }
    }

    std::fs::rename(&tmp_path, ready_path)?;
    cleanup.1 = false;
    Ok(())
}

pub(crate) fn remove_ready_file(ready_path: &std::path::Path) {
    if let Ok(meta) = std::fs::symlink_metadata(ready_path) {
        if meta.file_type().is_symlink() {
            return;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let current_uid = unsafe { libc::getuid() };
            if meta.uid() != current_uid {
                return;
            }
        }
        let _ = std::fs::remove_file(ready_path);
    }
}

/// Shared, connection-independent server state.
struct ServerState {
    options: ServeOptions,
    store: Arc<Store>,
    tracker: Arc<TaskTracker>,
    shutdown: Arc<Cancel>,
    started: Instant,
    active_connections: AtomicUsize,
    inflight_requests: AtomicUsize,
    served: AtomicU64,
    failed: AtomicU64,
    accepted: AtomicU64,
}

/// What a completed run reports. `leaked_tasks` is the whole point of the drain: it is the number
/// of tracked tasks still live after graceful shutdown, and it must be zero.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServeStats {
    pub accepted_connections: u64,
    pub served_requests: u64,
    pub failed_requests: u64,
    pub coalesced_index_requests: u64,
    pub opened_index_handles: u64,
    pub peak_live_tasks: usize,
    pub leaked_tasks: usize,
}

/// A running daemon.
pub struct ServerHandle {
    local_addr: SocketAddr,
    state: Arc<ServerState>,
    accept: tokio::task::JoinHandle<()>,
}

impl ServerHandle {
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Trigger graceful shutdown WITHOUT waiting. Used by a signal handler.
    pub fn trigger_shutdown(&self) {
        self.state.shutdown.cancel();
    }

    /// Graceful shutdown: stop accepting, let in-flight requests finish (they carry their own
    /// deadlines, which bounds this), then close every pooled SQLite handle.
    pub async fn shutdown(self) -> ServeStats {
        self.state.shutdown.cancel();
        let _ = self.accept.await;
        let drained =
            tokio::time::timeout(self.state.options.shutdown_drain, self.state.tracker.wait_idle())
                .await
                .is_ok();
        if !drained {
            tracing::warn!(
                live = self.state.tracker.live(),
                "rag-rat serve: drain deadline elapsed with work still in flight"
            );
        }
        if let Some(ref ready_path) = self.state.options.ready_file {
            remove_ready_file(ready_path);
        }
        self.state.store.close();
        ServeStats {
            accepted_connections: self.state.accepted.load(Ordering::SeqCst),
            served_requests: self.state.served.load(Ordering::SeqCst),
            failed_requests: self.state.failed.load(Ordering::SeqCst),
            coalesced_index_requests: self.state.store.flights().coalesced_count(),
            opened_index_handles: self.state.store.opened_handles(),
            peak_live_tasks: self.state.tracker.peak(),
            leaked_tasks: self.state.tracker.live(),
        }
    }

    /// Run until shutdown is triggered (by `trigger_shutdown`, or by the caller's own signal
    /// wiring), then drain.
    pub async fn wait(self) -> ServeStats {
        self.state.shutdown.cancelled().await;
        self.shutdown().await
    }
}

/// Bind and start serving. Returns as soon as the listener is bound, so a caller (or a test) can
/// read `local_addr()` — including the kernel-assigned port when `addr` used port 0.
pub async fn serve(options: ServeOptions) -> anyhow::Result<ServerHandle> {
    if options.auth_token.is_none() && !options.allow_unauthenticated_for_testing {
        anyhow::bail!(
            "rag-rat serve requires authentication; provide auth_token or enable \
             allow_unauthenticated_for_testing"
        );
    }
    ensure_loopback(options.addr.ip())?;
    let listener = TcpListener::bind(options.addr).await?;
    let local_addr = listener.local_addr()?;
    // Belt and braces: a listener could only ever end up non-loopback through a future refactor,
    // and this daemon must fail closed rather than serve the network.
    ensure_loopback(local_addr.ip())?;

    if let Some(ref ready_file) = options.ready_file {
        write_ready_file(ready_file, local_addr)?;
    }

    let state = Arc::new(ServerState {
        store: Store::new(options.database.clone(), options.max_idle_handles_per_repo),
        tracker: TaskTracker::new(),
        shutdown: Cancel::new(),
        started: Instant::now(),
        active_connections: AtomicUsize::new(0),
        inflight_requests: AtomicUsize::new(0),
        served: AtomicU64::new(0),
        failed: AtomicU64::new(0),
        accepted: AtomicU64::new(0),
        options,
    });
    let accept = tokio::spawn(accept_loop(Arc::clone(&state), listener));
    Ok(ServerHandle { local_addr, state, accept })
}

async fn accept_loop(state: Arc<ServerState>, listener: TcpListener) {
    let slots = Arc::new(Semaphore::new(state.options.max_connections));
    loop {
        // Take the connection slot BEFORE accepting: at the cap the socket stays in the kernel
        // backlog (real backpressure) instead of being accepted and then dropped, which a client
        // cannot distinguish from a crash.
        let permit = tokio::select! {
            biased;
            _ = state.shutdown.cancelled() => break,
            permit = Arc::clone(&slots).acquire_owned() => match permit {
                Ok(permit) => permit,
                Err(_) => break,
            },
        };
        let accepted = tokio::select! {
            biased;
            _ = state.shutdown.cancelled() => break,
            accepted = listener.accept() => accepted,
        };
        let (stream, peer) = match accepted {
            Ok(accepted) => accepted,
            Err(error) => {
                tracing::warn!(%error, "rag-rat serve: accept failed");
                continue;
            },
        };
        // A connected peer must also be loopback. Belt and braces again: with a loopback listener
        // the kernel cannot deliver a routable peer, but the check costs nothing and keeps the
        // invariant local to the code that would break it.
        if !peer.ip().is_loopback() {
            tracing::warn!(%peer, "rag-rat serve: refusing non-loopback peer");
            continue;
        }
        let _ = stream.set_nodelay(true);
        state.accepted.fetch_add(1, Ordering::SeqCst);
        state.active_connections.fetch_add(1, Ordering::SeqCst);
        let guard = state.tracker.enter();
        let connection_state = Arc::clone(&state);
        tokio::spawn(async move {
            let _guard = guard;
            let _permit = permit;
            serve_connection(Arc::clone(&connection_state), stream).await;
            connection_state.active_connections.fetch_sub(1, Ordering::SeqCst);
        });
    }
}

/// Per-connection cancellation registry: request id → its cancel flag.
type Registry = Arc<std::sync::Mutex<HashMap<RequestId, Arc<Cancel>>>>;

async fn serve_connection(state: Arc<ServerState>, stream: TcpStream) {
    let (reader, writer) = stream.into_split();
    serve_stream(state, reader, writer).await;
}

/// The transport-agnostic connection loop, split from [`serve_connection`] so the socket type is
/// not baked into the protocol handling.
async fn serve_stream<R, W>(state: Arc<ServerState>, mut reader: R, writer: W)
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    let (outgoing, mut incoming) = mpsc::channel::<Vec<u8>>(64);
    let max_response = state.options.max_response_frame_bytes;
    // ONE writer per connection. Every response goes through this channel, so interleaved results
    // are serialized here and each frame reaches the wire whole.
    let writer_guard = state.tracker.enter();
    let writer_task = tokio::spawn(async move {
        let _guard = writer_guard;
        let mut writer = writer;
        while let Some(payload) = incoming.recv().await {
            if frame::write_frame(&mut writer, &payload, max_response).await.is_err() {
                break;
            }
        }
    });

    let registry: Registry = Arc::new(std::sync::Mutex::new(HashMap::new()));
    let inflight = Arc::new(Semaphore::new(state.options.max_inflight_per_connection));

    loop {
        let read = tokio::select! {
            biased;
            _ = state.shutdown.cancelled() => break,
            read = frame::read_frame(
                &mut reader,
                state.options.max_request_frame_bytes,
                Some(state.options.frame_completion_timeout),
            ) => read,
        };
        let payload = match read {
            Ok(FrameRead::Payload(payload)) => payload,
            Ok(FrameRead::Eof) => break,
            Ok(FrameRead::Truncated { declared, .. }) => {
                // TERMINAL: the stream is parked mid-frame with no way to find the next boundary.
                let error = ServeError::new(
                    ErrorCode::FrameTruncated,
                    format!(
                        "frame declared {declared} bytes but the payload did not arrive within \
                         {:?}",
                        state.options.frame_completion_timeout
                    ),
                );
                send_response(&outgoing, &state, Response::failed(None, &error)).await;
                break;
            },
            Ok(FrameRead::TooLarge { declared }) => {
                // TERMINAL: the payload was never consumed, so the stream cannot be resynchronized.
                // Answer once with an unattributable id, then close.
                let error = ServeError::new(
                    ErrorCode::FrameTooLarge,
                    format!(
                        "frame declared {declared} bytes; the limit is {} and a zero-length frame \
                         carries no request",
                        state.options.max_request_frame_bytes
                    ),
                );
                send_response(&outgoing, &state, Response::failed(None, &error)).await;
                break;
            },
            Err(error) => {
                tracing::debug!(%error, "rag-rat serve: connection read ended");
                break;
            },
        };

        let raw = match parse_request(&payload) {
            Ok(raw) => raw,
            Err(boxed) => {
                let (id, error) = *boxed;
                // The payload WAS consumed, so the stream is still byte-aligned: answer and keep
                // the connection (and its other in-flight ids) alive.
                send_response(&outgoing, &state, Response::failed(id, &error)).await;
                continue;
            },
        };

        if !state.options.allow_unauthenticated_for_testing {
            let authenticated = match (&state.options.auth_token, &raw.auth_token) {
                (Some(expected), Some(got)) if !got.is_empty() => constant_time_eq(expected, got),
                _ => false,
            };
            if !authenticated {
                let error = ServeError::new(
                    ErrorCode::Unauthorized,
                    "authentication required: missing or invalid auth_token",
                );
                send_response(&outgoing, &state, Response::failed(Some(raw.id), &error)).await;
                continue;
            }
        }

        // `cancel` is answered on the reader, never queued behind a busy blocking pool — a cancel
        // that had to wait for a worker slot would be useless.
        if raw.method == Method::Cancel.as_wire_str() {
            let response = match handle_cancel(&registry, raw.id.clone(), raw.params.clone()) {
                Ok(result) => Response::ok(raw.id, result),
                Err(error) => Response::failed(Some(raw.id), &error),
            };
            send_response(&outgoing, &state, response).await;
            continue;
        }

        let permit = match Arc::clone(&inflight).try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => {
                let error = ServeError::new(
                    ErrorCode::Overloaded,
                    format!(
                        "connection already has {} requests in flight",
                        state.options.max_inflight_per_connection
                    ),
                );
                send_response(&outgoing, &state, Response::failed(Some(raw.id), &error)).await;
                continue;
            },
        };

        let cancel = Cancel::new();
        registry
            .lock()
            .expect("serve cancel registry poisoned")
            .insert(raw.id.clone(), Arc::clone(&cancel));
        let guard = state.tracker.enter();
        let task_state = Arc::clone(&state);
        let task_outgoing = outgoing.clone();
        let task_registry = Arc::clone(&registry);
        tokio::spawn(async move {
            let _guard = guard;
            let _permit = permit;
            let id = raw.id.clone();
            let response = run_request(Arc::clone(&task_state), raw, Arc::clone(&cancel)).await;
            task_registry.lock().expect("serve cancel registry poisoned").remove(&id);
            send_response(&task_outgoing, &task_state, response).await;
        });
    }

    // DISCONNECT CANCELLATION: whatever is still running for this connection has nowhere to send a
    // result, so cancel it rather than letting it hold a blocking worker.
    for cancel in registry.lock().expect("serve cancel registry poisoned").values() {
        cancel.cancel();
    }
    drop(outgoing);
    let _ = writer_task.await;
}

/// Parse and validate the envelope. The returned id (when recoverable) lets a malformed request be
/// answered ON its own id, so a client's pending map does not leak an entry.
fn parse_request(payload: &[u8]) -> Result<RawRequest, Box<(Option<RequestId>, ServeError)>> {
    let value = frame::decode_object(payload).map_err(|error| Box::new((None, error)))?;
    // Recover the id before full validation so a version/method failure is still attributable.
    let id: Option<RequestId> =
        value.get("id").and_then(|id| serde_json::from_value(id.clone()).ok());
    let raw: RawRequest = serde_json::from_value(value).map_err(|error| {
        Box::new((id.clone(), ServeError::new(ErrorCode::InvalidRequest, error.to_string())))
    })?;

    if matches!(raw.id, RequestId::Number(n) if n <= 0) {
        return Err(Box::new((
            Some(raw.id),
            ServeError::new(
                ErrorCode::InvalidRequest,
                "numeric request id must be positive (1..i64::MAX)",
            ),
        )));
    }

    if !protocol_version_supported(&raw.protocol_version) {
        return Err(Box::new((
            Some(raw.id),
            ServeError::new(
                ErrorCode::UnsupportedProtocolVersion,
                format!(
                    "protocol_version `{}` is not compatible with {PROTOCOL_VERSION}",
                    raw.protocol_version
                ),
            ),
        )));
    }
    if Method::from_wire(&raw.method).is_none() {
        return Err(Box::new((
            Some(raw.id.clone()),
            ServeError::new(ErrorCode::UnknownMethod, format!("unknown method `{}`", raw.method)),
        )));
    }
    Ok(raw)
}

fn handle_cancel(
    registry: &Registry,
    id: RequestId,
    raw_params: Option<Value>,
) -> Result<Value, ServeError> {
    let params: CancelParams = params::decode(raw_params)?;
    if params.target_id == id {
        return Err(ServeError::new(
            ErrorCode::InvalidParams,
            "target_id must name a DIFFERENT in-flight request",
        ));
    }
    let target = registry
        .lock()
        .expect("serve cancel registry poisoned")
        .get(&params.target_id)
        .map(Arc::clone);
    let cancelled = match target {
        Some(cancel) => {
            cancel.cancel();
            true
        },
        // Not an error: the request may have finished microseconds ago. The client learns the
        // outcome from the target's own response either way.
        None => false,
    };
    Ok(json!({ "target_id": params.target_id, "cancelled": cancelled }))
}

/// Serialize + size-check a response, then hand it to the connection's writer.
async fn send_response(outgoing: &mpsc::Sender<Vec<u8>>, state: &ServerState, response: Response) {
    if response.error.is_some() {
        state.failed.fetch_add(1, Ordering::SeqCst);
    } else {
        state.served.fetch_add(1, Ordering::SeqCst);
    }
    let id = response.id.clone();
    let mut payload = match serde_json::to_vec(&response) {
        Ok(payload) => payload,
        Err(error) => {
            let failure = ServeError::new(ErrorCode::Internal, error.to_string());
            serde_json::to_vec(&Response::failed(id.clone(), &failure)).unwrap_or_default()
        },
    };
    if payload.len() > state.options.max_response_frame_bytes {
        let failure = ServeError::new(
            ErrorCode::ResponseTooLarge,
            format!(
                "the result serialized to {} bytes; the response frame cap is {}",
                payload.len(),
                state.options.max_response_frame_bytes
            ),
        );
        payload = serde_json::to_vec(&Response::failed(id, &failure)).unwrap_or_default();
    }
    let _ = outgoing.send(payload).await;
}

/// Drive one request to a response, enforcing cancellation and the per-request deadline.
async fn run_request(state: Arc<ServerState>, raw: RawRequest, cancel: Arc<Cancel>) -> Response {
    let id = raw.id.clone();
    let deadline = Instant::now()
        + raw
            .deadline_ms
            .map(Duration::from_millis)
            .unwrap_or(state.options.request_deadline)
            .min(state.options.max_request_deadline)
            .max(Duration::from_millis(1));
    state.inflight_requests.fetch_add(1, Ordering::SeqCst);
    let outcome = tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(ServeError::new(
            ErrorCode::Cancelled,
            "the request was cancelled by the client or its connection went away",
        )),
        result = tokio::time::timeout_at(deadline.into(), dispatch(Arc::clone(&state), raw)) => {
            match result {
                Ok(result) => result,
                Err(_) => Err(ServeError::new(
                    ErrorCode::DeadlineExceeded,
                    "the request deadline elapsed before the index answered",
                )),
            }
        },
    };
    state.inflight_requests.fetch_sub(1, Ordering::SeqCst);
    match outcome {
        Ok(result) => Response::ok(id, result),
        Err(error) => Response::failed(Some(id), &error),
    }
}

/// Route a validated request. `health` answers from server state; everything else resolves a repo
/// scope first, on the blocking pool (config load + git discovery touch the filesystem).
async fn dispatch(state: Arc<ServerState>, raw: RawRequest) -> Result<Value, ServeError> {
    let method = Method::from_wire(&raw.method).expect("method validated during parse");
    if state.shutdown.is_cancelled() {
        return Err(ServeError::new(
            ErrorCode::ShuttingDown,
            "the server is draining and is not accepting new work",
        ));
    }
    if method == Method::Health {
        return health(&state, raw.params);
    }
    let repository_root = raw.repository_root.clone().ok_or_else(|| {
        ServeError::new(
            ErrorCode::InvalidRequest,
            format!("`{}` requires repository_root", method.as_wire_str()),
        )
    })?;
    let worktree_root = raw.worktree_root.clone();

    let store = Arc::clone(&state.store);
    let scope_state = Arc::clone(&state);
    let (repo, worktree_root) = run_blocking(&scope_state, move || {
        let repo = store.repo(&repository_root)?;
        let worktree = store.worktree_path(worktree_root.as_deref())?;
        Ok((repo, worktree))
    })
    .await?;

    let ctx = Arc::new(MethodContext { store: Arc::clone(&state.store), repo, worktree_root });

    if method.is_index_write() {
        let paths = methods::index_paths_for(method, raw.params)?;
        let key =
            methods::index_flight_key(&ctx.repo, ctx.worktree_root.as_deref(), method, &paths);
        let flight_state = Arc::clone(&state);
        let flight_ctx = Arc::clone(&ctx);
        let flight_paths = paths.clone();
        let (outcome, coalesced) = state
            .store
            .flights()
            .run(key, move || {
                let guard = flight_state.tracker.enter();
                tokio::task::spawn_blocking(move || {
                    let _guard = guard;
                    methods::run_index(&flight_ctx, method, &flight_paths)
                })
            })
            .await;
        return match outcome.as_ref() {
            Ok(value) => {
                let mut value = value.clone();
                if let Some(object) = value.as_object_mut() {
                    object.insert("coalesced".to_string(), json!(coalesced));
                }
                Ok(value)
            },
            Err((code, message)) => Err(ServeError::new(*code, message.clone())),
        };
    }

    let params = raw.params;
    run_blocking(&state, move || methods::dispatch_read(&ctx, method, params)).await
}

/// Run blocking index work on the blocking pool with a tracked guard MOVED INTO the task, so a
/// cancelled/timed-out caller that drops the `JoinHandle` still leaves the tracker honest until the
/// SQLite call actually returns.
async fn run_blocking<T, F>(state: &ServerState, work: F) -> Result<T, ServeError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, ServeError> + Send + 'static,
{
    let guard = state.tracker.enter();
    let handle = tokio::task::spawn_blocking(move || {
        let _guard = guard;
        work()
    });
    match handle.await {
        Ok(result) => result,
        Err(join) if join.is_cancelled() =>
            Err(ServeError::new(ErrorCode::Cancelled, "the request task was cancelled")),
        Err(join) => Err(ServeError::new(ErrorCode::Internal, format!("worker failed: {join}"))),
    }
}

fn health(state: &ServerState, raw_params: Option<Value>) -> Result<Value, ServeError> {
    let _: crate::params::NoParams = params::decode(raw_params)?;
    Ok(json!({
        "status": if state.shutdown.is_cancelled() { "draining" } else { "ok" },
        "protocol_version": PROTOCOL_VERSION,
        "version": env!("CARGO_PKG_VERSION"),
        "uptime_ms": state.started.elapsed().as_millis() as u64,
        "active_connections": state.active_connections.load(Ordering::SeqCst),
        // EXCLUDING this `health` call, which is itself in flight while it reads the counter —
        // otherwise an idle server could never report zero.
        "inflight_requests": state.inflight_requests.load(Ordering::SeqCst).saturating_sub(1),
        "served_requests": state.served.load(Ordering::SeqCst),
        "failed_requests": state.failed.load(Ordering::SeqCst),
        "coalesced_index_requests": state.store.flights().coalesced_count(),
        "opened_index_handles": state.store.opened_handles(),
        "max_request_frame_bytes": state.options.max_request_frame_bytes,
        "max_response_frame_bytes": state.options.max_response_frame_bytes,
        "methods": Method::ALL.iter().map(|method| method.as_wire_str()).collect::<Vec<_>>(),
    }))
}
