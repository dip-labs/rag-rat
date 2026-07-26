//! Shared HTTP router for editor-facing read APIs.

use std::convert::Infallible;
use std::future::{Future, IntoFuture};
use std::path::{Component, Path};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use rag_rat_base::config::Config;
use rag_rat_core::IndexDatabase;
use rag_rat_core::index::LensCloneGraphCache;
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_WORKERS: usize = 2;
const DEFAULT_THETA: f64 = 0.7;
const DEFAULT_MIN_TOKENS: i64 = 100;
const DEFAULT_HOP_LIMIT: u32 = 50;
const MAX_HOP_LIMIT: u32 = 500;

#[derive(Clone, Copy, Debug)]
pub struct ServeOptions {
    pub timeout: Duration,
    pub blocking_workers: usize,
}

impl Default for ServeOptions {
    fn default() -> Self {
        Self { timeout: DEFAULT_TIMEOUT, blocking_workers: DEFAULT_WORKERS }
    }
}

#[derive(Clone)]
struct HttpState {
    config: Config,
    options: ServeOptions,
    blocking_workers: Arc<Semaphore>,
    clone_graph_cache: Arc<LensCloneGraphCache>,
}

/// Build the editor API router. The state deliberately owns no database handle: every request
/// opens and drops its read-only connection on a bounded blocking worker.
pub fn router(config: Config, options: ServeOptions) -> Router {
    let workers = options.blocking_workers.max(1);
    let state = HttpState {
        config,
        options,
        blocking_workers: Arc::new(Semaphore::new(workers)),
        clone_graph_cache: Arc::default(),
    };
    Router::new()
        .route("/api/health", get(health))
        .route("/api/status", get(status))
        .route("/api/version", get(version))
        .route("/api/events", get(events))
        .route("/api/treemap", get(treemap))
        .route("/api/file/symbols", get(file_symbols))
        .route("/api/file/graph", get(file_graph))
        .route("/api/file/coupling", get(file_coupling))
        .route("/api/file/memories", get(file_memories))
        .route("/api/file/papertrail", get(file_papertrail))
        .route("/api/file/clones", get(file_clones))
        .route("/api/symbol/callers", get(symbol_callers))
        .route("/api/symbol/callees", get(symbol_callees))
        .route("/api/chunk/text", get(chunk_text))
        .with_state(state)
}

/// Serve a pre-built shared router on an already-bound listener.
pub async fn serve(
    listener: TcpListener,
    app: Router,
    shutdown: impl Future<Output = std::io::Result<()>> + Send + 'static,
) -> std::io::Result<()> {
    if !listener.local_addr()?.ip().is_loopback() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "unauthenticated HTTP serving requires a loopback listener",
        ));
    }
    let (trigger, graceful) = tokio::sync::oneshot::channel();
    let server = axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = graceful.await;
        })
        .into_future();
    tokio::pin!(server);
    tokio::select! {
        result = &mut server => result,
        result = shutdown => {
            result?;
            let _ = trigger.send(());
            tokio::time::timeout(Duration::from_secs(5), server)
                .await
                .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "HTTP shutdown timed out"))?
        },
    }
}

async fn health() -> Json<HealthResponse> {
    Json(HealthResponse { status: "ok" })
}

async fn status(
    State(state): State<HttpState>,
) -> Result<Json<rag_rat_core::index::LensStatus>, ApiError> {
    run_db(state, |db, config| Ok(db.lens_status(config)?)).await.map(Json)
}

async fn version(
    State(state): State<HttpState>,
) -> Result<Json<rag_rat_core::index::LensVersion>, ApiError> {
    run_db(state, |db, _| Ok(db.lens_version()?)).await.map(Json)
}

async fn events(
    State(state): State<HttpState>,
) -> Sse<impl futures_util::Stream<Item = Result<Event, Infallible>>> {
    let mut interval = tokio::time::interval(Duration::from_secs(2));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let stream = futures_util::stream::unfold(
        (state, None::<(rag_rat_core::index::LensVersion, DatabaseStamp)>, interval),
        |(state, mut last, mut interval)| async move {
            loop {
                interval.tick().await;
                let Ok((version, stamp)) = run_db(state.clone(), |db, config| {
                    Ok((db.lens_version()?, database_stamp(&config.database)))
                })
                .await
                else {
                    continue;
                };
                if last.as_ref() == Some(&(version.clone(), stamp.clone())) {
                    continue;
                }
                let Ok(event) = Event::default().event("version").json_data(&version) else {
                    continue;
                };
                last = Some((version, stamp));
                return Some((Ok::<_, Infallible>(event), (state, last, interval)));
            }
        },
    );
    Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(16)).text("hb"))
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct DatabaseStamp {
    database: Option<FileStamp>,
    wal: Option<FileStamp>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct FileStamp {
    len: u64,
    modified: Option<SystemTime>,
}

fn database_stamp(path: &Path) -> DatabaseStamp {
    let mut wal = path.as_os_str().to_os_string();
    wal.push("-wal");
    DatabaseStamp { database: file_stamp(path), wal: file_stamp(Path::new(&wal)) }
}

fn file_stamp(path: &Path) -> Option<FileStamp> {
    let metadata = path.metadata().ok()?;
    Some(FileStamp { len: metadata.len(), modified: metadata.modified().ok() })
}

async fn treemap(
    State(state): State<HttpState>,
) -> Result<Json<rag_rat_core::index::LensTreemap>, ApiError> {
    run_db(state, |db, _| Ok(db.lens_treemap()?)).await.map(Json)
}

async fn file_clones(
    State(state): State<HttpState>,
    Query(query): Query<FileClonesQuery>,
) -> Result<Json<rag_rat_core::index::LensFileClones>, ApiError> {
    let path = query.path.ok_or_else(|| ApiError::bad_query("missing query parameter `path`"))?;
    validate_relative_path(&path)?;
    let theta = query.theta.unwrap_or(DEFAULT_THETA);
    if !theta.is_finite() || !(DEFAULT_THETA..=1.0).contains(&theta) {
        return Err(ApiError::bad_query("`theta` must be finite and in [0.7, 1.0]"));
    }
    let min_tokens = query.min_tokens.unwrap_or(DEFAULT_MIN_TOKENS);
    if min_tokens < 0 {
        return Err(ApiError::bad_query("`min_tokens` must be non-negative"));
    }
    run_db(state, move |db, _| Ok(db.lens_file_clones(&path, theta, min_tokens)?)).await.map(Json)
}

async fn file_symbols(
    State(state): State<HttpState>,
    Query(query): Query<FileQuery>,
) -> Result<Json<rag_rat_core::index::LensFileSymbols>, ApiError> {
    let path = required_path(query.path)?;
    run_db(state, move |db, _| Ok(db.lens_file_symbols(&path)?)).await.map(Json)
}

async fn file_graph(
    State(state): State<HttpState>,
    Query(query): Query<FileQuery>,
) -> Result<Json<rag_rat_core::index::LensFileGraph>, ApiError> {
    let path = required_path(query.path)?;
    run_db(state, move |db, _| Ok(db.lens_file_graph(&path)?)).await.map(Json)
}

async fn file_coupling(
    State(state): State<HttpState>,
    Query(query): Query<FileQuery>,
) -> Result<Json<rag_rat_core::index::LensFileCoupling>, ApiError> {
    let path = required_path(query.path)?;
    run_db(state, move |db, _| Ok(db.lens_file_coupling(&path)?)).await.map(Json)
}

async fn file_memories(
    State(state): State<HttpState>,
    Query(query): Query<FileQuery>,
) -> Result<Json<rag_rat_core::index::LensFileMemories>, ApiError> {
    let path = required_path(query.path)?;
    run_db(state, move |db, _| Ok(db.lens_file_memories(&path)?)).await.map(Json)
}

async fn file_papertrail(
    State(state): State<HttpState>,
    Query(query): Query<FileQuery>,
) -> Result<Json<rag_rat_core::index::LensFilePapertrail>, ApiError> {
    let path = required_path(query.path)?;
    run_db(state, move |db, _| Ok(db.lens_file_papertrail(&path)?)).await.map(Json)
}

async fn symbol_callers(
    State(state): State<HttpState>,
    Query(query): Query<SymbolHopQuery>,
) -> Result<Json<rag_rat_core::index::LensCallers>, ApiError> {
    let qname = required_qname(query.qname)?;
    let limit = hop_limit(query.limit.as_deref());
    run_db(state, move |db, _| Ok(db.lens_symbol_callers(&qname, limit)?)).await.map(Json)
}

async fn symbol_callees(
    State(state): State<HttpState>,
    Query(query): Query<SymbolHopQuery>,
) -> Result<Json<rag_rat_core::index::LensCallees>, ApiError> {
    let qname = required_qname(query.qname)?;
    let limit = hop_limit(query.limit.as_deref());
    run_db(state, move |db, _| Ok(db.lens_symbol_callees(&qname, limit)?)).await.map(Json)
}

async fn chunk_text(
    State(state): State<HttpState>,
    Query(query): Query<ChunkTextQuery>,
) -> Result<Json<rag_rat_core::index::LensChunkText>, ApiError> {
    let raw =
        query.chunk_id.ok_or_else(|| ApiError::bad_query("missing query parameter `chunk_id`"))?;
    let chunk_id = raw
        .parse::<i64>()
        .ok()
        .filter(|value| *value > 0)
        .ok_or_else(|| ApiError::bad_query("`chunk_id` must be a positive integer"))?;
    run_db(state, move |db, _| Ok(db.lens_chunk_text(chunk_id)?))
        .await?
        .map(Json)
        .ok_or_else(|| ApiError::NotFound("unknown chunk_id".into()))
}

fn required_path(path: Option<String>) -> Result<String, ApiError> {
    let path = path.ok_or_else(|| ApiError::bad_query("missing query parameter `path`"))?;
    validate_relative_path(&path)?;
    Ok(path)
}

fn required_qname(qname: Option<String>) -> Result<String, ApiError> {
    let qname = qname.ok_or_else(|| ApiError::bad_query("missing query parameter `qname`"))?;
    if qname.is_empty() {
        return Err(ApiError::bad_query("`qname` must not be empty"));
    }
    Ok(qname)
}

fn hop_limit(raw: Option<&str>) -> u32 {
    raw.and_then(|value| value.parse::<i64>().ok())
        .map(|value| value.clamp(i64::from(1), i64::from(MAX_HOP_LIMIT)) as u32)
        .unwrap_or(DEFAULT_HOP_LIMIT)
}

fn validate_relative_path(raw: &str) -> Result<(), ApiError> {
    if raw.is_empty() {
        return Err(ApiError::bad_query("`path` must not be empty"));
    }
    let path = Path::new(raw);
    if path.components().any(|component| {
        matches!(component, Component::ParentDir | Component::RootDir | Component::Prefix(_))
    }) {
        return Err(ApiError::bad_query("`path` must be a repository-relative path"));
    }
    Ok(())
}

async fn run_db<T: Send + 'static>(
    state: HttpState,
    operation: impl FnOnce(&IndexDatabase, &Config) -> Result<T, DbError> + Send + 'static,
) -> Result<T, ApiError> {
    let started = Instant::now();
    let permit = tokio::time::timeout(
        state.options.timeout,
        Arc::clone(&state.blocking_workers).acquire_owned(),
    )
    .await
    .map_err(|_| ApiError::Timeout)?
    .map_err(|_| ApiError::Unavailable("database worker pool is unavailable".into()))?;
    let Some(run_budget) = state.options.timeout.checked_sub(started.elapsed()) else {
        return Err(ApiError::Timeout);
    };
    let config = state.config;
    let clone_graph_cache = state.clone_graph_cache;
    let handle = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        if !config.database.is_file() {
            return Err(DbError::Unavailable("index database does not exist".into()));
        }
        let mut db = IndexDatabase::try_open_config_read_only(&config)
            .map_err(DbError::Internal)?
            .ok_or_else(|| {
                DbError::Unavailable("index is not ready for read-only access".into())
            })?;
        db.set_lens_clone_graph_cache(clone_graph_cache);
        operation(&db, &config)
    });
    match tokio::time::timeout(run_budget, handle).await {
        Err(_) => Err(ApiError::Timeout),
        Ok(Err(error)) => {
            tracing::error!(target: "rag_rat_mcp::http", %error, "database worker failed");
            Err(ApiError::Internal)
        },
        Ok(Ok(Err(DbError::Unavailable(message)))) => Err(ApiError::Unavailable(message)),
        Ok(Ok(Err(DbError::Internal(error)))) => {
            tracing::error!(target: "rag_rat_mcp::http", %error, "HTTP database read failed");
            Err(ApiError::Internal)
        },
        Ok(Ok(Ok(value))) => Ok(value),
    }
}

#[derive(Debug)]
enum DbError {
    Unavailable(String),
    Internal(anyhow::Error),
}

impl From<anyhow::Error> for DbError {
    fn from(error: anyhow::Error) -> Self {
        Self::Internal(error)
    }
}

#[derive(Debug)]
enum ApiError {
    BadQuery(String),
    NotFound(String),
    Unavailable(String),
    Timeout,
    Internal,
}

impl ApiError {
    fn bad_query(message: impl Into<String>) -> Self {
        Self::BadQuery(message.into())
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, message) = match self {
            Self::BadQuery(message) => (StatusCode::BAD_REQUEST, message),
            Self::NotFound(message) => (StatusCode::NOT_FOUND, message),
            Self::Unavailable(message) => (StatusCode::SERVICE_UNAVAILABLE, message),
            Self::Timeout => (StatusCode::GATEWAY_TIMEOUT, "database request timed out".into()),
            Self::Internal => (StatusCode::INTERNAL_SERVER_ERROR, "internal server error".into()),
        };
        (status, Json(ErrorResponse { error: message })).into_response()
    }
}

#[derive(Deserialize)]
struct FileClonesQuery {
    path: Option<String>,
    theta: Option<f64>,
    min_tokens: Option<i64>,
}

#[derive(Deserialize)]
struct FileQuery {
    path: Option<String>,
}

#[derive(Deserialize)]
struct SymbolHopQuery {
    qname: Option<String>,
    limit: Option<String>,
}

#[derive(Deserialize)]
struct ChunkTextQuery {
    chunk_id: Option<String>,
}

#[derive(Serialize)]
struct HealthResponse {
    status: &'static str,
}

#[derive(Serialize)]
struct ErrorResponse {
    error: String,
}

#[cfg(test)]
mod tests;
