//! Shared HTTP router for editor-facing read APIs.

use std::future::{Future, IntoFuture};
use std::path::{Component, Path};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::{Query, State};
use axum::http::StatusCode;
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
        .route("/api/file/clones", get(file_clones))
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
