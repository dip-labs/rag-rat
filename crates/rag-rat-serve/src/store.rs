//! Repository scope resolution and connection reuse for the daemon.
//!
//! ONE process serves every repository and every linked worktree: a request names its
//! `repository_root` (and optionally a `worktree_root`), and the store resolves that to a cached
//! `Config` plus a pooled read-only handle on the CONSOLIDATED GLOBAL SQLite store. No process is
//! spawned per request, per repository, or per worktree.
//!
//! SCOPE IS STRICT. Every handout re-installs the per-connection scope view through
//! [`IndexDatabase::use_worktree_scope`] and then VERIFIES that the connection landed on the
//! worktree the request asked for. The core resolver falls back to the base scope for an
//! absent/foreign/unreadable worktree; here that fallback is an ERROR
//! ([`ErrorCode::WorktreeInvalid`]) rather than a silent re-scope, so a client can never be served
//! another checkout's rows under the id it asked for.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use rag_rat_base::config::Config;
use rag_rat_core::IndexDatabase;
use serde_json::Value;
use tokio::sync::watch;

use crate::protocol::{ErrorCode, ServeError};

/// Bounded SQLITE_BUSY retry budget for a scoped read. A concurrent writer (the coalesced index
/// pass, an external `rag-rat index`, a git hook) can hold the write lock past a connection's
/// `busy_timeout`; rather than surface that as an internal error, re-open and retry a few times
/// before returning the retryable [`ErrorCode::Busy`].
const BUSY_MAX_ATTEMPTS: u32 = 4;

/// The `worktree_id` string scope rows are keyed by — canonicalized so the SAME physical checkout
/// yields the SAME id however it is spelled (symlink, relative path, trailing slash). Mirrors the
/// core's `worktree_id_of`, which is what the scope view is written from; the daemon needs its own
/// copy to VERIFY the installed scope against what the request asked for.
pub fn worktree_id_of(path: &Path) -> String {
    let resolved = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    resolved.to_string_lossy().trim_end_matches('/').to_string()
}

/// Classify an open/scope failure. SQLite lock contention is retryable; a schema refusal is the
/// dedicated stale-index code so a client can tell "your index needs migrating" from "the server
/// broke".
fn classify_open(error: &anyhow::Error) -> ServeError {
    if rag_rat_db::storage::is_busy(error) {
        return ServeError::new(ErrorCode::Busy, format!("{error:#}"));
    }
    let rendered = format!("{error:#}");
    let lowered = rendered.to_lowercase();
    if lowered.contains("schema") || lowered.contains("migrat") {
        return ServeError::new(ErrorCode::IndexStale, rendered);
    }
    ServeError::new(ErrorCode::Internal, rendered)
}

/// One registered repository: its resolved config plus a bounded pool of idle read handles.
pub struct RepoEntry {
    /// The canonical `repository_root` this entry was resolved from — the request-facing key.
    pub repository_root: PathBuf,
    pub config: Config,
    /// Idle read handles on the consolidated store. Bounded so a burst of concurrency does not
    /// leave a permanently large fd/connection footprint.
    idle: std::sync::Mutex<Vec<IndexDatabase>>,
    max_idle: usize,
    opens: AtomicU64,
}

impl RepoEntry {
    /// The absolute directory that indexed `files.path` are relative to, IN the checkout this
    /// request targets. `config.root` is MAIN-anchored (the governing-config seam), so serving a
    /// linked worktree means rebasing that root from the main git-worktree top onto the linked one
    /// — preserving a nested-config suffix and `[index] root` exactly once.
    pub fn session_root(&self, worktree_root: Option<&Path>) -> PathBuf {
        let Some(worktree_root) = worktree_root else {
            return self.config.root.clone();
        };
        let Some(main_top) = rag_rat_base::config::linked_worktree_main_root(worktree_root) else {
            return self.config.root.clone();
        };
        let Some(session_top) = rag_rat_base::config::worktree_root(worktree_root) else {
            return self.config.root.clone();
        };
        match self.config.root.strip_prefix(&main_top) {
            Ok(suffix) => session_top.join(suffix),
            // An unexpected topology — never guess a prefix; serve the main-anchored root.
            Err(_) => self.config.root.clone(),
        }
    }

    fn checkout(&self) -> Result<IndexDatabase, ServeError> {
        if let Some(db) = self.idle.lock().expect("serve idle pool poisoned").pop() {
            return Ok(db);
        }
        self.opens.fetch_add(1, Ordering::Relaxed);
        // Read handles prefer the lock-free read-only connection (#143), exactly as the MCP read
        // path does, so a concurrent index pass can never lock a reader out.
        let db = match IndexDatabase::try_open_config_read_only(&self.config) {
            Ok(Some(db)) => db,
            Ok(None) => {
                if !self.config.database.exists() {
                    return Err(ServeError::new(
                        ErrorCode::IndexMissing,
                        format!(
                            "no rag-rat index at {}; run `rag-rat index` in {}",
                            self.config.database.display(),
                            self.repository_root.display()
                        ),
                    ));
                }
                // The store exists but the read-only open declined (schema lag, or a heal is
                // owed). Fall back to the read-write open, which migrates forward or refuses with
                // a schema error we classify as `index_stale`.
                IndexDatabase::open_config(&self.config).map_err(|error| classify_open(&error))?
            },
            Err(error) => return Err(classify_open(&error)),
        };
        Ok(db)
    }

    fn release(&self, db: IndexDatabase) {
        let mut idle = self.idle.lock().expect("serve idle pool poisoned");
        if idle.len() < self.max_idle {
            idle.push(db);
        }
    }

    /// Drop every idle handle. Called after an index pass flips the repo's live generation: a
    /// pooled handle pinned the PREVIOUS generation view at open, so recycling it would keep
    /// serving pre-pass rows. Handles currently checked out finish on their own consistent
    /// snapshot and are simply not returned to the pool.
    pub fn flush_idle(&self) {
        self.idle.lock().expect("serve idle pool poisoned").clear();
    }

    /// Run `work` against a handle scoped to `worktree_root`, with a bounded SQLITE_BUSY retry.
    pub fn with_scope<T>(
        &self,
        worktree_root: Option<&Path>,
        mut work: impl FnMut(&IndexDatabase) -> Result<T, ServeError>,
    ) -> Result<T, ServeError> {
        let mut attempt = 0u32;
        loop {
            let mut db = self.checkout()?;
            let scoped = db
                .use_worktree_scope(&self.config.root, worktree_root)
                .map_err(|error| classify_open(&error));
            let is_scoped_ok = scoped.is_ok();
            let outcome = match scoped {
                Ok(()) => self
                    .verify_scope(&db, worktree_root)
                    .and_then(|()| assert_index_present(&db, &self.repository_root))
                    .and_then(|()| work(&db)),
                Err(error) => Err(error),
            };
            match outcome {
                Ok(value) => {
                    self.release(db);
                    return Ok(value);
                },
                Err(error) if error.code == ErrorCode::Busy && attempt + 1 < BUSY_MAX_ATTEMPTS => {
                    // Drop the handle rather than pool it: the retry re-opens, which is what lets a
                    // writer's checkpoint land between attempts.
                    drop(db);
                    attempt += 1;
                    std::thread::sleep(std::time::Duration::from_millis(25u64 << attempt.min(4)));
                },
                Err(error) => {
                    // A handle whose scope switch or scope verification failed must be dropped,
                    // so a handle with bad/stale scope is never returned to the idle pool.
                    if !is_scoped_ok || error.code == ErrorCode::WorktreeInvalid {
                        drop(db);
                    } else {
                        self.release(db);
                    }
                    return Err(error);
                },
            }
        }
    }

    /// STRICT scope verification (see the module doc): the connection must have landed on exactly
    /// the worktree the request named.
    pub fn verify_scope(
        &self,
        db: &IndexDatabase,
        worktree_root: Option<&Path>,
    ) -> Result<(), ServeError> {
        let Some(worktree_root) = worktree_root else {
            return Ok(());
        };
        let requested = worktree_id_of(worktree_root);
        if db.active_worktree_id == requested {
            return Ok(());
        }
        Err(ServeError::new(
            ErrorCode::WorktreeInvalid,
            format!(
                "{} is not a linked worktree of the repository at {}; the query would have been \
                 served from {} instead",
                worktree_root.display(),
                self.repository_root.display(),
                db.active_worktree_id
            ),
        ))
    }
}

/// An index that exists but holds no file rows for this repo cannot answer a symbol/graph query;
/// say so with the dedicated missing-index code instead of returning a confusingly empty result.
fn assert_index_present(db: &IndexDatabase, repository_root: &Path) -> Result<(), ServeError> {
    let files: i64 = db
        .connection()
        .query_row("SELECT COUNT(*) FROM temp.files", [], |row| row.get(0))
        .or_else(|_| {
            db.connection().query_row(
                "SELECT COUNT(*) FROM main.files WHERE repo_id = ?1 AND generation = ?2 AND kind \
                 != 'deleted'",
                rusqlite::params![db.active_repo_id, db.active_generation],
                |row| row.get(0),
            )
        })
        .map_err(|error| ServeError::new(ErrorCode::Internal, error.to_string()))?;
    if files > 0 {
        return Ok(());
    }
    Err(ServeError::new(
        ErrorCode::IndexMissing,
        format!(
            "the index holds no files for {}; run `index.changed` to index it",
            repository_root.display()
        ),
    ))
}

/// The per-repo cache plus the index-operation coalescer.
pub struct Store {
    pub database: PathBuf,
    repos: std::sync::Mutex<HashMap<PathBuf, Arc<RepoEntry>>>,
    max_idle_per_repo: usize,
    flights: Flights,
    pub index_writer_lock: std::sync::Mutex<()>,
}

impl Store {
    pub fn new(database: PathBuf, max_idle_per_repo: usize) -> Arc<Self> {
        Arc::new(Self {
            database,
            repos: std::sync::Mutex::new(HashMap::new()),
            max_idle_per_repo: max_idle_per_repo.max(1),
            flights: Flights::default(),
            index_writer_lock: std::sync::Mutex::new(()),
        })
    }

    /// Resolve (and cache) the entry for `repository_root`. The cache key is the CANONICAL path, so
    /// two clients spelling the same checkout differently share one config + one pool.
    pub fn repo(&self, repository_root: &str) -> Result<Arc<RepoEntry>, ServeError> {
        let raw = PathBuf::from(repository_root);
        if !raw.is_absolute() {
            return Err(ServeError::new(
                ErrorCode::InvalidRequest,
                format!("repository_root must be absolute, got {repository_root}"),
            ));
        }
        let canonical_raw = raw.canonicalize().map_err(|error| {
            ServeError::new(
                ErrorCode::RepositoryNotFound,
                format!("cannot resolve repository_root {repository_root}: {error}"),
            )
        })?;
        let root =
            rag_rat_base::config::main_worktree_root(&canonical_raw).unwrap_or(canonical_raw);
        if let Some(entry) = self.repos.lock().expect("serve repo cache poisoned").get(&root) {
            return Ok(Arc::clone(entry));
        }
        let config = Config::minimal_for_serve(self.database.clone(), root.clone());
        let entry = Arc::new(RepoEntry {
            repository_root: root.clone(),
            config,
            idle: std::sync::Mutex::new(Vec::new()),
            max_idle: self.max_idle_per_repo,
            opens: AtomicU64::new(0),
        });
        // Racing resolvers converge on whichever entry landed first, so one repo never ends up with
        // two independent pools.
        let mut repos = self.repos.lock().expect("serve repo cache poisoned");
        Ok(Arc::clone(repos.entry(root).or_insert(entry)))
    }

    /// Validate a request's `worktree_root` into an owned path. Existence is checked here; whether
    /// it is a LINKED worktree of the repository is decided by [`RepoEntry::verify_scope`] against
    /// the scope the core resolver actually installed.
    pub fn worktree_path(
        &self,
        worktree_root: Option<&str>,
    ) -> Result<Option<PathBuf>, ServeError> {
        let Some(raw) = worktree_root.map(str::trim).filter(|value| !value.is_empty()) else {
            return Ok(None);
        };
        let path = PathBuf::from(raw);
        if !path.is_absolute() {
            return Err(ServeError::new(
                ErrorCode::InvalidRequest,
                format!("worktree_root must be absolute, got {raw}"),
            ));
        }
        let path = path.canonicalize().map_err(|error| {
            ServeError::new(
                ErrorCode::WorktreeInvalid,
                format!("cannot resolve worktree_root {raw}: {error}"),
            )
        })?;
        Ok(Some(path))
    }

    pub fn flights(&self) -> &Flights {
        &self.flights
    }

    /// Total read handles opened across every repo — the "we are not spawning per request" evidence
    /// a load test asserts against.
    pub fn opened_handles(&self) -> u64 {
        self.repos
            .lock()
            .expect("serve repo cache poisoned")
            .values()
            .map(|entry| entry.opens.load(Ordering::Relaxed))
            .sum()
    }

    /// Drop every pooled handle. Used at shutdown so the process closes its SQLite connections
    /// deterministically instead of at whatever point the last `Arc` happens to die.
    pub fn close(&self) {
        for entry in self.repos.lock().expect("serve repo cache poisoned").values() {
            entry.flush_idle();
        }
    }
}

/// A finished flight's outcome, shared by the leader and every coalesced follower.
pub type FlightOutcome = Result<Value, (ErrorCode, String)>;

/// In-process single-flight for index operations: concurrent requests carrying the same key run the
/// work ONCE and all receive that one result. This is what keeps a burst of `index.changed` from
/// N clients from becoming N write passes over the same repository — and, because the pass runs
/// once under the repo write lock while readers stay on read-only WAL connections, concurrent reads
/// are never torn by it.
#[derive(Default)]
pub struct Flights {
    inflight: std::sync::Mutex<HashMap<String, watch::Receiver<Option<Arc<FlightOutcome>>>>>,
    coalesced: AtomicU64,
}

impl Flights {
    /// Run (or join) the flight for `key`. `spawn` is called ONLY by the leader and must return a
    /// handle to the already-scheduled work, so the caller decides how the work is tracked.
    ///
    /// Returns the shared outcome and whether this caller was a FOLLOWER (its duplicate request was
    /// coalesced into someone else's pass).
    pub async fn run(
        &self,
        key: String,
        spawn: impl FnOnce() -> tokio::task::JoinHandle<Result<Value, ServeError>>,
    ) -> (Arc<FlightOutcome>, bool) {
        let leader = {
            let mut inflight = self.inflight.lock().expect("serve flight table poisoned");
            match inflight.get(&key) {
                Some(existing) => Err(existing.clone()),
                None => {
                    let (tx, rx) = watch::channel(None);
                    inflight.insert(key.clone(), rx);
                    Ok(tx)
                },
            }
        };
        let tx = match leader {
            Ok(tx) => tx,
            Err(mut rx) => {
                self.coalesced.fetch_add(1, Ordering::Relaxed);
                // The leader publishes exactly once and never sends `None`, so the first change
                // carries the result. A leader whose request was CANCELLED (or whose deadline
                // elapsed) drops the sender without publishing; its deregistration guard has
                // already cleared the key, so the honest answer is the retryable `busy` — a fresh
                // call starts a fresh flight rather than inheriting a dead one.
                loop {
                    if let Some(outcome) = rx.borrow_and_update().clone() {
                        return (outcome, true);
                    }
                    if rx.changed().await.is_err() {
                        let outcome = rx.borrow().clone().unwrap_or_else(|| {
                            Arc::new(Err((
                                ErrorCode::Busy,
                                "the coalesced index pass ended before publishing a result; retry"
                                    .to_string(),
                            )))
                        });
                        return (outcome, true);
                    }
                }
            },
        };
        // Deregistration is tied to the LEADER'S LIFETIME, not to the happy path: if the leader's
        // request is cancelled or times out mid-pass, this guard still clears the key, so the next
        // index request starts a fresh flight instead of joining one nobody will ever publish.
        let guard = FlightGuard { flights: self, key };
        let handle = spawn();
        let outcome: FlightOutcome = match handle.await {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(error)) => Err((error.code, error.message)),
            Err(join) => Err((ErrorCode::Internal, format!("index task failed: {join}"))),
        };
        let outcome = Arc::new(outcome);
        // Deregister BEFORE publishing so a request arriving after the result is visible starts a
        // fresh flight instead of joining one that is already finished.
        drop(guard);
        let _ = tx.send(Some(Arc::clone(&outcome)));
        (outcome, false)
    }

    /// How many flights are registered right now — a test hook that pins the leader guard's
    /// deregistration (a cancelled leader must not strand its key).
    pub fn inflight_count(&self) -> usize {
        self.inflight.lock().expect("serve flight table poisoned").len()
    }

    /// How many requests have been served out of someone else's flight.
    pub fn coalesced_count(&self) -> u64 {
        self.coalesced.load(Ordering::Relaxed)
    }
}

/// Removes a leader's flight key on drop — see [`Flights::run`].
struct FlightGuard<'a> {
    flights: &'a Flights,
    key: String,
}

impl Drop for FlightGuard<'_> {
    fn drop(&mut self) {
        self.flights.inflight.lock().expect("serve flight table poisoned").remove(&self.key);
    }
}
