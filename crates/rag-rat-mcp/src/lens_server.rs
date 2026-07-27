//! Elected Lens HTTP server lifecycle for active MCP and standalone serving.

use std::fs::{self, OpenOptions};
use std::future::Future;
use std::io::Write as _;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::ops::RangeInclusive;
use std::path::{Path, PathBuf};

use anyhow::Context as _;
use rag_rat_base::config::Config;
use rag_rat_base::locks::FileLock;
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

use crate::http::{self, ServeControl, ServeOptions};

const DISCOVERY_SCHEMA: &str = "rag-rat-lens-discovery";
const DISCOVERY_VERSION: u32 = 1;
const LENS_PORTS: RangeInclusive<u16> = 18120..=18129;

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
struct LensDiscovery {
    schema: String,
    version: u32,
    url: String,
    host: String,
    port: u16,
    pid: u32,
    repo_id: Option<String>,
    ownership_token: String,
}

impl LensDiscovery {
    fn new(address: SocketAddr, repo_id: Option<String>, ownership_token: String) -> Self {
        let host = address.ip().to_string();
        let port = address.port();
        Self {
            schema: DISCOVERY_SCHEMA.to_string(),
            version: DISCOVERY_VERSION,
            url: format!("http://{address}"),
            host,
            port,
            pid: std::process::id(),
            repo_id,
            ownership_token,
        }
    }
}

struct DiscoveryGuard {
    path: PathBuf,
    ownership_token: String,
}

impl DiscoveryGuard {
    fn publish(path: PathBuf, discovery: &LensDiscovery) -> anyhow::Result<Self> {
        // Best-effort hygiene: the discovery file carries a bearer credential, so make sure the
        // sockets dir is ignored by git in repos that do not already ignore `.rag-rat/`.
        // Fail-open — publication must never fail over a gitignore line.
        let _ = ignore_sockets_dir(&path);
        let mut contents = serde_json::to_vec_pretty(discovery)?;
        contents.push(b'\n');
        write_atomic(&path, &contents)?;
        Ok(Self { path, ownership_token: discovery.ownership_token.clone() })
    }
}

fn ignore_sockets_dir(discovery_path: &Path) -> anyhow::Result<()> {
    let Some(rag_rat_dir) = discovery_path.parent().and_then(Path::parent) else {
        return Ok(());
    };
    let gitignore = rag_rat_dir.join(".gitignore");
    let existing = fs::read_to_string(&gitignore).unwrap_or_default();
    if existing.lines().any(|line| {
        let line = line.trim();
        line == "sockets/" || line == "/sockets/" || line == "sockets"
    }) {
        return Ok(());
    }
    let mut updated = existing;
    if !updated.is_empty() && !updated.ends_with('\n') {
        updated.push('\n');
    }
    updated.push_str("sockets/\n");
    fs::write(&gitignore, updated)?;
    Ok(())
}

impl Drop for DiscoveryGuard {
    fn drop(&mut self) {
        let owned = fs::read(&self.path)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<LensDiscovery>(&bytes).ok())
            .is_some_and(|discovery| discovery.ownership_token == self.ownership_token);
        if owned {
            let _ = fs::remove_file(&self.path);
        }
    }
}

pub struct LensServerHandle {
    control: ServeControl,
    _task: JoinHandle<()>,
}

impl Drop for LensServerHandle {
    fn drop(&mut self) {
        self.control.stop();
    }
}

pub(crate) fn spawn(config: Config) -> Option<LensServerHandle> {
    if std::env::var_os("RAG_RAT_NO_LENS").is_some() {
        return None;
    }
    let control = ServeControl::default();
    let task_control = control.clone();
    let task = tokio::spawn(async move {
        // A persistent startup failure (uncreatable locks dir, busy port range) must not warn
        // once per second forever: back off exponentially up to a minute and reset on success.
        let mut retry_after_ms = 1_000_u64;
        loop {
            if task_control.is_stopping() {
                return;
            }
            match run(config.clone(), task_control.clone()).await {
                Ok(()) => retry_after_ms = 1_000,
                Err(error) => {
                    tracing::warn!(
                        target: "rag_rat_mcp::lens_server",
                        %error,
                        retry_after_ms,
                        "lens HTTP server unavailable; retrying while MCP continues"
                    );
                    tokio::select! {
                        () = task_control.stopped() => return,
                        () = tokio::time::sleep(std::time::Duration::from_millis(retry_after_ms)) => {},
                    }
                    retry_after_ms = (retry_after_ms * 2).min(60_000);
                },
            }
        }
    });
    Some(LensServerHandle { control, _task: task })
}

async fn run(config: Config, control: ServeControl) -> anyhow::Result<()> {
    run_on_ports(config, LENS_PORTS, control).await
}

async fn run_on_ports(
    config: Config,
    ports: impl IntoIterator<Item = u16>,
    control: ServeControl,
) -> anyhow::Result<()> {
    let workspace_root = workspace_root(&config);
    let lock_path = rag_rat_base::locks::lens_server_lock_path_for(&config, &workspace_root);
    let mut election_logged = false;
    let _election_lock = loop {
        if let Some(lock) = FileLock::try_acquire(&lock_path)? {
            break lock;
        }
        if !election_logged {
            election_logged = true;
            tracing::info!(
                target: "rag_rat_mcp::lens_server",
                "another process owns the lens election for this worktree; standing by"
            );
        }
        tokio::select! {
            () = control.stopped() => return Ok(()),
            () = tokio::time::sleep(std::time::Duration::from_millis(250)) => {},
        }
    };

    let listener = bind_first_free(ports).await?;
    let ownership_token = ownership_token()?;
    let repo_id = rag_rat_base::repo_identity::resolve_repo_identity(
        &config.root,
        config.repo_id_override.as_deref(),
    )
    .ok()
    .map(|identity| identity.repo_id);
    let discovery = LensDiscovery::new(listener.local_addr()?, repo_id, ownership_token.clone());
    let discovery_path = lens_discovery_path(&workspace_root);
    let _discovery = DiscoveryGuard::publish(discovery_path.clone(), &discovery)
        .with_context(|| format!("publishing lens discovery at {}", discovery_path.display()))?;

    tracing::info!(
        target: "rag_rat_mcp::lens_server",
        url = %discovery.url,
        discovery = %discovery_path.display(),
        "lens HTTP server listening"
    );
    let origins = origins_from_env();
    let options = ServeOptions {
        workspace_root: Some(workspace_root),
        auth_token: Some(ownership_token),
        allowed_origins: origins,
        control: control.clone(),
        ..ServeOptions::default()
    };
    let shutdown_control = control.clone();
    http::serve(listener, config, options, async move {
        shutdown_control.stopped().await;
        Ok(())
    })
    .await
    .context("serving lens HTTP API")
}

pub async fn serve_standalone(
    config: Config,
    workspace_root: PathBuf,
    address: SocketAddr,
    auth_token: String,
    allowed_origins: Vec<String>,
    election_lock: FileLock,
    shutdown: impl Future<Output = std::io::Result<()>> + Send + 'static,
) -> anyhow::Result<()> {
    // The caller acquires the election lock before any side effects (index heal, watcher) so a
    // contended worktree fails fast.
    let _election_lock = election_lock;
    let listener = TcpListener::bind(address).await?;
    let repo_id = rag_rat_base::repo_identity::resolve_repo_identity(
        &config.root,
        config.repo_id_override.as_deref(),
    )
    .ok()
    .map(|identity| identity.repo_id);
    let discovery = LensDiscovery::new(listener.local_addr()?, repo_id, auth_token.clone());
    // Only loopback standalone serving publishes discovery: a non-loopback bind advertises an
    // address the extension refuses to dial, and the file would carry the hosted bearer token
    // into a workspace file it could be committed from.
    let _discovery = if listener.local_addr()?.ip().is_loopback() {
        Some(DiscoveryGuard::publish(lens_discovery_path(&workspace_root), &discovery)?)
    } else {
        eprintln!(
            "non-loopback serve is plain HTTP — terminate TLS in a trusted reverse proxy; no \
             workspace discovery file published"
        );
        None
    };
    eprintln!("rag-rat serve listening on {}", discovery.url);
    let control = ServeControl::default();
    let options = ServeOptions {
        workspace_root: Some(workspace_root),
        auth_token: Some(auth_token),
        allowed_origins,
        control: control.clone(),
        ..ServeOptions::default()
    };
    http::serve(listener, config, options, shutdown).await?;
    Ok(())
}

fn lens_runtime_dir(workspace_root: &Path) -> PathBuf {
    workspace_root.join(".rag-rat").join("sockets")
}

fn lens_discovery_path(workspace_root: &Path) -> PathBuf {
    lens_runtime_dir(workspace_root).join("lens.json")
}

async fn bind_first_free(ports: impl IntoIterator<Item = u16>) -> anyhow::Result<TcpListener> {
    let mut last_error = None;
    for port in ports {
        let address = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
        match TcpListener::bind(address).await {
            Ok(listener) => return Ok(listener),
            Err(error) => last_error = Some(error),
        }
    }
    TcpListener::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
        .await
        .map_err(|error| {
            last_error.map(anyhow::Error::from).unwrap_or_else(|| anyhow::Error::from(error))
        })
        .context("binding a loopback lens port")
}

pub fn ownership_token() -> anyhow::Result<String> {
    let mut bytes = [0_u8; 16];
    getrandom::fill(&mut bytes)
        .map_err(|error| anyhow::anyhow!("generating lens ownership token: {error}"))?;
    let mut token = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(token, "{byte:02x}");
    }
    Ok(token)
}

/// The worktree where discovery, election keys, and source scoping anchor: the reanchored linked
/// worktree when config resolution recorded one; else the LAUNCHING linked worktree when the
/// process cwd is a sibling of `config.root`'s repo (a config-less branch worktree nested under
/// the main checkout — the election must never collide with main's); else the git worktree TOP
/// (so a subdir-rooted `[index] root` still publishes where the extension probes); else the
/// config root in non-git trees.
pub fn workspace_root(config: &Config) -> PathBuf {
    if let Some(reanchored) = config.source_root_reanchored_from.clone() {
        return reanchored;
    }
    if let Ok(cwd) = std::env::current_dir()
        && let Some(linked) = validated_linked_worktree(&config.root, &cwd)
    {
        return linked;
    }
    rag_rat_base::repo_discover::discover_repo(&config.root)
        .ok()
        .and_then(|repo| repo.workdir().map(Path::to_path_buf))
        .unwrap_or_else(|| config.root.clone())
}

/// `candidate` is a LINKED worktree (its per-worktree git dir differs from the common dir) of the
/// same repository as `root`. Mirrors `git_context::validated_sibling_worktree` — a main worktree,
/// a foreign repo, or an unreadable path returns `None` so the caller falls back to base scope
/// rather than serving the wrong repo.
fn validated_linked_worktree(root: &Path, candidate: &Path) -> Option<PathBuf> {
    let repo = rag_rat_base::repo_discover::discover_repo(candidate).ok()?;
    let git_dir = repo.git_dir().canonicalize().ok()?;
    let common_dir = repo.common_dir().canonicalize().ok()?;
    if git_dir == common_dir {
        return None;
    }
    let root_common =
        rag_rat_base::repo_discover::discover_repo(root).ok()?.common_dir().canonicalize().ok()?;
    if common_dir != root_common {
        return None;
    }
    repo.workdir().map(Path::to_path_buf)
}

fn origins_from_env() -> Vec<String> {
    std::env::var("RAG_RAT_LENS_ORIGINS")
        .ok()
        .into_iter()
        .flat_map(|value| {
            value
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect::<Vec<_>>()
        })
        .collect()
}

static TEMP_SEQUENCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Atomically publish `contents` at `path` via a fully-synced sibling temp file + rename. The
/// temp name must carry NO secret (the bearer token lives only in the file's contents): the
/// parent dirs are world-listable under a default umask and crash residue must not leak it.
fn write_atomic(path: &Path, contents: &[u8]) -> anyhow::Result<()> {
    let parent = path.parent().filter(|parent| !parent.as_os_str().is_empty());
    if let Some(parent) = parent {
        fs::create_dir_all(parent)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            // The discovery dir holds a bearer credential file; keep it owner-only like the file.
            fs::set_permissions(parent, fs::Permissions::from_mode(0o700))?;
        }
    }
    let dir = parent.unwrap_or_else(|| Path::new("."));
    let file_name = path.file_name().map(|name| name.to_string_lossy()).unwrap_or_default();
    let sequence = TEMP_SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let temp = dir.join(format!(".{file_name}.{}.{sequence}.tmp", std::process::id()));

    let write_result = (|| -> anyhow::Result<()> {
        let mut options = OpenOptions::new();
        options.create(true).truncate(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            options.mode(0o600);
        }
        let mut file = options.open(&temp)?;
        file.write_all(contents)?;
        file.sync_all()?;
        Ok(())
    })();
    if let Err(error) = write_result {
        let _ = fs::remove_file(&temp);
        return Err(error);
    }
    #[cfg(windows)]
    if path.exists() {
        // `std::fs::rename` cannot replace an existing destination on Windows. The election lock
        // proves there is no live cooperating owner, so remove only the crash-stale artifact;
        // publication itself remains a rename of the fully-synced sibling temp file.
        fs::remove_file(path)?;
    }
    if let Err(error) = fs::rename(&temp, path) {
        let _ = fs::remove_file(&temp);
        return Err(error.into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;

    static NEXT_TEMP: AtomicU64 = AtomicU64::new(0);

    fn temp_dir() -> PathBuf {
        let sequence = NEXT_TEMP.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir()
            .join(format!("rag-rat-lens-server-test-{}-{sequence}", std::process::id()));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        path
    }

    #[test]
    fn discovery_serializes_and_publishes_atomically() {
        let root = temp_dir();
        let path = root.join("sockets/lens.json");
        let discovery = LensDiscovery::new(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18120),
            Some("repo-1".into()),
            "owner-1".into(),
        );
        let guard = DiscoveryGuard::publish(path.clone(), &discovery).unwrap();

        let decoded: LensDiscovery = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert_eq!(decoded, discovery);
        assert_eq!(decoded.schema, DISCOVERY_SCHEMA);
        assert_eq!(decoded.version, DISCOVERY_VERSION);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            assert_eq!(fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600);
        }
        let residue: Vec<_> = fs::read_dir(path.parent().unwrap())
            .unwrap()
            .filter_map(Result::ok)
            .filter(|entry| entry.path() != path)
            .collect();
        assert!(residue.is_empty(), "atomic publish left temp files behind: {residue:?}");

        drop(guard);
        assert!(!path.exists(), "owned discovery should be removed on cleanup");
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn cleanup_only_removes_discovery_owned_by_the_guard() {
        let root = temp_dir();
        let path = root.join("lens.json");
        let predecessor = LensDiscovery::new(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18120),
            None,
            "predecessor".into(),
        );
        let guard = DiscoveryGuard::publish(path.clone(), &predecessor).unwrap();
        let successor = LensDiscovery::new(
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 18121),
            None,
            "successor".into(),
        );
        let mut successor_bytes = serde_json::to_vec(&successor).unwrap();
        successor_bytes.push(b'\n');
        write_atomic(&path, &successor_bytes).unwrap();

        drop(guard);
        let remaining: LensDiscovery = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert_eq!(remaining, successor, "predecessor cleanup deleted successor discovery");
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn second_contender_loses_nonblocking_election() {
        let root = temp_dir();
        let path = root.join("lens.lock");
        let first = FileLock::try_acquire(&path).unwrap().expect("first contender should win");
        assert!(FileLock::try_acquire(&path).unwrap().is_none());
        drop(first);
        assert!(FileLock::try_acquire(&path).unwrap().is_some());
        let _ = fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn port_scan_falls_back_after_a_busy_candidate() {
        let busy = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let busy_port = busy.local_addr().unwrap().port();
        let available = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let available_port = available.local_addr().unwrap().port();
        drop(available);

        let selected = bind_first_free([busy_port, available_port]).await.unwrap();
        assert_eq!(selected.local_addr().unwrap().port(), available_port);
    }

    #[tokio::test]
    async fn active_task_publishes_and_cleans_up_on_abort() {
        let root = temp_dir();
        let config = Config {
            root: root.clone(),
            database: root.join(".rag-rat/index.sqlite"),
            targets: Vec::new(),
            llm: Default::default(),
            watch: Default::default(),
            log: Default::default(),
            version_check: Default::default(),
            oracle: Default::default(),
            search: Default::default(),
            memory: Default::default(),
            trackers: Vec::new(),
            papertrail: Default::default(),
            sync: Default::default(),
            repo_id_override: Some("test-repo".into()),
            database_key_pinned: true,
            source_root_reanchored_from: None,
            allow_empty: false,
        };
        let available = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = available.local_addr().unwrap().port();
        drop(available);

        let control = ServeControl::default();
        let task = tokio::spawn(run_on_ports(config.clone(), [port], control));
        let path = lens_discovery_path(&root);
        for _ in 0..100 {
            if path.is_file() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(path.is_file(), "active lens task did not publish discovery");
        let discovery: LensDiscovery = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert_eq!(discovery.port, port);

        task.abort();
        let _ = task.await;
        assert!(!path.exists(), "aborting the active task must clean up its discovery");
        assert!(
            FileLock::try_acquire(&rag_rat_base::locks::lens_server_lock_path_for(&config, &root))
                .unwrap()
                .is_some(),
            "aborting the active task must release its election lock"
        );
        let _ = fs::remove_dir_all(root);
    }
}
