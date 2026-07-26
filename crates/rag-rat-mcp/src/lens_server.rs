//! Active-MCP embedding for the loopback lens HTTP server.

use std::fs::{self, File};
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

use crate::http::{self, ServeOptions};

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
    fn new(port: u16, repo_id: Option<String>, ownership_token: String) -> Self {
        let host = Ipv4Addr::LOCALHOST.to_string();
        Self {
            schema: DISCOVERY_SCHEMA.to_string(),
            version: DISCOVERY_VERSION,
            url: format!("http://{host}:{port}"),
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
        let mut contents = serde_json::to_vec_pretty(discovery)?;
        contents.push(b'\n');
        write_atomic(&path, &contents, &discovery.ownership_token)?;
        Ok(Self { path, ownership_token: discovery.ownership_token.clone() })
    }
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

pub(crate) fn spawn(config: Config) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            if let Err(error) = run(config.clone()).await {
                tracing::warn!(
                    target: "rag_rat_mcp::lens_server",
                    %error,
                    "lens HTTP server unavailable; retrying while MCP continues"
                );
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
        }
    })
}

async fn run(config: Config) -> anyhow::Result<()> {
    run_on_ports(config, LENS_PORTS).await
}

async fn run_on_ports(config: Config, ports: impl IntoIterator<Item = u16>) -> anyhow::Result<()> {
    let lock_path = rag_rat_base::locks::lens_server_lock_path_for(&config);
    let _election_lock = loop {
        if let Some(lock) = FileLock::try_acquire(&lock_path)? {
            break lock;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    };

    let listener = bind_first_free(ports).await?;
    let port = listener.local_addr()?.port();
    let ownership_token = ownership_token()?;
    let repo_id = rag_rat_base::repo_identity::resolve_repo_identity(
        &config.root,
        config.repo_id_override.as_deref(),
    )
    .ok()
    .map(|identity| identity.repo_id);
    let discovery = LensDiscovery::new(port, repo_id, ownership_token);
    let discovery_path = lens_discovery_path(&config);
    let _discovery = DiscoveryGuard::publish(discovery_path.clone(), &discovery)
        .with_context(|| format!("publishing lens discovery at {}", discovery_path.display()))?;

    tracing::info!(
        target: "rag_rat_mcp::lens_server",
        url = %discovery.url,
        discovery = %discovery_path.display(),
        "lens HTTP server listening"
    );
    http::serve(
        listener,
        http::router(config, ServeOptions::default()),
        std::future::pending::<std::io::Result<()>>(),
    )
    .await
    .context("serving lens HTTP API")
}

fn lens_runtime_dir(config: &Config) -> PathBuf {
    config.root.join(".rag-rat").join("sockets")
}

fn lens_discovery_path(config: &Config) -> PathBuf {
    lens_runtime_dir(config).join("lens.json")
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
    Err(last_error
        .map(anyhow::Error::from)
        .unwrap_or_else(|| anyhow::anyhow!("no lens ports configured")))
    .context("binding a loopback lens port in 18120..18129")
}

fn ownership_token() -> anyhow::Result<String> {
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

fn write_atomic(path: &Path, contents: &[u8], ownership_token: &str) -> anyhow::Result<()> {
    let parent = path.parent().filter(|parent| !parent.as_os_str().is_empty());
    if let Some(parent) = parent {
        fs::create_dir_all(parent)?;
    }
    let dir = parent.unwrap_or_else(|| Path::new("."));
    let file_name = path.file_name().map(|name| name.to_string_lossy()).unwrap_or_default();
    let temp = dir.join(format!(".{file_name}.{ownership_token}.tmp"));

    let write_result = (|| -> anyhow::Result<()> {
        let mut file = File::create(&temp)?;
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
        let discovery = LensDiscovery::new(18120, Some("repo-1".into()), "owner-1".into());
        let guard = DiscoveryGuard::publish(path.clone(), &discovery).unwrap();

        let decoded: LensDiscovery = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert_eq!(decoded, discovery);
        assert_eq!(decoded.schema, DISCOVERY_SCHEMA);
        assert_eq!(decoded.version, DISCOVERY_VERSION);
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
        let predecessor = LensDiscovery::new(18120, None, "predecessor".into());
        let guard = DiscoveryGuard::publish(path.clone(), &predecessor).unwrap();
        let successor = LensDiscovery::new(18121, None, "successor".into());
        let mut successor_bytes = serde_json::to_vec(&successor).unwrap();
        successor_bytes.push(b'\n');
        write_atomic(&path, &successor_bytes, &successor.ownership_token).unwrap();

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

        let task = tokio::spawn(run_on_ports(config.clone(), [port]));
        let path = lens_discovery_path(&config);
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
            FileLock::try_acquire(&rag_rat_base::locks::lens_server_lock_path_for(&config))
                .unwrap()
                .is_some(),
            "aborting the active task must release its election lock"
        );
        let _ = fs::remove_dir_all(root);
    }
}
