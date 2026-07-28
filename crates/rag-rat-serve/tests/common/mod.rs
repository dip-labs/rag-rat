//! The shared fixture: TWO real git repositories, each with a LINKED git worktree, all four
//! checkouts indexed into ONE consolidated global SQLite store — the exact topology the daemon
//! exists to serve from a single process.
//!
//! Built once per test binary (`OnceLock`) because `git init` + two full index passes dominate the
//! suite's runtime; every test then starts its own server against the same store.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;

use rag_rat_base::config::Config;
use rag_rat_core::IndexDatabase;

pub struct Fixture {
    /// Kept alive for the process lifetime so the checkouts outlive every test.
    _root: tempfile::TempDir,
    pub store: PathBuf,
    pub alpha: PathBuf,
    pub alpha_worktree: PathBuf,
    pub beta: PathBuf,
    pub beta_worktree: PathBuf,
}

impl Fixture {
    /// The four scopes a request can name: `(repository_root, worktree_root)`.
    pub fn scopes(&self) -> Vec<(String, Option<String>)> {
        vec![
            (self.alpha.display().to_string(), None),
            (self.alpha.display().to_string(), Some(self.alpha_worktree.display().to_string())),
            (self.beta.display().to_string(), None),
            (self.beta.display().to_string(), Some(self.beta_worktree.display().to_string())),
        ]
    }

    pub fn alpha_root(&self) -> String {
        self.alpha.display().to_string()
    }

    pub fn beta_root(&self) -> String {
        self.beta.display().to_string()
    }
}

static FIXTURE: OnceLock<Fixture> = OnceLock::new();

pub fn fixture() -> &'static Fixture {
    FIXTURE.get_or_init(build)
}

fn git(args: &[&str], cwd: &Path) {
    let output = Command::new("git")
        .args(args)
        .current_dir(cwd)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_SYSTEM", "/dev/null")
        .env("GIT_AUTHOR_NAME", "rag-rat serve tests")
        .env("GIT_AUTHOR_EMAIL", "serve-tests@example.invalid")
        .env("GIT_COMMITTER_NAME", "rag-rat serve tests")
        .env("GIT_COMMITTER_EMAIL", "serve-tests@example.invalid")
        .output()
        .unwrap_or_else(|error| panic!("`git {}` could not run: {error}", args.join(" ")));
    assert!(
        output.status.success(),
        "`git {}` failed in {}: {}{}",
        args.join(" "),
        cwd.display(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
}

fn write(path: &Path, contents: &str) {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    std::fs::write(path, contents).unwrap();
}

fn build() -> Fixture {
    let root = tempfile::TempDir::new().expect("temp fixture root");
    // Canonicalize up front: on macOS a temp dir is a symlink (`/var` → `/private/var`), and the
    // daemon's strict worktree check compares CANONICAL ids — a fixture that hands out the
    // uncanonicalized spelling would be testing the wrong thing.
    let base = root.path().canonicalize().expect("canonical fixture root");
    let store = base.join("store/rag-rat.sqlite");
    std::fs::create_dir_all(store.parent().unwrap()).unwrap();

    let alpha = base.join("alpha");
    let beta = base.join("beta");
    let alpha_worktree = base.join("alpha-feature");
    let beta_worktree = base.join("beta-feature");

    std::fs::create_dir_all(&alpha).unwrap();
    std::fs::create_dir_all(&beta).unwrap();

    write(&alpha.join("src/lib.rs"), ALPHA_LIB);
    write(&alpha.join("src/store.rs"), ALPHA_STORE);
    write(&alpha.join("src/cache.rs"), ALPHA_CACHE);
    write(&beta.join("src/lib.rs"), BETA_LIB);
    write(&beta.join("src/pipeline.rs"), BETA_PIPELINE);

    for repo in [&alpha, &beta] {
        git(&["init", "-q", "-b", "main", "."], repo);
        git(&["add", "-A"], repo);
        git(&["commit", "-q", "-m", "initial"], repo);
    }
    // The linked worktrees are added AFTER the initial commit, so each is a real second checkout of
    // the same repository (`git_dir != common_dir`) — the only topology the overlay scope accepts.
    git(&["worktree", "add", "-q", alpha_worktree.to_str().unwrap(), "-b", "feature"], &alpha);
    git(&["worktree", "add", "-q", beta_worktree.to_str().unwrap(), "-b", "feature"], &beta);

    // The config is written AFTER the commit and left untracked, so the linked worktrees have no
    // branch-local `rag-rat.toml`: config governance stays with main, which is what the daemon
    // resolves from `repository_root`.
    for repo in [&alpha, &beta] {
        write(
            &repo.join("rag-rat.toml"),
            &format!(
                "[index]\nroot = \".\"\ndatabase = \"{}\"\n\n[target_bindings]\nrust = [\"src\"]\n",
                store.display()
            ),
        );
    }

    // ONE consolidated store, two repositories: the whole point of the daemon's scope discipline.
    for repo in [&alpha, &beta] {
        let config = Config::load(repo.join("rag-rat.toml"))
            .unwrap_or_else(|error| panic!("load {}: {error}", repo.display()));
        IndexDatabase::rebuild(&config)
            .unwrap_or_else(|error| panic!("index {}: {error:#}", repo.display()));
    }

    Fixture { _root: root, store, alpha, alpha_worktree, beta, beta_worktree }
}

/// Alpha's entry point — the callers/callees fan-in the graph tests read.
const ALPHA_LIB: &str = r#"pub mod cache;
pub mod store;

/// Drive both stores and the cache warmer.
pub fn drive_all() -> u64 {
    let disk = store::DiskStore::new();
    let mem = store::MemStore::new();
    store::run_disk(&disk) + store::run_mem(&mem) + cache::warm_cache()
}
"#;

/// Two DIFFERENT receivers with an IDENTICALLY named method, each called from its own free
/// function. This is the collision the receiver-bound edge resolution must keep apart: `run_disk`
/// must be a caller of `DiskStore::flush_buffer` and NOT of `MemStore::flush_buffer`.
const ALPHA_STORE: &str = r#"pub struct DiskStore {
    pending: u64,
}

pub struct MemStore {
    pending: u64,
}

impl DiskStore {
    pub fn new() -> Self {
        Self { pending: 3 }
    }

    /// Persist the pending disk buffer and report how much was written.
    pub fn flush_buffer(&self) -> u64 {
        self.pending + 1
    }
}

impl MemStore {
    pub fn new() -> Self {
        Self { pending: 5 }
    }

    /// Drop the in-memory buffer and report how much was discarded.
    pub fn flush_buffer(&self) -> u64 {
        self.pending + 2
    }
}

pub fn run_disk(store: &DiskStore) -> u64 {
    store.flush_buffer()
}

pub fn run_mem(store: &MemStore) -> u64 {
    store.flush_buffer()
}
"#;

const ALPHA_CACHE: &str = r#"/// Warm the cache by computing one key.
pub fn warm_cache() -> u64 {
    compute_key(7)
}

pub fn compute_key(seed: u64) -> u64 {
    seed * 3
}
"#;

const BETA_LIB: &str = r#"pub mod pipeline;

/// Run the whole pipeline.
pub fn run_pipeline() -> u64 {
    pipeline::stage_one() + pipeline::stage_two()
}
"#;

const BETA_PIPELINE: &str = r#"pub fn stage_one() -> u64 {
    1
}

pub fn stage_two() -> u64 {
    stage_one() + 1
}
"#;
