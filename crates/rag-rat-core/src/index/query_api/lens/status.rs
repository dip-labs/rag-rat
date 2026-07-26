//! Stable status/version shapes for editor clients.

use std::collections::BTreeMap;

use rag_rat_base::config::Config;
use serde::Serialize;

use crate::index::IndexDatabase;

#[derive(Debug, Serialize)]
pub struct LensStatus {
    pub repo_id: String,
    pub repo_root: String,
    pub live_files_generation: i64,
    pub clone_graph_generation: Option<i64>,
    pub indexed_head: Option<String>,
    pub git_dirty: Option<String>,
    pub indexed_at_ms: Option<String>,
    pub schema_version: u32,
    pub live_file_count: u64,
    pub counts: BTreeMap<&'static str, u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct LensVersion {
    pub generation: i64,
    pub max_indexed_at_ms: i64,
    pub git_dirty: Option<String>,
}

impl IndexDatabase {
    /// Repository-scoped status in the stable editor-shim shape.
    pub fn lens_status(&self, config: &Config) -> anyhow::Result<LensStatus> {
        let conn = self.storage.connection();
        let clone_graph_generation =
            self.repo_meta("clone_graph_live_generation")?.and_then(|value| value.parse().ok());
        let live_file_count = count(conn, "SELECT COUNT(*) FROM files")?;
        let mut counts = BTreeMap::new();
        counts.insert(
            "symbols",
            count(conn, "SELECT COUNT(*) FROM symbols s JOIN files f ON f.id = s.file_id")?,
        );
        counts.insert(
            "edges_data",
            count(
                conn,
                "SELECT COUNT(*) FROM edges_data e JOIN files f ON f.id = e.source_file_id",
            )?,
        );
        let memory_count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM repo_memories WHERE repo_id = ?1",
            [&self.active_repo_id],
            |row| row.get(0),
        )?;
        counts.insert("repo_memories", u64::try_from(memory_count).unwrap_or(0));
        Ok(LensStatus {
            repo_id: self.active_repo_id.clone(),
            repo_root: config.root.display().to_string(),
            live_files_generation: self.active_generation,
            clone_graph_generation,
            indexed_head: self.repo_meta("git_commit")?,
            git_dirty: self.repo_meta("git_dirty")?,
            indexed_at_ms: self.repo_meta("indexed_at_ms")?,
            schema_version: rag_rat_db::schema::status(conn)?.current_version,
            live_file_count,
            counts,
        })
    }

    /// Cheap freshness token in the stable editor-shim shape.
    pub fn lens_version(&self) -> anyhow::Result<LensVersion> {
        let max_indexed_at_ms = self.storage.connection().query_row(
            "SELECT COALESCE(MAX(indexed_at_ms), 0) FROM files",
            [],
            |row| row.get(0),
        )?;
        Ok(LensVersion {
            generation: self.active_generation,
            max_indexed_at_ms,
            git_dirty: self.repo_meta("git_dirty")?,
        })
    }
}

fn count(conn: &rusqlite::Connection, sql: &str) -> anyhow::Result<u64> {
    let count: i64 = conn.query_row(sql, [], |row| row.get(0))?;
    Ok(u64::try_from(count).unwrap_or(0))
}
