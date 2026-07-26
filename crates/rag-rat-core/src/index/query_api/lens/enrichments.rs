//! File-scoped memory and change-coupling compositions.

use std::collections::HashSet;
use std::path::{Component, Path};

use rusqlite::{Connection, params_from_iter};
use serde::Serialize;

use crate::index::IndexDatabase;

const COUPLING_LIMIT: u32 = 10;

#[derive(Debug, Serialize)]
pub struct LensFileCoupling {
    pub coupling: Vec<LensCouplingPartner>,
}

#[derive(Debug, Serialize)]
pub struct LensCouplingPartner {
    pub path: String,
    pub co_changes: i64,
    pub my_changes: i64,
    pub confidence: f64,
    pub last_co_change_at_s: i64,
}

#[derive(Debug, Serialize)]
pub struct LensFileMemories {
    pub memories: Vec<LensFileMemory>,
}

#[derive(Debug, Serialize)]
pub struct LensFileMemory {
    pub id: String,
    pub kind: String,
    pub title: String,
    pub body: String,
    pub confidence: String,
    pub binding_kind: String,
    pub path: Option<String>,
    pub line: Option<i64>,
    pub anchor_status: String,
    pub summary: Option<String>,
    pub verdict: Option<String>,
    pub verdict_direction: Option<String>,
    pub verdict_evidence: Option<String>,
    pub checked_against_commit: Option<String>,
}

#[derive(Debug)]
struct MemoryRow {
    id: String,
    kind: String,
    title: String,
    body: String,
    confidence: String,
    binding_kind: String,
    path: Option<String>,
    line: Option<i64>,
    anchor_status: String,
}

impl IndexDatabase {
    pub fn lens_file_coupling(&self, path: &str) -> anyhow::Result<LensFileCoupling> {
        let coupling = crate::index::change_coupling::current_coupled_files_for_path(
            self.storage.connection(),
            &self.active_repo_id,
            path,
            COUPLING_LIMIT,
        )?
        .into_iter()
        .map(|partner| LensCouplingPartner {
            path: partner.other_path,
            co_changes: partner.co_change_count,
            my_changes: partner.this_change_count,
            confidence: (partner.confidence * 1000.0).round() / 1000.0,
            last_co_change_at_s: partner.last_co_change_at_s,
        })
        .collect();
        Ok(LensFileCoupling { coupling })
    }

    pub fn lens_file_memories(&self, path: &str) -> anyhow::Result<LensFileMemories> {
        let conn = self.storage.connection();
        let rows = list_file_memory_rows(conn, &self.active_repo_id, path)?;
        let mut memories = Vec::with_capacity(rows.len());
        for row in rows {
            let dream =
                rag_rat_query::memory::current_dream_state(conn, &row.id, &row.title, &row.body)?;
            memories.push(LensFileMemory {
                id: row.id,
                kind: row.kind,
                title: row.title,
                body: row.body,
                confidence: row.confidence,
                binding_kind: row.binding_kind,
                path: row.path,
                line: row.line,
                anchor_status: row.anchor_status,
                summary: dream.summary,
                verdict: dream.verdict,
                verdict_direction: dream.direction,
                verdict_evidence: dream.evidence_json,
                checked_against_commit: dream.checked_against_commit,
            });
        }
        Ok(LensFileMemories { memories })
    }
}

fn list_file_memory_rows(
    conn: &Connection,
    repo_id: &str,
    path: &str,
) -> anyhow::Result<Vec<MemoryRow>> {
    let ancestors = directory_ancestors(path);
    let marks = ancestors.iter().map(|_| "?").collect::<Vec<_>>().join(",");
    let sql = format!(
        "WITH requested AS MATERIALIZED (
             SELECT id FROM files WHERE path = ?1
         ),
         matching AS (
             SELECT m.id, m.kind, m.title, m.body, m.confidence,
                    b.binding_kind, b.path, b.anchor_status,
                    COALESCE(
                        b.start_line,
                        direct_symbol.start_line,
                        (SELECT MIN(member.start_line)
                         FROM logical_symbol_members lsm
                         JOIN symbols member ON member.id = lsm.symbol_id
                         WHERE lsm.logical_symbol_id = b.logical_symbol_id
                           AND member.file_id IN (SELECT id FROM requested)),
                        bound_chunk.start_line
                    ) AS line,
                    b.created_at_ms
             FROM repo_memories m
             JOIN repo_memory_bindings b ON b.memory_id = m.id AND b.repo_id = m.repo_id
             LEFT JOIN symbols direct_symbol
               ON direct_symbol.id = b.symbol_id
              AND direct_symbol.file_id IN (SELECT id FROM requested)
             LEFT JOIN chunks bound_chunk
               ON bound_chunk.id = b.chunk_id
              AND bound_chunk.file_id IN (SELECT id FROM requested)
             WHERE m.repo_id = ?2 AND m.status = 'active'
               AND EXISTS (SELECT 1 FROM requested)
               AND (
                   b.path = ?1
                   OR (b.binding_kind = 'dir' AND b.path IN ({marks}))
                   OR direct_symbol.id IS NOT NULL
                   OR bound_chunk.id IS NOT NULL
                   OR EXISTS (
                       SELECT 1
                       FROM logical_symbol_members lsm
                       JOIN symbols member ON member.id = lsm.symbol_id
                       WHERE lsm.logical_symbol_id = b.logical_symbol_id
                         AND member.file_id IN (SELECT id FROM requested)
                   )
               )
         ),
         ranked AS (
             SELECT *, ROW_NUMBER() OVER (
                 PARTITION BY id
                 ORDER BY line IS NULL, line, created_at_ms, binding_kind, COALESCE(path, '')
             ) AS rank
             FROM matching
         )
         SELECT id, kind, title, body, confidence, binding_kind, path, line, anchor_status
         FROM ranked WHERE rank = 1
         ORDER BY line IS NULL, line, id"
    );
    let mut values = vec![path.to_string(), repo_id.to_string()];
    values.extend(ancestors);
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map(params_from_iter(values), |row| {
        Ok(MemoryRow {
            id: row.get(0)?,
            kind: row.get(1)?,
            title: row.get(2)?,
            body: row.get(3)?,
            confidence: row.get(4)?,
            binding_kind: row.get(5)?,
            path: row.get(6)?,
            line: row.get(7)?,
            anchor_status: row.get(8)?,
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

fn directory_ancestors(path: &str) -> Vec<String> {
    let mut ancestors = HashSet::from([String::new()]);
    let mut current = String::new();
    let components = Path::new(path).components().collect::<Vec<_>>();
    for component in components.iter().take(components.len().saturating_sub(1)) {
        if let Component::Normal(value) = component {
            if !current.is_empty() {
                current.push('/');
            }
            current.push_str(&value.to_string_lossy());
            ancestors.insert(current.clone());
        }
    }
    let mut ancestors = ancestors.into_iter().collect::<Vec<_>>();
    ancestors.sort();
    ancestors
}
