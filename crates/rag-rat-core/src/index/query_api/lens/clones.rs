//! `/api/file/clones` composition (#216): every cloned symbol in one file,
//! each mapped to its coherent clone class with partners and — when the class
//! was refined — the extract-helper payload.
//!
//! This is the BATCHED sibling of `clones_for_symbol`: one bag load, one
//! pair computation, one component walk + coherence split for the whole file
//! instead of per symbol. The class-formation and subject-subclass selection
//! rules mirror it exactly (largest containing group, ties by min cohesion).

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use rag_rat_clones::refine::split::coherence_split;
use rusqlite::{Connection, params};
use serde::Serialize;

use super::super::clones::precompute::{live_generation_row, precomputed_pairs_if_eligible};
use super::super::clones::{
    CandidateCloneClass, SymbolBag, THETA, bucket_edges_by_component, build_class,
    components_from_pairs, load_scoped_baseline_bags, min_pairwise_cohesion, overlap,
};
use crate::index::IndexDatabase;

/// One cloned region in the requested file (the #216 `clone_regions[]` contract shape).
#[derive(Debug, Serialize)]
pub struct LensCloneRegion {
    pub start_line: i64,
    pub end_line: i64,
    pub byte_offset: i64,
    pub class_id: u64,
    pub class_key: String,
    pub symbol: String,
    pub max_similarity: Option<f64>,
    pub partners: Vec<LensClonePartner>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub refine: Option<LensCloneRefine>,
}

#[derive(Debug, Serialize)]
pub struct LensClonePartner {
    pub path: String,
    pub start_line: i64,
    pub end_line: i64,
    pub similarity: f64,
    pub symbol: Option<String>,
}

/// The extract-helper preview payload from `clone_refinements`, attached only
/// when the class was actually refined.
#[derive(Clone, Debug, Serialize)]
pub struct LensCloneRefine {
    pub template: String,
    pub variation_points: serde_json::Value,
    pub proposed_signature: serde_json::Value,
    pub confidence: String,
    pub anti_unify_coverage: f64,
    pub lcs_ratio: f64,
    pub refactorability: f64,
}

#[derive(Debug, Serialize)]
pub struct LensCloneGraphMeta {
    pub generation: Option<i64>,
    pub eligible: bool,
    pub stale: bool,
    pub source_revision: Option<String>,
    pub current_revision: Option<String>,
    pub finished_at_ms: Option<i64>,
    pub hidden_low_value_classes: usize,
    pub min_tokens: i64,
    pub theta: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unavailable_reason: Option<&'static str>,
}

#[derive(Debug, Serialize)]
pub struct LensFileClones {
    pub clone_regions: Vec<LensCloneRegion>,
    #[serde(serialize_with = "serialize_clone_graph_meta")]
    pub clone_graph: LensCloneGraphMeta,
}

const MAX_PARTNERS: usize = 25;

/// (ref, path, start_line, end_line) for one symbol id.
type MemberInfo = (Option<String>, String, i64, i64);

/// Every input that determines the resolved graph. `delta_files_applied` is
/// the persisted mutation epoch for in-place edge rewrites, including
/// revision-neutral self-heals; the scope fields prevent row-id reuse across
/// a worktree or files-generation switch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LensCloneGraphCacheKey {
    clone_generation: i64,
    delta_files_applied: i64,
    content_revision: String,
    theta_bits: u64,
    repo_id: String,
    commit_sha: String,
    worktree_id: String,
    files_generation: i64,
}

/// One cached clone-graph build: the staleness-filtered, θ-gated edge set
/// with components. Held on `IndexDatabase` so the interactive file path does
/// not pay a repository-wide scan per request.
#[derive(Clone)]
pub(crate) struct LensCloneGraphCacheEntry {
    pub(crate) key: LensCloneGraphCacheKey,
    pub(crate) data: Arc<LensCloneGraphData>,
}

/// Opaque cache shared by short-lived lens read connections. It contains only
/// immutable graph data keyed by all scope and mutation inputs; SQLite handles
/// never cross request or thread boundaries with it.
#[derive(Debug, Default)]
pub struct LensCloneGraphCache(pub(crate) std::sync::Mutex<Option<LensCloneGraphCacheEntry>>);

// SymbolBag has no Debug impl; report shapes, not contents.
impl std::fmt::Debug for LensCloneGraphCacheEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LensCloneGraphCacheEntry")
            .field("key", &self.key)
            .field("components", &self.data.components.len())
            .field("bags", &self.data.bags.len())
            .finish()
    }
}

// SymbolBag has no Debug impl; the cache key alone carries the diagnostics.
pub(crate) struct LensCloneGraphData {
    bags: Vec<SymbolBag>,
    components: Vec<Vec<i64>>,
    edges_by_component: Vec<Vec<(i64, i64)>>,
    member_component: HashMap<i64, usize>,
}

impl IndexDatabase {
    pub fn set_lens_clone_graph_cache(&mut self, cache: Arc<LensCloneGraphCache>) {
        self.lens_clone_graph_cache = cache;
    }

    /// `/api/file/clones?path=&theta=&min_tokens=` composition.
    ///
    /// Classes whose medoid token length falls below `min_tokens` are same-shape
    /// trivia (enum matchers, accessors — the #960 actionability audit) and are
    /// hidden, reported via `hidden_low_value_classes`.
    pub fn lens_file_clones(
        &self,
        path: &str,
        theta: f64,
        min_tokens: i64,
    ) -> anyhow::Result<LensFileClones> {
        anyhow::ensure!(theta.is_finite(), "theta must be finite");
        let theta = theta.clamp(THETA, 1.0);
        let min_tokens = min_tokens.max(0);
        let conn = self.storage.connection();
        let (meta, delta_files_applied) = self.lens_clone_graph_meta(conn, theta, min_tokens)?;
        if !meta.eligible {
            return Ok(LensFileClones { clone_regions: vec![], clone_graph: meta });
        }

        // Symbols of the requested file, in the ACTIVE scope (the temp files view).
        let mut stmt = conn.prepare(
            "SELECT s.id, s.name, s.start_byte, s.start_line, s.end_line FROM symbols s JOIN \
             files f ON f.id = s.file_id WHERE f.path = ?1 ORDER BY s.start_line, s.id",
        )?;
        let file_symbols: Vec<(i64, String, i64, i64, i64)> = stmt
            .query_map([path], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)))?
            .collect::<rusqlite::Result<_>>()?;
        if file_symbols.is_empty() {
            return Ok(LensFileClones { clone_regions: vec![], clone_graph: meta });
        }

        // Cache check FIRST: only a key miss pays the repository-wide
        // bag load + edge scan + component build (the review constraint —
        // an interactive editor path must not rebuild per request).
        let Some(generation) = meta.generation else {
            return Ok(LensFileClones {
                clone_regions: vec![],
                clone_graph: LensCloneGraphMeta { eligible: false, ..meta },
            });
        };
        let key = LensCloneGraphCacheKey {
            clone_generation: generation,
            delta_files_applied,
            content_revision: meta.current_revision.clone().unwrap_or_default(),
            theta_bits: theta.to_bits(),
            repo_id: self.active_repo_id.clone(),
            commit_sha: self.active_commit_sha.clone(),
            worktree_id: self.active_worktree_id.clone(),
            files_generation: self.active_generation,
        };
        let data = {
            let mut cache = self
                .lens_clone_graph_cache
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match cache.as_ref() {
                Some(entry) if entry.key == key => Arc::clone(&entry.data),
                _ => {
                    let built = Self::build_lens_clone_graph(conn, theta)?;
                    let Some(built) = built else {
                        // Mirror `clones_for_symbol`'s source choice exactly
                        // (persisted graph fast path; a missing/ineligible
                        // graph is honestly empty here — the per-symbol live
                        // BFS fallback is a single-symbol optimization that
                        // does not batch).
                        return Ok(LensFileClones {
                            clone_regions: vec![],
                            clone_graph: LensCloneGraphMeta { eligible: false, ..meta },
                        });
                    };
                    let data = Arc::new(built);
                    *cache = Some(LensCloneGraphCacheEntry { key, data: data.clone() });
                    data
                },
            }
        };
        let LensCloneGraphData { bags, components, edges_by_component, member_component } = &*data;
        let by_id: BTreeMap<i64, &SymbolBag> = bags.iter().map(|b| (b.symbol_id, b)).collect();
        let sim = |a: i64, b: i64| -> f64 {
            let (ba, bb) = (by_id[&a], by_id[&b]);
            let max_len = ba.token_len.max(bb.token_len);
            if max_len == 0 { 1.0 } else { overlap(ba, bb) as f64 / max_len as f64 }
        };

        // Best coherent sub-class per file symbol (mirrors clones_for_symbol's
        // subject selection); identical classes shared by several in-file
        // subjects share one `class_id` so siblings paint one hue. The split
        // itself runs ONCE per component, not per subject.
        let mut coherent_by_component: HashMap<usize, Vec<Vec<i64>>> = HashMap::new();
        let mut refinements_by_class: HashMap<String, Option<LensCloneRefine>> = HashMap::new();
        // Memoize the built class per coherent subclass: several in-file subjects share one
        // subclass, and `build_class` re-runs per-member hydration + fan-in queries the lens
        // never reads differently between subjects of the same class.
        let mut built_by_subclass: HashMap<Vec<i64>, Option<CandidateCloneClass>> = HashMap::new();
        let mut hidden_keys = std::collections::HashSet::new();
        let mut regions: Vec<LensCloneRegion> = Vec::new();
        let mut hidden = 0usize;
        for &(symbol_id, ref name, start_byte, start_line, end_line) in &file_symbols {
            let Some(&comp_idx) = member_component.get(&symbol_id) else { continue };
            if !by_id.contains_key(&symbol_id) {
                continue; // not fingerprinted (generated / below MIN_TOKENS / non-function)
            }
            let coherent = coherent_by_component.entry(comp_idx).or_insert_with(|| {
                coherence_split(&components[comp_idx], &edges_by_component[comp_idx], sim)
            });
            let subject_subclass =
                coherent.iter().filter(|cls| cls.contains(&symbol_id)).max_by(|a, b| {
                    a.len()
                        .cmp(&b.len())
                        .then_with(|| {
                            min_pairwise_cohesion(a, &by_id)
                                .partial_cmp(&min_pairwise_cohesion(b, &by_id))
                                .unwrap_or(std::cmp::Ordering::Equal)
                        })
                        .then_with(|| b.cmp(a))
                });
            let Some(subclass) = subject_subclass else { continue };
            let built = match built_by_subclass.entry(subclass.clone()) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) =>
                    entry.insert(build_class(subclass, &by_id, conn, Some(symbol_id))?),
            };
            let Some(built) = built.as_mut() else { continue };
            if built.body_token_len_medoid < min_tokens {
                // Count hidden CLASSES, not member visits: several in-file
                // subjects can share one low-token class. Filter BEFORE the
                // refine pass — trivia classes must not pay anti-unification.
                if hidden_keys.insert(built.class_key.clone()) {
                    hidden += 1;
                }
                continue;
            }
            let refine = match refinements_by_class.get(&built.class_key) {
                Some(cached) => cached.clone(),
                None => {
                    self.refine_class_from_cache(conn, subclass, &by_id, built)?;
                    let refine = built.refined.then(|| LensCloneRefine {
                        template: built.template.clone().unwrap_or_default(),
                        variation_points: built
                            .variation_points
                            .clone()
                            .unwrap_or(serde_json::Value::Null),
                        proposed_signature: built
                            .proposed_signature
                            .clone()
                            .unwrap_or(serde_json::Value::Null),
                        confidence: built.confidence.clone().unwrap_or_default(),
                        anti_unify_coverage: built.anti_unify_coverage.unwrap_or(0.0),
                        lcs_ratio: built.lcs_ratio.unwrap_or(0.0),
                        refactorability: built.refactorability.unwrap_or(0.0),
                    });
                    refinements_by_class.insert(built.class_key.clone(), refine.clone());
                    refine
                },
            };
            let class_id = stable_class_id(&built.class_key);
            let info = member_info(conn, subclass)?;
            let mut partners: Vec<LensClonePartner> = subclass
                .iter()
                .filter(|id| **id != symbol_id)
                .filter_map(|id| {
                    let (qref, ppath, sl, el) = info.get(id)?;
                    Some(LensClonePartner {
                        path: ppath.clone(),
                        start_line: *sl,
                        end_line: *el,
                        similarity: sim(symbol_id, *id),
                        symbol: qref.as_deref().map(member_name),
                    })
                })
                .collect();
            partners.sort_by(|a, b| {
                b.similarity.partial_cmp(&a.similarity).unwrap_or(std::cmp::Ordering::Equal)
            });
            partners.truncate(MAX_PARTNERS);
            let max_similarity = partners.iter().map(|p| p.similarity).reduce(f64::max);
            regions.push(LensCloneRegion {
                start_line,
                end_line,
                byte_offset: start_byte,
                class_id,
                class_key: built.class_key.clone(),
                symbol: name.clone(),
                max_similarity,
                partners,
                refine,
            });
        }
        regions.sort_by_key(|r| r.start_line);
        Ok(LensFileClones {
            clone_regions: regions,
            clone_graph: LensCloneGraphMeta { hidden_low_value_classes: hidden, ..meta },
        })
    }

    /// The cacheable graph build: scoped bags, the staleness-filtered
    /// θ-gated pair set, components, and edge buckets. `None` when the
    /// persisted graph is missing or ineligible (mirrors the
    /// `clones_for_symbol` fast-path eligibility exactly).
    fn build_lens_clone_graph(
        conn: &Connection,
        theta: f64,
    ) -> anyhow::Result<Option<LensCloneGraphData>> {
        let bags = load_scoped_baseline_bags(conn)?;
        let by_id: BTreeMap<i64, &SymbolBag> = bags.iter().map(|b| (b.symbol_id, b)).collect();
        let Some(pairs) = precomputed_pairs_if_eligible(conn, &by_id, theta)? else {
            return Ok(None);
        };
        let components = components_from_pairs(&pairs);
        let edges_by_component = bucket_edges_by_component(&pairs, &components);
        let member_component = components
            .iter()
            .enumerate()
            .flat_map(|(i, c)| c.iter().map(move |m| (*m, i)))
            .collect();
        Ok(Some(LensCloneGraphData { bags, components, edges_by_component, member_component }))
    }

    fn lens_clone_graph_meta(
        &self,
        conn: &Connection,
        theta: f64,
        min_tokens: i64,
    ) -> anyhow::Result<(LensCloneGraphMeta, i64)> {
        if self.active_scope_is_linked_overlay() {
            return Ok((
                LensCloneGraphMeta {
                    generation: None,
                    eligible: false,
                    stale: true,
                    source_revision: None,
                    current_revision: self.content_revision().ok(),
                    finished_at_ms: None,
                    hidden_low_value_classes: 0,
                    min_tokens,
                    theta,
                    unavailable_reason: Some("linked_worktree_overlay"),
                },
                0,
            ));
        }
        let row = live_generation_row(conn)?;
        let current_revision = self.content_revision().ok();
        let Some(r) = row else {
            return Ok((
                LensCloneGraphMeta {
                    generation: None,
                    eligible: false,
                    stale: false,
                    source_revision: None,
                    current_revision,
                    finished_at_ms: None,
                    hidden_low_value_classes: 0,
                    min_tokens,
                    theta,
                    unavailable_reason: Some("missing_generation"),
                },
                0,
            ));
        };
        let finished_at_ms: Option<i64> = conn
            .query_row(
                "SELECT finished_at_ms FROM clone_graph_generations WHERE generation = ?1",
                params![r.generation],
                |row| row.get(0),
            )
            .ok()
            .flatten();
        let compatible = r.normalizer_version == rag_rat_clones::NORM_VERSION;
        Ok((
            LensCloneGraphMeta {
                generation: Some(r.generation),
                eligible: compatible,
                stale: current_revision.as_deref() != Some(r.source_revision.as_str()),
                source_revision: Some(r.source_revision),
                current_revision,
                finished_at_ms,
                hidden_low_value_classes: 0,
                min_tokens,
                theta,
                // Preserve WHY a present generation cannot serve, so the editor can distinguish
                // "rebuild needed" from "no clones".
                unavailable_reason: (!compatible).then_some("normalizer_mismatch"),
            },
            r.delta_files_applied,
        ))
    }
}

fn serialize_clone_graph_meta<S>(
    meta: &LensCloneGraphMeta,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    match (meta.generation, meta.unavailable_reason) {
        (Some(_), _) | (_, Some("linked_worktree_overlay")) => meta.serialize(serializer),
        (None, _) => serializer.serialize_none(),
    }
}

/// The read-side class key is 16 hex SHA-256 characters. Its first 13 fit in
/// JavaScript's exact 53-bit integer range, yielding a stable cross-request UI
/// color/group id while `class_key` remains the collision-resistant identity.
fn stable_class_id(class_key: &str) -> u64 {
    let prefix_len = class_key.len().min(13);
    u64::from_str_radix(&class_key[..prefix_len], 16).unwrap_or_default()
}

fn member_name(qualified_ref: &str) -> String {
    qualified_ref.rsplit("::").next().unwrap_or(qualified_ref).to_string()
}

/// `ref@path:start-end` display info per member id, one batched query
/// (partner ids come from the scoped bags, so main-table joins are in-scope).
fn member_info(conn: &Connection, subclass: &[i64]) -> anyhow::Result<HashMap<i64, MemberInfo>> {
    let mut out = HashMap::with_capacity(subclass.len());
    for member_chunk in subclass.chunks(super::super::clones::HYDRATION_CHUNK) {
        let marks = member_chunk.iter().map(|_| "?").collect::<Vec<_>>().join(",");
        let sql = format!(
            "SELECT s.id, ns.value, f.path, s.start_line, s.end_line FROM symbols s JOIN files f \
             ON f.id = s.file_id LEFT JOIN name_strings ns ON ns.id = s.qualified_name_id WHERE \
             s.id IN ({marks})"
        );
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(member_chunk.iter()), |r| {
            Ok((
                r.get::<_, i64>(0)?,
                (r.get::<_, Option<String>>(1)?, r.get::<_, String>(2)?, r.get(3)?, r.get(4)?),
            ))
        })?;
        for row in rows {
            let (id, info) = row?;
            out.insert(id, info);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use rag_rat_db::schema;

    use super::*;

    #[test]
    fn member_info_hydrates_more_than_sqlites_minimum_variable_limit() {
        let conn = Connection::open_in_memory().unwrap();
        schema::apply(&conn, &crate::index::migration_hooks()).unwrap();
        conn.execute(
            "INSERT INTO files(path, language, kind, sha256, modified_at_ms, indexed_at_ms,
                               commit_sha, worktree_id)
             VALUES ('src/lib.rs', 'rust', 'source', 'sha', 0, 0, 'c', '')",
            [],
        )
        .unwrap();
        let file_id = conn.last_insert_rowid();
        let mut ids = Vec::new();
        for ordinal in 0..1_001 {
            conn.execute(
                "INSERT INTO symbols(file_id, language, name, kind, start_byte, end_byte,
                                     start_line, end_line)
                 VALUES (?1, 'rust', ?2, 'function', ?3, ?3 + 1, ?3 + 1, ?3 + 1)",
                params![file_id, format!("f{ordinal}"), ordinal],
            )
            .unwrap();
            ids.push(conn.last_insert_rowid());
        }
        crate::index::install_scope_view(&conn, "c", "").unwrap();
        let inserted = ids.len();
        ids.extend(10_000..50_000);

        let info = member_info(&conn, &ids).unwrap();
        assert_eq!(info.len(), inserted);
    }
}
