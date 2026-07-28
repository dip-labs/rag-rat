//! The served methods. Every handler here is BLOCKING (it talks to SQLite) and is run on the
//! runtime's blocking pool by the connection layer.
//!
//! Two invariants hold across all of them:
//!  * every result carries the `scope` block naming the `repo_id` / `worktree_id` it was served
//!    from, so a client can prove it got the checkout it asked for;
//!  * every list is TOTALLY ordered before it is serialized, so the same request against the same
//!    index returns byte-identical output.

use std::path::PathBuf;
use std::sync::Arc;

use rag_rat_core::IndexDatabase;
use rag_rat_query::graph::{GraphHop, GraphTraversalOptions};
use rag_rat_query::symbol::{SymbolHit, SymbolSelector};
use serde::Serialize;
use serde_json::{Value, json};

use crate::params::{self, IndexPathsParams, NoParams, OutlineParams, SourceParams, SymbolParams};
use crate::protocol::{ErrorCode, Method, ServeError, classify_internal};
use crate::source::{self, LineIndex};
use crate::store::{RepoEntry, Store};

/// Everything a handler needs: the resolved repository, the worktree it must be scoped to, and the
/// shared store (for the index coalescer's pool flush).
pub struct MethodContext {
    pub store: Arc<Store>,
    pub repo: Arc<RepoEntry>,
    pub worktree_root: Option<PathBuf>,
}

/// The scope block stamped onto every result.
fn scope_value(ctx: &MethodContext, db: &IndexDatabase) -> Value {
    json!({
        "repository_root": ctx.repo.repository_root.display().to_string(),
        "repo_id": db.active_repo_id,
        "worktree_id": db.active_worktree_id,
        "commit": db.active_commit_sha,
        "generation": db.active_generation,
    })
}

/// A symbol as it appears on the wire. Byte spans come from the index; line numbers are derived
/// from the checkout, so they are `None` when the file is unreadable in this worktree.
#[derive(Debug, Serialize)]
struct SymbolView {
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    name: String,
    qualified_name: String,
    #[serde(rename = "ref")]
    symbol_ref: String,
    kind: String,
    lang: String,
    path: String,
    start_byte: i64,
    end_byte: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    start_line: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    end_line: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    signature: Option<String>,
}

impl SymbolView {
    fn new(hit: &SymbolHit, lines: Option<&LineIndex>) -> Self {
        Self {
            id: hit.logical_symbol_id.map(rag_rat_base::serde_big_id::format_sym_handle),
            name: hit.name.clone(),
            qualified_name: hit.qualified_name.clone(),
            symbol_ref: hit.symbol_path.clone(),
            kind: hit.kind.clone(),
            lang: hit.language.clone(),
            path: hit.path.clone(),
            start_byte: hit.start_byte,
            end_byte: hit.end_byte,
            start_line: lines.map(|index| index.line_of(hit.start_byte)),
            end_line: lines.map(|index| index.line_of(hit.end_byte)),
            signature: hit.signature.clone(),
        }
    }

    /// The total order every symbol list is sorted by: path, then position, then name, then kind.
    /// `start_byte` alone is not total (two symbols can share an offset across cfg variants), so
    /// the name/kind tail closes it.
    fn sort_key(hit: &SymbolHit) -> (String, i64, i64, String, String) {
        (hit.path.clone(), hit.start_byte, hit.end_byte, hit.name.clone(), hit.kind.clone())
    }
}

/// A graph edge as it appears on the wire.
#[derive(Debug, Serialize)]
struct HopView {
    edge_kind: String,
    confidence: String,
    edge_confidence: String,
    resolution: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    from: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    to: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    target_qualified_name: Option<String>,
    /// The receiver the resolver bound this call to — the field that distinguishes two same-named
    /// methods on different types.
    #[serde(skip_serializing_if = "Option::is_none")]
    receiver_hint: Option<String>,
    verified_target_symbol: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    line: Option<i64>,
}

impl HopView {
    fn new(hop: &GraphHop) -> Self {
        Self {
            edge_kind: hop.edge_kind.clone(),
            confidence: hop.confidence.clone(),
            edge_confidence: hop.edge_confidence.clone(),
            resolution: hop.resolution.clone(),
            from: hop.from_symbol.clone(),
            to: hop.to_symbol.clone(),
            target_qualified_name: hop.target_qualified_name.clone(),
            receiver_hint: hop.receiver_hint.clone(),
            verified_target_symbol: hop.verified_target_symbol,
            path: hop.callsite.as_ref().map(|site| site.path.clone()),
            line: hop.callsite.as_ref().map(|site| site.line),
        }
    }
}

/// Make a hop list TOTALLY ordered without discarding the confidence ranking the core computed:
/// the primary key stays the confidence tier, and the tail (path, line, names, edge id) breaks
/// every remaining tie. `edge_id` is unique, so the order is total.
fn sort_hops(hops: &mut [GraphHop]) {
    hops.sort_by(|a, b| {
        let rank =
            |hop: &GraphHop| rag_rat_query::graph::effective_confidence_rank(&hop.confidence);
        let site = |hop: &GraphHop| {
            hop.callsite
                .as_ref()
                .map(|s| (s.path.clone(), s.line))
                .unwrap_or_else(|| (String::new(), -1))
        };
        rank(a)
            .cmp(&rank(b))
            .then_with(|| site(a).cmp(&site(b)))
            .then_with(|| a.from_symbol.cmp(&b.from_symbol))
            .then_with(|| a.to_symbol.cmp(&b.to_symbol))
            .then_with(|| a.edge_id.cmp(&b.edge_id))
    });
}

/// A `LineIndex` for `path` in the request's checkout, or `None` when the file is unreadable there
/// (a branch that deleted it, a generated path that was never checked out). Line numbers are a
/// convenience, so their absence must never fail a symbol query.
fn line_index_for(ctx: &MethodContext, path: &str) -> Option<LineIndex> {
    let root = ctx.repo.session_root(ctx.worktree_root.as_deref());
    source::read_text(&root, path).ok().map(|text| LineIndex::new(&text))
}

/// Resolve a selector to exactly ONE symbol, refusing an ambiguous match with the candidate list
/// attached so the client can re-ask by `id`.
fn select_one(db: &IndexDatabase, selector: &SymbolSelector) -> Result<SymbolHit, ServeError> {
    // The non-healing query entry point: a daemon read must never trip the lazy reindex the
    // interactive `symbol_candidates` path performs, which would write from a read-only connection.
    let selected = rag_rat_query::symbol::select_one(db.connection(), selector)
        .map_err(|error| classify_internal(&error))?;
    match selected {
        Ok(Some(hit)) => Ok(hit),
        Ok(None) => Err(ServeError::new(ErrorCode::NotFound, "no symbol matched the selector")),
        Err(disambiguation) => {
            let mut candidates = disambiguation.candidates;
            candidates.sort_by_key(SymbolView::sort_key);
            let listed: Vec<SymbolView> =
                candidates.iter().map(|hit| SymbolView::new(hit, None)).collect();
            Err(ServeError::new(
                ErrorCode::Ambiguous,
                format!("{} symbols matched; re-ask by `id`", listed.len()),
            )
            .with_details(json!({ "candidates": listed })))
        },
    }
}

fn traversal_options(
    hit: &SymbolHit,
    params: &SymbolParams,
    references: bool,
) -> GraphTraversalOptions {
    GraphTraversalOptions {
        include_references: references,
        // A `references` query wants the unresolved tail too (that is what makes it a superset of
        // `callers`); the precise caller/callee views stay verified-only unless asked.
        include_unresolved: references || params.include_unresolved,
        include_macros: references,
        include_common_methods: false,
        edge_kinds: None,
        resolution_mode: rag_rat_query::graph::GraphResolutionMode::default(),
        symbol_id: Some(hit.symbol_id),
        logical_symbol_id: hit.logical_symbol_id,
    }
}

fn traversal_result(
    ctx: &MethodContext,
    db: &IndexDatabase,
    tool: &str,
    params: &SymbolParams,
    reverse: bool,
    references: bool,
) -> Result<Value, ServeError> {
    let selector = params.selector(false)?;
    let hit = select_one(db, &selector)?;
    let options = traversal_options(&hit, params, references);
    let mut report = db
        .graph_traversal_report(tool, &hit, reverse, params.limit(), &options)
        .map_err(|error| classify_internal(&error))?;
    sort_hops(&mut report.results);
    let lines = line_index_for(ctx, &hit.path);
    let hops: Vec<HopView> = report.results.iter().map(HopView::new).collect();
    Ok(json!({
        "scope": scope_value(ctx, db),
        "symbol": SymbolView::new(&hit, lines.as_ref()),
        "summary": {
            "returned_count": report.summary.returned_count,
            "total_matching_edges": report.summary.total_matching_edges,
            "truncated": report.summary.truncated,
            "unresolved": report.summary.unresolved,
            "false_positive_risk": report.summary.false_positive_risk,
            "completeness_risk": report.summary.completeness_risk,
            "completeness_note": report.summary.completeness_note,
        },
        "results": hops,
    }))
}

/// Dispatch a READ method. `Method::Health` and `Method::Cancel` never reach here — the connection
/// layer answers them without a repo scope.
pub fn dispatch_read(
    ctx: &MethodContext,
    method: Method,
    params: Option<Value>,
) -> Result<Value, ServeError> {
    match method {
        Method::Status => {
            let _: NoParams = params::decode(params)?;
            ctx.repo.with_scope(ctx.worktree_root.as_deref(), |db| {
                let status = db
                    .status(&ctx.repo.config.database)
                    .map_err(|error| classify_internal(&error))?;
                let stale = !status.fts_fresh || status.fts_dirty;
                Ok(json!({
                    "scope": scope_value(ctx, db),
                    "stale": stale,
                    "index": status,
                }))
            })
        },
        Method::Symbol => {
            let params: SymbolParams = params::decode(params)?;
            let selector = params.selector(true)?;
            ctx.repo.with_scope(ctx.worktree_root.as_deref(), |db| {
                let mut lookup =
                    rag_rat_query::symbol::lookup_candidates(db.connection(), &selector, false)
                        .map_err(|error| classify_internal(&error))?;
                lookup.candidates.sort_by_key(SymbolView::sort_key);
                lookup.candidates.truncate(selector.limit as usize);
                let mut views = Vec::with_capacity(lookup.candidates.len());
                for hit in &lookup.candidates {
                    let lines = line_index_for(ctx, &hit.path);
                    views.push(SymbolView::new(hit, lines.as_ref()));
                }
                Ok(json!({
                    "scope": scope_value(ctx, db),
                    "disambiguation_required": lookup.disambiguation_required,
                    "candidates": views,
                }))
            })
        },
        Method::Definition => {
            let params: SymbolParams = params::decode(params)?;
            let selector = params.selector(false)?;
            ctx.repo.with_scope(ctx.worktree_root.as_deref(), |db| {
                let hit = select_one(db, &selector)?;
                let root = ctx.repo.session_root(ctx.worktree_root.as_deref());
                let text = source::read_text(&root, &hit.path).ok();
                let lines = text.as_deref().map(LineIndex::new);
                let body = match (&text, &lines) {
                    (Some(text), Some(index)) => {
                        let start = index.line_of(hit.start_byte) as usize;
                        let end = index.line_of(hit.end_byte) as usize;
                        Some(source::line_slice(text, start, end))
                    },
                    _ => None,
                };
                Ok(json!({
                    "scope": scope_value(ctx, db),
                    "symbol": SymbolView::new(&hit, lines.as_ref()),
                    "docs": hit.docs,
                    "text": body,
                }))
            })
        },
        Method::References => {
            let params: SymbolParams = params::decode(params)?;
            ctx.repo.with_scope(ctx.worktree_root.as_deref(), |db| {
                traversal_result(ctx, db, "references", &params, true, true)
            })
        },
        Method::Callers => {
            let params: SymbolParams = params::decode(params)?;
            ctx.repo.with_scope(ctx.worktree_root.as_deref(), |db| {
                traversal_result(ctx, db, "callers", &params, true, false)
            })
        },
        Method::Callees => {
            let params: SymbolParams = params::decode(params)?;
            ctx.repo.with_scope(ctx.worktree_root.as_deref(), |db| {
                traversal_result(ctx, db, "callees", &params, false, false)
            })
        },
        Method::Source => {
            let params: SourceParams = params::decode(params)?;
            ctx.repo.with_scope(ctx.worktree_root.as_deref(), |db| {
                let root = ctx.repo.session_root(ctx.worktree_root.as_deref());
                let text = source::read_text(&root, &params.path)?;
                let index = LineIndex::new(&text);
                let start = params.start_line.unwrap_or(1).max(1) as usize;
                let end = params.end_line.map(|value| value as usize).unwrap_or(index.line_count());
                Ok(json!({
                    "scope": scope_value(ctx, db),
                    "path": source::checked_relative_path(&params.path)?,
                    "start_line": start,
                    "end_line": end.max(start),
                    "line_count": index.line_count(),
                    "text": source::line_slice(&text, start, end),
                }))
            })
        },
        Method::Outline => {
            let params: OutlineParams = params::decode(params)?;
            let path = source::checked_relative_path(&params.path)?;
            ctx.repo.with_scope(ctx.worktree_root.as_deref(), |db| {
                let ids = rag_rat_query::symbol::symbol_ids_in_file(
                    db.connection(),
                    &path,
                    params.limit(),
                )
                .map_err(|error| classify_internal(&error))?;
                let mut hits = Vec::with_capacity(ids.len());
                for id in ids {
                    if let Some(hit) = rag_rat_query::symbol::lookup_by_id(db.connection(), id)
                        .map_err(|error| classify_internal(&error))?
                    {
                        hits.push(hit);
                    }
                }
                if hits.is_empty() {
                    return Err(ServeError::new(
                        ErrorCode::NotFound,
                        format!("no indexed symbols in {path}"),
                    ));
                }
                hits.sort_by_key(SymbolView::sort_key);
                let lines = line_index_for(ctx, &path);
                let views: Vec<SymbolView> =
                    hits.iter().map(|hit| SymbolView::new(hit, lines.as_ref())).collect();
                Ok(json!({
                    "scope": scope_value(ctx, db),
                    "path": path,
                    "symbols": views,
                }))
            })
        },
        Method::Context => {
            let params: SymbolParams = params::decode(params)?;
            let selector = params.selector(false)?;
            ctx.repo.with_scope(ctx.worktree_root.as_deref(), |db| {
                let hit = select_one(db, &selector)?;
                let root = ctx.repo.session_root(ctx.worktree_root.as_deref());
                let text = source::read_text(&root, &hit.path).ok();
                let lines = text.as_deref().map(LineIndex::new);
                let body = match (&text, &lines) {
                    (Some(text), Some(index)) => Some(source::line_slice(
                        text,
                        index.line_of(hit.start_byte) as usize,
                        index.line_of(hit.end_byte) as usize,
                    )),
                    _ => None,
                };
                let neighbor_limit = params.limit().min(25);
                let options = traversal_options(&hit, &params, false);
                let mut callers = db
                    .find_callers_with_options(&hit.qualified_name, neighbor_limit, &options)
                    .map_err(|error| classify_internal(&error))?;
                let mut callees = db
                    .trace_callees_with_options(&hit.qualified_name, neighbor_limit, &options)
                    .map_err(|error| classify_internal(&error))?;
                sort_hops(&mut callers);
                sort_hops(&mut callees);
                Ok(json!({
                    "scope": scope_value(ctx, db),
                    "symbol": SymbolView::new(&hit, lines.as_ref()),
                    "docs": hit.docs,
                    "text": body,
                    "callers": callers.iter().map(HopView::new).collect::<Vec<_>>(),
                    "callees": callees.iter().map(HopView::new).collect::<Vec<_>>(),
                }))
            })
        },
        Method::IndexChanged | Method::IndexPaths => Err(ServeError::new(
            ErrorCode::Internal,
            "index methods must route through the coalescer",
        )),
        Method::Health | Method::Cancel => Err(ServeError::new(
            ErrorCode::Internal,
            "control methods are answered without a repo scope",
        )),
    }
}

/// The coalescing key for an index request. Two requests share a pass iff they name the same repo
/// AND worktree AND the same canonical work — so a burst of `index.changed` on one repo/worktree
/// becomes ONE pass, while two different `index.paths` sets stay independent.
pub fn index_flight_key(
    repo: &RepoEntry,
    worktree_root: Option<&std::path::Path>,
    method: Method,
    paths: &[String],
) -> String {
    let wt = worktree_root.map(crate::store::worktree_id_of).unwrap_or_default();
    match method {
        Method::IndexPaths => {
            format!(
                "{}\u{1}{}\u{1}paths\u{1}{}",
                repo.repository_root.display(),
                wt,
                paths.join("\u{2}")
            )
        },
        _ => format!("{}\u{1}{}\u{1}changed", repo.repository_root.display(), wt),
    }
}

/// Decode + validate an index request's params without running it — so the coalescing key can be
/// built (and a bad request rejected) before a flight is joined.
pub fn index_paths_for(method: Method, params: Option<Value>) -> Result<Vec<String>, ServeError> {
    match method {
        Method::IndexPaths => {
            let params: IndexPathsParams = params::decode(params)?;
            params.canonical_paths()
        },
        _ => {
            let _: NoParams = params::decode(params)?;
            Ok(Vec::new())
        },
    }
}

/// Run an index pass.
/// If `ctx.worktree_root` names a validated linked worktree, calls the worktree overlay APIs
/// (`index_worktree_overlay` / `index_worktree_overlay_paths`). Otherwise, indexes the base scope.
pub fn run_index(
    ctx: &MethodContext,
    method: Method,
    paths: &[String],
) -> Result<Value, ServeError> {
    let _writer_guard =
        ctx.store.index_writer_lock.lock().expect("serve index writer lock poisoned");

    let config = &ctx.repo.config;
    let is_linked_worktree = match ctx.worktree_root.as_deref() {
        Some(wt) =>
            crate::store::worktree_id_of(&ctx.repo.config.root) != crate::store::worktree_id_of(wt),
        None => false,
    };

    let mut db = if is_linked_worktree {
        let wt_root = ctx.worktree_root.as_ref().unwrap();
        let mut handle =
            IndexDatabase::open_config(config).map_err(|error| classify_internal(&error))?;
        match method {
            Method::IndexPaths => {
                let owned: Vec<PathBuf> = paths.iter().map(PathBuf::from).collect();
                handle
                    .index_worktree_overlay_paths(
                        config,
                        wt_root,
                        &owned,
                        rag_rat_core::index::OverlayLogicalRebuild::Inline,
                        &mut |_| {},
                    )
                    .map_err(|error| classify_internal(&error))?;
            },
            _ => {
                handle
                    .index_worktree_overlay(config, wt_root, &mut |_| {})
                    .map_err(|error| classify_internal(&error))?;
            },
        }
        handle
    } else {
        match method {
            Method::IndexPaths => {
                let owned: Vec<PathBuf> = paths.iter().map(PathBuf::from).collect();
                IndexDatabase::index_paths(config, &owned)
            },
            _ => IndexDatabase::index_changed(config),
        }
        .map_err(|error| classify_internal(&error))?
    };

    // Make sure the active context matches the requested scope (for linked worktree or base)
    db.use_worktree_scope(&config.root, ctx.worktree_root.as_deref())
        .map_err(|error| classify_internal(&error))?;
    ctx.repo.verify_scope(&db, ctx.worktree_root.as_deref())?;

    // A pass may flip the repo's live files generation; a pooled read handle pinned the previous
    // one at open, so drop the idle pool and let the next reader open on the new generation.
    ctx.repo.flush_idle();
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
    Ok(json!({
        "scope": scope_value(ctx, &db),
        "method": method.as_wire_str(),
        "paths": paths,
        "indexed_files": files,
    }))
}
