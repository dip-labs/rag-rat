//! Typed parameter structs, one per method. `deny_unknown_fields` on every struct keeps the
//! protocol closed: a typo or a param from a newer client fails as `invalid_params` instead of
//! being silently dropped.

use std::str::FromStr;

use rag_rat_base::language::Language;
use rag_rat_query::symbol::SymbolSelector;
use serde::Deserialize;

use crate::protocol::{ErrorCode, RequestId, ServeError};

/// Default page size for the list-shaped methods. Deliberately small: every list result is fully
/// ordered and bounded so a response frame stays predictable.
const DEFAULT_LIMIT: u32 = 20;
/// Hard ceiling on any `limit`, applied after parsing.
pub const MAX_LIMIT: u32 = 500;
/// Hard ceiling on `index.paths` batch size.
pub const MAX_INDEX_PATHS: usize = 512;
/// Hard ceiling on how many source bytes one `source` / `context` read returns.
pub const MAX_SOURCE_BYTES: usize = 512 * 1024;

const fn default_limit() -> u32 {
    DEFAULT_LIMIT
}

/// Decode a method's params, mapping every serde failure onto `invalid_params`. An ABSENT `params`
/// key decodes as `{}` so a no-argument method (`health`, `status`, `index.changed`) can be called
/// bare.
pub fn decode<T: serde::de::DeserializeOwned>(
    params: Option<serde_json::Value>,
) -> Result<T, ServeError> {
    let value = params.unwrap_or_else(|| serde_json::json!({}));
    let value = if value.is_null() { serde_json::json!({}) } else { value };
    serde_json::from_value(value)
        .map_err(|error| ServeError::new(ErrorCode::InvalidParams, error.to_string()))
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NoParams {}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IndexPathsParams {
    /// Repository-root-relative paths to reindex. Order is irrelevant to the result; the daemon
    /// sorts + dedupes them so two clients naming the same set coalesce onto one pass.
    pub paths: Vec<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceParams {
    /// Repository-root-relative path, forward-slash separated (as indexed).
    pub path: String,
    /// 1-based inclusive line window. Both absent ⇒ the whole file, capped at
    /// [`MAX_SOURCE_BYTES`].
    #[serde(default)]
    pub start_line: Option<u32>,
    #[serde(default)]
    pub end_line: Option<u32>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutlineParams {
    pub path: String,
    #[serde(default = "default_limit")]
    pub limit: u32,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CancelParams {
    /// The id of the in-flight request on THIS connection to cancel. Cancellation is
    /// connection-local by construction: ids are only unique per connection.
    pub target_id: RequestId,
}

/// The shared symbol selector for `symbol` / `definition` / `references` / `callers` / `callees` /
/// `context`. Exactly the three ways to name a symbol that the index supports:
///  * `id` — an opaque `sym_<hex>` logical-symbol handle (stable across reindexes),
///  * `ref` — a `path::name` qualified name,
///  * `name` — a bare name, optionally narrowed by `lang`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SymbolParams {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default, rename = "ref")]
    pub symbol_ref: Option<String>,
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub lang: Option<String>,
    #[serde(default = "default_limit")]
    pub limit: u32,
    /// Include edges the resolver could not verify to a definition. Off by default so results stay
    /// high-precision.
    #[serde(default)]
    pub include_unresolved: bool,
}

impl SymbolParams {
    /// The effective, clamped page size.
    pub fn limit(&self) -> u32 {
        self.limit.clamp(1, MAX_LIMIT)
    }

    /// Build the core selector. `allow_ambiguous` is TRUE for the list-shaped `symbol` method (it
    /// returns every candidate) and FALSE for the single-answer methods, which must refuse rather
    /// than pick.
    pub fn selector(&self, allow_ambiguous: bool) -> Result<SymbolSelector, ServeError> {
        let logical_symbol_id = match self.id.as_deref().map(str::trim).filter(|v| !v.is_empty()) {
            Some(token) =>
                Some(rag_rat_base::serde_big_id::parse_sym_handle(token).ok_or_else(|| {
                    ServeError::new(
                        ErrorCode::InvalidParams,
                        format!("id must be a `sym_<hex>` symbol handle, got {token}"),
                    )
                })?),
            None => None,
        };
        let symbol_path =
            self.symbol_ref.clone().map(|v| v.trim().to_string()).filter(|v| !v.is_empty());
        let symbol = self.name.clone().map(|v| v.trim().to_string()).filter(|v| !v.is_empty());
        if logical_symbol_id.is_none() && symbol_path.is_none() && symbol.is_none() {
            return Err(ServeError::new(
                ErrorCode::InvalidParams,
                "one of `id`, `ref`, or `name` is required",
            ));
        }
        let language = match self.lang.as_deref().map(str::trim).filter(|v| !v.is_empty()) {
            Some(value) => Some(Language::from_str(value).map_err(|_| {
                ServeError::new(ErrorCode::InvalidParams, format!("unknown lang `{value}`"))
            })?),
            None => None,
        };
        Ok(SymbolSelector {
            logical_symbol_id,
            symbol_id: None,
            symbol_path,
            symbol,
            language,
            allow_ambiguous,
            limit: self.limit(),
        })
    }
}

impl OutlineParams {
    pub fn limit(&self) -> u32 {
        self.limit.clamp(1, MAX_LIMIT)
    }
}

impl IndexPathsParams {
    /// Sorted + deduped paths — the canonical form the coalescing key is built from, so two clients
    /// naming the same set in a different order join ONE pass.
    pub fn canonical_paths(&self) -> Result<Vec<String>, ServeError> {
        if self.paths.is_empty() {
            return Err(ServeError::new(ErrorCode::InvalidParams, "`paths` must not be empty"));
        }
        if self.paths.len() > MAX_INDEX_PATHS {
            return Err(ServeError::new(
                ErrorCode::InvalidParams,
                format!("`paths` holds {} entries; the cap is {MAX_INDEX_PATHS}", self.paths.len()),
            ));
        }
        let mut cleaned = Vec::with_capacity(self.paths.len());
        for path in &self.paths {
            cleaned.push(crate::source::checked_relative_path(path)?);
        }
        cleaned.sort();
        cleaned.dedup();
        Ok(cleaned)
    }
}
