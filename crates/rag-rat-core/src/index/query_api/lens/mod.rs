//! The `lens` read module: HTTP-agnostic compositions backing the editor-lens
//! endpoint contract (#216). Each method mirrors one `/api/*` shape the spike
//! shim (`spike/vscode-lens`) defined; the serve layer (MCP thread / `rag-rat
//! serve`) is a thin serializer over these.
//!
//! `mod.rs` is the curated index; compositions live in cohesive siblings.

pub(crate) mod clones;
mod status;

pub use clones::LensCloneGraphCache;
pub use status::{LensStatus, LensVersion};
