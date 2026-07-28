//! Source-text reads for the `source` / `definition` / `outline` / `context` methods, plus the
//! byte-offset → line mapping the index does not store on `symbols` rows.
//!
//! Every read is confined to the request's SESSION ROOT (the main checkout, or the linked worktree
//! the request scoped to). A path is validated BEFORE the join and the resolved file is re-checked
//! against the canonical root afterwards, so neither `..` nor a symlink can escape the checkout.

use std::path::{Component, Path, PathBuf};

use crate::params::MAX_SOURCE_BYTES;
use crate::protocol::{ErrorCode, ServeError};

/// Validate a client path into the forward-slash, root-relative spelling the index uses. Rejects
/// absolute paths, Windows prefixes/roots, `.` and `..` components, and empty strings.
pub fn checked_relative_path(raw: &str) -> Result<String, ServeError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ServeError::new(ErrorCode::InvalidParams, "path must not be empty"));
    }
    let path = Path::new(trimmed);
    for component in path.components() {
        match component {
            Component::Normal(_) => {},
            _ => {
                return Err(ServeError::new(
                    ErrorCode::InvalidParams,
                    format!("path must be repository-root-relative with no `.`/`..`, got {raw}"),
                ));
            },
        }
    }
    // Indexed `files.path` are forward-slash separated on every OS; normalize so a Windows client
    // spelling matches the index.
    Ok(path.components().map(|c| c.as_os_str().to_string_lossy()).collect::<Vec<_>>().join("/"))
}

/// Resolve `relative` under `session_root`, refusing anything that escapes the root.
pub fn resolve_in_root(session_root: &Path, relative: &str) -> Result<PathBuf, ServeError> {
    let relative = checked_relative_path(relative)?;
    let candidate = session_root.join(&relative);
    let resolved = candidate.canonicalize().map_err(|error| {
        ServeError::new(
            ErrorCode::NotFound,
            format!("{relative} is not readable under {}: {error}", session_root.display()),
        )
    })?;
    let root = session_root.canonicalize().unwrap_or_else(|_| session_root.to_path_buf());
    if !resolved.starts_with(&root) {
        return Err(ServeError::new(
            ErrorCode::InvalidParams,
            format!("{relative} resolves outside {}", root.display()),
        ));
    }
    Ok(resolved)
}

/// Read a file under `session_root` as UTF-8, capped at [`MAX_SOURCE_BYTES`].
pub fn read_text(session_root: &Path, relative: &str) -> Result<String, ServeError> {
    let path = resolve_in_root(session_root, relative)?;
    let bytes = std::fs::read(&path).map_err(|error| {
        ServeError::new(ErrorCode::NotFound, format!("cannot read {relative}: {error}"))
    })?;
    if bytes.len() > MAX_SOURCE_BYTES {
        return Err(ServeError::new(
            ErrorCode::ResponseTooLarge,
            format!("{relative} is {} bytes; the per-read cap is {MAX_SOURCE_BYTES}", bytes.len()),
        ));
    }
    String::from_utf8(bytes).map_err(|error| {
        ServeError::new(ErrorCode::InvalidRequest, format!("{relative} is not UTF-8: {error}"))
    })
}

/// Byte-offset → 1-based line number for one file's text. `symbols` rows carry byte spans, so the
/// daemon derives lines here rather than shipping offsets a client would have to resolve itself.
pub struct LineIndex {
    /// Byte offset of the first character of each line, in ascending order. Always starts at 0.
    starts: Vec<usize>,
    len: usize,
}

impl LineIndex {
    pub fn new(text: &str) -> Self {
        let mut starts = vec![0usize];
        for (offset, byte) in text.bytes().enumerate() {
            if byte == b'\n' {
                starts.push(offset + 1);
            }
        }
        Self { starts, len: text.len() }
    }

    /// The 1-based line holding `byte`. Offsets past the end clamp to the last line, so a stale
    /// symbol row (file edited since indexing) yields a plausible line rather than an error.
    pub fn line_of(&self, byte: i64) -> i64 {
        let byte = usize::try_from(byte).unwrap_or(0).min(self.len);
        match self.starts.binary_search(&byte) {
            Ok(index) => index as i64 + 1,
            Err(index) => index as i64,
        }
    }

    pub fn line_count(&self) -> usize {
        self.starts.len()
    }
}

/// Slice `text` to the 1-based inclusive line window `[start, end]`, clamped to the file.
pub fn line_slice(text: &str, start: usize, end: usize) -> String {
    let start = start.max(1);
    if end < start {
        return String::new();
    }
    text.lines().skip(start - 1).take(end - start + 1).collect::<Vec<_>>().join("\n")
}
