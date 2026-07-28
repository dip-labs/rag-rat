//! The `rag-rat serve` wire protocol: framing constants, request/response envelopes, the closed
//! method set, and the closed error-code set.
//!
//! FRAMING (matches the prod-coded daemon): every message on the wire is a four-byte UNSIGNED
//! BIG-ENDIAN payload length followed by exactly that many bytes of UTF-8 JSON holding ONE object.
//! There is no trailing newline and no other delimiter, so a stream stays parseable byte-exactly
//! and a client may hold many in-flight request ids on one connection.

use std::fmt;

use serde::{Deserialize, Serialize};

/// The protocol version this build speaks. A request must carry the same MAJOR component (see
/// [`major_component`]); a differing major is refused with
/// [`ErrorCode::UnsupportedProtocolVersion`] rather than served on a guess.
pub const PROTOCOL_VERSION: &str = "1.0";

/// The framing prefix width: four bytes, unsigned, big-endian.
pub const LENGTH_PREFIX_BYTES: usize = 4;

/// Largest REQUEST payload the server will read. A larger declared length is refused before any
/// payload byte is consumed — the stream can no longer be resynchronized at that point, so the
/// connection is answered once and closed.
pub const MAX_REQUEST_FRAME_BYTES: u32 = 1 << 20;

/// Largest RESPONSE payload the server will write. A result that serializes larger is replaced by
/// an [`ErrorCode::ResponseTooLarge`] response, so a client never sees a truncated frame.
pub const MAX_RESPONSE_FRAME_BYTES: usize = 32 << 20;

/// The MAJOR component of a `protocol_version` string — everything before the first `.`, trimmed.
/// `"1.0"`, `"1"`, and `"1.4"` all share major `"1"`.
pub fn major_component(version: &str) -> &str {
    version.trim().split('.').next().unwrap_or("").trim()
}

/// Whether `version` is compatible with what this build speaks (same major component).
pub fn protocol_version_supported(version: &str) -> bool {
    !version.trim().is_empty() && major_component(version) == major_component(PROTOCOL_VERSION)
}

/// A request id, echoed verbatim on the response. Numeric and string ids are both accepted so a
/// client can use whichever its language makes cheap; the two never collide because the variant is
/// part of the identity.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(untagged)]
pub enum RequestId {
    Number(i64),
    Text(String),
}

impl fmt::Display for RequestId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Number(value) => write!(f, "{value}"),
            Self::Text(value) => write!(f, "{value}"),
        }
    }
}

/// The closed method set. Twelve DATA methods plus one CONTROL method (`cancel`), which carries no
/// repo scope of its own and is answered on the connection's reader without touching the index.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Method {
    Health,
    Status,
    IndexChanged,
    IndexPaths,
    Symbol,
    Definition,
    References,
    Callers,
    Callees,
    Source,
    Outline,
    Context,
    Cancel,
}

impl Method {
    /// The wire spelling. Persisted/closed set: extend by adding a variant here AND to
    /// [`Method::from_wire`] — `every_method_round_trips_its_wire_spelling` pins the pair.
    pub fn as_wire_str(self) -> &'static str {
        match self {
            Self::Health => "health",
            Self::Status => "status",
            Self::IndexChanged => "index.changed",
            Self::IndexPaths => "index.paths",
            Self::Symbol => "symbol",
            Self::Definition => "definition",
            Self::References => "references",
            Self::Callers => "callers",
            Self::Callees => "callees",
            Self::Source => "source",
            Self::Outline => "outline",
            Self::Context => "context",
            Self::Cancel => "cancel",
        }
    }

    pub fn from_wire(value: &str) -> Option<Self> {
        Some(match value {
            "health" => Self::Health,
            "status" => Self::Status,
            "index.changed" => Self::IndexChanged,
            "index.paths" => Self::IndexPaths,
            "symbol" => Self::Symbol,
            "definition" => Self::Definition,
            "references" => Self::References,
            "callers" => Self::Callers,
            "callees" => Self::Callees,
            "source" => Self::Source,
            "outline" => Self::Outline,
            "context" => Self::Context,
            "cancel" => Self::Cancel,
            _ => return None,
        })
    }

    /// Every method a client may call, in wire order — the served surface, `cancel` included.
    pub const ALL: [Self; 13] = [
        Self::Health,
        Self::Status,
        Self::IndexChanged,
        Self::IndexPaths,
        Self::Symbol,
        Self::Definition,
        Self::References,
        Self::Callers,
        Self::Callees,
        Self::Source,
        Self::Outline,
        Self::Context,
        Self::Cancel,
    ];

    /// Whether the method MUTATES the index. A write runs under the store's coalescer and takes the
    /// repo write lock; a read runs on a read-only connection.
    pub fn is_index_write(self) -> bool {
        matches!(self, Self::IndexChanged | Self::IndexPaths)
    }

    /// Whether the method needs a resolved repository scope. `health` and `cancel` do not, so they
    /// answer even when `repository_root` names nothing indexable.
    pub fn needs_repo_scope(self) -> bool {
        !matches!(self, Self::Health | Self::Cancel)
    }
}

/// The closed error-code set. Every failure a client can see is one of these; `retryable` tells the
/// client whether re-sending the SAME request can succeed without changing anything.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorCode {
    /// The four-byte prefix declared a payload larger than [`MAX_REQUEST_FRAME_BYTES`], or zero.
    /// Terminal for the connection: the stream can no longer be resynchronized.
    FrameTooLarge,
    /// The prefix arrived but the payload did not, within the frame-completion timeout. Terminal
    /// for the connection, like [`ErrorCode::FrameTooLarge`].
    FrameTruncated,
    /// The payload was not UTF-8, not JSON, or not a JSON object.
    InvalidFrame,
    /// The envelope parsed but a required field was missing or of the wrong type.
    InvalidRequest,
    /// `protocol_version`'s major component differs from this build's.
    UnsupportedProtocolVersion,
    /// `method` is not in the closed set.
    UnknownMethod,
    /// `params` did not match the method's typed parameter shape.
    InvalidParams,
    /// `repository_root` does not exist, or holds no `rag-rat.toml`.
    RepositoryNotFound,
    /// `worktree_root` is not a linked worktree of `repository_root`'s repository.
    WorktreeInvalid,
    /// Authentication token is missing or invalid.
    Unauthorized,
    /// The consolidated store has no usable index for this repository yet.
    IndexMissing,
    /// The index exists but its schema is behind/ahead of this binary, so it cannot be read.
    IndexStale,
    /// The requested symbol / path / chunk is not in the index.
    NotFound,
    /// A symbol selector matched several distinct symbols; `details.candidates` lists them.
    Ambiguous,
    /// SQLite stayed busy past the bounded retry budget. Retryable.
    Busy,
    /// The per-request deadline elapsed.
    DeadlineExceeded,
    /// The client cancelled the request, or its connection went away.
    Cancelled,
    /// Per-connection in-flight cap reached. Retryable.
    Overloaded,
    /// The server is draining; no new work is accepted.
    ShuttingDown,
    /// The result serialized past [`MAX_RESPONSE_FRAME_BYTES`].
    ResponseTooLarge,
    /// Anything else. The message carries the underlying detail.
    Internal,
}

impl ErrorCode {
    pub fn as_wire_str(self) -> &'static str {
        match self {
            Self::FrameTooLarge => "frame_too_large",
            Self::FrameTruncated => "frame_truncated",
            Self::InvalidFrame => "invalid_frame",
            Self::InvalidRequest => "invalid_request",
            Self::UnsupportedProtocolVersion => "unsupported_protocol_version",
            Self::UnknownMethod => "unknown_method",
            Self::InvalidParams => "invalid_params",
            Self::RepositoryNotFound => "repository_not_found",
            Self::WorktreeInvalid => "worktree_invalid",
            Self::Unauthorized => "unauthorized",
            Self::IndexMissing => "index_missing",
            Self::IndexStale => "index_stale",
            Self::NotFound => "not_found",
            Self::Ambiguous => "ambiguous",
            Self::Busy => "busy",
            Self::DeadlineExceeded => "deadline_exceeded",
            Self::Cancelled => "cancelled",
            Self::Overloaded => "overloaded",
            Self::ShuttingDown => "shutting_down",
            Self::ResponseTooLarge => "response_too_large",
            Self::Internal => "internal",
        }
    }

    /// Whether re-sending the identical request can plausibly succeed. Load shedding and lock
    /// contention are retryable; a malformed request or a missing symbol is not.
    pub fn retryable(self) -> bool {
        matches!(self, Self::Busy | Self::Overloaded | Self::DeadlineExceeded)
    }

    /// Whether the connection must be CLOSED after answering. Only the framing failures are
    /// terminal — every other error leaves the stream byte-aligned, so the client keeps its
    /// connection and its other in-flight ids.
    pub fn is_terminal_for_connection(self) -> bool {
        matches!(self, Self::FrameTooLarge | Self::FrameTruncated)
    }
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_wire_str())
    }
}

/// The structured error body of a response.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WireError {
    pub code: String,
    pub message: String,
    pub retryable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<serde_json::Value>,
}

/// A failure carrying its wire code. Handlers return this; the connection layer renders it.
#[derive(Debug)]
pub struct ServeError {
    pub code: ErrorCode,
    pub message: String,
    pub details: Option<serde_json::Value>,
}

impl ServeError {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self { code, message: message.into(), details: None }
    }

    pub fn with_details(mut self, details: serde_json::Value) -> Self {
        self.details = Some(details);
        self
    }

    pub fn to_wire(&self) -> WireError {
        let message = redact_path_bearing_errors(&self.message);
        WireError {
            code: self.code.as_wire_str().to_string(),
            message,
            retryable: self.code.retryable(),
            details: self.details.clone().map(redact_json_paths),
        }
    }
}

pub fn redact_path_bearing_errors(msg: &str) -> String {
    let re = regex::Regex::new(r"/(?:[a-zA-Z0-9._-]+/)+[a-zA-Z0-9._-]*").unwrap();
    re.replace_all(msg, "[redacted_path]").to_string()
}

fn redact_json_paths(value: serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::String(value) =>
            serde_json::Value::String(redact_path_bearing_errors(&value)),
        serde_json::Value::Array(values) =>
            serde_json::Value::Array(values.into_iter().map(redact_json_paths).collect()),
        serde_json::Value::Object(values) => serde_json::Value::Object(
            values.into_iter().map(|(key, value)| (key, redact_json_paths(value))).collect(),
        ),
        value => value,
    }
}

impl fmt::Display for ServeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for ServeError {}

/// Classify an internal `anyhow` failure into a wire code. SQLite lock contention becomes the
/// retryable [`ErrorCode::Busy`] instead of an opaque internal error, so a client's backoff is
/// driven by the protocol rather than by string matching.
pub fn classify_internal(error: &anyhow::Error) -> ServeError {
    let code =
        if rag_rat_db::storage::is_busy(error) { ErrorCode::Busy } else { ErrorCode::Internal };
    ServeError::new(code, format!("{error:#}"))
}

/// The parsed request envelope. `params` stays a raw `Value` here and is decoded into the method's
/// TYPED parameter struct by the handler — a missing/loose field then fails as
/// [`ErrorCode::InvalidParams`] with the exact serde message, instead of one blanket envelope
/// error.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RawRequest {
    pub protocol_version: String,
    pub id: RequestId,
    pub method: String,
    #[serde(default)]
    pub auth_token: Option<String>,
    #[serde(default)]
    pub repository_root: Option<String>,
    #[serde(default)]
    pub worktree_root: Option<String>,
    #[serde(default)]
    pub params: Option<serde_json::Value>,
    /// Per-request deadline override, clamped by the server's configured maximum. Absent ⇒ the
    /// server default.
    #[serde(default)]
    pub deadline_ms: Option<u64>,
}

impl fmt::Debug for RawRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RawRequest")
            .field("protocol_version", &self.protocol_version)
            .field("id", &self.id)
            .field("method", &self.method)
            .field("auth_token", &self.auth_token.as_ref().map(|_| "[REDACTED]"))
            .field("repository_root", &self.repository_root)
            .field("worktree_root", &self.worktree_root)
            .field("params", &self.params)
            .field("deadline_ms", &self.deadline_ms)
            .finish()
    }
}

/// The response envelope. Exactly one of `result` / `error` is present; `id` is `null` only when
/// the request could not be parsed far enough to recover one.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Response {
    pub protocol_version: String,
    pub id: Option<RequestId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<WireError>,
}

impl Response {
    pub fn ok(id: RequestId, result: serde_json::Value) -> Self {
        Self {
            protocol_version: PROTOCOL_VERSION.to_string(),
            id: Some(id),
            result: Some(result),
            error: None,
        }
    }

    pub fn failed(id: Option<RequestId>, error: &ServeError) -> Self {
        Self {
            protocol_version: PROTOCOL_VERSION.to_string(),
            id,
            result: None,
            error: Some(error.to_wire()),
        }
    }
}
