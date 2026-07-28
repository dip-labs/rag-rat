//! `rag-rat serve` — one loopback-only TCP daemon that answers repository-intelligence queries for
//! EVERY repository and linked worktree on the machine, out of the consolidated global SQLite
//! store.
//!
//! It is deliberately NOT MCP and deliberately NOT a process per request: a client connects once,
//! keeps the connection, and names its `repository_root` (plus an optional `worktree_root`) on each
//! request.
//!
//! # Protocol contract
//!
//! **Transport.** TCP, numeric loopback only (`127.0.0.1:PORT` / `[::1]:PORT`). A hostname, the
//! wildcard address, and any routable address are REFUSED at bind — the daemon serves indexed
//! source for every repository on the machine with no authentication, so it must not be reachable
//! off the box. Connections are persistent and full-duplex.
//!
//! **Framing.** `[4-byte unsigned big-endian payload length][payload]`, where the payload is UTF-8
//! JSON holding exactly ONE object. No delimiter, no trailing newline. Request payloads are capped
//! at [`protocol::MAX_REQUEST_FRAME_BYTES`] (1 MiB), responses at
//! [`protocol::MAX_RESPONSE_FRAME_BYTES`] (32 MiB).
//!
//! **Request.**
//! ```json
//! {"protocol_version":"1.0","id":7,"method":"symbol",
//!  "repository_root":"/abs/path","worktree_root":"/abs/linked/worktree",
//!  "params":{"name":"flush_buffer","limit":20},"deadline_ms":5000}
//! ```
//! `id` is a JSON number or string, echoed verbatim. `worktree_root` and `deadline_ms` are
//! optional; `params` is TYPED per method and rejects unknown fields. Many ids may be in flight on
//! one connection, and responses arrive in completion order.
//!
//! **Response.** Exactly one of `result` / `error`:
//! ```json
//! {"protocol_version":"1.0","id":7,"result":{"scope":{...},"candidates":[...]}}
//! {"protocol_version":"1.0","id":7,"error":{"code":"ambiguous","message":"...","retryable":false,
//!                                           "details":{"candidates":[...]}}}
//! ```
//! `id` is `null` only when the frame could not be parsed far enough to recover one. Every scoped
//! result carries a `scope` block (`repository_root`, `repo_id`, `worktree_id`, `commit`,
//! `generation`) — the client's proof it was served the checkout it asked for.
//!
//! **Methods.** Twelve data methods — `status`, `index.changed`, `index.paths`, `symbol`,
//! `definition`, `references`, `callers`, `callees`, `source`, `outline`, `context` — plus `health`
//! (no scope) and the `cancel` control method (`{"target_id": <id>}`, connection-local, answered on
//! the connection's reader so it is never queued behind busy work). See [`Method`].
//!
//! **Errors.** A closed code set ([`ErrorCode`]) with a `retryable` flag. `frame_too_large` and
//! `frame_truncated` are TERMINAL — the stream cannot be resynchronized, so the daemon answers once
//! and closes. Every other error leaves the stream byte-aligned and the connection alive, including
//! the other in-flight ids on it.

pub mod client;
pub mod frame;
pub mod methods;
pub mod params;
pub mod protocol;
pub mod server;
pub mod source;
pub mod store;
pub mod task;

pub use protocol::{ErrorCode, Method, PROTOCOL_VERSION, RequestId, Response, ServeError};
pub use server::{ServeOptions, ServeStats, ServerHandle, parse_loopback_addr, serve};

#[cfg(test)]
mod tests;
