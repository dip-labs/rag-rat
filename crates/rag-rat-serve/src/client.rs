//! A minimal client for the daemon protocol.
//!
//! Shipped in the library (not behind `cfg(test)`) because the framing is the contract: anything
//! that speaks to `rag-rat serve` — the integration suite, a future CLI probe, another tool —
//! should be able to reuse ONE implementation of "four-byte big-endian length, then one JSON
//! object" rather than re-deriving it and drifting.

use std::net::SocketAddr;

use serde_json::{Value, json};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};

use crate::frame::{self, FrameRead};
use crate::protocol::{MAX_RESPONSE_FRAME_BYTES, PROTOCOL_VERSION, RequestId, Response};

/// A connected client. Send and receive are independent, so a caller may hold MANY request ids in
/// flight and read the responses back in completion order.
pub struct Client {
    reader: OwnedReadHalf,
    writer: OwnedWriteHalf,
}

impl Client {
    pub async fn connect(addr: SocketAddr) -> std::io::Result<Self> {
        let stream = TcpStream::connect(addr).await?;
        stream.set_nodelay(true)?;
        let (reader, writer) = stream.into_split();
        Ok(Self { reader, writer })
    }

    /// Frame and send an arbitrary JSON request object.
    pub async fn send(&mut self, request: &Value) -> std::io::Result<()> {
        let payload = serde_json::to_vec(request)?;
        frame::write_frame(&mut self.writer, &payload, usize::MAX).await
    }

    /// Send a frame whose DECLARED length deliberately differs from the payload — the hook the
    /// oversized/malformed-frame tests drive.
    pub async fn send_declared(&mut self, declared: u32, payload: &[u8]) -> std::io::Result<()> {
        let mut framed = Vec::with_capacity(4 + payload.len());
        framed.extend_from_slice(&declared.to_be_bytes());
        framed.extend_from_slice(payload);
        self.writer.write_all(&framed).await?;
        self.writer.flush().await
    }

    /// Read one response. `None` on a clean close.
    pub async fn recv(&mut self) -> std::io::Result<Option<Response>> {
        match frame::read_frame(&mut self.reader, u32::MAX, None).await? {
            FrameRead::Payload(payload) => {
                let response: Response = serde_json::from_slice(&payload)?;
                Ok(Some(response))
            },
            FrameRead::Eof => Ok(None),
            FrameRead::TooLarge { declared } | FrameRead::Truncated { declared, .. } =>
                Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("server frame declared {declared} bytes but did not arrive"),
                )),
        }
    }

    /// Build a well-formed request envelope.
    pub fn request(
        id: impl Into<RequestId>,
        method: &str,
        repository_root: Option<&str>,
        worktree_root: Option<&str>,
        params: Value,
    ) -> Value {
        Self::request_with_auth(id, method, None, repository_root, worktree_root, params)
    }

    /// Build a well-formed request envelope with optional authentication token.
    pub fn request_with_auth(
        id: impl Into<RequestId>,
        method: &str,
        auth_token: Option<&str>,
        repository_root: Option<&str>,
        worktree_root: Option<&str>,
        params: Value,
    ) -> Value {
        let mut request = json!({
            "protocol_version": PROTOCOL_VERSION,
            "id": id.into(),
            "method": method,
            "params": params,
        });
        let object = request.as_object_mut().expect("request literal is an object");
        if let Some(token) = auth_token {
            object.insert("auth_token".to_string(), json!(token));
        }
        if let Some(root) = repository_root {
            object.insert("repository_root".to_string(), json!(root));
        }
        if let Some(worktree) = worktree_root {
            object.insert("worktree_root".to_string(), json!(worktree));
        }
        request
    }

    /// Send one request and read responses until the one carrying `id` arrives. Convenience for
    /// the strictly-sequential callers; a pipelining caller uses `send` + `recv` directly.
    pub async fn call(&mut self, request: &Value) -> std::io::Result<Response> {
        let id: Option<RequestId> =
            request.get("id").and_then(|id| serde_json::from_value(id.clone()).ok());
        self.send(request).await?;
        loop {
            let Some(response) = self.recv().await? else {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "server closed before answering",
                ));
            };
            if id.is_none() || response.id == id {
                return Ok(response);
            }
        }
    }
}

impl From<i64> for RequestId {
    fn from(value: i64) -> Self {
        Self::Number(value)
    }
}

impl From<&str> for RequestId {
    fn from(value: &str) -> Self {
        Self::Text(value.to_string())
    }
}

impl From<String> for RequestId {
    fn from(value: String) -> Self {
        Self::Text(value)
    }
}

/// The response-frame cap a client should expect the server to honor.
pub const CLIENT_MAX_RESPONSE_FRAME_BYTES: usize = MAX_RESPONSE_FRAME_BYTES;
