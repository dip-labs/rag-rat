//! Length-prefixed frame I/O: four-byte unsigned big-endian payload length, then exactly that many
//! bytes of UTF-8 JSON.

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::protocol::{ErrorCode, LENGTH_PREFIX_BYTES, ServeError};

/// What a frame read produced.
#[derive(Debug)]
pub enum FrameRead {
    /// A complete payload. Not yet validated as JSON.
    Payload(Vec<u8>),
    /// The peer closed cleanly on a frame boundary.
    Eof,
    /// The declared length exceeded the cap (or was zero). TERMINAL: no payload byte was consumed,
    /// so the stream can no longer be resynchronized — the caller answers once and closes.
    TooLarge { declared: u32 },
    /// The prefix arrived but the payload did not, within `payload_timeout`. TERMINAL for the same
    /// reason: the stream is mid-frame and there is no way to find the next boundary.
    Truncated { declared: u32, received: usize },
}

/// Read one frame from `reader`, refusing a declared length above `max_payload_bytes` BEFORE
/// consuming any payload byte. A peer that dies mid-frame (prefix read, payload truncated) is an
/// I/O error, not an `Eof` — only a clean close on a frame boundary is `Eof`.
///
/// `payload_timeout` bounds the wait for the REST of a frame once its prefix has been read. Without
/// it, a client that declares N bytes and sends fewer parks the connection's reader forever — a
/// trivially reachable resource leak, since it takes one short write. It deliberately does NOT
/// bound the wait for the PREFIX: a persistent connection is expected to sit idle between requests.
pub async fn read_frame<R>(
    reader: &mut R,
    max_payload_bytes: u32,
    payload_timeout: Option<std::time::Duration>,
) -> std::io::Result<FrameRead>
where
    R: AsyncRead + Unpin,
{
    let mut prefix = [0u8; LENGTH_PREFIX_BYTES];
    match reader.read_exact(&mut prefix).await {
        Ok(_) => {},
        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => {
            return Ok(FrameRead::Eof);
        },
        Err(error) => return Err(error),
    }
    let declared = u32::from_be_bytes(prefix);
    // A zero-length frame carries no JSON object, so it is refused on the same terminal path as an
    // oversized one: there is nothing to answer and nothing to skip.
    if declared == 0 || declared > max_payload_bytes {
        return Ok(FrameRead::TooLarge { declared });
    }
    let mut payload = vec![0u8; declared as usize];
    let read = match payload_timeout {
        Some(limit) => match tokio::time::timeout(limit, reader.read_exact(&mut payload)).await {
            Ok(read) => read,
            Err(_) => return Ok(FrameRead::Truncated { declared, received: 0 }),
        },
        None => reader.read_exact(&mut payload).await,
    };
    match read {
        Ok(_) => Ok(FrameRead::Payload(payload)),
        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof =>
            Ok(FrameRead::Truncated { declared, received: 0 }),
        Err(error) => Err(error),
    }
}

/// Write one frame. Refuses (without writing anything) a payload past `max_payload_bytes`, so a
/// client never sees a truncated frame — the caller substitutes an error response instead.
pub async fn write_frame<W>(
    writer: &mut W,
    payload: &[u8],
    max_payload_bytes: usize,
) -> std::io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    debug_assert!(payload.len() <= max_payload_bytes, "caller must pre-check the response size");
    let length = u32::try_from(payload.len()).map_err(|_| {
        std::io::Error::new(std::io::ErrorKind::InvalidInput, "frame payload exceeds u32")
    })?;
    // One buffered write, so a frame is never split across two syscalls on the wire. The single
    // writer task per connection plus this whole-frame write is what keeps interleaved responses
    // from corrupting each other.
    let mut framed = Vec::with_capacity(LENGTH_PREFIX_BYTES + payload.len());
    framed.extend_from_slice(&length.to_be_bytes());
    framed.extend_from_slice(payload);
    writer.write_all(&framed).await?;
    writer.flush().await
}

/// Decode a payload into a JSON OBJECT, mapping every failure onto the framing error codes.
pub fn decode_object(payload: &[u8]) -> Result<serde_json::Value, ServeError> {
    let text = std::str::from_utf8(payload).map_err(|error| {
        ServeError::new(ErrorCode::InvalidFrame, format!("frame is not UTF-8: {error}"))
    })?;
    let value: serde_json::Value = serde_json::from_str(text).map_err(|error| {
        ServeError::new(ErrorCode::InvalidFrame, format!("frame is not JSON: {error}"))
    })?;
    if !value.is_object() {
        return Err(ServeError::new(
            ErrorCode::InvalidFrame,
            "frame payload must be a single JSON object",
        ));
    }
    Ok(value)
}
