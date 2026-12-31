//! Bounded NDJSON framing, single-writer loop, and in-flight request ID guard.

use std::collections::HashSet;
use std::num::NonZeroU64;
use std::sync::{Arc, Mutex, PoisonError};

use open_audioctl_contract::{RpcEvent, RpcResponse};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use super::RuntimeError;

pub(super) struct InFlightGuard {
    pub(super) id: NonZeroU64,
    pub(super) in_flight: Arc<Mutex<HashSet<NonZeroU64>>>,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        let mut guard = self
            .in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard.remove(&self.id);
    }
}

pub(super) enum OutboundFrame {
    Response {
        response: RpcResponse,
        guard: Option<InFlightGuard>,
    },
    Event(RpcEvent),
}

pub(super) async fn run_writer<W: AsyncWrite + Unpin>(
    mut writer: W,
    mut rx: mpsc::Receiver<OutboundFrame>,
) -> Result<(), RuntimeError> {
    let mut out_buf = Vec::with_capacity(4096);
    while let Some(frame) = rx.recv().await {
        out_buf.clear();
        match frame {
            OutboundFrame::Response { response, guard } => {
                serde_json::to_writer(&mut out_buf, &response)?;
                out_buf.push(b'\n');
                // Release the in-flight ID right before the response bytes leave the process
                // so a client immediately reusing that ID after reading the reply never races.
                drop(guard);
            }
            OutboundFrame::Event(event) => {
                serde_json::to_writer(&mut out_buf, &event)?;
                out_buf.push(b'\n');
            }
        }
        writer.write_all(&out_buf).await?;
        writer.flush().await?;
    }
    Ok(())
}

pub(super) async fn finish_writer(
    handle: JoinHandle<Result<(), RuntimeError>>,
) -> Result<(), RuntimeError> {
    match handle.await {
        Ok(res) => res,
        Err(err) => Err(RuntimeError::Protocol(format!(
            "stdout writer task failed: {err}"
        ))),
    }
}

pub(super) async fn read_bounded_line<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    buf: &mut Vec<u8>,
    max_bytes: usize,
) -> Result<Option<usize>, RuntimeError> {
    buf.clear();
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            return if buf.is_empty() {
                Ok(None)
            } else {
                Ok(Some(buf.len()))
            };
        }
        if let Some(pos) = available.iter().position(|&b| b == b'\n') {
            let chunk_len = pos + 1;
            if buf.len().saturating_add(chunk_len) > max_bytes {
                reader.consume(chunk_len);
                return Err(RuntimeError::Protocol(format!(
                    "request line exceeds maximum length of {max_bytes} bytes"
                )));
            }
            buf.extend_from_slice(&available[..chunk_len]);
            reader.consume(chunk_len);
            return Ok(Some(buf.len()));
        }
        let chunk_len = available.len();
        if buf.len().saturating_add(chunk_len) > max_bytes {
            reader.consume(chunk_len);
            return Err(RuntimeError::Protocol(format!(
                "request line exceeds maximum length of {max_bytes} bytes"
            )));
        }
        buf.extend_from_slice(available);
        reader.consume(chunk_len);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[tokio::test]
    async fn read_bounded_line_rejects_oversized_line() {
        let input = vec![b'a'; 64];
        let mut cursor = Cursor::new(input);
        let mut buf = Vec::new();
        let err = read_bounded_line(&mut cursor, &mut buf, 32).await;
        assert!(matches!(err, Err(RuntimeError::Protocol(_))));
    }
}
