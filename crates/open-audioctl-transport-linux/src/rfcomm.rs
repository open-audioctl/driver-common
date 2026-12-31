//! Bluetooth Classic RFCOMM transport adapter backed by `bluer` and `sdptool`.

use std::process::Stdio;
use std::str::FromStr;
use std::time::Duration;

use bluer::Address;
use bluer::rfcomm::{SocketAddr, Stream};
use open_audioctl_transport::{BoxFuture, ByteStream, RfcommConnector, TransportError};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::process::Command;
use tokio::time::timeout;

use crate::map_io_error;

const SDP_TIMEOUT: Duration = Duration::from_secs(8);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Linux Bluetooth Classic [`RfcommConnector`] using `sdptool` for SDP lookup and `bluer`
/// for RFCOMM sockets.
#[derive(Debug, Clone, Copy, Default)]
pub struct LinuxRfcommConnector;

impl LinuxRfcommConnector {
    /// Create a new [`LinuxRfcommConnector`].
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl RfcommConnector for LinuxRfcommConnector {
    fn resolve_channel<'a>(
        &'a self,
        address: &'a str,
        service_uuid: &'a str,
    ) -> BoxFuture<'a, Result<u8, TransportError>> {
        Box::pin(resolve_sdp_channel(address, service_uuid))
    }

    fn connect<'a>(
        &'a self,
        address: &'a str,
        channel: u8,
    ) -> BoxFuture<'a, Result<Box<dyn ByteStream>, TransportError>> {
        Box::pin(async move {
            let addr = Address::from_str(address).map_err(|err| {
                TransportError::Protocol(format!("invalid bluetooth address {address}: {err}"))
            })?;
            let stream = timeout(
                CONNECT_TIMEOUT,
                Stream::connect(SocketAddr::new(addr, channel)),
            )
            .await
            .map_err(|_| {
                TransportError::Timeout(format!(
                    "rfcomm connect to {address} channel {channel} timed out"
                ))
            })?
            .map_err(|err| map_io_error("rfcomm connect", &err))?;
            Ok(Box::new(LinuxByteStream::new(stream)) as Box<dyn ByteStream>)
        })
    }
}

/// [`ByteStream`] implementation wrapping a `bluer` RFCOMM [`Stream`].
#[derive(Debug)]
pub struct LinuxByteStream {
    inner: TokioByteStream<Stream>,
}

impl LinuxByteStream {
    /// Wrap a connected `bluer` RFCOMM stream.
    #[must_use]
    pub const fn new(stream: Stream) -> Self {
        Self {
            inner: TokioByteStream::new(stream),
        }
    }

    /// Consume the wrapper and return the underlying `bluer` RFCOMM stream.
    #[must_use]
    pub fn into_inner(self) -> Stream {
        self.inner.into_inner()
    }
}

impl ByteStream for LinuxByteStream {
    fn read<'a>(&'a mut self, buf: &'a mut [u8]) -> BoxFuture<'a, Result<usize, TransportError>> {
        self.inner.read(buf)
    }

    fn read_timeout<'a>(
        &'a mut self,
        buf: &'a mut [u8],
        read_timeout: Duration,
    ) -> BoxFuture<'a, Result<usize, TransportError>> {
        self.inner.read_timeout(buf, read_timeout)
    }

    fn write_all<'a>(&'a mut self, data: &'a [u8]) -> BoxFuture<'a, Result<(), TransportError>> {
        self.inner.write_all(data)
    }

    fn flush(&mut self) -> BoxFuture<'_, Result<(), TransportError>> {
        self.inner.flush()
    }
}

/// Generic [`ByteStream`] adapter for any `tokio` async read/write stream
/// (such as [`tokio::io::DuplexStream`] in tests or internal bridges).
#[derive(Debug)]
pub struct TokioByteStream<S> {
    stream: S,
}

impl<S> TokioByteStream<S> {
    /// Wrap an async read/write stream.
    #[must_use]
    pub const fn new(stream: S) -> Self {
        Self { stream }
    }

    /// Consume the wrapper and return the underlying stream.
    #[must_use]
    pub fn into_inner(self) -> S {
        self.stream
    }
}

impl<S> ByteStream for TokioByteStream<S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    fn read<'a>(&'a mut self, buf: &'a mut [u8]) -> BoxFuture<'a, Result<usize, TransportError>> {
        Box::pin(async move {
            self.stream
                .read(buf)
                .await
                .map_err(|err| map_io_error("stream read", &err))
        })
    }

    fn read_timeout<'a>(
        &'a mut self,
        buf: &'a mut [u8],
        read_timeout: Duration,
    ) -> BoxFuture<'a, Result<usize, TransportError>> {
        Box::pin(async move {
            let res = timeout(read_timeout, self.stream.read(buf))
                .await
                .map_err(|_| TransportError::Timeout("stream read timed out".to_owned()))?;
            res.map_err(|err| map_io_error("stream read", &err))
        })
    }

    fn write_all<'a>(&'a mut self, data: &'a [u8]) -> BoxFuture<'a, Result<(), TransportError>> {
        Box::pin(async move {
            self.stream
                .write_all(data)
                .await
                .map_err(|err| map_io_error("stream write", &err))
        })
    }

    fn flush(&mut self) -> BoxFuture<'_, Result<(), TransportError>> {
        Box::pin(async move {
            self.stream
                .flush()
                .await
                .map_err(|err| map_io_error("stream flush", &err))
        })
    }
}

/// Resolve an RFCOMM channel number for `service_uuid` on `address` via `sdptool browse`.
///
/// # Errors
///
/// Returns [`TransportError::Protocol`] if `address` is invalid, [`TransportError::Timeout`] if
/// `sdptool` does not finish within 8 seconds, [`TransportError::NotFound`] if the UUID is not
/// advertised, or [`TransportError::Io`] if launching `sdptool` fails.
pub async fn resolve_sdp_channel(address: &str, service_uuid: &str) -> Result<u8, TransportError> {
    let _ = Address::from_str(address).map_err(|err| {
        TransportError::Protocol(format!("invalid bluetooth address {address}: {err}"))
    })?;

    let mut cmd = Command::new("sdptool");
    cmd.args(["browse", address])
        .env("LC_ALL", "C")
        .kill_on_drop(true)
        .stdout(Stdio::piped())
        .stderr(Stdio::null());

    let output = timeout(SDP_TIMEOUT, cmd.output())
        .await
        .map_err(|_| TransportError::Timeout("sdptool browse timed out".to_owned()))?
        .map_err(|err| map_io_error("sdptool browse", &err))?;

    if !output.status.success() {
        return Err(TransportError::NotFound(format!(
            "sdp browse failed for {address} (status {})",
            output.status
        )));
    }

    let text = String::from_utf8_lossy(&output.stdout);
    parse_sdptool_channel(&text, service_uuid).ok_or_else(|| {
        TransportError::NotFound(format!(
            "rfcomm channel for uuid {service_uuid} not found on {address}"
        ))
    })
}

/// Parse `sdptool browse` output to find the RFCOMM channel for `service_uuid`.
#[must_use]
pub fn parse_sdptool_channel(output: &str, service_uuid: &str) -> Option<u8> {
    let target = service_uuid.trim().to_ascii_lowercase();
    if target.is_empty() {
        return None;
    }
    let target_nodash = target.replace('-', "");
    let mut matched_record = false;
    let mut in_rfcomm = false;

    for raw_line in output.lines() {
        let line = raw_line.trim();
        if line.starts_with("Service RecHandle:") {
            matched_record = false;
            in_rfcomm = false;
        }
        let lower = line.to_ascii_lowercase();
        if lower.contains(&target) || lower.replace('-', "").contains(&target_nodash) {
            matched_record = true;
        }
        if matched_record {
            if lower.contains("\"rfcomm\"") || lower.starts_with("rfcomm") {
                in_rfcomm = true;
            } else if in_rfcomm
                && let Some(rest) = lower.strip_prefix("channel:")
                && let Ok(ch) = rest.trim().parse::<u8>()
            {
                return Some(ch);
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use open_audioctl_transport::{ByteStream, TransportError};
    use tokio::io::AsyncWriteExt;

    use super::{TokioByteStream, parse_sdptool_channel};

    #[test]
    fn parses_rfcomm_channel_for_uuid_from_sdptool_output() {
        let sample = "\
Service RecHandle: 0x10008
Service Class ID List:
  UUID 128: 96cc203e-5068-46ad-b32d-e316f5e069ba
Protocol Descriptor List:
  \"L2CAP\" (0x0100)
  \"RFCOMM\" (0x0003)
    Channel: 9

Service RecHandle: 0x10009
Service Class ID List:
  UUID 128: 8901dfa8-5c7e-4d8f-9f0c-c2b70683f5f0
Protocol Descriptor List:
  \"L2CAP\" (0x0100)
  \"RFCOMM\" (0x0003)
    Channel: 12
";
        assert_eq!(
            parse_sdptool_channel(sample, "8901dfa8-5c7e-4d8f-9f0c-c2b70683f5f0"),
            Some(12)
        );
        assert_eq!(
            parse_sdptool_channel(sample, "96cc203e-5068-46ad-b32d-e316f5e069ba"),
            Some(9)
        );
        assert_eq!(
            parse_sdptool_channel(sample, "00000000-0000-0000-0099-aabbccddeeff"),
            None
        );
    }

    #[tokio::test]
    async fn read_timeout_distinguishes_timeout_data_and_eof() {
        let (client, mut peer) = tokio::io::duplex(64);
        let mut stream = TokioByteStream::new(client);
        let mut buf = [0_u8; 16];

        let err = stream
            .read_timeout(&mut buf, Duration::from_millis(25))
            .await
            .expect_err("idle peer should time out");
        assert!(matches!(err, TransportError::Timeout(_)));

        peer.write_all(b"ping").await.expect("write ping");
        let n = stream
            .read_timeout(&mut buf, Duration::from_millis(200))
            .await
            .expect("read ping");
        assert_eq!(&buf[..n], b"ping");

        drop(peer);
        let eof = stream
            .read_timeout(&mut buf, Duration::from_millis(200))
            .await
            .expect("eof should return Ok(0)");
        assert_eq!(eof, 0);
    }
}
