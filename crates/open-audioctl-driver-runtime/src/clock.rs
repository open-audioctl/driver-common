//! `tokio`-backed [`Clock`] and [`ByteStream`] adapters.

use std::io;
use std::time::{Duration, Instant};

use open_audioctl_transport::{BoxFuture, ByteStream, Clock, TransportError};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

/// Monotonic [`Clock`] backed by `std::time::Instant` and `tokio::time::sleep`.
#[derive(Debug, Clone, Copy, Default)]
pub struct TokioClock;

impl TokioClock {
    /// Construct a new [`TokioClock`].
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl Clock for TokioClock {
    fn now(&self) -> Instant {
        Instant::now()
    }

    fn sleep(&self, duration: Duration) -> BoxFuture<'_, ()> {
        Box::pin(tokio::time::sleep(duration))
    }
}

/// In-memory [`ByteStream`] wrapping [`tokio::io::DuplexStream`].
///
/// Useful for protocol and session tests that exercise true async backpressure,
/// timeouts, and EOF handling without physical hardware.
#[derive(Debug)]
pub struct DuplexByteStream {
    inner: DuplexStream,
}

impl DuplexByteStream {
    /// Wrap an existing [`DuplexStream`].
    #[must_use]
    pub const fn new(inner: DuplexStream) -> Self {
        Self { inner }
    }

    /// Create a connected pair of [`DuplexByteStream`] endpoints with `max_buf_size` bytes
    /// of internal buffering in each direction.
    #[must_use]
    pub fn pair(max_buf_size: usize) -> (Self, Self) {
        let (a, b) = tokio::io::duplex(max_buf_size);
        (Self::new(a), Self::new(b))
    }

    /// Borrow the underlying [`DuplexStream`].
    #[must_use]
    pub const fn get_ref(&self) -> &DuplexStream {
        &self.inner
    }

    /// Mutably borrow the underlying [`DuplexStream`].
    #[must_use]
    pub const fn get_mut(&mut self) -> &mut DuplexStream {
        &mut self.inner
    }

    /// Consume this adapter and return the underlying [`DuplexStream`].
    #[must_use]
    pub fn into_inner(self) -> DuplexStream {
        self.inner
    }
}

impl From<DuplexStream> for DuplexByteStream {
    fn from(inner: DuplexStream) -> Self {
        Self::new(inner)
    }
}

fn map_io_error(err: &io::Error) -> TransportError {
    match err.kind() {
        io::ErrorKind::BrokenPipe
        | io::ErrorKind::ConnectionReset
        | io::ErrorKind::ConnectionAborted
        | io::ErrorKind::UnexpectedEof => TransportError::Disconnected(err.to_string()),
        io::ErrorKind::TimedOut => TransportError::Timeout(err.to_string()),
        io::ErrorKind::PermissionDenied => TransportError::PermissionDenied(err.to_string()),
        io::ErrorKind::NotFound => TransportError::NotFound(err.to_string()),
        _ => TransportError::Io(err.to_string()),
    }
}

impl ByteStream for DuplexByteStream {
    fn read<'a>(&'a mut self, buf: &'a mut [u8]) -> BoxFuture<'a, Result<usize, TransportError>> {
        Box::pin(async move { self.inner.read(buf).await.map_err(|err| map_io_error(&err)) })
    }

    fn read_timeout<'a>(
        &'a mut self,
        buf: &'a mut [u8],
        timeout: Duration,
    ) -> BoxFuture<'a, Result<usize, TransportError>> {
        Box::pin(async move {
            match tokio::time::timeout(timeout, self.inner.read(buf)).await {
                Ok(Ok(n)) => Ok(n),
                Ok(Err(err)) => Err(map_io_error(&err)),
                Err(_) => Err(TransportError::Timeout(
                    "duplex byte stream read timed out".to_owned(),
                )),
            }
        })
    }

    fn write_all<'a>(&'a mut self, data: &'a [u8]) -> BoxFuture<'a, Result<(), TransportError>> {
        Box::pin(async move {
            self.inner
                .write_all(data)
                .await
                .map_err(|err| map_io_error(&err))
        })
    }

    fn flush(&mut self) -> BoxFuture<'_, Result<(), TransportError>> {
        Box::pin(async move { self.inner.flush().await.map_err(|err| map_io_error(&err)) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn duplex_stream_distinguishes_timeout_from_eof() {
        let (mut client, mut server) = DuplexByteStream::pair(64);
        let mut buf = [0_u8; 16];

        let timed_out = client
            .read_timeout(&mut buf, Duration::from_millis(20))
            .await;
        assert!(matches!(timed_out, Err(TransportError::Timeout(_))));

        server.write_all(b"ping").await.expect("write ping");
        server.flush().await.expect("flush ping");
        let n = client
            .read_timeout(&mut buf, Duration::from_millis(200))
            .await
            .expect("read ping");
        assert_eq!(&buf[..n], b"ping");

        drop(server);
        let eof = client
            .read_timeout(&mut buf, Duration::from_millis(200))
            .await
            .expect("read eof");
        assert_eq!(eof, 0);
    }

    #[tokio::test]
    async fn tokio_clock_advances_on_sleep() {
        let clock = TokioClock::new();
        let before = clock.now();
        clock.sleep(Duration::from_millis(10)).await;
        assert!(clock.now() >= before);
    }
}
