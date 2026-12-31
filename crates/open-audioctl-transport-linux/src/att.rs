//! Packet-oriented Bluetooth ATT transport over BR/EDR L2CAP `SEQPACKET` via `bluer`.

use std::str::FromStr;
use std::time::Duration;

use bluer::l2cap::{SeqPacket, SocketAddr};
use bluer::{Address, AddressType};
use open_audioctl_transport::{AttChannel, AttConnector, BoxFuture, TransportError};
use tokio::time::timeout;

use crate::map_io_error;

const ATT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_ATT_RECV_MTU: usize = 1024;
const MAX_ATT_RECV_MTU: usize = 65_535;

/// Linux [`AttConnector`] opening BR/EDR L2CAP `SEQPACKET` sockets via `bluer`.
#[derive(Debug, Clone, Copy, Default)]
pub struct LinuxAttConnector;

impl LinuxAttConnector {
    /// Create a new [`LinuxAttConnector`].
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl AttConnector for LinuxAttConnector {
    fn connect<'a>(
        &'a self,
        address: &'a str,
        psm: u16,
    ) -> BoxFuture<'a, Result<Box<dyn AttChannel>, TransportError>> {
        Box::pin(async move {
            let addr = Address::from_str(address).map_err(|err| {
                TransportError::Protocol(format!("invalid bluetooth address {address}: {err}"))
            })?;
            let sock_addr = SocketAddr::new(addr, AddressType::BrEdr, psm);
            let socket = timeout(ATT_CONNECT_TIMEOUT, SeqPacket::connect(sock_addr))
                .await
                .map_err(|_| TransportError::Timeout("att l2cap connect timed out".to_owned()))?
                .map_err(|err| map_io_error("att l2cap connect", &err))?;
            Ok(Box::new(LinuxAttChannel::new(socket)) as Box<dyn AttChannel>)
        })
    }
}

/// Packet-oriented [`AttChannel`] wrapping a `bluer` L2CAP [`SeqPacket`] socket.
#[derive(Debug)]
pub struct LinuxAttChannel {
    socket: SeqPacket,
    recv_buf_len: usize,
}

impl LinuxAttChannel {
    /// Wrap a connected `bluer` L2CAP [`SeqPacket`] socket.
    #[must_use]
    pub fn new(socket: SeqPacket) -> Self {
        let recv_buf_len = socket
            .recv_mtu()
            .unwrap_or(DEFAULT_ATT_RECV_MTU)
            .clamp(DEFAULT_ATT_RECV_MTU, MAX_ATT_RECV_MTU);
        Self {
            socket,
            recv_buf_len,
        }
    }

    /// Consume the wrapper and return the underlying `bluer` L2CAP socket.
    #[must_use]
    pub fn into_inner(self) -> SeqPacket {
        self.socket
    }
}

impl AttChannel for LinuxAttChannel {
    fn send<'a>(&'a mut self, payload: &'a [u8]) -> BoxFuture<'a, Result<(), TransportError>> {
        Box::pin(async move {
            let sent = self
                .socket
                .send(payload)
                .await
                .map_err(|err| map_io_error("att send", &err))?;
            if sent != payload.len() {
                return Err(TransportError::Io(format!(
                    "short att send: wrote {sent} of {} bytes",
                    payload.len()
                )));
            }
            Ok(())
        })
    }

    fn recv(&mut self, recv_timeout: Duration) -> BoxFuture<'_, Result<Vec<u8>, TransportError>> {
        Box::pin(async move {
            let mut buf = vec![0_u8; self.recv_buf_len];
            let n = timeout(recv_timeout, self.socket.recv(&mut buf))
                .await
                .map_err(|_| TransportError::Timeout("att recv timed out".to_owned()))?
                .map_err(|err| map_io_error("att recv", &err))?;
            if n == 0 {
                return Err(TransportError::Disconnected(
                    "att channel closed by peer".to_owned(),
                ));
            }
            buf.truncate(n);
            Ok(buf)
        })
    }
}

#[cfg(test)]
mod tests {
    use open_audioctl_transport::{AttConnector, TransportError};

    use super::LinuxAttConnector;

    #[tokio::test]
    async fn rejects_invalid_bluetooth_address() {
        let connector = LinuxAttConnector::new();
        let err = connector
            .connect("not-a-mac", 31)
            .await
            .err()
            .expect("invalid address must fail");
        assert!(matches!(err, TransportError::Protocol(_)));
    }
}
