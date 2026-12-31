//! Linux platform transport adapters for `open-audioctl` drivers.
//!
//! This crate implements the OS-agnostic transport traits from `open-audioctl-transport`
//! on Linux using `bluer` (RFCOMM and BR/EDR L2CAP ATT), `zbus` (`BlueZ` BLE GATT),
//! `hidapi` (`/dev/hidraw*` over a dedicated blocking worker thread), and `reqwest` (HTTPS).

use std::io::{self, ErrorKind};
use std::time::{Duration, Instant};

use open_audioctl_transport::{BoxFuture, Clock, TransportError};

pub mod att;
pub mod ble;
pub mod hid;
pub mod http;
pub mod rfcomm;

pub use att::{LinuxAttChannel, LinuxAttConnector};
pub use ble::{DiscoveredGattDevice, LinuxBleGattTransport, ManagedObjects};
pub use hid::{
    HidReport, HidReportKind, HidReportSummary, LinuxHidTransport, find_hidraw_with_reports,
    open_path_async, parse_hid_reports, read_sysfs_hid_reports,
};
pub use http::{
    LinuxHttpClient, OPEN_AUDIOCTL_PROXY_ENV, crc32_hex, hex_lower, parse_https_url,
    resolve_configured_proxy, validate_proxy_url,
};
pub use rfcomm::{
    LinuxByteStream, LinuxRfcommConnector, TokioByteStream, parse_sdptool_channel,
    resolve_sdp_channel,
};

/// Monotonic [`Clock`] backed by `std::time::Instant` and `tokio::time::sleep`.
#[derive(Debug, Clone, Copy, Default)]
pub struct TokioClock;

impl TokioClock {
    /// Create a new [`TokioClock`].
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

pub(crate) fn map_io_error(context: &str, err: &io::Error) -> TransportError {
    match err.kind() {
        ErrorKind::PermissionDenied => {
            TransportError::PermissionDenied(format!("{context}: permission denied"))
        }
        ErrorKind::NotFound => TransportError::NotFound(format!("{context}: not found")),
        ErrorKind::TimedOut => TransportError::Timeout(format!("{context}: timed out")),
        ErrorKind::ConnectionReset
        | ErrorKind::BrokenPipe
        | ErrorKind::ConnectionAborted
        | ErrorKind::UnexpectedEof
        | ErrorKind::NotConnected => {
            TransportError::Disconnected(format!("{context}: disconnected"))
        }
        _ => TransportError::Io(format!("{context}: {err}")),
    }
}
