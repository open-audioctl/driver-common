//! Error and neutral FOTA progress reporting types for `open-audioctl-airoha`.

use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};

use open_audioctl_transport::TransportError;

/// Error returned by Airoha RACE framing and FOTA operations.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum AirohaError {
    /// Invalid caller arguments or out-of-range frame parameters.
    InvalidArgs(String),
    /// Device precondition was not satisfied (e.g. battery level too low).
    Precondition(String),
    /// Firmware image verification or partition capacity check failed.
    Verification(String),
    /// Underlying transport I/O or disconnect failure.
    Transport(String),
    /// Unexpected, malformed, or error-status RACE protocol response.
    Protocol(String),
    /// Operation timed out waiting for device response.
    Timeout(String),
    /// Operation was cancelled by the caller before commit.
    Cancelled(String),
}

impl fmt::Display for AirohaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidArgs(msg) => write!(f, "invalid arguments: {msg}"),
            Self::Precondition(msg) => write!(f, "precondition failed: {msg}"),
            Self::Verification(msg) => write!(f, "verification failed: {msg}"),
            Self::Transport(msg) => write!(f, "transport error: {msg}"),
            Self::Protocol(msg) => write!(f, "protocol error: {msg}"),
            Self::Timeout(msg) => write!(f, "timeout: {msg}"),
            Self::Cancelled(msg) => write!(f, "cancelled: {msg}"),
        }
    }
}

impl std::error::Error for AirohaError {}

impl From<TransportError> for AirohaError {
    fn from(err: TransportError) -> Self {
        match err {
            TransportError::Timeout(msg) => Self::Timeout(msg),
            TransportError::Cancelled(msg) => Self::Cancelled(msg),
            TransportError::Protocol(msg) => Self::Protocol(msg),
            other => Self::Transport(other.to_string()),
        }
    }
}

/// High-level phase reported during an Airoha FOTA update.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum FotaPhase {
    /// Querying device state, battery level, and partition geometry.
    Preparing,
    /// Erasing 4 KiB flash sectors.
    Erasing,
    /// Writing 256-byte flash pages over RACE.
    Transferring,
    /// Running device-side integrity and SHA-256 verification.
    VerifyingDevice,
    /// Performing True Wireless Stereo Role Handover (RHO).
    RoleSwitching,
    /// Committing the staged firmware image to flash (non-cancellable).
    Committing,
    /// Waiting for device reboot after commit acceptance.
    Rebooting,
}

/// Target component side reported in [`FotaProgressUpdate`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum FotaSide {
    /// Single-component target (headset, dongle, or whole pair summary).
    Single,
    /// Left earbud in a Dual-TWS pair.
    Left,
    /// Right earbud in a Dual-TWS pair.
    Right,
}

/// Neutral progress snapshot emitted by Airoha FOTA state machines.
///
/// Vendor drivers translate `phase`, `side`, and counters into localized UI strings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FotaProgressUpdate {
    /// Active FOTA execution phase.
    pub phase: FotaPhase,
    /// Device side currently being updated.
    pub side: FotaSide,
    /// 1-based stage index (`1` for single FOTA; `1` or `2` across Dual-TWS passes).
    pub stage_index: u8,
    /// Overall completion percentage (`0..=100`).
    pub percent: u8,
    /// Completed unit count (sectors or pages) for the active phase, when applicable.
    pub done: Option<usize>,
    /// Total unit count (sectors or pages) for the active phase, when applicable.
    pub total: Option<usize>,
}

/// Callback invoked with [`FotaProgressUpdate`] events during FOTA execution.
pub type FotaProgressCallback<'a> = dyn FnMut(FotaProgressUpdate) + Send + 'a;

pub(crate) fn check_cancelled(cancel: &AtomicBool) -> Result<(), AirohaError> {
    if cancel.load(Ordering::Acquire) {
        return Err(AirohaError::Cancelled("operation cancelled".to_owned()));
    }
    Ok(())
}
