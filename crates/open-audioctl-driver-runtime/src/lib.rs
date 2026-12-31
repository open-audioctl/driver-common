//! Shared runtime primitives for out-of-process `open-audioctl` vendor drivers.
//!
//! This crate provides:
//! - [`assets`]: safe allowlisted local PNG artwork loader ([`LocalPngAssetStore`])
//! - [`clock`]: [`TokioClock`] and [`DuplexByteStream`] adapters implementing
//!   `open-audioctl-transport` traits on `tokio`
//! - [`firmware`]: [`CancelFlag`], [`FirmwareJobState`], [`FirmwareProgressSnapshot`],
//!   [`ProgressSink`], [`FirmwareCheckCache`], [`ActiveJobTracker`], and
//!   [`read_bounded_regular_file`]
//! - [`stdio`]: bounded NDJSON `DriverRpc v1` stdio server ([`serve_stdio`], [`serve_streams`])
//!   with per-device sequential workers, strict schema validation, and graceful shutdown

pub mod assets;
pub mod cli;
pub mod clock;
pub mod firmware;
pub mod i18n;
pub mod stdio;

pub use assets::{LocalPngAssetStore, PNG_MAGIC, default_assets_root};
pub use cli::{CliAction, CliProfile, ServeMode, parse_cli_args, print_models_json, run_stdio};
pub use clock::{DuplexByteStream, TokioClock};
pub use firmware::{
    ActiveJobGuard, ActiveJobTracker, CancelFlag, DEFAULT_FIRMWARE_CHECK_TTL, FirmwareCheckCache,
    FirmwareJobState, FirmwareProgressSnapshot, ProgressSink, read_bounded_regular_file,
};
pub use stdio::{
    MAX_ASSET_BYTES, MAX_IN_FLIGHT, MAX_LINE_BYTES, RuntimeError, serve_stdio,
    serve_stdio_with_tracker, serve_streams, serve_streams_with_tracker,
};

/// Normalize an arbitrary transport identifier into a lowercase ASCII alphanumeric/hyphen ID segment.
///
/// Falls back to `"instance"` when `raw` contains no ASCII alphanumeric characters.
#[must_use]
pub fn sanitize_id_segment(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut prev_dash = false;
    for ch in raw.trim().chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
            prev_dash = false;
        } else if !prev_dash && !out.is_empty() {
            out.push('-');
            prev_dash = true;
        }
    }
    while out.ends_with('-') {
        out.pop();
    }
    if out.is_empty() {
        "instance".to_owned()
    } else {
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_send_sync<T: Send + Sync>() {}
    fn assert_send<T: Send>() {}

    #[test]
    fn exported_types_satisfy_concurrency_bounds() {
        assert_send_sync::<LocalPngAssetStore>();
        assert_send_sync::<TokioClock>();
        assert_send::<DuplexByteStream>();
        assert_send_sync::<CancelFlag>();
        assert_send_sync::<FirmwareJobState>();
        assert_send_sync::<FirmwareProgressSnapshot>();
        assert_send_sync::<ProgressSink>();
        assert_send_sync::<FirmwareCheckCache<String>>();
        assert_send_sync::<ActiveJobTracker>();
        assert_send_sync::<ActiveJobGuard>();
        assert_send_sync::<RuntimeError>();
    }

    #[test]
    fn sanitize_id_segment_normalizes_separators_and_empty_inputs() {
        assert_eq!(
            sanitize_id_segment("  AA:BB:CC:11:22:33 "),
            "aa-bb-cc-11-22-33"
        );
        assert_eq!(sanitize_id_segment("usb__hid::01---if3!"), "usb-hid-01-if3");
        assert_eq!(sanitize_id_segment("   ---   "), "instance");
    }
}
