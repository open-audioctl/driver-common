//! Linux USB HID (`/dev/hidraw*`) transport adapter backed by `hidapi` on a dedicated worker thread.

mod descriptor;

use std::ffi::CString;
use std::io::ErrorKind;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Once, mpsc as std_mpsc};
use std::thread;
use std::time::{Duration, Instant};

use hidapi::{HidApi, HidDevice, HidError};
use open_audioctl_contract::driver::{DiscoveredTransport, MatchedDevice};
use open_audioctl_transport::{BoxFuture, HidTransport, TransportError};
use tokio::sync::{mpsc, oneshot};
use tokio::time::timeout;

use crate::map_io_error;
use descriptor::{read_sysfs_usb_interface_number, scan_sysfs_hidraw_for_vid_pid};

pub use descriptor::{
    HidReport, HidReportKind, HidReportSummary, parse_hid_reports, read_sysfs_hid_reports,
};

const HID_QUEUE_CAPACITY: usize = 32;
const HID_OPEN_TIMEOUT: Duration = Duration::from_secs(5);
const HID_CONTROL_TIMEOUT: Duration = Duration::from_secs(5);
const HID_WORKER_GRACE: Duration = Duration::from_millis(500);
const HID_MAX_POLL_CHUNK_MS: i32 = 30_000;

static HIDAPI_INIT: Once = Once::new();

#[expect(
    clippy::enum_variant_names,
    reason = "variant names mirror HidTransport method names directly"
)]
enum HidCommand {
    WriteReport {
        report: Vec<u8>,
        deadline: Instant,
        reply: oneshot::Sender<Result<usize, TransportError>>,
    },
    ReadReport {
        buf_len: usize,
        timeout: Duration,
        deadline: Instant,
        reply: oneshot::Sender<Result<Vec<u8>, TransportError>>,
    },
    SendFeatureReport {
        report: Vec<u8>,
        deadline: Instant,
        reply: oneshot::Sender<Result<(), TransportError>>,
    },
    GetFeatureReport {
        buf: Vec<u8>,
        deadline: Instant,
        reply: oneshot::Sender<Result<Vec<u8>, TransportError>>,
    },
    GetInputReport {
        buf: Vec<u8>,
        deadline: Instant,
        reply: oneshot::Sender<Result<Vec<u8>, TransportError>>,
    },
}

/// Linux [`HidTransport`] backed by a dedicated blocking OS thread owning one `hidapi::HidDevice`.
///
/// Requests are queued over a bounded channel with per-operation deadlines. Dropping the
/// transport closes the channel and cleanly shuts down the worker thread and file descriptor.
pub struct LinuxHidTransport {
    path: PathBuf,
    tx: mpsc::Sender<HidCommand>,
    poisoned: AtomicBool,
}

impl std::fmt::Debug for LinuxHidTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LinuxHidTransport")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

impl LinuxHidTransport {
    /// Open a `/dev/hidraw*` node on a dedicated blocking worker thread.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError::PermissionDenied`] on `EACCES`/`EPERM`,
    /// [`TransportError::NotFound`] if the node does not exist, [`TransportError::Timeout`] if
    /// worker initialization stalls, or [`TransportError::Io`] on other OS failures.
    pub fn open_path(path: &Path) -> Result<Self, TransportError> {
        let c_path = CString::new(path.as_os_str().as_bytes()).map_err(|_| {
            TransportError::Protocol("hidraw path contains interior nul".to_owned())
        })?;

        HIDAPI_INIT.call_once(HidApi::disable_device_discovery);

        let (cmd_tx, cmd_rx) = mpsc::channel(HID_QUEUE_CAPACITY);
        let (init_tx, init_rx) = std_mpsc::sync_channel::<Result<(), TransportError>>(1);
        let worker_path = path.to_path_buf();

        thread::Builder::new()
            .name("open-audioctl-hid".to_owned())
            .spawn(move || {
                let open_result = HidApi::new()
                    .and_then(|api| api.open_path(&c_path))
                    .map_err(|err| map_hid_error(&err, &worker_path));
                match open_result {
                    Ok(device) => {
                        if init_tx.send(Ok(())).is_ok() {
                            run_hid_worker(&device, &worker_path, cmd_rx);
                        }
                    }
                    Err(err) => {
                        drop(init_tx.send(Err(err)));
                    }
                }
            })
            .map_err(|err| map_io_error("spawn hid worker thread", &err))?;

        match init_rx.recv_timeout(HID_OPEN_TIMEOUT) {
            Ok(Ok(())) => Ok(Self {
                path: path.to_path_buf(),
                tx: cmd_tx,
                poisoned: AtomicBool::new(false),
            }),
            Ok(Err(err)) => Err(err),
            Err(std_mpsc::RecvTimeoutError::Timeout) => {
                Err(TransportError::Timeout("hid open timed out".to_owned()))
            }
            Err(std_mpsc::RecvTimeoutError::Disconnected) => Err(TransportError::Io(
                "hid worker terminated during open".to_owned(),
            )),
        }
    }

    /// Asynchronously open a `/dev/hidraw*` node on a blocking task so async executors never
    /// stall on worker initialization.
    ///
    /// # Errors
    ///
    /// Propagates the same [`TransportError`] variants as [`Self::open_path`].
    pub async fn open_path_async(path: &Path) -> Result<Self, TransportError> {
        open_path_async(path).await
    }

    /// Locate and open a matching USB HID endpoint from a [`MatchedDevice`].
    ///
    /// Matches `UsbHid` candidates by VID/PID, optional `required_interface`, and optional
    /// `required_report_id` verified against the Linux sysfs HID report descriptor.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError::NotFound`] if no candidate matches the criteria,
    /// [`TransportError::PermissionDenied`] if access to the matched `/dev/hidraw*` node is
    /// denied, or [`TransportError::Io`] on other open failures.
    pub fn open_matched(
        device: &MatchedDevice,
        required_interface: Option<u8>,
        required_report_id: Option<(HidReportKind, u8)>,
    ) -> Result<Self, TransportError> {
        let mut candidate_paths = Vec::new();

        for candidate in &device.candidates {
            let DiscoveredTransport::UsbHid {
                vid,
                pid,
                interface_number,
                path,
                ..
            } = &candidate.transport
            else {
                continue;
            };

            if let Some(req_if) = required_interface
                && let Some(iface) = interface_number
                && *iface != req_if
            {
                continue;
            }

            if let Some(raw_path) = path {
                let p = PathBuf::from(raw_path);
                if let Some(req_if) = required_interface
                    && interface_number.is_none()
                    && read_sysfs_usb_interface_number(&p) != Some(req_if)
                {
                    continue;
                }
                if !candidate_paths.contains(&p) {
                    candidate_paths.push(p);
                }
            } else {
                for p in scan_sysfs_hidraw_for_vid_pid(*vid, *pid, required_interface) {
                    if !candidate_paths.contains(&p) {
                        candidate_paths.push(p);
                    }
                }
            }
        }

        if let Some((kind, report_id)) = required_report_id {
            candidate_paths.retain(|p| {
                read_sysfs_hid_reports(p).is_ok_and(|summary| summary.has_report(kind, report_id))
            });
        }

        if candidate_paths.is_empty() {
            return Err(TransportError::NotFound(
                "no matching usb hid endpoint found for device".to_owned(),
            ));
        }

        let mut last_err: Option<TransportError> = None;
        for path in candidate_paths {
            match Self::open_path(&path) {
                Ok(transport) => return Ok(transport),
                Err(err @ TransportError::PermissionDenied(_)) => return Err(err),
                Err(err) => last_err = Some(err),
            }
        }

        Err(last_err.unwrap_or_else(|| {
            TransportError::NotFound("no matching usb hid endpoint could be opened".to_owned())
        }))
    }

    /// Return the opened `/dev/hidraw*` path.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// Asynchronously open a `/dev/hidraw*` node using [`tokio::task::spawn_blocking`] so async
/// driver tasks never block a Tokio worker thread while waiting for HID worker initialization.
///
/// # Errors
///
/// Returns [`TransportError::PermissionDenied`], [`TransportError::NotFound`],
/// [`TransportError::Timeout`], or [`TransportError::Io`] on open failure.
pub async fn open_path_async(path: &Path) -> Result<LinuxHidTransport, TransportError> {
    let owned = path.to_path_buf();
    tokio::task::spawn_blocking(move || LinuxHidTransport::open_path(&owned))
        .await
        .map_err(|err| TransportError::Io(format!("hid open task failed: {err}")))?
}

/// Scan `/sys/class/hidraw` for a node matching `(vid, pid)` whose HID report descriptor declares
/// every `(kind, report_id)` pair in `required`.
///
/// Individual hidraw nodes whose sysfs descriptor cannot be read are skipped.
///
/// # Errors
///
/// Currently returns `Ok(None)` when no matching hidraw node is present; reserves
/// [`TransportError`] for future sysfs failures.
pub fn find_hidraw_with_reports(
    vid: u16,
    pid: u16,
    required: &[(HidReportKind, u8)],
) -> Result<Option<PathBuf>, TransportError> {
    for path in scan_sysfs_hidraw_for_vid_pid(vid, pid, None) {
        let Ok(summary) = read_sysfs_hid_reports(&path) else {
            continue;
        };
        if summary.has_all_reports(required) {
            return Ok(Some(path));
        }
    }
    Ok(None)
}

fn finish_reply<T>(reply: oneshot::Sender<T>, value: T) {
    // Caller may have timed out and dropped the oneshot receiver; nothing left to deliver.
    drop(reply.send(value));
}

fn is_hid_interrupted(err: &HidError) -> bool {
    match err {
        HidError::IoError { error } => error.kind() == ErrorKind::Interrupted,
        other => {
            let lower = other.to_string().to_ascii_lowercase();
            lower.contains("interrupted system call") || lower.contains("eintr")
        }
    }
}

fn run_hid_op_with_deadline<T>(
    deadline: Instant,
    path: &Path,
    timeout_msg: &'static str,
    mut op: impl FnMut() -> Result<T, HidError>,
) -> Result<T, TransportError> {
    loop {
        if Instant::now() >= deadline {
            return Err(TransportError::Timeout(timeout_msg.to_owned()));
        }
        match op() {
            Ok(val) => return Ok(val),
            Err(err) if is_hid_interrupted(&err) => {}
            Err(err) => return Err(map_hid_error(&err, path)),
        }
    }
}

fn run_hid_worker(device: &HidDevice, path: &Path, mut cmd_rx: mpsc::Receiver<HidCommand>) {
    while let Some(cmd) = cmd_rx.blocking_recv() {
        match cmd {
            HidCommand::WriteReport {
                report,
                deadline,
                reply,
            } => {
                let res =
                    run_hid_op_with_deadline(deadline, path, "hid write deadline exceeded", || {
                        device.write(&report)
                    })
                    .and_then(|written| {
                        if written == report.len() {
                            Ok(written)
                        } else {
                            Err(TransportError::Io(format!(
                                "short hid write: wrote {written} of {} bytes",
                                report.len()
                            )))
                        }
                    });
                finish_reply(reply, res);
            }
            HidCommand::ReadReport {
                buf_len,
                timeout: read_timeout,
                deadline,
                reply,
            } => {
                let res = read_report_blocking(device, path, buf_len, read_timeout, deadline);
                finish_reply(reply, res);
            }
            HidCommand::SendFeatureReport {
                report,
                deadline,
                reply,
            } => {
                let res = run_hid_op_with_deadline(
                    deadline,
                    path,
                    "hid send_feature_report deadline exceeded",
                    || device.send_feature_report(&report),
                );
                finish_reply(reply, res);
            }
            HidCommand::GetFeatureReport {
                mut buf,
                deadline,
                reply,
            } => {
                let report_id = buf[0];
                let res = run_hid_op_with_deadline(
                    deadline,
                    path,
                    "hid get_feature_report deadline exceeded",
                    || {
                        buf[0] = report_id;
                        device.get_feature_report(&mut buf)
                    },
                )
                .map(|n| {
                    buf.truncate(n.min(buf.len()));
                    buf
                });
                finish_reply(reply, res);
            }
            HidCommand::GetInputReport {
                mut buf,
                deadline,
                reply,
            } => {
                let report_id = buf[0];
                let res = run_hid_op_with_deadline(
                    deadline,
                    path,
                    "hid get_input_report deadline exceeded",
                    || {
                        buf[0] = report_id;
                        device.get_input_report(&mut buf)
                    },
                )
                .map(|n| {
                    buf.truncate(n.min(buf.len()));
                    buf
                });
                finish_reply(reply, res);
            }
        }
    }
}

fn read_report_blocking(
    device: &HidDevice,
    path: &Path,
    buf_len: usize,
    read_timeout: Duration,
    deadline: Instant,
) -> Result<Vec<u8>, TransportError> {
    let mut scratch = vec![0_u8; buf_len];

    if read_timeout.is_zero() {
        for _ in 0..8u8 {
            match device.read_timeout(&mut scratch, 0) {
                Ok(0) => {
                    return Err(TransportError::Timeout(
                        "hid input report read timed out".to_owned(),
                    ));
                }
                Ok(n) => {
                    scratch.truncate(n.min(scratch.len()));
                    return Ok(scratch);
                }
                Err(err) if is_hid_interrupted(&err) => {}
                Err(err) => return Err(map_hid_error(&err, path)),
            }
        }
        return Err(TransportError::Timeout(
            "hid input report read timed out".to_owned(),
        ));
    }

    loop {
        let now = Instant::now();
        let Some(remaining) = deadline.checked_duration_since(now) else {
            return Err(TransportError::Timeout(
                "hid input report read timed out".to_owned(),
            ));
        };
        if remaining.is_zero() {
            return Err(TransportError::Timeout(
                "hid input report read timed out".to_owned(),
            ));
        }

        let remaining_ms = remaining.as_millis().max(1);
        let chunk_ms = i32::try_from(remaining_ms)
            .unwrap_or(HID_MAX_POLL_CHUNK_MS)
            .min(HID_MAX_POLL_CHUNK_MS);

        match device.read_timeout(&mut scratch, chunk_ms) {
            Ok(0) => {}
            Ok(n) => {
                scratch.truncate(n.min(scratch.len()));
                return Ok(scratch);
            }
            Err(err) if is_hid_interrupted(&err) => {}
            Err(err) => return Err(map_hid_error(&err, path)),
        }
    }
}

fn map_hid_error(err: &HidError, path: &Path) -> TransportError {
    let label = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("hidraw");
    match err {
        HidError::IoError { error } => match error.kind() {
            ErrorKind::PermissionDenied => {
                TransportError::PermissionDenied(format!("hid {label}: permission denied"))
            }
            ErrorKind::NotFound => TransportError::NotFound(format!("hid {label}: not found")),
            ErrorKind::TimedOut | ErrorKind::WouldBlock => {
                TransportError::Timeout(format!("hid {label}: timed out"))
            }
            ErrorKind::BrokenPipe
            | ErrorKind::ConnectionReset
            | ErrorKind::UnexpectedEof
            | ErrorKind::NotConnected => {
                TransportError::Disconnected(format!("hid {label}: disconnected"))
            }
            _ => TransportError::Io(format!("hid {label}: {error}")),
        },
        HidError::InvalidZeroSizeData => {
            TransportError::Protocol(format!("hid {label}: report length must be non-zero"))
        }
        HidError::IncompleteSendError { sent, all } => TransportError::Io(format!(
            "hid {label}: short hid write ({sent} of {all} bytes)"
        )),
        other => {
            let msg = other.to_string();
            let lower = msg.to_ascii_lowercase();
            if lower.contains("permission denied")
                || lower.contains("eacces")
                || lower.contains("eperm")
            {
                TransportError::PermissionDenied(format!("hid {label}: permission denied"))
            } else if lower.contains("no such file")
                || lower.contains("enoent")
                || lower.contains("not found")
            {
                TransportError::NotFound(format!("hid {label}: not found"))
            } else if lower.contains("disconnected")
                || lower.contains("enodev")
                || lower.contains("no such device")
            {
                TransportError::Disconnected(format!("hid {label}: disconnected"))
            } else if lower.contains("timed out")
                || lower.contains("etimedout")
                || lower.contains("would block")
                || lower.contains("eagain")
                || lower.contains("resource temporarily unavailable")
            {
                TransportError::Timeout(format!("hid {label}: timed out"))
            } else {
                TransportError::Io(format!("hid {label}: {msg}"))
            }
        }
    }
}

async fn dispatch_hid_command<T>(
    tx: &mpsc::Sender<HidCommand>,
    poisoned: &AtomicBool,
    cmd: HidCommand,
    rx: oneshot::Receiver<Result<T, TransportError>>,
    wait_budget: Duration,
    timeout_msg: &'static str,
) -> Result<T, TransportError> {
    if poisoned.load(Ordering::Acquire) {
        return Err(TransportError::Disconnected(
            "hid worker is unresponsive after previous timeout".to_owned(),
        ));
    }

    match timeout(wait_budget, tx.send(cmd)).await {
        Ok(Ok(())) => {}
        Ok(Err(_)) => {
            poisoned.store(true, Ordering::Release);
            return Err(TransportError::Disconnected(
                "hid worker stopped".to_owned(),
            ));
        }
        Err(_) => {
            poisoned.store(true, Ordering::Release);
            return Err(TransportError::Timeout(timeout_msg.to_owned()));
        }
    }

    match timeout(wait_budget, rx).await {
        Ok(Ok(res)) => res,
        Ok(Err(_)) => {
            poisoned.store(true, Ordering::Release);
            Err(TransportError::Disconnected(
                "hid worker dropped reply".to_owned(),
            ))
        }
        Err(_) => {
            poisoned.store(true, Ordering::Release);
            Err(TransportError::Timeout(timeout_msg.to_owned()))
        }
    }
}

impl HidTransport for LinuxHidTransport {
    fn write_report<'a>(
        &'a mut self,
        report: &'a [u8],
    ) -> BoxFuture<'a, Result<usize, TransportError>> {
        Box::pin(async move {
            if report.is_empty() {
                return Err(TransportError::Protocol(
                    "hid output report cannot be empty".to_owned(),
                ));
            }
            let (reply_tx, reply_rx) = oneshot::channel();
            let deadline = Instant::now() + HID_CONTROL_TIMEOUT;
            let cmd = HidCommand::WriteReport {
                report: report.to_vec(),
                deadline,
                reply: reply_tx,
            };
            dispatch_hid_command(
                &self.tx,
                &self.poisoned,
                cmd,
                reply_rx,
                HID_CONTROL_TIMEOUT + HID_WORKER_GRACE,
                "hid write timed out",
            )
            .await
        })
    }

    fn read_report<'a>(
        &'a mut self,
        buf: &'a mut [u8],
        read_timeout: Duration,
    ) -> BoxFuture<'a, Result<usize, TransportError>> {
        Box::pin(async move {
            if buf.is_empty() {
                return Err(TransportError::Protocol(
                    "hid read buffer cannot be empty".to_owned(),
                ));
            }
            let (reply_tx, reply_rx) = oneshot::channel();
            let deadline = Instant::now() + read_timeout;
            let cmd = HidCommand::ReadReport {
                buf_len: buf.len(),
                timeout: read_timeout,
                deadline,
                reply: reply_tx,
            };
            let data = dispatch_hid_command(
                &self.tx,
                &self.poisoned,
                cmd,
                reply_rx,
                read_timeout.saturating_add(HID_WORKER_GRACE),
                "hid input report read timed out",
            )
            .await?;
            let count = data.len().min(buf.len());
            buf[..count].copy_from_slice(&data[..count]);
            Ok(count)
        })
    }

    fn send_feature_report<'a>(
        &'a mut self,
        report: &'a [u8],
    ) -> BoxFuture<'a, Result<(), TransportError>> {
        Box::pin(async move {
            if report.is_empty() {
                return Err(TransportError::Protocol(
                    "hid feature report cannot be empty".to_owned(),
                ));
            }
            let (reply_tx, reply_rx) = oneshot::channel();
            let deadline = Instant::now() + HID_CONTROL_TIMEOUT;
            let cmd = HidCommand::SendFeatureReport {
                report: report.to_vec(),
                deadline,
                reply: reply_tx,
            };
            dispatch_hid_command(
                &self.tx,
                &self.poisoned,
                cmd,
                reply_rx,
                HID_CONTROL_TIMEOUT + HID_WORKER_GRACE,
                "hid send_feature_report timed out",
            )
            .await
        })
    }

    fn get_feature_report<'a>(
        &'a mut self,
        buf: &'a mut [u8],
    ) -> BoxFuture<'a, Result<usize, TransportError>> {
        Box::pin(async move {
            if buf.is_empty() {
                return Err(TransportError::Protocol(
                    "hid feature report buffer cannot be empty".to_owned(),
                ));
            }
            let (reply_tx, reply_rx) = oneshot::channel();
            let deadline = Instant::now() + HID_CONTROL_TIMEOUT;
            let cmd = HidCommand::GetFeatureReport {
                buf: buf.to_vec(),
                deadline,
                reply: reply_tx,
            };
            let data = dispatch_hid_command(
                &self.tx,
                &self.poisoned,
                cmd,
                reply_rx,
                HID_CONTROL_TIMEOUT + HID_WORKER_GRACE,
                "hid get_feature_report timed out",
            )
            .await?;
            let count = data.len().min(buf.len());
            buf[..count].copy_from_slice(&data[..count]);
            Ok(count)
        })
    }

    fn get_input_report<'a>(
        &'a mut self,
        buf: &'a mut [u8],
    ) -> BoxFuture<'a, Result<usize, TransportError>> {
        Box::pin(async move {
            if buf.is_empty() {
                return Err(TransportError::Protocol(
                    "hid input report buffer cannot be empty".to_owned(),
                ));
            }
            let (reply_tx, reply_rx) = oneshot::channel();
            let deadline = Instant::now() + HID_CONTROL_TIMEOUT;
            let cmd = HidCommand::GetInputReport {
                buf: buf.to_vec(),
                deadline,
                reply: reply_tx,
            };
            let data = dispatch_hid_command(
                &self.tx,
                &self.poisoned,
                cmd,
                reply_rx,
                HID_CONTROL_TIMEOUT + HID_WORKER_GRACE,
                "hid get_input_report timed out",
            )
            .await?;
            let count = data.len().min(buf.len());
            buf[..count].copy_from_slice(&data[..count]);
            Ok(count)
        })
    }
}

#[cfg(test)]
mod tests {
    use std::io::{self, ErrorKind};
    use std::path::Path;

    use hidapi::HidError;
    use open_audioctl_contract::device::{DeviceDescriptor, DeviceKind, DeviceVisual};
    use open_audioctl_contract::driver::{
        DeviceBinding, DiscoveredDevice, DiscoveredTransport, MatchedDevice,
    };
    use open_audioctl_transport::TransportError;

    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    use tokio::sync::{mpsc, oneshot};

    use super::{
        HidCommand, LinuxHidTransport, dispatch_hid_command, find_hidraw_with_reports,
        map_hid_error, run_hid_op_with_deadline,
    };

    #[test]
    fn maps_hid_permission_and_not_found_errors() {
        let path = Path::new("/dev/hidraw9");
        let eacces_io = HidError::IoError {
            error: io::Error::from(ErrorKind::PermissionDenied),
        };
        assert!(matches!(
            map_hid_error(&eacces_io, path),
            TransportError::PermissionDenied(_)
        ));

        let eacces_msg = HidError::HidApiError {
            message:
                "failed to open device with path /dev/hidraw9: Permission denied (os error 13)"
                    .to_owned(),
        };
        assert!(matches!(
            map_hid_error(&eacces_msg, path),
            TransportError::PermissionDenied(_)
        ));

        let enoent_msg = HidError::HidApiError {
            message:
                "failed to open device with path /dev/hidraw9: No such file or directory (os error 2)"
                    .to_owned(),
        };
        assert!(matches!(
            map_hid_error(&enoent_msg, path),
            TransportError::NotFound(_)
        ));
    }

    #[test]
    fn open_matched_rejects_mismatched_interface() {
        let descriptor = DeviceDescriptor {
            id: "example:usb:1234:5678".to_owned(),
            driver_id: "example".to_owned(),
            kind: DeviceKind::Microphone,
            vendor: "example".to_owned(),
            model: "mic".to_owned(),
            display_name: "Example Mic".to_owned(),
            address: "usb:1234:5678".to_owned(),
            visual: DeviceVisual {
                asset_id: None,
                theme_icon: "audio-input-microphone".to_owned(),
            },
        };
        let matched = MatchedDevice {
            binding: DeviceBinding {
                descriptor,
                endpoint_ids: vec!["usb:1234:5678:if2".to_owned()],
                background: false,
            },
            candidates: vec![DiscoveredDevice {
                endpoint_id: "usb:1234:5678:if2".to_owned(),
                transport: DiscoveredTransport::UsbHid {
                    address: "usb:1234:5678".to_owned(),
                    vid: 0x1234,
                    pid: 0x5678,
                    serial: None,
                    sysfs_port: None,
                    interface_number: Some(2),
                    usage_pages: vec![0xff00],
                    product: None,
                    path: Some("/dev/hidraw999".to_owned()),
                },
            }],
        };

        let err = LinuxHidTransport::open_matched(&matched, Some(3), None)
            .expect_err("interface 2 must not match required interface 3");
        assert!(matches!(err, TransportError::NotFound(_)));
    }

    #[test]
    fn maps_would_block_to_timeout_and_retries_eintr() {
        let path = Path::new("/dev/hidraw9");
        let eagain_io = HidError::IoError {
            error: io::Error::from(ErrorKind::WouldBlock),
        };
        assert!(matches!(
            map_hid_error(&eagain_io, path),
            TransportError::Timeout(_)
        ));

        let eagain_msg = HidError::HidApiError {
            message: "ioctl failed: Resource temporarily unavailable (os error 11)".to_owned(),
        };
        assert!(matches!(
            map_hid_error(&eagain_msg, path),
            TransportError::Timeout(_)
        ));

        let mut attempts = 0_u8;
        let result = run_hid_op_with_deadline(
            Instant::now() + Duration::from_secs(1),
            path,
            "deadline exceeded",
            || {
                attempts += 1;
                if attempts < 3 {
                    Err(HidError::IoError {
                        error: io::Error::from(ErrorKind::Interrupted),
                    })
                } else {
                    Ok(62_usize)
                }
            },
        )
        .expect("EINTR must be retried until success");
        assert_eq!(result, 62);
        assert_eq!(attempts, 3);
    }

    #[tokio::test]
    async fn dispatch_poisons_transport_only_on_stuck_worker_timeout() {
        let (tx, mut rx) = mpsc::channel::<HidCommand>(2);
        let poisoned = AtomicBool::new(false);

        // Normal worker-reported device timeout does NOT poison the transport.
        let (reply_tx, reply_rx) = oneshot::channel();
        let cmd = HidCommand::WriteReport {
            report: vec![0x06],
            deadline: Instant::now() + Duration::from_secs(1),
            reply: reply_tx,
        };
        let worker = tokio::spawn(async move {
            if let Some(HidCommand::WriteReport { reply, .. }) = rx.recv().await {
                let _ = reply.send(Err(TransportError::Timeout("device poll miss".to_owned())));
            }
            // Second command: intentionally hang and hold `reply` without responding.
            let _held = rx.recv().await;
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        let normal_err = dispatch_hid_command(
            &tx,
            &poisoned,
            cmd,
            reply_rx,
            Duration::from_millis(200),
            "stuck worker",
        )
        .await
        .expect_err("normal timeout propagates");
        assert!(matches!(normal_err, TransportError::Timeout(_)));
        assert!(!poisoned.load(Ordering::Acquire));

        // Stuck worker times out wait_budget and marks transport poisoned.
        let (stuck_tx, stuck_rx) = oneshot::channel();
        let stuck_cmd = HidCommand::WriteReport {
            report: vec![0x06],
            deadline: Instant::now() + Duration::from_secs(1),
            reply: stuck_tx,
        };
        let stuck_err = dispatch_hid_command(
            &tx,
            &poisoned,
            stuck_cmd,
            stuck_rx,
            Duration::from_millis(40),
            "stuck worker",
        )
        .await
        .expect_err("stuck worker must time out");
        assert!(matches!(stuck_err, TransportError::Timeout(_)));
        assert!(poisoned.load(Ordering::Acquire));

        // Subsequent command fails fast without waiting.
        let (fast_tx, fast_rx) = oneshot::channel();
        let fast_cmd = HidCommand::WriteReport {
            report: vec![0x06],
            deadline: Instant::now() + Duration::from_secs(1),
            reply: fast_tx,
        };
        let fast_err = dispatch_hid_command(
            &tx,
            &poisoned,
            fast_cmd,
            fast_rx,
            Duration::from_secs(5),
            "stuck worker",
        )
        .await
        .expect_err("poisoned transport must fail fast");
        assert!(matches!(fast_err, TransportError::Disconnected(_)));

        worker.abort();
    }

    #[test]
    fn find_hidraw_with_reports_returns_none_for_absent_device() {
        let found = find_hidraw_with_reports(0x0000, 0x0000, &[])
            .expect("scan for absent vid/pid succeeds");
        assert!(found.is_none());
    }
}
