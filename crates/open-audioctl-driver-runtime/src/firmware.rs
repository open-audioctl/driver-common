//! Shared firmware job lifecycle, cancellation, progress, and check-cache helpers.

use std::collections::HashMap;
use std::fmt;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use open_audioctl_contract::{
    ContractError, ContractErrorCode, EventSink, ProgressState, RpcEvent,
};
use open_audioctl_transport::Clock;
use serde::{Deserialize, Serialize};
use tokio::io::AsyncReadExt as _;
use tokio::sync::Notify;

/// Default TTL for cached cloud firmware check responses (6 hours).
pub const DEFAULT_FIRMWARE_CHECK_TTL: Duration = Duration::from_hours(6);

const MAX_INITIAL_FILE_PREALLOC: usize = 4 * 1024 * 1024;

/// Asynchronously read a regular local file up to `max_bytes`, rejecting non-regular files and
/// files exceeding the configured limit.
///
/// Validates `is_file()` and file length before opening (to avoid blocking on FIFOs), re-checks
/// the opened descriptor's metadata, and bounds the stream with
/// [`tokio::io::AsyncReadExt::take`] so concurrent file growth cannot exceed `max_bytes`.
///
/// # Errors
///
/// Returns [`io::Error`] with [`io::ErrorKind::InvalidInput`] if `path` is not a regular file or
/// exceeds `max_bytes`, or propagates underlying OS I/O errors.
pub async fn read_bounded_regular_file(path: &Path, max_bytes: usize) -> io::Result<Vec<u8>> {
    let max_u64 = u64::try_from(max_bytes).unwrap_or(u64::MAX);
    let pre_meta = tokio::fs::metadata(path).await?;
    if !pre_meta.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "path is not a regular file",
        ));
    }
    if pre_meta.len() > max_u64 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("file exceeds maximum allowed size of {max_bytes} bytes"),
        ));
    }

    let file = tokio::fs::File::open(path).await?;
    let meta = file.metadata().await?;
    if !meta.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "path is not a regular file",
        ));
    }
    if meta.len() > max_u64 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("file exceeds maximum allowed size of {max_bytes} bytes"),
        ));
    }

    let initial_cap = usize::try_from(meta.len())
        .unwrap_or(max_bytes)
        .min(max_bytes)
        .min(MAX_INITIAL_FILE_PREALLOC);
    let mut buf = Vec::with_capacity(initial_cap);
    file.take(max_u64.saturating_add(1))
        .read_to_end(&mut buf)
        .await?;
    if buf.len() > max_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("file exceeds maximum allowed size of {max_bytes} bytes"),
        ));
    }
    Ok(buf)
}

/// Cooperative cancellation flag shared across long-running firmware operations.
#[derive(Debug, Clone, Default)]
pub struct CancelFlag {
    inner: Arc<AtomicBool>,
}

impl CancelFlag {
    /// Create a new uncancelled [`CancelFlag`].
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Signal cancellation to every holder of this flag.
    pub fn cancel(&self) {
        self.inner.store(true, Ordering::Release);
    }

    /// Return `true` once [`Self::cancel`] has been called.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.inner.load(Ordering::Acquire)
    }

    /// Borrow the underlying [`AtomicBool`] for transport APIs (e.g. `HttpClient::send`).
    #[must_use]
    pub fn as_atomic(&self) -> &AtomicBool {
        &self.inner
    }

    /// Clone the underlying `Arc<AtomicBool>`.
    #[must_use]
    pub fn clone_arc(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.inner)
    }

    /// Return `Err(ContractErrorCode::Cancelled)` if cancellation has been requested.
    ///
    /// # Errors
    ///
    /// Returns [`ContractError`] with [`ContractErrorCode::Cancelled`] when cancelled.
    pub fn check(&self) -> Result<(), ContractError> {
        if self.is_cancelled() {
            Err(ContractError::new(
                ContractErrorCode::Cancelled,
                "operation cancelled",
            ))
        } else {
            Ok(())
        }
    }
}

impl AsRef<AtomicBool> for CancelFlag {
    fn as_ref(&self) -> &AtomicBool {
        self.as_atomic()
    }
}

/// Lifecycle phase of a background firmware or voice-pack update job.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum FirmwareJobState {
    /// No job is currently running.
    #[default]
    Idle,
    /// Querying remote catalog or local image metadata.
    Checking,
    /// Downloading update payload from network storage.
    Downloading,
    /// Verifying downloaded image headers, checksums, and device compatibility.
    Verifying,
    /// Preparing target device flash and session transport.
    Preparing,
    /// Erasing target flash partitions.
    Erasing,
    /// Streaming firmware blocks to the target device.
    Transferring,
    /// Verifying written image integrity on the device.
    VerifyingDevice,
    /// Performing TWS role switch before updating partner or committing.
    RoleSwitching,
    /// Committing staged firmware image (point of no return).
    Committing,
    /// Waiting for device reboot and post-update version verification.
    Rebooting,
    /// Update completed and verified.
    Completed,
    /// Update failed with an error.
    Failed,
    /// Update cancelled safely before commit.
    Cancelled,
}

impl FirmwareJobState {
    /// Returns `true` while a job is actively in progress.
    #[must_use]
    pub const fn is_active(self) -> bool {
        !matches!(
            self,
            Self::Idle | Self::Completed | Self::Failed | Self::Cancelled
        )
    }

    /// Returns `true` only during phases where user cancellation is safe.
    ///
    /// Cancellation is permitted in `Downloading`, `Verifying`, `Preparing`, `Erasing`,
    /// `Transferring`, and `VerifyingDevice`, and disallowed once `RoleSwitching`,
    /// `Committing`, or `Rebooting` starts.
    #[must_use]
    pub const fn is_cancellable(self) -> bool {
        matches!(
            self,
            Self::Downloading
                | Self::Verifying
                | Self::Preparing
                | Self::Erasing
                | Self::Transferring
                | Self::VerifyingDevice
        )
    }

    /// Returns `true` when the job reached a terminal outcome (`Completed`, `Failed`, `Cancelled`).
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Cancelled)
    }

    /// Map this lifecycle phase onto the contract [`ProgressState`].
    #[must_use]
    pub const fn to_progress_state(self) -> ProgressState {
        match self {
            Self::Idle => ProgressState::Idle,
            Self::Completed => ProgressState::Completed,
            Self::Failed => ProgressState::Failed,
            Self::Cancelled => ProgressState::Cancelled,
            Self::Checking
            | Self::Downloading
            | Self::Verifying
            | Self::Preparing
            | Self::Erasing
            | Self::Transferring
            | Self::VerifyingDevice
            | Self::RoleSwitching
            | Self::Committing
            | Self::Rebooting => ProgressState::Running,
        }
    }

    /// Stable lowercase stage key for driver localization lookup.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Checking => "checking",
            Self::Downloading => "downloading",
            Self::Verifying => "verifying",
            Self::Preparing => "preparing",
            Self::Erasing => "erasing",
            Self::Transferring => "transferring",
            Self::VerifyingDevice => "verifying_device",
            Self::RoleSwitching => "role_switching",
            Self::Committing => "committing",
            Self::Rebooting => "rebooting",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
}

/// Immutable snapshot of a firmware job's progress.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FirmwareProgressSnapshot {
    /// Current job lifecycle phase.
    pub state: FirmwareJobState,
    /// Completion percentage clamped to `0..=100`.
    pub percent: u8,
    /// Stable stage key used by the driver to resolve localized labels.
    pub stage_key: String,
    /// Optional non-localized technical detail (e.g. target component or byte counter).
    pub detail: Option<String>,
    /// Whether cancellation is currently allowed (matches `state.is_cancellable()`).
    pub cancellable: bool,
    /// Optional error message when `state == FirmwareJobState::Failed`.
    pub error: Option<String>,
    /// Monotonic timestamp of the last update.
    pub updated_at: Instant,
}

impl FirmwareProgressSnapshot {
    /// Construct an idle progress snapshot stamped at `now`.
    #[must_use]
    pub fn idle(now: Instant) -> Self {
        Self {
            state: FirmwareJobState::Idle,
            percent: 0,
            stage_key: FirmwareJobState::Idle.as_str().to_owned(),
            detail: None,
            cancellable: false,
            error: None,
            updated_at: now,
        }
    }

    /// Construct a progress snapshot, clamping `percent` to `0..=100` and deriving `cancellable`
    /// from [`FirmwareJobState::is_cancellable`].
    #[must_use]
    pub fn new(
        state: FirmwareJobState,
        percent: u8,
        stage_key: impl Into<String>,
        detail: Option<String>,
        error: Option<String>,
        now: Instant,
    ) -> Self {
        Self {
            state,
            percent: percent.min(100),
            stage_key: stage_key.into(),
            detail,
            cancellable: state.is_cancellable(),
            error,
            updated_at: now,
        }
    }
}

struct ProgressSinkInner {
    device_id: String,
    section_id: String,
    events: EventSink,
    clock: Option<Arc<dyn Clock>>,
    state: Mutex<FirmwareProgressSnapshot>,
}

/// Thread-safe progress state holder that emits [`RpcEvent::SectionChanged`] on every transition.
#[derive(Clone)]
pub struct ProgressSink {
    inner: Arc<ProgressSinkInner>,
}

impl fmt::Debug for ProgressSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProgressSink")
            .field("device_id", &self.inner.device_id)
            .field("section_id", &self.inner.section_id)
            .field("snapshot", &self.snapshot())
            .finish()
    }
}

impl ProgressSink {
    /// Create a new [`ProgressSink`] notifying `events` for `(device_id, section_id)`.
    #[must_use]
    pub fn new(
        device_id: impl Into<String>,
        section_id: impl Into<String>,
        events: EventSink,
    ) -> Self {
        Self {
            inner: Arc::new(ProgressSinkInner {
                device_id: device_id.into(),
                section_id: section_id.into(),
                events,
                clock: None,
                state: Mutex::new(FirmwareProgressSnapshot::idle(Instant::now())),
            }),
        }
    }

    /// Create a new [`ProgressSink`] stamped with a custom [`Clock`].
    #[must_use]
    pub fn with_clock(
        device_id: impl Into<String>,
        section_id: impl Into<String>,
        events: EventSink,
        clock: Arc<dyn Clock>,
    ) -> Self {
        let now = clock.now();
        Self {
            inner: Arc::new(ProgressSinkInner {
                device_id: device_id.into(),
                section_id: section_id.into(),
                events,
                clock: Some(clock),
                state: Mutex::new(FirmwareProgressSnapshot::idle(now)),
            }),
        }
    }

    fn now(&self) -> Instant {
        self.inner
            .clock
            .as_ref()
            .map_or_else(Instant::now, |clock| clock.now())
    }

    fn emit_section_changed(&self) {
        self.inner.events.emit(RpcEvent::section_changed(
            self.inner.device_id.clone(),
            self.inner.section_id.clone(),
        ));
    }

    /// Return a cloned copy of the latest [`FirmwareProgressSnapshot`].
    #[must_use]
    pub fn snapshot(&self) -> FirmwareProgressSnapshot {
        self.inner
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Replace the stored progress snapshot and emit `section_changed`.
    pub fn update(
        &self,
        state: FirmwareJobState,
        percent: u8,
        stage_key: impl Into<String>,
        detail: Option<String>,
    ) {
        let snap =
            FirmwareProgressSnapshot::new(state, percent, stage_key, detail, None, self.now());
        {
            let mut guard = self
                .inner
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            *guard = snap;
        }
        self.emit_section_changed();
    }

    /// Record a successful completion (`100%`) and emit `section_changed`.
    pub fn complete(&self, detail: Option<String>) {
        self.update(
            FirmwareJobState::Completed,
            100,
            FirmwareJobState::Completed.as_str(),
            detail,
        );
    }

    /// Record a terminal failure with `error` and emit `section_changed`.
    pub fn fail(&self, error: impl Into<String>) {
        let now = self.now();
        {
            let mut guard = self
                .inner
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            guard.state = FirmwareJobState::Failed;
            FirmwareJobState::Failed
                .as_str()
                .clone_into(&mut guard.stage_key);
            guard.cancellable = false;
            guard.error = Some(error.into());
            guard.updated_at = now;
        }
        self.emit_section_changed();
    }

    /// Record a safe cancellation and emit `section_changed`.
    pub fn cancel(&self) {
        let now = self.now();
        {
            let mut guard = self
                .inner
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            guard.state = FirmwareJobState::Cancelled;
            FirmwareJobState::Cancelled
                .as_str()
                .clone_into(&mut guard.stage_key);
            guard.cancellable = false;
            guard.error = None;
            guard.updated_at = now;
        }
        self.emit_section_changed();
    }

    /// Reset stored state back to [`FirmwareJobState::Idle`] and emit `section_changed`.
    pub fn reset_idle(&self) {
        let idle = FirmwareProgressSnapshot::idle(self.now());
        {
            let mut guard = self
                .inner
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            *guard = idle;
        }
        self.emit_section_changed();
    }
}

#[derive(Debug, Clone)]
struct CacheEntry<T> {
    hardware_fingerprint: String,
    value: T,
    checked_at: Instant,
}

/// TTL-bounded firmware check cache keyed by `(device_id, hardware_fingerprint)`.
///
/// Entries expire after `ttl` (6 hours by default) and automatically miss whenever
/// a device's hardware composition or reported firmware fingerprint changes.
#[derive(Debug)]
pub struct FirmwareCheckCache<T> {
    ttl: Duration,
    entries: Arc<Mutex<HashMap<String, CacheEntry<T>>>>,
}

impl<T> Clone for FirmwareCheckCache<T> {
    fn clone(&self) -> Self {
        Self {
            ttl: self.ttl,
            entries: Arc::clone(&self.entries),
        }
    }
}

impl<T> Default for FirmwareCheckCache<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> FirmwareCheckCache<T> {
    /// Create a cache with the default 6-hour TTL ([`DEFAULT_FIRMWARE_CHECK_TTL`]).
    #[must_use]
    pub fn new() -> Self {
        Self::with_ttl(DEFAULT_FIRMWARE_CHECK_TTL)
    }

    /// Create a cache with a custom expiration `ttl`.
    #[must_use]
    pub fn with_ttl(ttl: Duration) -> Self {
        Self {
            ttl,
            entries: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Configured cache expiration duration.
    #[must_use]
    pub const fn ttl(&self) -> Duration {
        self.ttl
    }

    /// Store or overwrite the cached entry for `device_id` and `hardware_fingerprint` at `now`.
    pub fn insert(
        &self,
        device_id: impl Into<String>,
        hardware_fingerprint: impl Into<String>,
        value: T,
        now: Instant,
    ) {
        let mut guard = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        guard.insert(
            device_id.into(),
            CacheEntry {
                hardware_fingerprint: hardware_fingerprint.into(),
                value,
                checked_at: now,
            },
        );
    }

    /// Look up a cached value at `now`, returning `None` on expiry or hardware fingerprint mismatch.
    #[must_use]
    pub fn get(&self, device_id: &str, hardware_fingerprint: &str, now: Instant) -> Option<T>
    where
        T: Clone,
    {
        self.get_with(device_id, hardware_fingerprint, now, Clone::clone)
    }

    /// Inspect a cached entry without requiring `T: Clone`, evicting expired entries.
    #[must_use]
    pub fn get_with<R>(
        &self,
        device_id: &str,
        hardware_fingerprint: &str,
        now: Instant,
        f: impl FnOnce(&T) -> R,
    ) -> Option<R> {
        let mut guard = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        let expired = {
            let entry = guard.get(device_id)?;
            now.saturating_duration_since(entry.checked_at) >= self.ttl
        };
        if expired {
            guard.remove(device_id);
            return None;
        }
        let entry = guard.get(device_id)?;
        if entry.hardware_fingerprint != hardware_fingerprint {
            return None;
        }
        Some(f(&entry.value))
    }

    /// Remove any cached check result for `device_id`. Returns `true` if an entry existed.
    pub fn invalidate(&self, device_id: &str) -> bool {
        let mut guard = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        guard.remove(device_id).is_some()
    }

    /// Clear all cached firmware check entries.
    pub fn invalidate_all(&self) {
        let mut guard = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        guard.clear();
    }

    /// Number of currently stored entries (including not-yet-evicted expired entries).
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// Returns `true` when no entries are stored.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Tracks active long-running firmware jobs so `serve_stdio` waits for safe completion
/// before shutting down or closing sessions on EOF.
#[derive(Debug, Clone, Default)]
pub struct ActiveJobTracker {
    count: Arc<AtomicUsize>,
    per_device: Arc<Mutex<HashMap<String, usize>>>,
    notify: Arc<Notify>,
}

impl ActiveJobTracker {
    /// Construct a new empty [`ActiveJobTracker`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Register an active background job and return an RAII [`ActiveJobGuard`].
    #[must_use]
    pub fn begin(&self) -> ActiveJobGuard {
        self.count.fetch_add(1, Ordering::AcqRel);
        ActiveJobGuard {
            device_id: None,
            tracker: self.clone(),
        }
    }

    /// Register an active background job associated with a specific `device_id`.
    ///
    /// While at least one guard exists for `device_id`, the stdio runtime keeps the device's
    /// session open across `close_session` requests and transient `probe` disappearances.
    #[must_use]
    pub fn begin_for_device(&self, device_id: impl Into<String>) -> ActiveJobGuard {
        let id = device_id.into();
        {
            let mut guard = self
                .per_device
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            *guard.entry(id.clone()).or_insert(0) += 1;
        }
        self.count.fetch_add(1, Ordering::AcqRel);
        ActiveJobGuard {
            device_id: Some(id),
            tracker: self.clone(),
        }
    }

    /// Return the total number of currently active tracked jobs.
    #[must_use]
    pub fn active_count(&self) -> usize {
        self.count.load(Ordering::Acquire)
    }

    /// Returns `true` if any tracked job is currently active.
    #[must_use]
    pub fn has_active(&self) -> bool {
        self.active_count() > 0
    }

    /// Returns `true` if `device_id` has an active tracked job.
    #[must_use]
    pub fn has_active_for_device(&self, device_id: &str) -> bool {
        self.per_device
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(device_id)
            .is_some_and(|&count| count > 0)
    }

    /// Asynchronously wait until all active tracked jobs have finished (`active_count() == 0`).
    pub async fn wait_until_idle(&self) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.count.load(Ordering::Acquire) == 0 {
                return;
            }
            notified.await;
        }
    }
}

/// RAII guard returned by [`ActiveJobTracker::begin`] or [`ActiveJobTracker::begin_for_device`].
#[derive(Debug)]
pub struct ActiveJobGuard {
    device_id: Option<String>,
    tracker: ActiveJobTracker,
}

impl Drop for ActiveJobGuard {
    fn drop(&mut self) {
        if let Some(id) = self.device_id.as_deref() {
            let mut guard = self
                .tracker
                .per_device
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if let Some(entry) = guard.get_mut(id) {
                *entry = entry.saturating_sub(1);
                if *entry == 0 {
                    guard.remove(id);
                }
            }
        }
        let prev = self.tracker.count.fetch_sub(1, Ordering::AcqRel);
        if prev == 1 {
            self.tracker.notify.notify_waiters();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use open_audioctl_transport::mock::MockClock;

    #[test]
    fn firmware_job_state_cancellable_and_active_rules() {
        let cancellable = [
            FirmwareJobState::Downloading,
            FirmwareJobState::Verifying,
            FirmwareJobState::Preparing,
            FirmwareJobState::Erasing,
            FirmwareJobState::Transferring,
            FirmwareJobState::VerifyingDevice,
        ];
        for state in cancellable {
            assert!(state.is_active(), "{state:?} should be active");
            assert!(state.is_cancellable(), "{state:?} should be cancellable");
        }

        let non_cancellable_active = [
            FirmwareJobState::Checking,
            FirmwareJobState::RoleSwitching,
            FirmwareJobState::Committing,
            FirmwareJobState::Rebooting,
        ];
        for state in non_cancellable_active {
            assert!(state.is_active(), "{state:?} should be active");
            assert!(!state.is_cancellable(), "{state:?} must not be cancellable");
        }

        for state in [
            FirmwareJobState::Idle,
            FirmwareJobState::Completed,
            FirmwareJobState::Failed,
            FirmwareJobState::Cancelled,
        ] {
            assert!(!state.is_active());
            assert!(!state.is_cancellable());
        }
    }

    #[test]
    fn progress_sink_updates_and_emits_section_changed() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let captured = Arc::clone(&events);
        let sink = ProgressSink::with_clock(
            "dev-1",
            "firmware",
            EventSink::new(move |ev| {
                captured
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(ev);
            }),
            Arc::new(MockClock::new()),
        );

        sink.update(
            FirmwareJobState::Transferring,
            120,
            "transferring",
            Some("chunk 4".to_owned()),
        );
        let snap = sink.snapshot();
        assert_eq!(snap.state, FirmwareJobState::Transferring);
        assert_eq!(snap.percent, 100);
        assert!(snap.cancellable);

        sink.fail("crc mismatch");
        let failed = sink.snapshot();
        assert_eq!(failed.state, FirmwareJobState::Failed);
        assert!(!failed.cancellable);
        assert_eq!(failed.error.as_deref(), Some("crc mismatch"));

        let emitted = events.lock().unwrap_or_else(PoisonError::into_inner);
        assert_eq!(emitted.len(), 2);
        assert_eq!(emitted[0], RpcEvent::section_changed("dev-1", "firmware"));
    }

    #[tokio::test]
    async fn active_job_tracker_wakes_waiter_when_last_guard_drops() {
        let tracker = ActiveJobTracker::new();
        let g1 = tracker.begin_for_device("dev-1");
        let g2 = tracker.begin();
        assert_eq!(tracker.active_count(), 2);
        assert!(tracker.has_active_for_device("dev-1"));

        let waiter = {
            let t = tracker.clone();
            tokio::spawn(async move {
                t.wait_until_idle().await;
            })
        };

        drop(g1);
        assert!(!tracker.has_active_for_device("dev-1"));
        assert_eq!(tracker.active_count(), 1);

        drop(g2);
        waiter.await.expect("waiter task completed");
        assert!(!tracker.has_active());
    }

    #[tokio::test]
    async fn read_bounded_regular_file_handles_valid_oversized_and_directory() {
        use std::time::{SystemTime, UNIX_EPOCH};

        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let dir = std::env::temp_dir().join(format!(
            "open-audioctl-bounded-file-{}-{nanos}",
            std::process::id()
        ));
        tokio::fs::create_dir_all(&dir)
            .await
            .expect("create temp dir");

        let exact_path = dir.join("firmware.bin");
        tokio::fs::write(&exact_path, b"0123456789")
            .await
            .expect("write file");

        let ok = read_bounded_regular_file(&exact_path, 10)
            .await
            .expect("exact limit succeeds");
        assert_eq!(ok, b"0123456789");

        let oversized = read_bounded_regular_file(&exact_path, 9)
            .await
            .expect_err("oversized file must be rejected");
        assert_eq!(oversized.kind(), io::ErrorKind::InvalidInput);

        let dir_err = read_bounded_regular_file(&dir, 1024)
            .await
            .expect_err("directory must be rejected");
        assert_eq!(dir_err.kind(), io::ErrorKind::InvalidInput);

        let _ = tokio::fs::remove_dir_all(&dir).await;
    }
}
