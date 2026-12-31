//! Bounded NDJSON `DriverRpc v1` stdio server with per-device sequential workers.

mod framing;
mod worker;

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::io;
use std::num::NonZeroU64;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use base64::Engine as _;
use open_audioctl_contract::{
    AudioDeviceDriver, CloseSessionResult, ContractErrorCode, GetAssetResult, HelloResult,
    MatchedDevice, ProbeParams, ProbeResult, RPC_VERSION_V1, RpcCall, RpcRequest, RpcResponse,
    SCHEMA_VERSION_V1, ShutdownResult, validate,
};
use serde_json::Value;
use tokio::io::{AsyncBufRead, AsyncWrite, BufReader};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use self::framing::{InFlightGuard, OutboundFrame, finish_writer, read_bounded_line, run_writer};
use self::worker::{
    DeviceCmd, DeviceWorkerHandle, encode_ok_response, non_empty_message, spawn_device_worker,
};
use crate::firmware::ActiveJobTracker;

/// Maximum accepted NDJSON request line size in bytes (4 MiB).
pub const MAX_LINE_BYTES: usize = 4 * 1024 * 1024;

/// Maximum returned PNG artwork payload size in bytes (2 MiB).
pub const MAX_ASSET_BYTES: usize = 2 * 1024 * 1024;

/// Maximum concurrent in-flight requests allowed per driver process.
pub const MAX_IN_FLIGHT: usize = 64;

const WRITER_QUEUE_CAPACITY: usize = 256;
const REQUIRED_ASSET_MIME: &str = "image/png";
const GRACEFUL_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// Fatal error returned by [`serve_stdio`] or [`serve_streams`].
#[derive(Debug)]
#[non_exhaustive]
pub enum RuntimeError {
    /// Underlying stdin/stdout or stream I/O error.
    Io(io::Error),
    /// Fatal `DriverRpc v1` wire framing violation terminating the channel.
    Protocol(String),
    /// JSON serialization failure.
    Json(serde_json::Error),
}

impl fmt::Display for RuntimeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(err) => write!(f, "stdio i/o error: {err}"),
            Self::Protocol(msg) => write!(f, "driver rpc protocol error: {msg}"),
            Self::Json(err) => write!(f, "json serialization error: {err}"),
        }
    }
}

impl std::error::Error for RuntimeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            Self::Json(err) => Some(err),
            Self::Protocol(_) => None,
        }
    }
}

impl From<io::Error> for RuntimeError {
    fn from(err: io::Error) -> Self {
        Self::Io(err)
    }
}

impl From<serde_json::Error> for RuntimeError {
    fn from(err: serde_json::Error) -> Self {
        Self::Json(err)
    }
}

/// Serve `DriverRpc v1` over process `stdin` and `stdout` with an empty [`ActiveJobTracker`].
///
/// Suitable for drivers that do not run non-interruptible background tasks (such as firmware
/// updates). Drivers that execute firmware updates MUST use [`serve_stdio_with_tracker`] and hold
/// an [`ActiveJobGuard`](crate::ActiveJobGuard) so EOF, `shutdown`, and package-upgrade drains
/// wait for active jobs to finish before closing sessions.
///
/// # Errors
///
/// Returns [`RuntimeError::Protocol`] on fatal framing violations (oversized line, invalid
/// UTF-8, malformed JSON without a positive `id`, duplicate in-flight `id`), [`RuntimeError::Io`]
/// on stream I/O failure, or [`RuntimeError::Json`] on serialization error.
pub async fn serve_stdio(driver: impl AudioDeviceDriver + 'static) -> Result<(), RuntimeError> {
    serve_stdio_with_tracker(driver, ActiveJobTracker::new()).await
}

/// Serve `DriverRpc v1` over process `stdin` and `stdout`, coordinating graceful shutdown
/// with an [`ActiveJobTracker`].
///
/// On `shutdown` or `stdin` EOF, waits for `jobs.wait_until_idle()` to protect in-progress
/// firmware updates before applying a bounded 5-second worker drain deadline.
///
/// # Errors
///
/// Returns [`RuntimeError`] on fatal framing violations or I/O failures.
pub async fn serve_stdio_with_tracker(
    driver: impl AudioDeviceDriver + 'static,
    jobs: ActiveJobTracker,
) -> Result<(), RuntimeError> {
    let stdin = BufReader::new(tokio::io::stdin());
    let stdout = tokio::io::stdout();
    serve_streams_with_tracker(driver, stdin, stdout, jobs).await
}

/// Serve `DriverRpc v1` over arbitrary async buffered reader and writer streams with an empty
/// [`ActiveJobTracker`]. See [`serve_streams_with_tracker`] for drivers with long-running jobs.
///
/// # Errors
///
/// Returns [`RuntimeError::Protocol`] on fatal framing violations, [`RuntimeError::Io`] on
/// stream I/O failure, or [`RuntimeError::Json`] on serialization failure.
pub async fn serve_streams<R, W>(
    driver: impl AudioDeviceDriver + 'static,
    reader: R,
    writer: W,
) -> Result<(), RuntimeError>
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin + Send + 'static,
{
    serve_streams_with_tracker(driver, reader, writer, ActiveJobTracker::new()).await
}

/// Serve `DriverRpc v1` over arbitrary async streams while respecting active background jobs
/// tracked in `jobs`.
///
/// On `shutdown` or EOF, waits via `jobs.wait_until_idle()` before draining per-device workers
/// under a bounded 5-second deadline.
///
/// # Errors
///
/// Returns [`RuntimeError::Protocol`] on fatal framing violations, [`RuntimeError::Io`] on
/// stream I/O failure, or [`RuntimeError::Json`] on serialization failure.
pub async fn serve_streams_with_tracker<R, W>(
    driver: impl AudioDeviceDriver + 'static,
    mut reader: R,
    writer: W,
    jobs: ActiveJobTracker,
) -> Result<(), RuntimeError>
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin + Send + 'static,
{
    let driver = Arc::new(driver);
    let in_flight: Arc<Mutex<HashSet<NonZeroU64>>> = Arc::new(Mutex::new(HashSet::new()));
    let (writer_tx, writer_rx) = mpsc::channel::<OutboundFrame>(WRITER_QUEUE_CAPACITY);
    let writer_handle = tokio::spawn(run_writer(writer, writer_rx));

    let mut state = RuntimeState {
        driver,
        jobs,
        in_flight,
        writer_tx,
        bindings: HashMap::new(),
        workers: HashMap::new(),
        retiring_workers: Vec::new(),
    };

    let mut line_buf = Vec::with_capacity(4096);
    let mut exit_result: Result<(), RuntimeError> = Ok(());

    loop {
        match read_bounded_line(&mut reader, &mut line_buf, MAX_LINE_BYTES).await {
            Ok(None) => break,
            Ok(Some(_)) => {}
            Err(err) => {
                exit_result = Err(err);
                break;
            }
        }

        let Ok(raw_line) = std::str::from_utf8(&line_buf) else {
            exit_result = Err(RuntimeError::Protocol(
                "request line is not valid utf-8".to_owned(),
            ));
            break;
        };
        let trimmed = raw_line.trim();
        if trimmed.is_empty() {
            continue;
        }

        match state.handle_raw_line(trimmed).await {
            Ok(LoopAction::Continue) => {}
            Ok(LoopAction::Shutdown { id, guard }) => {
                state.graceful_drain().await;
                let resp = encode_ok_response(id, &ShutdownResult { bye: true });
                let send_res = state.send_response(resp, Some(guard)).await;
                drop(state);
                let writer_res = finish_writer(writer_handle).await;
                return send_res.and(writer_res);
            }
            Err(err) => {
                exit_result = Err(err);
                break;
            }
        }
    }

    match exit_result {
        Ok(()) => {
            state.graceful_drain().await;
            drop(state);
            finish_writer(writer_handle).await
        }
        Err(err) => {
            state.abort_or_drain().await;
            drop(state);
            if let Err(join_err) = writer_handle.await {
                eprintln!("open-audioctl-driver-runtime: writer task join error: {join_err}");
            }
            Err(err)
        }
    }
}

enum LoopAction {
    Continue,
    Shutdown {
        id: NonZeroU64,
        guard: InFlightGuard,
    },
}

struct RuntimeState<D> {
    driver: Arc<D>,
    jobs: ActiveJobTracker,
    in_flight: Arc<Mutex<HashSet<NonZeroU64>>>,
    writer_tx: mpsc::Sender<OutboundFrame>,
    bindings: HashMap<String, Arc<MatchedDevice>>,
    workers: HashMap<String, DeviceWorkerHandle>,
    retiring_workers: Vec<JoinHandle<()>>,
}

impl<D: AudioDeviceDriver + 'static> RuntimeState<D> {
    fn acquire_in_flight(&self, id: NonZeroU64) -> Result<Option<InFlightGuard>, RuntimeError> {
        let mut guard = self
            .in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if guard.contains(&id) {
            return Err(RuntimeError::Protocol(format!(
                "duplicate in-flight request id {id}"
            )));
        }
        if guard.len() >= MAX_IN_FLIGHT {
            return Ok(None);
        }
        guard.insert(id);
        Ok(Some(InFlightGuard {
            id,
            in_flight: Arc::clone(&self.in_flight),
        }))
    }

    async fn send_response(
        &self,
        response: RpcResponse,
        guard: Option<InFlightGuard>,
    ) -> Result<(), RuntimeError> {
        self.writer_tx
            .send(OutboundFrame::Response { response, guard })
            .await
            .map_err(|_| {
                RuntimeError::Io(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "stdout writer closed",
                ))
            })
    }

    async fn handle_raw_line(&mut self, line: &str) -> Result<LoopAction, RuntimeError> {
        let value: Value = serde_json::from_str(line).map_err(|err| {
            RuntimeError::Protocol(format!("malformed json request envelope: {err}"))
        })?;
        let Some(obj) = value.as_object() else {
            return Err(RuntimeError::Protocol(
                "request envelope must be a json object".to_owned(),
            ));
        };
        let Some(id) = obj
            .get("id")
            .and_then(Value::as_u64)
            .and_then(NonZeroU64::new)
        else {
            return Err(RuntimeError::Protocol(
                "request envelope missing positive integer id".to_owned(),
            ));
        };

        let Some(guard) = self.acquire_in_flight(id)? else {
            self.send_response(
                RpcResponse::err(id, ContractErrorCode::Busy, "too many in-flight requests"),
                None,
            )
            .await?;
            return Ok(LoopAction::Continue);
        };

        match obj.get("rpcVersion").and_then(Value::as_str) {
            Some(RPC_VERSION_V1) => {}
            Some(other) => {
                self.send_response(
                    RpcResponse::err(
                        id,
                        ContractErrorCode::ProtocolError,
                        format!("unsupported rpcVersion {other:?}"),
                    ),
                    Some(guard),
                )
                .await?;
                return Ok(LoopAction::Continue);
            }
            None => {
                self.send_response(
                    RpcResponse::err(
                        id,
                        ContractErrorCode::ProtocolError,
                        "missing or invalid rpcVersion",
                    ),
                    Some(guard),
                )
                .await?;
                return Ok(LoopAction::Continue);
            }
        }

        let request: RpcRequest = match serde_json::from_value(value) {
            Ok(req) => req,
            Err(err) => {
                self.send_response(
                    RpcResponse::err(
                        id,
                        ContractErrorCode::InvalidArgs,
                        format!("invalid rpc request: {err}"),
                    ),
                    Some(guard),
                )
                .await?;
                return Ok(LoopAction::Continue);
            }
        };

        let call = match request.parse_call() {
            Ok(call) => call,
            Err(err) => {
                self.send_response(
                    RpcResponse::err(
                        id,
                        err.code,
                        non_empty_message(err.message, "invalid rpc parameters"),
                    ),
                    Some(guard),
                )
                .await?;
                return Ok(LoopAction::Continue);
            }
        };

        self.dispatch_call(id, call, guard).await
    }

    async fn dispatch_call(
        &mut self,
        id: NonZeroU64,
        call: RpcCall,
        guard: InFlightGuard,
    ) -> Result<LoopAction, RuntimeError> {
        match call {
            RpcCall::Hello(_) => {
                let res = HelloResult {
                    driver_id: self.driver.driver_id().to_owned(),
                    contract_version: SCHEMA_VERSION_V1.to_owned(),
                    rpc_version: RPC_VERSION_V1.to_owned(),
                };
                self.send_response(encode_ok_response(id, &res), Some(guard))
                    .await?;
                Ok(LoopAction::Continue)
            }
            RpcCall::Probe(params) => {
                let resp = self.handle_probe(id, &params);
                self.send_response(resp, Some(guard)).await?;
                Ok(LoopAction::Continue)
            }
            RpcCall::GetAsset(params) => {
                let resp = self.handle_get_asset(id, &params.asset_id);
                self.send_response(resp, Some(guard)).await?;
                Ok(LoopAction::Continue)
            }
            RpcCall::CloseSession(params) => {
                self.handle_close_session(id, &params.device_id, guard)
                    .await?;
                Ok(LoopAction::Continue)
            }
            RpcCall::Shutdown(_) => Ok(LoopAction::Shutdown { id, guard }),
            RpcCall::GetOverview(_)
            | RpcCall::ReadMetrics(_)
            | RpcCall::ReadSection(_)
            | RpcCall::SetControl(_)
            | RpcCall::InvokeAction(_) => {
                self.dispatch_device_call(id, call, guard).await?;
                Ok(LoopAction::Continue)
            }
            _ => {
                self.send_response(
                    RpcResponse::err(id, ContractErrorCode::InvalidArgs, "unsupported rpc method"),
                    Some(guard),
                )
                .await?;
                Ok(LoopAction::Continue)
            }
        }
    }

    fn handle_probe(&mut self, id: NonZeroU64, params: &ProbeParams) -> RpcResponse {
        let bindings = self.driver.probe_devices(&params.candidates);
        let mut new_matched: HashMap<String, Arc<MatchedDevice>> =
            HashMap::with_capacity(bindings.len());

        for binding in &bindings {
            if let Err(violations) = validate::validate_device_binding(binding) {
                return RpcResponse::err(
                    id,
                    ContractErrorCode::InternalError,
                    format!("driver returned invalid binding: {}", violations.join("; ")),
                );
            }
            let dev_id = binding.descriptor.id.as_str();
            if new_matched.contains_key(dev_id) {
                return RpcResponse::err(
                    id,
                    ContractErrorCode::InternalError,
                    format!("driver returned duplicate device id {dev_id:?} in probe"),
                );
            }
            let endpoint_set: HashSet<&str> =
                binding.endpoint_ids.iter().map(String::as_str).collect();
            let matched_candidates = params
                .candidates
                .iter()
                .filter(|cand| endpoint_set.contains(cand.endpoint_id.as_str()))
                .cloned()
                .collect();
            new_matched.insert(
                dev_id.to_owned(),
                Arc::new(MatchedDevice {
                    binding: binding.clone(),
                    candidates: matched_candidates,
                }),
            );
        }

        self.retiring_workers.retain(|h| !h.is_finished());

        let disappeared: Vec<String> = self
            .workers
            .keys()
            .filter(|dev_id| {
                !new_matched.contains_key(dev_id.as_str())
                    && !self.jobs.has_active_for_device(dev_id)
            })
            .cloned()
            .collect();

        for dev_id in disappeared {
            if let Some(handle) = self.workers.remove(&dev_id) {
                drop(handle.tx);
                self.retiring_workers.push(handle.join);
            }
        }

        self.workers.retain(|_, handle| !handle.tx.is_closed());

        for (dev_id, matched) in &new_matched {
            if let Some(worker) = self.workers.get(dev_id) {
                worker.update_matched(Arc::clone(matched));
            } else if matched.binding.background {
                let handle = spawn_device_worker(
                    Arc::clone(&self.driver),
                    Arc::clone(matched),
                    self.writer_tx.clone(),
                );
                if let Err(err) = handle.tx.try_send(DeviceCmd::UpdateEndpoints) {
                    eprintln!(
                        "open-audioctl-driver-runtime: failed to queue background open for {dev_id}: {err}"
                    );
                }
                self.workers.insert(dev_id.clone(), handle);
            }
        }

        self.bindings = new_matched;
        encode_ok_response(id, &ProbeResult { devices: bindings })
    }

    fn handle_get_asset(&self, id: NonZeroU64, asset_id: &str) -> RpcResponse {
        let Some(asset) = self.driver.get_asset(asset_id) else {
            return RpcResponse::err(
                id,
                ContractErrorCode::InvalidArgs,
                format!("unknown asset {asset_id:?}"),
            );
        };
        if asset.bytes.len() > MAX_ASSET_BYTES {
            return RpcResponse::err(
                id,
                ContractErrorCode::InternalError,
                format!(
                    "asset {asset_id:?} exceeds maximum allowed size of {MAX_ASSET_BYTES} bytes"
                ),
            );
        }
        if asset.bytes.is_empty() || asset.mime_type != REQUIRED_ASSET_MIME {
            return RpcResponse::err(
                id,
                ContractErrorCode::InternalError,
                format!("asset {asset_id:?} must be non-empty {REQUIRED_ASSET_MIME}"),
            );
        }
        let encoded = base64::engine::general_purpose::STANDARD.encode(&asset.bytes);
        encode_ok_response(
            id,
            &GetAssetResult {
                mime_type: asset.mime_type,
                data: encoded,
            },
        )
    }

    async fn handle_close_session(
        &mut self,
        id: NonZeroU64,
        device_id: &str,
        guard: InFlightGuard,
    ) -> Result<(), RuntimeError> {
        if self.jobs.has_active_for_device(device_id) {
            return self
                .send_response(
                    encode_ok_response(id, &CloseSessionResult { closed: true }),
                    Some(guard),
                )
                .await;
        }
        if let Some(worker) = self.workers.get(device_id) {
            match worker.tx.try_send(DeviceCmd::CloseSession { id, guard }) {
                Err(mpsc::error::TrySendError::Full(DeviceCmd::CloseSession { id, guard })) => {
                    return self
                        .send_response(
                            RpcResponse::err(
                                id,
                                ContractErrorCode::Busy,
                                "device command queue is full",
                            ),
                            Some(guard),
                        )
                        .await;
                }
                Err(mpsc::error::TrySendError::Closed(DeviceCmd::CloseSession { id, guard })) => {
                    self.workers.remove(device_id);
                    return self
                        .send_response(
                            encode_ok_response(id, &CloseSessionResult { closed: true }),
                            Some(guard),
                        )
                        .await;
                }
                Ok(()) | Err(_) => return Ok(()),
            }
        }
        self.send_response(
            encode_ok_response(id, &CloseSessionResult { closed: true }),
            Some(guard),
        )
        .await
    }

    async fn dispatch_device_call(
        &mut self,
        id: NonZeroU64,
        call: RpcCall,
        guard: InFlightGuard,
    ) -> Result<(), RuntimeError> {
        let Some(device_id) = device_id_of(&call).map(str::to_owned) else {
            return self
                .send_response(
                    RpcResponse::err(id, ContractErrorCode::InvalidArgs, "missing deviceId"),
                    Some(guard),
                )
                .await;
        };

        if !self.workers.contains_key(&device_id) {
            let Some(matched) = self.bindings.get(&device_id).map(Arc::clone) else {
                return self
                    .send_response(
                        RpcResponse::err(
                            id,
                            ContractErrorCode::UnknownDevice,
                            format!("unknown device {device_id:?}"),
                        ),
                        Some(guard),
                    )
                    .await;
            };
            let handle =
                spawn_device_worker(Arc::clone(&self.driver), matched, self.writer_tx.clone());
            self.workers.insert(device_id.clone(), handle);
        }

        if let Some(worker) = self.workers.get(&device_id) {
            match worker.tx.try_send(DeviceCmd::Request { id, call, guard }) {
                Err(mpsc::error::TrySendError::Full(DeviceCmd::Request { id, guard, .. })) => {
                    return self
                        .send_response(
                            RpcResponse::err(
                                id,
                                ContractErrorCode::Busy,
                                "device command queue is full",
                            ),
                            Some(guard),
                        )
                        .await;
                }
                Err(mpsc::error::TrySendError::Closed(DeviceCmd::Request { id, call, guard })) => {
                    self.workers.remove(&device_id);
                    return self.respawn_and_send(device_id, id, call, guard).await;
                }
                Ok(()) | Err(_) => return Ok(()),
            }
        }
        Ok(())
    }

    async fn respawn_and_send(
        &mut self,
        device_id: String,
        id: NonZeroU64,
        call: RpcCall,
        guard: InFlightGuard,
    ) -> Result<(), RuntimeError> {
        let Some(matched) = self.bindings.get(&device_id).map(Arc::clone) else {
            return self
                .send_response(
                    RpcResponse::err(
                        id,
                        ContractErrorCode::UnknownDevice,
                        format!("unknown device {device_id:?}"),
                    ),
                    Some(guard),
                )
                .await;
        };
        let handle = spawn_device_worker(Arc::clone(&self.driver), matched, self.writer_tx.clone());
        let send_res = handle.tx.try_send(DeviceCmd::Request { id, call, guard });
        self.workers.insert(device_id, handle);
        if let Err(err) = send_res {
            let (mpsc::error::TrySendError::Full(DeviceCmd::Request { id, guard, .. })
            | mpsc::error::TrySendError::Closed(DeviceCmd::Request { id, guard, .. })) = err
            else {
                return Ok(());
            };
            return self
                .send_response(
                    RpcResponse::err(id, ContractErrorCode::Busy, "device worker unavailable"),
                    Some(guard),
                )
                .await;
        }
        Ok(())
    }

    async fn graceful_drain(&mut self) {
        self.jobs.wait_until_idle().await;
        let workers = std::mem::take(&mut self.workers);
        let mut joins = std::mem::take(&mut self.retiring_workers);
        for (_, handle) in workers {
            drop(handle.tx);
            joins.push(handle.join);
        }
        let deadline = tokio::time::Instant::now() + GRACEFUL_DRAIN_TIMEOUT;
        for join in joins {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                join.abort();
                eprintln!(
                    "open-audioctl-driver-runtime: aborted device worker after graceful drain deadline"
                );
                continue;
            }
            let abort_handle = join.abort_handle();
            match tokio::time::timeout(remaining, join).await {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    eprintln!("open-audioctl-driver-runtime: device worker join error: {err}");
                }
                Err(_) => {
                    abort_handle.abort();
                    eprintln!(
                        "open-audioctl-driver-runtime: device worker exceeded graceful drain deadline; aborted"
                    );
                }
            }
        }
    }

    async fn abort_or_drain(&mut self) {
        if self.jobs.has_active() {
            self.jobs.wait_until_idle().await;
        }
        let workers = std::mem::take(&mut self.workers);
        let retiring = std::mem::take(&mut self.retiring_workers);
        for (_, handle) in workers {
            handle.join.abort();
        }
        for join in retiring {
            join.abort();
        }
    }
}

fn device_id_of(call: &RpcCall) -> Option<&str> {
    match call {
        RpcCall::GetOverview(p) | RpcCall::ReadMetrics(p) => Some(&p.device_id),
        RpcCall::ReadSection(p) => Some(&p.device_id),
        RpcCall::SetControl(p) => Some(&p.device_id),
        RpcCall::InvokeAction(p) => Some(&p.device_id),
        RpcCall::CloseSession(p) => Some(&p.device_id),
        _ => None,
    }
}
