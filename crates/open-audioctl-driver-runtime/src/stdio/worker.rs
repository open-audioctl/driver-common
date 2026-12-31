//! Per-device sequential worker task owning a single [`AudioDeviceSession`].

use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

use open_audioctl_contract::{
    AudioDeviceDriver, AudioDeviceSession, CloseSessionResult, ContractError, ContractErrorCode,
    EventSink, Locale, MatchedDevice, ReadMetricsResult, RpcCall, RpcResponse, validate,
};
use tokio::runtime::Handle;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::timeout;

use super::framing::{InFlightGuard, OutboundFrame};

const DEVICE_QUEUE_CAPACITY: usize = 64;
const CLOSE_SESSION_TIMEOUT: Duration = Duration::from_secs(5);
const UPDATE_ENDPOINTS_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_PENDING_EVENT_FALLBACKS: usize = 256;

pub(super) enum DeviceCmd {
    Request {
        id: NonZeroU64,
        call: RpcCall,
        guard: InFlightGuard,
    },
    UpdateEndpoints,
    CloseSession {
        id: NonZeroU64,
        guard: InFlightGuard,
    },
}

pub(super) struct DeviceWorkerHandle {
    pub(super) tx: mpsc::Sender<DeviceCmd>,
    latest_matched: Arc<RwLock<Arc<MatchedDevice>>>,
    endpoints_dirty: Arc<AtomicBool>,
    pub(super) join: JoinHandle<()>,
}

impl DeviceWorkerHandle {
    /// Atomically publish the newest [`MatchedDevice`] for this worker and trigger an endpoint
    /// sync. Even if the worker queue is temporarily full, `latest_matched` and `endpoints_dirty`
    /// guarantee the worker picks up the updated endpoints before its next session operation.
    pub(super) fn update_matched(&self, matched: Arc<MatchedDevice>) {
        {
            let mut slot = self
                .latest_matched
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            *slot = matched;
        }
        self.endpoints_dirty.store(true, Ordering::Release);
        drop(self.tx.try_send(DeviceCmd::UpdateEndpoints));
    }
}

pub(super) fn spawn_device_worker<D: AudioDeviceDriver + 'static>(
    driver: Arc<D>,
    matched: Arc<MatchedDevice>,
    writer_tx: mpsc::Sender<OutboundFrame>,
) -> DeviceWorkerHandle {
    let (tx, rx) = mpsc::channel(DEVICE_QUEUE_CAPACITY);
    let latest_matched = Arc::new(RwLock::new(matched));
    let endpoints_dirty = Arc::new(AtomicBool::new(false));
    let join = tokio::spawn(run_device_worker(
        driver,
        Arc::clone(&latest_matched),
        Arc::clone(&endpoints_dirty),
        rx,
        writer_tx,
    ));
    DeviceWorkerHandle {
        tx,
        latest_matched,
        endpoints_dirty,
        join,
    }
}

struct FallbackPermit(Arc<AtomicUsize>);

impl Drop for FallbackPermit {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

fn build_reliable_event_sink(writer_tx: mpsc::Sender<OutboundFrame>) -> EventSink {
    let runtime = Handle::current();
    let pending_fallbacks = Arc::new(AtomicUsize::new(0));
    EventSink::new(
        move |event| match writer_tx.try_send(OutboundFrame::Event(event)) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(frame)) => {
                let prev = pending_fallbacks.fetch_add(1, Ordering::AcqRel);
                if prev >= MAX_PENDING_EVENT_FALLBACKS {
                    pending_fallbacks.fetch_sub(1, Ordering::AcqRel);
                    eprintln!(
                        "open-audioctl-driver-runtime: stdout writer saturated; dropping rpc event"
                    );
                    return;
                }
                let tx = writer_tx.clone();
                let permit = FallbackPermit(Arc::clone(&pending_fallbacks));
                runtime.spawn(async move {
                let _permit = permit;
                if let Err(err) = tx.send(frame).await {
                    eprintln!(
                        "open-audioctl-driver-runtime: stdout writer closed while delivering rpc event: {err}"
                    );
                }
            });
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                eprintln!(
                    "open-audioctl-driver-runtime: stdout writer closed while delivering rpc event"
                );
            }
        },
    )
}

fn read_latest_matched(shared: &RwLock<Arc<MatchedDevice>>) -> Arc<MatchedDevice> {
    Arc::clone(&shared.read().unwrap_or_else(PoisonError::into_inner))
}

async fn sync_endpoints_if_dirty(
    session: &mut dyn AudioDeviceSession,
    latest_matched: &RwLock<Arc<MatchedDevice>>,
    endpoints_dirty: &AtomicBool,
) {
    if !endpoints_dirty.swap(false, Ordering::AcqRel) {
        return;
    }
    let current = read_latest_matched(latest_matched);
    match timeout(UPDATE_ENDPOINTS_TIMEOUT, session.update_endpoints(&current)).await {
        Ok(Ok(())) => {}
        Ok(Err(err)) => {
            eprintln!(
                "open-audioctl-driver-runtime: update_endpoints failed for {}: {err}",
                current.binding.descriptor.id
            );
        }
        Err(_) => {
            eprintln!(
                "open-audioctl-driver-runtime: update_endpoints timed out after {}s for {}",
                UPDATE_ENDPOINTS_TIMEOUT.as_secs(),
                current.binding.descriptor.id
            );
        }
    }
}

async fn close_session_bounded(mut session: Box<dyn AudioDeviceSession>) {
    let dev_id = session.descriptor().id.clone();
    if timeout(CLOSE_SESSION_TIMEOUT, session.close())
        .await
        .is_err()
    {
        eprintln!(
            "open-audioctl-driver-runtime: session close timed out after {}s for {dev_id}",
            CLOSE_SESSION_TIMEOUT.as_secs()
        );
    }
}

async fn run_device_worker<D: AudioDeviceDriver + 'static>(
    driver: Arc<D>,
    latest_matched: Arc<RwLock<Arc<MatchedDevice>>>,
    endpoints_dirty: Arc<AtomicBool>,
    mut rx: mpsc::Receiver<DeviceCmd>,
    writer_tx: mpsc::Sender<OutboundFrame>,
) {
    let events = build_reliable_event_sink(writer_tx.clone());
    let mut session: Option<Box<dyn AudioDeviceSession>> = None;

    while let Some(cmd) = rx.recv().await {
        match cmd {
            DeviceCmd::UpdateEndpoints => {
                if let Some(active) = session.as_mut() {
                    sync_endpoints_if_dirty(active.as_mut(), &latest_matched, &endpoints_dirty)
                        .await;
                } else {
                    endpoints_dirty.store(false, Ordering::Release);
                    let current = read_latest_matched(&latest_matched);
                    if current.binding.background {
                        match driver.open_session(&current, events.clone()).await {
                            Ok(opened) => session = Some(opened),
                            Err(err) => eprintln!(
                                "open-audioctl-driver-runtime: background open_session failed for {}: {err}",
                                current.binding.descriptor.id
                            ),
                        }
                    }
                }
            }
            DeviceCmd::CloseSession { id, guard } => {
                if let Some(active) = session.take() {
                    close_session_bounded(active).await;
                }
                let resp = encode_ok_response(id, &CloseSessionResult { closed: true });
                send_worker_response(&writer_tx, resp, guard).await;
            }
            DeviceCmd::Request { id, call, guard } => {
                if session.is_none() {
                    endpoints_dirty.store(false, Ordering::Release);
                    let current = read_latest_matched(&latest_matched);
                    match driver.open_session(&current, events.clone()).await {
                        Ok(opened) => session = Some(opened),
                        Err(err) => {
                            let resp = error_response(id, err);
                            send_worker_response(&writer_tx, resp, guard).await;
                            continue;
                        }
                    }
                } else if let Some(active) = session.as_mut() {
                    sync_endpoints_if_dirty(active.as_mut(), &latest_matched, &endpoints_dirty)
                        .await;
                }

                let resp = if let Some(active) = session.as_mut() {
                    execute_session_call(active.as_mut(), id, call).await
                } else {
                    RpcResponse::err(
                        id,
                        ContractErrorCode::InternalError,
                        "device session failed to initialize",
                    )
                };

                send_worker_response(&writer_tx, resp, guard).await;
            }
        }
    }

    if let Some(active) = session.take() {
        close_session_bounded(active).await;
    }
}

async fn send_worker_response(
    writer_tx: &mpsc::Sender<OutboundFrame>,
    response: RpcResponse,
    guard: InFlightGuard,
) {
    if let Err(err) = writer_tx
        .send(OutboundFrame::Response {
            response,
            guard: Some(guard),
        })
        .await
    {
        eprintln!(
            "open-audioctl-driver-runtime: stdout writer closed before sending response: {err}"
        );
    }
}

async fn execute_session_call(
    session: &mut dyn AudioDeviceSession,
    id: NonZeroU64,
    call: RpcCall,
) -> RpcResponse {
    match call {
        RpcCall::GetOverview(params) => {
            let locale = Locale::parse(&params.locale);
            match session.read_overview(&locale).await {
                Ok(snapshot) => match validate::validate_device_snapshot(&snapshot) {
                    Ok(()) => encode_ok_response(id, &snapshot),
                    Err(violations) => RpcResponse::err(
                        id,
                        ContractErrorCode::InternalError,
                        format!(
                            "driver produced invalid overview snapshot: {}",
                            violations.join("; ")
                        ),
                    ),
                },
                Err(err) => error_response(id, err),
            }
        }
        RpcCall::ReadMetrics(params) => {
            let locale = Locale::parse(&params.locale);
            match session.read_metrics(&locale).await {
                Ok(metrics) => match validate::validate_metrics(&metrics) {
                    Ok(()) => encode_ok_response(id, &ReadMetricsResult { metrics }),
                    Err(violations) => RpcResponse::err(
                        id,
                        ContractErrorCode::InternalError,
                        format!("driver produced invalid metrics: {}", violations.join("; ")),
                    ),
                },
                Err(err) => error_response(id, err),
            }
        }
        RpcCall::ReadSection(params) => {
            let locale = Locale::parse(&params.locale);
            match session.read_section(&params.section_id, &locale).await {
                Ok(snapshot) => match validate::validate_section_snapshot(&snapshot) {
                    Ok(()) => encode_ok_response(id, &snapshot),
                    Err(violations) => RpcResponse::err(
                        id,
                        ContractErrorCode::InternalError,
                        format!(
                            "driver produced invalid section snapshot: {}",
                            violations.join("; ")
                        ),
                    ),
                },
                Err(err) => error_response(id, err),
            }
        }
        RpcCall::SetControl(params) => {
            let locale = Locale::parse(&params.locale);
            match session
                .set_control(&params.control_id, params.value, params.confirmed, &locale)
                .await
            {
                Ok(snapshot) => match validate::validate_snapshot(&snapshot) {
                    Ok(()) => encode_ok_response(id, &snapshot),
                    Err(violations) => RpcResponse::err(
                        id,
                        ContractErrorCode::InternalError,
                        format!(
                            "driver produced invalid snapshot after set_control: {}",
                            violations.join("; ")
                        ),
                    ),
                },
                Err(err) => error_response(id, err),
            }
        }
        RpcCall::InvokeAction(params) => {
            let locale = Locale::parse(&params.locale);
            match session
                .invoke_action(&params.action_id, params.args, params.confirmed, &locale)
                .await
            {
                Ok(snapshot) => match validate::validate_snapshot(&snapshot) {
                    Ok(()) => encode_ok_response(id, &snapshot),
                    Err(violations) => RpcResponse::err(
                        id,
                        ContractErrorCode::InternalError,
                        format!(
                            "driver produced invalid snapshot after invoke_action: {}",
                            violations.join("; ")
                        ),
                    ),
                },
                Err(err) => error_response(id, err),
            }
        }
        _ => RpcResponse::err(
            id,
            ContractErrorCode::InternalError,
            "unexpected non-device rpc call routed to worker",
        ),
    }
}

pub(super) fn encode_ok_response<T: serde::Serialize>(id: NonZeroU64, payload: &T) -> RpcResponse {
    match serde_json::to_value(payload) {
        Ok(val) => RpcResponse::ok(id, val),
        Err(err) => RpcResponse::err(
            id,
            ContractErrorCode::InternalError,
            format!("failed to serialize rpc response: {err}"),
        ),
    }
}

pub(super) fn error_response(id: NonZeroU64, err: ContractError) -> RpcResponse {
    RpcResponse::err(id, err.code, non_empty_message(err.message, "driver error"))
}

pub(super) fn non_empty_message(msg: String, fallback: &'static str) -> String {
    if msg.trim().is_empty() {
        fallback.to_owned()
    } else {
        msg
    }
}
