//! Async integration tests for `open-audioctl-driver-runtime`.

use std::collections::HashMap;
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine as _;
use open_audioctl_conformance::{
    validate_device_snapshot_json, validate_rpc_event_json, validate_rpc_response_json,
};
use open_audioctl_contract::{
    ActionInput, AssetData, AssetProvider, AudioDeviceDriver, AudioDeviceSession, BoxFuture,
    Confirmation, ContractError, ContractErrorCode, ControlValue, DeviceDescriptor, DeviceKind,
    DeviceSnapshot, DeviceVisual, DiscoveredDevice, DiscoveredTransport, EventSink, Locale,
    MatchedDevice, Metric, RpcEvent, RpcMethod, RpcResponse, RpcResult, SectionSnapshot, Snapshot,
};
use open_audioctl_driver_runtime::{
    ActiveJobTracker, DEFAULT_FIRMWARE_CHECK_TTL, FirmwareCheckCache, MAX_ASSET_BYTES,
    RuntimeError, serve_streams, serve_streams_with_tracker,
};
use open_audioctl_transport::Clock;
use open_audioctl_transport::mock::MockClock;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::Notify;

#[derive(Clone)]
struct FakeDriver {
    delays_ms: HashMap<String, u64>,
    fail_open: HashMap<String, ContractError>,
    gate: Option<Arc<Notify>>,
    assets: HashMap<String, AssetData>,
    closed_count: Arc<AtomicUsize>,
    emit_event_on_overview: bool,
}

impl FakeDriver {
    fn new() -> Self {
        Self {
            delays_ms: HashMap::new(),
            fail_open: HashMap::new(),
            gate: None,
            assets: HashMap::new(),
            closed_count: Arc::new(AtomicUsize::new(0)),
            emit_event_on_overview: false,
        }
    }
}

impl AssetProvider for FakeDriver {
    fn get_asset(&self, asset_id: &str) -> Option<AssetData> {
        self.assets.get(asset_id).cloned()
    }
}

impl AudioDeviceDriver for FakeDriver {
    fn driver_id(&self) -> &'static str {
        "fake"
    }

    fn probe(&self, candidate: &DiscoveredDevice) -> Option<DeviceDescriptor> {
        match &candidate.transport {
            DiscoveredTransport::UsbHid {
                address, vid, pid, ..
            } if *vid == 0x1234 && *pid == 0x5678 => Some(DeviceDescriptor {
                id: format!("fake-{}", candidate.endpoint_id),
                driver_id: "fake".to_owned(),
                kind: DeviceKind::Microphone,
                vendor: "fake".to_owned(),
                model: "mic-1".to_owned(),
                display_name: "Fake Mic".to_owned(),
                address: address.clone(),
                visual: DeviceVisual {
                    theme_icon: "audio-input-microphone".to_owned(),
                    asset_id: None,
                },
            }),
            _ => None,
        }
    }

    fn open_session<'a>(
        &'a self,
        device: &'a MatchedDevice,
        events: EventSink,
    ) -> BoxFuture<'a, Result<Box<dyn AudioDeviceSession>, ContractError>> {
        let dev_id = device.binding.descriptor.id.clone();
        let desc = device.binding.descriptor.clone();
        let fail = self.fail_open.get(&dev_id).cloned();
        let delay = self.delays_ms.get(&dev_id).copied().unwrap_or(0);
        let gate = self.gate.clone();
        let closed_count = Arc::clone(&self.closed_count);
        let emit_event = self.emit_event_on_overview;
        Box::pin(async move {
            if let Some(err) = fail {
                return Err(err);
            }
            Ok(Box::new(FakeSession {
                descriptor: desc,
                delay_ms: delay,
                gate,
                events,
                closed_count,
                emit_event_on_overview: emit_event,
            }) as Box<dyn AudioDeviceSession>)
        })
    }
}

struct FakeSession {
    descriptor: DeviceDescriptor,
    delay_ms: u64,
    gate: Option<Arc<Notify>>,
    events: EventSink,
    closed_count: Arc<AtomicUsize>,
    emit_event_on_overview: bool,
}

impl AudioDeviceSession for FakeSession {
    fn descriptor(&self) -> &DeviceDescriptor {
        &self.descriptor
    }

    fn read_overview<'a>(
        &'a mut self,
        locale: &'a Locale,
    ) -> BoxFuture<'a, Result<DeviceSnapshot, ContractError>> {
        let delay_ms = self.delay_ms;
        let gate = self.gate.clone();
        let desc = self.descriptor.clone();
        let loc_tag = locale.canonical_tag();
        let events = self.events.clone();
        let emit_event = self.emit_event_on_overview;
        Box::pin(async move {
            if let Some(notify) = gate {
                notify.notified().await;
            }
            if delay_ms > 0 {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }
            if emit_event {
                events.emit(RpcEvent::overview_changed(desc.id.clone()));
            }
            Ok(DeviceSnapshot::v1(loc_tag, desc))
        })
    }

    fn read_metrics<'a>(
        &'a mut self,
        _locale: &'a Locale,
    ) -> BoxFuture<'a, Result<Vec<Metric>, ContractError>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn read_section<'a>(
        &'a mut self,
        section_id: &'a str,
        locale: &'a Locale,
    ) -> BoxFuture<'a, Result<SectionSnapshot, ContractError>> {
        let dev_id = self.descriptor.id.clone();
        let sec_id = section_id.to_owned();
        let loc = locale.canonical_tag();
        Box::pin(async move { Ok(SectionSnapshot::v1(loc, dev_id, sec_id)) })
    }

    fn set_control<'a>(
        &'a mut self,
        control_id: &'a str,
        _value: ControlValue,
        _confirmation: Confirmation,
        _locale: &'a Locale,
    ) -> BoxFuture<'a, Result<Snapshot, ContractError>> {
        let id = control_id.to_owned();
        Box::pin(async move {
            Err(ContractError::new(
                ContractErrorCode::UnknownControl,
                format!("unknown control {id}"),
            ))
        })
    }

    fn invoke_action<'a>(
        &'a mut self,
        action_id: &'a str,
        _args: ActionInput,
        _confirmation: Confirmation,
        _locale: &'a Locale,
    ) -> BoxFuture<'a, Result<Snapshot, ContractError>> {
        let id = action_id.to_owned();
        Box::pin(async move {
            Err(ContractError::new(
                ContractErrorCode::UnknownControl,
                format!("unknown action {id}"),
            ))
        })
    }

    fn close(&mut self) -> BoxFuture<'_, ()> {
        let closed_count = Arc::clone(&self.closed_count);
        Box::pin(async move {
            closed_count.fetch_add(1, Ordering::AcqRel);
        })
    }
}

fn hid_candidate(endpoint_id: &str) -> DiscoveredDevice {
    DiscoveredDevice {
        endpoint_id: endpoint_id.to_owned(),
        transport: DiscoveredTransport::UsbHid {
            address: format!("usb:1234:5678:{endpoint_id}"),
            vid: 0x1234,
            pid: 0x5678,
            serial: Some(endpoint_id.to_owned()),
            sysfs_port: None,
            interface_number: Some(3),
            usage_pages: vec![0xff00],
            product: Some("Fake Mic".to_owned()),
            path: None,
        },
    }
}

async fn send_line(tx: &mut tokio::io::DuplexStream, value: &Value) {
    let encoded = serde_json::to_string(value).expect("serialize request");
    tx.write_all(encoded.as_bytes()).await.expect("write line");
    tx.write_all(b"\n").await.expect("write newline");
    tx.flush().await.expect("flush line");
}

async fn read_json_line(rx: &mut BufReader<tokio::io::DuplexStream>) -> Value {
    let mut line = String::new();
    let n = rx.read_line(&mut line).await.expect("read line");
    assert!(n > 0, "unexpected eof while waiting for response");
    serde_json::from_str(line.trim()).expect("valid json output")
}

#[tokio::test]
async fn real_pending_future_wakes_executor_and_responds() {
    let mut driver = FakeDriver::new();
    driver.delays_ms.insert("fake-ep-a".to_owned(), 40);
    driver.emit_event_on_overview = true;

    let (mut client_in, server_in) = tokio::io::duplex(64 * 1024);
    let (server_out, client_out) = tokio::io::duplex(64 * 1024);
    let mut client_out = BufReader::new(client_out);

    let server = tokio::spawn(serve_streams(driver, BufReader::new(server_in), server_out));

    send_line(
        &mut client_in,
        &json!({
            "rpcVersion": "1.0",
            "id": 1,
            "method": "probe",
            "params": {"candidates": [hid_candidate("ep-a")]}
        }),
    )
    .await;
    let probe_val = read_json_line(&mut client_out).await;
    assert!(validate_rpc_response_json(&probe_val).is_ok());

    send_line(
        &mut client_in,
        &json!({
            "rpcVersion": "1.0",
            "id": 2,
            "method": "get_overview",
            "params": {"deviceId": "fake-ep-a", "locale": "ru_RU.UTF-8"}
        }),
    )
    .await;

    // Receive the unsolicited overview_changed event and the delayed response.
    let mut saw_event = false;
    let resp_val = loop {
        let msg = read_json_line(&mut client_out).await;
        if msg.get("event").is_some() {
            assert!(validate_rpc_event_json(&msg).is_ok());
            saw_event = true;
            continue;
        }
        break msg;
    };
    assert!(saw_event, "expected unsolicited overview_changed event");
    assert!(validate_rpc_response_json(&resp_val).is_ok());
    let resp: RpcResponse = serde_json::from_value(resp_val).expect("decode response");
    assert_eq!(resp.id, NonZeroU64::new(2).unwrap());
    let snap_val = resp.result.expect("overview result");
    let snap = validate_device_snapshot_json(&snap_val).expect("valid snapshot");
    assert_eq!(snap.locale, "ru-RU");

    send_line(
        &mut client_in,
        &json!({"rpcVersion": "1.0", "id": 3, "method": "shutdown", "params": {}}),
    )
    .await;
    let bye = read_json_line(&mut client_out).await;
    let bye_resp: RpcResponse = serde_json::from_value(bye).expect("decode shutdown");
    assert!(matches!(
        bye_resp.into_result_for(RpcMethod::Shutdown),
        Ok(RpcResult::Shutdown(s)) if s.bye
    ));

    server.await.expect("server join").expect("clean shutdown");
}

#[tokio::test]
async fn delayed_device_a_does_not_block_device_b() {
    let mut driver = FakeDriver::new();
    driver.delays_ms.insert("fake-ep-a".to_owned(), 250);
    driver.delays_ms.insert("fake-ep-b".to_owned(), 0);

    let (mut client_in, server_in) = tokio::io::duplex(64 * 1024);
    let (server_out, client_out) = tokio::io::duplex(64 * 1024);
    let mut client_out = BufReader::new(client_out);

    let server = tokio::spawn(serve_streams(driver, BufReader::new(server_in), server_out));

    send_line(
        &mut client_in,
        &json!({
            "rpcVersion": "1.0",
            "id": 1,
            "method": "probe",
            "params": {"candidates": [hid_candidate("ep-a"), hid_candidate("ep-b")]}
        }),
    )
    .await;
    let _ = read_json_line(&mut client_out).await;

    // Issue slow request on device A, immediately followed by fast request on device B.
    send_line(
        &mut client_in,
        &json!({
            "rpcVersion": "1.0",
            "id": 10,
            "method": "get_overview",
            "params": {"deviceId": "fake-ep-a", "locale": "en"}
        }),
    )
    .await;
    send_line(
        &mut client_in,
        &json!({
            "rpcVersion": "1.0",
            "id": 11,
            "method": "get_overview",
            "params": {"deviceId": "fake-ep-b", "locale": "en"}
        }),
    )
    .await;

    // Device B (id=11) MUST arrive BEFORE Device A (id=10).
    let first: RpcResponse =
        serde_json::from_value(read_json_line(&mut client_out).await).expect("first resp");
    let second: RpcResponse =
        serde_json::from_value(read_json_line(&mut client_out).await).expect("second resp");

    assert_eq!(first.id, NonZeroU64::new(11).unwrap());
    assert_eq!(second.id, NonZeroU64::new(10).unwrap());

    drop(client_in);
    server.await.expect("server join").expect("clean eof");
}

#[tokio::test]
async fn open_session_error_is_propagated_verbatim() {
    let mut driver = FakeDriver::new();
    driver.fail_open.insert(
        "fake-ep-fail".to_owned(),
        ContractError::new(
            ContractErrorCode::TransportError,
            "hidraw permission denied for interface 3",
        ),
    );

    let (mut client_in, server_in) = tokio::io::duplex(64 * 1024);
    let (server_out, client_out) = tokio::io::duplex(64 * 1024);
    let mut client_out = BufReader::new(client_out);

    let server = tokio::spawn(serve_streams(driver, BufReader::new(server_in), server_out));

    send_line(
        &mut client_in,
        &json!({
            "rpcVersion": "1.0",
            "id": 1,
            "method": "probe",
            "params": {"candidates": [hid_candidate("ep-fail")]}
        }),
    )
    .await;
    let _ = read_json_line(&mut client_out).await;

    send_line(
        &mut client_in,
        &json!({
            "rpcVersion": "1.0",
            "id": 2,
            "method": "get_overview",
            "params": {"deviceId": "fake-ep-fail", "locale": "en"}
        }),
    )
    .await;
    let val = read_json_line(&mut client_out).await;
    assert!(validate_rpc_response_json(&val).is_ok());
    let resp: RpcResponse = serde_json::from_value(val).expect("decode resp");
    let err = resp.error.expect("expected error");
    assert_eq!(err.code, ContractErrorCode::TransportError);
    assert_eq!(err.message, "hidraw permission denied for interface 3");

    drop(client_in);
    server.await.expect("server join").expect("clean eof");
}

#[tokio::test]
async fn duplicate_in_flight_id_terminates_with_protocol_error() {
    let gate = Arc::new(Notify::new());
    let mut driver = FakeDriver::new();
    driver.gate = Some(Arc::clone(&gate));

    let (mut client_in, server_in) = tokio::io::duplex(64 * 1024);
    let (server_out, client_out) = tokio::io::duplex(64 * 1024);
    let mut client_out = BufReader::new(client_out);

    let server = tokio::spawn(serve_streams(driver, BufReader::new(server_in), server_out));

    send_line(
        &mut client_in,
        &json!({
            "rpcVersion": "1.0",
            "id": 1,
            "method": "probe",
            "params": {"candidates": [hid_candidate("ep-a")]}
        }),
    )
    .await;
    let _ = read_json_line(&mut client_out).await;

    // First id=7 stays blocked on `gate`; second id=7 must fatally terminate with Protocol.
    send_line(
        &mut client_in,
        &json!({
            "rpcVersion": "1.0",
            "id": 7,
            "method": "get_overview",
            "params": {"deviceId": "fake-ep-a", "locale": "en"}
        }),
    )
    .await;
    send_line(
        &mut client_in,
        &json!({
            "rpcVersion": "1.0",
            "id": 7,
            "method": "hello",
            "params": {}
        }),
    )
    .await;

    let res = server.await.expect("server join");
    assert!(
        matches!(&res, Err(RuntimeError::Protocol(m)) if m.contains("duplicate")),
        "expected duplicate in-flight RuntimeError::Protocol, got {res:?}"
    );
}

#[tokio::test]
async fn malformed_line_without_positive_id_terminates_with_protocol_error() {
    for bad_line in [
        "{not valid json\n",
        "{\"rpcVersion\":\"1.0\",\"id\":0,\"method\":\"hello\",\"params\":{}}\n",
        "{\"rpcVersion\":\"1.0\",\"method\":\"hello\",\"params\":{}}\n",
    ] {
        let driver = FakeDriver::new();
        let (mut client_in, server_in) = tokio::io::duplex(16 * 1024);
        let (server_out, _client_out) = tokio::io::duplex(16 * 1024);

        client_in
            .write_all(bad_line.as_bytes())
            .await
            .expect("write bad line");
        client_in.flush().await.expect("flush");
        drop(client_in);

        let res = serve_streams(driver, BufReader::new(server_in), server_out).await;
        assert!(
            matches!(res, Err(RuntimeError::Protocol(_))),
            "input {bad_line:?} expected RuntimeError::Protocol, got {res:?}"
        );
    }
}

#[tokio::test]
async fn recognized_id_with_invalid_params_or_bad_version_keeps_serving() {
    let driver = FakeDriver::new();
    let (mut client_in, server_in) = tokio::io::duplex(64 * 1024);
    let (server_out, client_out) = tokio::io::duplex(64 * 1024);
    let mut client_out = BufReader::new(client_out);

    let server = tokio::spawn(serve_streams(driver, BufReader::new(server_in), server_out));

    // Unsupported rpcVersion -> PROTOCOL_ERROR, channel stays open.
    send_line(
        &mut client_in,
        &json!({"rpcVersion": "2.0", "id": 1, "method": "hello", "params": {}}),
    )
    .await;
    let r1: RpcResponse =
        serde_json::from_value(read_json_line(&mut client_out).await).expect("r1");
    assert_eq!(
        r1.error.expect("err").code,
        ContractErrorCode::ProtocolError
    );

    // Valid id + rpcVersion 1.0, invalid params -> INVALID_ARGS, channel stays open.
    send_line(
        &mut client_in,
        &json!({"rpcVersion": "1.0", "id": 2, "method": "hello", "params": {"bogus": 1}}),
    )
    .await;
    let r2: RpcResponse =
        serde_json::from_value(read_json_line(&mut client_out).await).expect("r2");
    assert_eq!(r2.error.expect("err").code, ContractErrorCode::InvalidArgs);

    // Subsequent valid hello succeeds.
    send_line(
        &mut client_in,
        &json!({"rpcVersion": "1.0", "id": 3, "method": "hello", "params": {}}),
    )
    .await;
    let r3_val = read_json_line(&mut client_out).await;
    assert!(validate_rpc_response_json(&r3_val).is_ok());
    let r3: RpcResponse = serde_json::from_value(r3_val).expect("r3");
    assert!(matches!(
        r3.into_result_for(RpcMethod::Hello),
        Ok(RpcResult::Hello(h)) if h.driver_id == "fake"
    ));

    drop(client_in);
    server.await.expect("join").expect("clean eof");
}

#[tokio::test]
async fn get_asset_handles_valid_missing_and_oversized_payloads() {
    let mut driver = FakeDriver::new();
    let png_bytes = vec![0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a];
    driver.assets.insert(
        "mic-small".to_owned(),
        AssetData {
            mime_type: "image/png".to_owned(),
            bytes: png_bytes.clone(),
        },
    );
    driver.assets.insert(
        "mic-huge".to_owned(),
        AssetData {
            mime_type: "image/png".to_owned(),
            bytes: vec![0xaa; MAX_ASSET_BYTES + 1],
        },
    );

    let (mut client_in, server_in) = tokio::io::duplex(64 * 1024);
    let (server_out, client_out) = tokio::io::duplex(64 * 1024);
    let mut client_out = BufReader::new(client_out);

    let server = tokio::spawn(serve_streams(driver, BufReader::new(server_in), server_out));

    // Valid PNG asset
    send_line(
        &mut client_in,
        &json!({"rpcVersion": "1.0", "id": 1, "method": "get_asset", "params": {"assetId": "mic-small"}}),
    )
    .await;
    let ok_val = read_json_line(&mut client_out).await;
    assert!(validate_rpc_response_json(&ok_val).is_ok());
    let ok_resp: RpcResponse = serde_json::from_value(ok_val).expect("decode ok");
    match ok_resp.into_result_for(RpcMethod::GetAsset) {
        Ok(RpcResult::Asset(asset)) => {
            assert_eq!(asset.mime_type, "image/png");
            let decoded = base64::engine::general_purpose::STANDARD
                .decode(&asset.data)
                .expect("valid base64");
            assert_eq!(decoded, png_bytes);
        }
        other => panic!("expected valid GetAsset result, got {other:?}"),
    }

    // Missing asset -> INVALID_ARGS
    send_line(
        &mut client_in,
        &json!({"rpcVersion": "1.0", "id": 2, "method": "get_asset", "params": {"assetId": "missing"}}),
    )
    .await;
    let missing_resp: RpcResponse =
        serde_json::from_value(read_json_line(&mut client_out).await).expect("decode missing");
    assert_eq!(
        missing_resp.error.expect("error").code,
        ContractErrorCode::InvalidArgs
    );

    // Oversized asset (> 2 MiB) -> INTERNAL_ERROR
    send_line(
        &mut client_in,
        &json!({"rpcVersion": "1.0", "id": 3, "method": "get_asset", "params": {"assetId": "mic-huge"}}),
    )
    .await;
    let huge_resp: RpcResponse =
        serde_json::from_value(read_json_line(&mut client_out).await).expect("decode huge");
    assert_eq!(
        huge_resp.error.expect("error").code,
        ContractErrorCode::InternalError
    );

    drop(client_in);
    server.await.expect("join").expect("clean eof");
}

#[tokio::test]
async fn active_job_tracker_delays_eof_shutdown_until_job_finishes() {
    let driver = FakeDriver::new();
    let tracker = ActiveJobTracker::new();
    let guard = tracker.begin_for_device("fake-ep-a");

    let (mut client_in, server_in) = tokio::io::duplex(16 * 1024);
    let (server_out, _client_out) = tokio::io::duplex(16 * 1024);

    let server = tokio::spawn(serve_streams_with_tracker(
        driver,
        BufReader::new(server_in),
        server_out,
        tracker.clone(),
    ));

    // Close stdin immediately while firmware job is active.
    client_in.shutdown().await.expect("shutdown stdin");
    drop(client_in);

    // Server must still be running waiting for active job completion.
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert!(
        !server.is_finished(),
        "server exited while firmware job active"
    );

    drop(guard);
    tokio::time::timeout(Duration::from_secs(2), server)
        .await
        .expect("server exited promptly after job completed")
        .expect("server join")
        .expect("clean eof");
}

#[test]
fn firmware_check_cache_respects_six_hour_ttl_and_hardware_fingerprint() {
    let clock = MockClock::new();
    let cache: FirmwareCheckCache<String> = FirmwareCheckCache::new();
    assert_eq!(cache.ttl(), DEFAULT_FIRMWARE_CHECK_TTL);
    assert_eq!(cache.ttl(), Duration::from_hours(6));

    let t0 = clock.now();
    cache.insert("dev-1", "hw:v1.0.0:tws-lr", "v1.1.0".to_owned(), t0);

    // Valid hit before 6h with matching fingerprint.
    clock.advance(Duration::from_mins(359));
    assert_eq!(
        cache
            .get("dev-1", "hw:v1.0.0:tws-lr", clock.now())
            .as_deref(),
        Some("v1.1.0")
    );

    // Changed hardware composition (e.g. partner earbud disconnected or new FW) misses.
    assert_eq!(cache.get("dev-1", "hw:v1.0.0:single-l", clock.now()), None);

    // At exactly 6 hours, entry expires and is evicted.
    clock.advance(Duration::from_mins(1));
    assert_eq!(cache.get("dev-1", "hw:v1.0.0:tws-lr", clock.now()), None);
    assert!(cache.is_empty());

    // Explicit invalidation works for single device and all devices.
    let t1 = clock.now();
    cache.insert("dev-1", "fp1", "v2".to_owned(), t1);
    cache.insert("dev-2", "fp2", "v3".to_owned(), t1);
    assert!(cache.invalidate("dev-1"));
    assert_eq!(cache.get("dev-1", "fp1", t1), None);
    assert_eq!(cache.get("dev-2", "fp2", t1).as_deref(), Some("v3"));
    cache.invalidate_all();
    assert!(cache.is_empty());
}

struct BackgroundProbeDriver {
    opened_ids: Arc<Mutex<Vec<String>>>,
    bg_opened: Arc<Notify>,
    updated_endpoints: Arc<Mutex<Vec<Vec<String>>>>,
}

impl AssetProvider for BackgroundProbeDriver {
    fn get_asset(&self, _asset_id: &str) -> Option<AssetData> {
        None
    }
}

impl AudioDeviceDriver for BackgroundProbeDriver {
    fn driver_id(&self) -> &'static str {
        "bg-test"
    }

    fn probe(&self, _candidate: &DiscoveredDevice) -> Option<DeviceDescriptor> {
        None
    }

    fn probe_devices(
        &self,
        candidates: &[DiscoveredDevice],
    ) -> Vec<open_audioctl_contract::DeviceBinding> {
        candidates
            .iter()
            .map(|c| {
                let is_bg = c.endpoint_id.starts_with("bg-");
                open_audioctl_contract::DeviceBinding {
                    descriptor: DeviceDescriptor {
                        id: format!("dev-{}", c.endpoint_id),
                        driver_id: "bg-test".to_owned(),
                        kind: DeviceKind::Headset,
                        vendor: "test".to_owned(),
                        model: "m1".to_owned(),
                        display_name: "Test".to_owned(),
                        address: format!("usb:{}", c.endpoint_id),
                        visual: DeviceVisual {
                            theme_icon: "audio-headphones".to_owned(),
                            asset_id: None,
                        },
                    },
                    endpoint_ids: vec![c.endpoint_id.clone()],
                    background: is_bg,
                }
            })
            .collect()
    }

    fn open_session<'a>(
        &'a self,
        device: &'a MatchedDevice,
        _events: EventSink,
    ) -> BoxFuture<'a, Result<Box<dyn AudioDeviceSession>, ContractError>> {
        let id = device.binding.descriptor.id.clone();
        let desc = device.binding.descriptor.clone();
        let opened_ids = Arc::clone(&self.opened_ids);
        let bg_opened = Arc::clone(&self.bg_opened);
        let updated_endpoints = Arc::clone(&self.updated_endpoints);
        let is_bg = device.binding.background;
        Box::pin(async move {
            opened_ids.lock().expect("lock opened").push(id);
            if is_bg {
                bg_opened.notify_waiters();
            }
            Ok(Box::new(BackgroundTestSession {
                descriptor: desc,
                updated_endpoints,
            }) as Box<dyn AudioDeviceSession>)
        })
    }
}

struct BackgroundTestSession {
    descriptor: DeviceDescriptor,
    updated_endpoints: Arc<Mutex<Vec<Vec<String>>>>,
}

impl AudioDeviceSession for BackgroundTestSession {
    fn descriptor(&self) -> &DeviceDescriptor {
        &self.descriptor
    }

    fn read_overview<'a>(
        &'a mut self,
        locale: &'a Locale,
    ) -> BoxFuture<'a, Result<DeviceSnapshot, ContractError>> {
        let desc = self.descriptor.clone();
        let loc = locale.canonical_tag();
        Box::pin(async move { Ok(DeviceSnapshot::v1(loc, desc)) })
    }

    fn read_metrics<'a>(
        &'a mut self,
        _locale: &'a Locale,
    ) -> BoxFuture<'a, Result<Vec<Metric>, ContractError>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn read_section<'a>(
        &'a mut self,
        section_id: &'a str,
        locale: &'a Locale,
    ) -> BoxFuture<'a, Result<SectionSnapshot, ContractError>> {
        let dev_id = self.descriptor.id.clone();
        let sec = section_id.to_owned();
        let loc = locale.canonical_tag();
        Box::pin(async move { Ok(SectionSnapshot::v1(loc, dev_id, sec)) })
    }

    fn set_control<'a>(
        &'a mut self,
        control_id: &'a str,
        _value: ControlValue,
        _confirmation: Confirmation,
        _locale: &'a Locale,
    ) -> BoxFuture<'a, Result<Snapshot, ContractError>> {
        let id = control_id.to_owned();
        Box::pin(async move {
            Err(ContractError::new(
                ContractErrorCode::UnknownControl,
                format!("unknown control {id}"),
            ))
        })
    }

    fn invoke_action<'a>(
        &'a mut self,
        action_id: &'a str,
        _args: ActionInput,
        _confirmation: Confirmation,
        _locale: &'a Locale,
    ) -> BoxFuture<'a, Result<Snapshot, ContractError>> {
        let id = action_id.to_owned();
        Box::pin(async move {
            Err(ContractError::new(
                ContractErrorCode::UnknownControl,
                format!("unknown action {id}"),
            ))
        })
    }

    fn update_endpoints<'a>(
        &'a mut self,
        device: &'a MatchedDevice,
    ) -> BoxFuture<'a, Result<(), ContractError>> {
        let eps = device.binding.endpoint_ids.clone();
        let updated = Arc::clone(&self.updated_endpoints);
        Box::pin(async move {
            updated.lock().expect("lock updated").push(eps);
            Ok(())
        })
    }

    fn close(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

#[tokio::test]
async fn probe_reopens_closed_background_session() {
    let opened_ids = Arc::new(Mutex::new(Vec::new()));
    let bg_opened = Arc::new(Notify::new());
    let driver = BackgroundProbeDriver {
        opened_ids: Arc::clone(&opened_ids),
        bg_opened: Arc::clone(&bg_opened),
        updated_endpoints: Arc::new(Mutex::new(Vec::new())),
    };
    let (mut client_in, server_in) = tokio::io::duplex(16 * 1024);
    let (server_out, client_out) = tokio::io::duplex(16 * 1024);
    let mut client_out = BufReader::new(client_out);
    let server = tokio::spawn(serve_streams(driver, BufReader::new(server_in), server_out));

    for id in [1, 3] {
        let notified = bg_opened.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        send_line(
            &mut client_in,
            &json!({"rpcVersion": "1.0", "id": id, "method": "probe",
                "params": {"candidates": [hid_candidate("bg-1")]}}),
        )
        .await;
        assert_eq!(
            read_json_line(&mut client_out).await["result"]["devices"][0]["background"],
            true
        );
        tokio::time::timeout(Duration::from_secs(2), notified)
            .await
            .expect("probe must open the background session");

        if id == 1 {
            send_line(
                &mut client_in,
                &json!({"rpcVersion": "1.0", "id": 2, "method": "close_session",
                    "params": {"deviceId": "dev-bg-1"}}),
            )
            .await;
            assert_eq!(
                read_json_line(&mut client_out).await["result"]["closed"],
                true
            );
        }
    }

    assert_eq!(
        *opened_ids.lock().expect("lock opened"),
        ["dev-bg-1", "dev-bg-1"]
    );
    drop(client_in);
    server.await.expect("server join").expect("clean shutdown");
}

#[tokio::test]
async fn eight_pipelined_foreground_reads_open_session_once_and_reopen_after_close() {
    let opened_ids = Arc::new(Mutex::new(Vec::new()));
    let driver = BackgroundProbeDriver {
        opened_ids: Arc::clone(&opened_ids),
        bg_opened: Arc::new(Notify::new()),
        updated_endpoints: Arc::new(Mutex::new(Vec::new())),
    };
    let (mut client_in, server_in) = tokio::io::duplex(64 * 1024);
    let (server_out, client_out) = tokio::io::duplex(64 * 1024);
    let mut client_out = BufReader::new(client_out);
    let server = tokio::spawn(serve_streams(driver, BufReader::new(server_in), server_out));

    send_line(
        &mut client_in,
        &json!({
            "rpcVersion": "1.0",
            "id": 1,
            "method": "probe",
            "params": {"candidates": [hid_candidate("fg-1")]}
        }),
    )
    .await;
    let probe_resp = read_json_line(&mut client_out).await;
    assert!(
        !probe_resp["result"]["devices"][0]["background"]
            .as_bool()
            .unwrap_or(false)
    );
    assert_eq!(
        *opened_ids.lock().expect("lock opened"),
        Vec::<String>::new()
    );

    for req_id in 10..18 {
        send_line(
            &mut client_in,
            &json!({
                "rpcVersion": "1.0",
                "id": req_id,
                "method": "get_overview",
                "params": {"deviceId": "dev-fg-1", "locale": "en"}
            }),
        )
        .await;
    }

    let mut seen_ids = Vec::with_capacity(8);
    for _ in 0..8 {
        let resp_val = read_json_line(&mut client_out).await;
        assert!(validate_rpc_response_json(&resp_val).is_ok());
        assert_eq!(resp_val["result"]["device"]["id"], "dev-fg-1");
        seen_ids.push(resp_val["id"].as_u64().expect("numeric id"));
    }
    seen_ids.sort_unstable();
    assert_eq!(seen_ids, (10..18).collect::<Vec<_>>());
    assert_eq!(
        *opened_ids.lock().expect("lock opened"),
        vec!["dev-fg-1".to_owned()]
    );

    send_line(
        &mut client_in,
        &json!({
            "rpcVersion": "1.0",
            "id": 18,
            "method": "close_session",
            "params": {"deviceId": "dev-fg-1"}
        }),
    )
    .await;
    assert_eq!(
        read_json_line(&mut client_out).await["result"]["closed"],
        true
    );

    send_line(
        &mut client_in,
        &json!({
            "rpcVersion": "1.0",
            "id": 19,
            "method": "get_overview",
            "params": {"deviceId": "dev-fg-1", "locale": "en"}
        }),
    )
    .await;
    let reopened = read_json_line(&mut client_out).await;
    assert_eq!(reopened["id"], 19);
    assert_eq!(reopened["result"]["device"]["id"], "dev-fg-1");
    assert_eq!(
        *opened_ids.lock().expect("lock opened"),
        vec!["dev-fg-1".to_owned(), "dev-fg-1".to_owned()]
    );

    drop(client_in);
    server.await.expect("join").expect("clean eof");
}

#[tokio::test]
async fn probe_auto_opens_background_devices_and_not_foreground_devices() {
    let opened_ids = Arc::new(Mutex::new(Vec::new()));
    let bg_opened = Arc::new(Notify::new());
    let updated_endpoints = Arc::new(Mutex::new(Vec::new()));
    let driver = BackgroundProbeDriver {
        opened_ids: Arc::clone(&opened_ids),
        bg_opened: Arc::clone(&bg_opened),
        updated_endpoints,
    };

    let (mut client_in, server_in) = tokio::io::duplex(64 * 1024);
    let (server_out, client_out) = tokio::io::duplex(64 * 1024);
    let mut client_out = BufReader::new(client_out);

    let server = tokio::spawn(serve_streams(driver, BufReader::new(server_in), server_out));

    let notified = bg_opened.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();

    send_line(
        &mut client_in,
        &json!({
            "rpcVersion": "1.0",
            "id": 1,
            "method": "probe",
            "params": {"candidates": [hid_candidate("bg-1"), hid_candidate("fg-1")]}
        }),
    )
    .await;
    let probe_val = read_json_line(&mut client_out).await;
    assert!(validate_rpc_response_json(&probe_val).is_ok());

    tokio::time::timeout(Duration::from_secs(2), notified)
        .await
        .expect("background device must auto-open on probe");

    // Yield briefly to confirm foreground device is NOT opened.
    tokio::time::sleep(Duration::from_millis(30)).await;
    let opened = opened_ids.lock().expect("lock opened").clone();
    assert_eq!(opened, vec!["dev-bg-1".to_owned()]);

    send_line(
        &mut client_in,
        &json!({"rpcVersion": "1.0", "id": 2, "method": "shutdown", "params": {}}),
    )
    .await;
    let _ = read_json_line(&mut client_out).await;
    server.await.expect("server join").expect("clean shutdown");
}
