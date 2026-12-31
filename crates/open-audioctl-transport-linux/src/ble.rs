//! Bluetooth Low Energy GATT transport adapter backed by `BlueZ` over `zbus`.

use std::collections::HashMap;
use std::pin::Pin;
use std::time::Duration;

use open_audioctl_transport::{BleGattTransport, BleWriteMode, BoxFuture, TransportError};
use tokio::time::{Instant, sleep, timeout_at};
use zbus::export::futures_core::Stream;
use zbus::zvariant::{OwnedObjectPath, OwnedValue, Value as ZValue};
use zbus::{Connection, MatchRule, Message, MessageStream, Proxy};

const BLE_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const BLE_GATT_RESOLVE_TIMEOUT: Duration = Duration::from_secs(4);
const BLE_OP_TIMEOUT: Duration = Duration::from_secs(5);
const BLE_RESOLVE_POLL_INTERVAL: Duration = Duration::from_millis(120);
const NOTIFY_QUEUE_CAPACITY: usize = 64;

/// Raw `org.freedesktop.DBus.ObjectManager.GetManagedObjects` dictionary returned by `BlueZ`.
pub type ManagedObjects = HashMap<OwnedObjectPath, HashMap<String, HashMap<String, OwnedValue>>>;

/// Discovered `BlueZ` device path, GATT link readiness, and characteristic object paths.
#[derive(Debug, Clone, Default)]
pub struct DiscoveredGattDevice {
    /// `BlueZ` device object path (e.g. `/org/bluez/hci0/dev_AA_BB_CC_DD_EE_FF`).
    pub device_path: Option<String>,
    /// Advertised/cached Bluetooth UUIDs on `org.bluez.Device1`.
    pub device_uuids: Vec<String>,
    /// Matched write characteristic object path when queried via [`parse_managed_objects`].
    pub write_path: Option<String>,
    /// Matched notify characteristic object path when queried via [`parse_managed_objects`].
    pub notify_path: Option<String>,
    /// All discovered `org.bluez.GattCharacteristic1` paths keyed by lowercase UUID string.
    pub char_paths: HashMap<String, String>,
    /// `org.bluez.Device1.ServicesResolved` flag.
    pub services_resolved: bool,
    /// Optional `org.bluez.Bearer.LE1.Connected` flag on newer `BlueZ` versions.
    pub le_connected: Option<bool>,
}

impl DiscoveredGattDevice {
    /// Whether the BLE link and GATT services are live (not stale cached `BlueZ` objects
    /// while `Bearer.LE1` is disconnected).
    #[must_use]
    pub const fn is_link_ready(&self) -> bool {
        self.services_resolved && !matches!(self.le_connected, Some(false))
    }

    /// Whether both write and notify GATT characteristics exist and the BLE link/services are live.
    #[must_use]
    pub const fn gatt_ready(&self) -> bool {
        self.write_path.is_some() && self.notify_path.is_some() && self.is_link_ready()
    }

    /// Look up a discovered GATT characteristic object path by UUID (case-insensitive).
    #[must_use]
    pub fn char_path(&self, uuid: &str) -> Option<&str> {
        self.char_paths
            .get(&uuid.to_ascii_lowercase())
            .map(String::as_str)
    }
}

/// Convert a Bluetooth MAC address (`AA:BB:CC:DD:EE:FF`) into its `BlueZ` object path suffix
/// (`dev_AA_BB_CC_DD_EE_FF`).
#[must_use]
pub fn device_path_suffix(address: &str) -> String {
    format!("dev_{}", address.to_ascii_uppercase().replace(':', "_"))
}

/// Parse `org.bluez` managed objects into a [`DiscoveredGattDevice`], collecting all GATT
/// characteristics under `address` and optionally populating `write_path` and `notify_path`.
#[must_use]
pub fn parse_managed_objects(
    objects: &ManagedObjects,
    address: &str,
    write_uuid: &str,
    notify_uuid: &str,
) -> DiscoveredGattDevice {
    let suffix = device_path_suffix(address);
    let mut result = DiscoveredGattDevice::default();

    for (path, ifaces) in objects {
        let p = path.as_str();
        if p.ends_with(&suffix)
            && let Some(dev) = ifaces.get("org.bluez.Device1")
        {
            result.device_path = Some(p.to_owned());
            if let Some(uuids_val) = dev.get("UUIDs")
                && let Ok(uuids) = Vec::<String>::try_from(uuids_val.clone())
            {
                result.device_uuids = uuids;
            }
            if let Some(resolved_val) = dev.get("ServicesResolved")
                && let Ok(resolved) = bool::try_from(resolved_val)
            {
                result.services_resolved = resolved;
            }
            if let Some(le) = ifaces.get("org.bluez.Bearer.LE1")
                && let Some(connected_val) = le.get("Connected")
                && let Ok(connected) = bool::try_from(connected_val)
            {
                result.le_connected = Some(connected);
            }
        }
        if !p.contains(&suffix) {
            continue;
        }
        if let Some(props) = ifaces.get("org.bluez.GattCharacteristic1")
            && let Some(uuid_val) = props.get("UUID")
            && let Ok(uuid) = <&str>::try_from(uuid_val)
        {
            result
                .char_paths
                .insert(uuid.to_ascii_lowercase(), p.to_owned());
            if !write_uuid.is_empty() && uuid.eq_ignore_ascii_case(write_uuid) {
                result.write_path = Some(p.to_owned());
            } else if !notify_uuid.is_empty() && uuid.eq_ignore_ascii_case(notify_uuid) {
                result.notify_path = Some(p.to_owned());
            }
        }
    }

    result
}

/// Fetch `org.bluez` managed objects and find a device's path, advertised UUIDs, and matching
/// write/notify GATT characteristic object paths.
///
/// # Errors
///
/// Returns [`TransportError::Io`] if the `BlueZ` `ObjectManager` D-Bus call fails.
pub async fn discover_gatt_chars(
    conn: &Connection,
    address: &str,
    write_uuid: &str,
    notify_uuid: &str,
) -> Result<DiscoveredGattDevice, TransportError> {
    let proxy = Proxy::new(conn, "org.bluez", "/", "org.freedesktop.DBus.ObjectManager")
        .await
        .map_err(|err| TransportError::Io(format!("bluez objectmanager error: {err}")))?;
    let objects: ManagedObjects = proxy
        .call("GetManagedObjects", &())
        .await
        .map_err(|err| TransportError::Io(format!("bluez getmanagedobjects error: {err}")))?;

    Ok(parse_managed_objects(
        &objects,
        address,
        write_uuid,
        notify_uuid,
    ))
}

/// Subscribe to `PropertiesChanged` signals on a `BlueZ` GATT characteristic path.
///
/// # Errors
///
/// Returns [`TransportError::Io`] if the D-Bus match rule or stream subscription fails.
pub async fn subscribe_notify_stream(
    conn: &Connection,
    notify_path: &str,
    queue_capacity: usize,
) -> Result<MessageStream, TransportError> {
    let rule = MatchRule::builder()
        .msg_type(zbus::message::Type::Signal)
        .interface("org.freedesktop.DBus.Properties")
        .and_then(|b| b.member("PropertiesChanged"))
        .and_then(|b| b.path(notify_path))
        .map_err(|err| TransportError::Io(format!("ble signal match rule error: {err}")))?
        .build();
    MessageStream::for_match_rule(rule, conn, Some(queue_capacity))
        .await
        .map_err(|err| TransportError::Io(format!("ble signal subscribe error: {err}")))
}

/// Call `StartNotify` on a GATT characteristic proxy, ignoring benign already-active errors.
///
/// # Errors
///
/// Returns [`TransportError::Timeout`] on deadline expiry or [`TransportError::Io`] on
/// non-idempotent D-Bus failures.
pub async fn start_notify_idempotent(
    notify_proxy: &Proxy<'_>,
    deadline: Instant,
) -> Result<(), TransportError> {
    let start_res: Result<(), _> = timeout_at(deadline, notify_proxy.call("StartNotify", &()))
        .await
        .map_err(|_| TransportError::Timeout("ble startnotify timed out".to_owned()))?;
    if let Err(err) = start_res {
        let msg = err.to_string();
        if !msg.contains("Already notifying") && !msg.contains("InProgress") {
            return Err(TransportError::Io(format!("ble startnotify failed: {msg}")));
        }
    }
    Ok(())
}

/// Extract raw notification bytes from an `org.bluez.GattCharacteristic1` `PropertiesChanged`
/// signal.
#[must_use]
pub fn extract_notify_bytes(msg: &Message) -> Option<Vec<u8>> {
    let body = msg.body();
    let (iface, changed, _invalidated): (String, HashMap<String, OwnedValue>, Vec<String>) =
        body.deserialize().ok()?;
    if iface != "org.bluez.GattCharacteristic1" {
        return None;
    }
    let val = changed.get("Value")?;
    match &**val {
        ZValue::Array(arr) => Some(
            arr.iter()
                .filter_map(|item| u8::try_from(item).ok())
                .collect(),
        ),
        _ => None,
    }
}

/// Poll the next D-Bus message from a `zbus::MessageStream`.
pub async fn next_dbus_message(stream: &mut MessageStream) -> Option<zbus::Result<Message>> {
    std::future::poll_fn(|cx| Pin::new(&mut *stream).poll_next(cx)).await
}

/// Linux `BlueZ` [`BleGattTransport`] communicating over the system D-Bus.
pub struct LinuxBleGattTransport {
    conn: Connection,
    address: String,
    char_paths: HashMap<String, String>,
    proxies: HashMap<String, Proxy<'static>>,
    notify_streams: HashMap<String, MessageStream>,
}

impl std::fmt::Debug for LinuxBleGattTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LinuxBleGattTransport")
            .field("address", &self.address)
            .field("char_count", &self.char_paths.len())
            .field("subscribed_count", &self.notify_streams.len())
            .finish_non_exhaustive()
    }
}

impl LinuxBleGattTransport {
    /// Connect to `address` on the system D-Bus (`org.bluez`) and resolve all requested
    /// characteristic UUIDs.
    ///
    /// If `BlueZ` reports `Bearer.LE1.Connected == false` or unresolved GATT services, this
    /// constructor attempts an LE bearer connect once and waits briefly for service resolution.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError::NotFound`] if the device or any requested characteristic is
    /// absent, [`TransportError::Timeout`] if D-Bus discovery times out, or [`TransportError::Io`]
    /// on system D-Bus errors.
    pub async fn connect(address: &str, char_uuids: &[&str]) -> Result<Self, TransportError> {
        let deadline = Instant::now() + BLE_CONNECT_TIMEOUT;
        let conn = timeout_at(deadline, Connection::system())
            .await
            .map_err(|_| TransportError::Timeout("bluez system bus connect timed out".to_owned()))?
            .map_err(|err| TransportError::Io(format!("bluez system bus error: {err}")))?;
        Self::connect_on(conn, address, char_uuids).await
    }

    /// Connect using an existing `zbus::Connection` to `org.bluez`.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError::NotFound`], [`TransportError::Timeout`], or [`TransportError::Io`].
    pub async fn connect_on(
        conn: Connection,
        address: &str,
        char_uuids: &[&str],
    ) -> Result<Self, TransportError> {
        let deadline = Instant::now() + BLE_CONNECT_TIMEOUT;
        let discovered = resolve_gatt_device(&conn, address, char_uuids, deadline).await?;

        let mut proxies = HashMap::with_capacity(char_uuids.len());
        for &raw_uuid in char_uuids {
            let key = raw_uuid.to_ascii_lowercase();
            let path = discovered.char_paths.get(&key).ok_or_else(|| {
                TransportError::NotFound(format!(
                    "gatt characteristic {raw_uuid} unavailable on {address}"
                ))
            })?;
            let proxy = build_char_proxy(&conn, path).await?;
            proxies.insert(key, proxy);
        }

        Ok(Self {
            conn,
            address: address.to_owned(),
            char_paths: discovered.char_paths,
            proxies,
            notify_streams: HashMap::new(),
        })
    }

    /// Stop all active `BlueZ` notifications best-effort before dropping the transport.
    pub async fn stop_all_notifications(&mut self) {
        let keys: Vec<String> = self.notify_streams.keys().cloned().collect();
        self.notify_streams.clear();
        for key in keys {
            if let Some(proxy) = self.proxies.get(&key) {
                // Best-effort cleanup during teardown; ignore transport errors or timeouts.
                drop(
                    timeout_at(
                        Instant::now() + Duration::from_secs(2),
                        proxy.call::<_, _, ()>("StopNotify", &()),
                    )
                    .await,
                );
            }
        }
    }

    async fn get_or_build_proxy(
        &mut self,
        char_uuid: &str,
    ) -> Result<Proxy<'static>, TransportError> {
        let key = char_uuid.to_ascii_lowercase();
        if let Some(proxy) = self.proxies.get(&key) {
            return Ok(proxy.clone());
        }
        let path = self.char_paths.get(&key).ok_or_else(|| {
            TransportError::NotFound(format!(
                "gatt characteristic {char_uuid} unavailable on {}",
                self.address
            ))
        })?;
        let proxy = build_char_proxy(&self.conn, path).await?;
        self.proxies.insert(key, proxy.clone());
        Ok(proxy)
    }
}

async fn build_char_proxy(conn: &Connection, path: &str) -> Result<Proxy<'static>, TransportError> {
    Proxy::new_owned(
        conn.clone(),
        "org.bluez",
        path.to_owned(),
        "org.bluez.GattCharacteristic1",
    )
    .await
    .map_err(|err| TransportError::Io(format!("ble gatt proxy error: {err}")))
}

fn has_all_chars(discovered: &DiscoveredGattDevice, char_uuids: &[&str]) -> bool {
    char_uuids
        .iter()
        .all(|uuid| discovered.char_path(uuid).is_some())
}

async fn resolve_gatt_device(
    conn: &Connection,
    address: &str,
    char_uuids: &[&str],
    overall_deadline: Instant,
) -> Result<DiscoveredGattDevice, TransportError> {
    let initial = timeout_at(overall_deadline, discover_gatt_chars(conn, address, "", ""))
        .await
        .map_err(|_| TransportError::Timeout("bluez gatt discovery timed out".to_owned()))??;
    if initial.device_path.is_none() {
        return Err(TransportError::NotFound(format!(
            "bluetooth device {address} not found in bluez"
        )));
    }
    if initial.is_link_ready() && has_all_chars(&initial, char_uuids) {
        return Ok(initial);
    }

    let resolve_deadline = (Instant::now() + BLE_GATT_RESOLVE_TIMEOUT).min(overall_deadline);
    let mut connect_err: Option<String> = None;

    if !matches!(initial.le_connected, Some(true))
        && let Some(dev_path) = initial.device_path.as_deref()
        && let Ok(le_proxy) = Proxy::new(conn, "org.bluez", dev_path, "org.bluez.Bearer.LE1").await
    {
        match timeout_at(resolve_deadline, le_proxy.call::<_, _, ()>("Connect", &())).await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                let msg = err.to_string();
                if !msg.contains("AlreadyConnected") && !msg.contains("InProgress") {
                    connect_err = Some(msg);
                }
            }
            Err(_) => {
                connect_err = Some("bearer.le1 connect timed out".to_owned());
            }
        }
    }

    loop {
        let found = timeout_at(overall_deadline, discover_gatt_chars(conn, address, "", ""))
            .await
            .map_err(|_| TransportError::Timeout("bluez gatt discovery timed out".to_owned()))??;
        if found.is_link_ready() && has_all_chars(&found, char_uuids) {
            return Ok(found);
        }
        if Instant::now() >= resolve_deadline {
            return match connect_err {
                Some(err) => Err(TransportError::Io(format!(
                    "ble le1 connect failed on {address}: {err}"
                ))),
                None => Err(TransportError::NotFound(format!(
                    "ble gatt characteristics unavailable on {address} (le_connected={:?}, services_resolved={})",
                    found.le_connected, found.services_resolved
                ))),
            };
        }
        sleep(BLE_RESOLVE_POLL_INTERVAL).await;
    }
}

impl BleGattTransport for LinuxBleGattTransport {
    fn subscribe<'a>(
        &'a mut self,
        char_uuid: &'a str,
    ) -> BoxFuture<'a, Result<(), TransportError>> {
        Box::pin(async move {
            let key = char_uuid.to_ascii_lowercase();
            let path = self.char_paths.get(&key).cloned().ok_or_else(|| {
                TransportError::NotFound(format!(
                    "gatt characteristic {char_uuid} unavailable on {}",
                    self.address
                ))
            })?;

            // Subscribe to PropertiesChanged BEFORE calling StartNotify so early notifications
            // arriving before or immediately after the first write are never dropped.
            if !self.notify_streams.contains_key(&key) {
                let stream =
                    subscribe_notify_stream(&self.conn, &path, NOTIFY_QUEUE_CAPACITY).await?;
                self.notify_streams.insert(key.clone(), stream);
            }

            let proxy = self.get_or_build_proxy(char_uuid).await?;
            start_notify_idempotent(&proxy, Instant::now() + BLE_OP_TIMEOUT).await
        })
    }

    fn read_char<'a>(
        &'a mut self,
        char_uuid: &'a str,
    ) -> BoxFuture<'a, Result<Vec<u8>, TransportError>> {
        Box::pin(async move {
            let proxy = self.get_or_build_proxy(char_uuid).await?;
            let opts: HashMap<&str, ZValue<'_>> = HashMap::new();
            let deadline = Instant::now() + BLE_OP_TIMEOUT;
            timeout_at(deadline, proxy.call::<_, _, Vec<u8>>("ReadValue", &(opts,)))
                .await
                .map_err(|_| TransportError::Timeout(format!("ble read timed out on {char_uuid}")))?
                .map_err(|err| TransportError::Io(format!("ble read failed on {char_uuid}: {err}")))
        })
    }

    fn write_char<'a>(
        &'a mut self,
        char_uuid: &'a str,
        data: &'a [u8],
        mode: BleWriteMode,
    ) -> BoxFuture<'a, Result<(), TransportError>> {
        Box::pin(async move {
            let proxy = self.get_or_build_proxy(char_uuid).await?;
            let mut opts: HashMap<&str, ZValue<'_>> = HashMap::new();
            let write_type = match mode {
                BleWriteMode::WithResponse => "request",
                BleWriteMode::WithoutResponse => "command",
            };
            opts.insert("type", ZValue::from(write_type));
            let deadline = Instant::now() + BLE_OP_TIMEOUT;
            timeout_at(
                deadline,
                proxy.call::<_, _, ()>("WriteValue", &(data, opts)),
            )
            .await
            .map_err(|_| TransportError::Timeout(format!("ble write timed out on {char_uuid}")))?
            .map_err(|err| TransportError::Io(format!("ble write failed on {char_uuid}: {err}")))
        })
    }

    fn next_notification<'a>(
        &'a mut self,
        char_uuid: &'a str,
        wait_timeout: Duration,
    ) -> BoxFuture<'a, Result<Vec<u8>, TransportError>> {
        Box::pin(async move {
            let key = char_uuid.to_ascii_lowercase();
            let stream = self.notify_streams.get_mut(&key).ok_or_else(|| {
                TransportError::Protocol(format!(
                    "gatt characteristic {char_uuid} is not subscribed"
                ))
            })?;

            let deadline = Instant::now() + wait_timeout;
            loop {
                match timeout_at(deadline, next_dbus_message(stream)).await {
                    Ok(Some(Ok(msg))) => {
                        if let Some(bytes) = extract_notify_bytes(&msg) {
                            return Ok(bytes);
                        }
                    }
                    Ok(Some(Err(err))) => {
                        return Err(TransportError::Io(format!(
                            "ble notification stream error on {char_uuid}: {err}"
                        )));
                    }
                    Ok(None) => {
                        return Err(TransportError::Disconnected(format!(
                            "ble notification stream closed on {char_uuid}"
                        )));
                    }
                    Err(_) => {
                        return Err(TransportError::Timeout(format!(
                            "ble notification timed out on {char_uuid}"
                        )));
                    }
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEST_ADDR: &str = "AA:BB:CC:DD:EE:FF";
    const WRITE_UUID: &str = "52401524-f97c-7f90-0e7f-6c6f4e36db1c";
    const NOTIFY_UUID: &str = "52401525-f97c-7f90-0e7f-6c6f4e36db1c";

    fn build_objects(services_resolved: bool, le_connected: Option<bool>) -> ManagedObjects {
        let mut objects = ManagedObjects::new();

        let mut dev_props = HashMap::new();
        dev_props.insert(
            "ServicesResolved".to_owned(),
            OwnedValue::from(services_resolved),
        );
        let mut dev_ifaces = HashMap::new();
        dev_ifaces.insert("org.bluez.Device1".to_owned(), dev_props);
        if let Some(connected) = le_connected {
            let mut le_props = HashMap::new();
            le_props.insert("Connected".to_owned(), OwnedValue::from(connected));
            dev_ifaces.insert("org.bluez.Bearer.LE1".to_owned(), le_props);
        }
        objects.insert(
            OwnedObjectPath::try_from("/org/bluez/hci0/dev_AA_BB_CC_DD_EE_FF").expect("valid path"),
            dev_ifaces,
        );

        let mut write_props = HashMap::new();
        write_props.insert(
            "UUID".to_owned(),
            OwnedValue::try_from(ZValue::from(WRITE_UUID)).expect("valid uuid value"),
        );
        let mut write_ifaces = HashMap::new();
        write_ifaces.insert("org.bluez.GattCharacteristic1".to_owned(), write_props);
        objects.insert(
            OwnedObjectPath::try_from("/org/bluez/hci0/dev_AA_BB_CC_DD_EE_FF/service0240/char0241")
                .expect("valid write path"),
            write_ifaces,
        );

        let mut notify_props = HashMap::new();
        notify_props.insert(
            "UUID".to_owned(),
            OwnedValue::try_from(ZValue::from(NOTIFY_UUID)).expect("valid uuid value"),
        );
        let mut notify_ifaces = HashMap::new();
        notify_ifaces.insert("org.bluez.GattCharacteristic1".to_owned(), notify_props);
        objects.insert(
            OwnedObjectPath::try_from("/org/bluez/hci0/dev_AA_BB_CC_DD_EE_FF/service0240/char0243")
                .expect("valid notify path"),
            notify_ifaces,
        );

        objects
    }

    #[test]
    fn cached_gatt_chars_with_disconnected_le_bearer_are_not_ready() {
        let objects = build_objects(false, Some(false));
        let found = parse_managed_objects(&objects, TEST_ADDR, WRITE_UUID, NOTIFY_UUID);

        assert_eq!(
            found.device_path.as_deref(),
            Some("/org/bluez/hci0/dev_AA_BB_CC_DD_EE_FF")
        );
        assert!(found.write_path.is_some());
        assert!(found.notify_path.is_some());
        assert!(!found.services_resolved);
        assert_eq!(found.le_connected, Some(false));
        assert!(!found.gatt_ready());
    }

    #[test]
    fn connected_le_bearer_with_resolved_services_is_ready() {
        let objects = build_objects(true, Some(true));
        let found = parse_managed_objects(&objects, TEST_ADDR, WRITE_UUID, NOTIFY_UUID);
        assert!(found.gatt_ready());
        assert_eq!(
            found.char_path(&WRITE_UUID.to_ascii_uppercase()),
            Some("/org/bluez/hci0/dev_AA_BB_CC_DD_EE_FF/service0240/char0241")
        );

        // Still not ready while LE is connected but GATT services have not resolved yet.
        let resolving = parse_managed_objects(
            &build_objects(false, Some(true)),
            TEST_ADDR,
            WRITE_UUID,
            NOTIFY_UUID,
        );
        assert!(!resolving.gatt_ready());

        // Older BlueZ without Bearer.LE1 interface is ready once ServicesResolved is true.
        let legacy_bluez = parse_managed_objects(
            &build_objects(true, None),
            TEST_ADDR,
            WRITE_UUID,
            NOTIFY_UUID,
        );
        assert!(legacy_bluez.gatt_ready());
    }
}
