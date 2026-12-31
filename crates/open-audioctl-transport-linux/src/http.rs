//! HTTPS client adapter backed by `reqwest` with streaming cancellation, limits, and redaction.

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use futures_util::StreamExt;
pub use open_audioctl_transport::proxy::OPEN_AUDIOCTL_PROXY_ENV;
use open_audioctl_transport::proxy::{
    PROXY_ENV_KEYS, parse_proxy_url as parse_transport_proxy_url,
    redact_proxy_url as redact_transport_proxy_url,
};
use open_audioctl_transport::{
    BoxFuture, HttpClient, HttpMethod, HttpProgressCallback, HttpRedirectPolicy, HttpRequest,
    HttpResponse, TransportError, redact_url_userinfo,
};
use reqwest::header::{HeaderName, HeaderValue};
use reqwest::redirect::Policy;

const HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(12);
const HTTP_DEFAULT_TIMEOUT: Duration = Duration::from_mins(5);
const HTTP_MAX_REDIRECTS: usize = 6;
const MAX_PREALLOC_BYTES: usize = 4 * 1024 * 1024;
const DEFAULT_MAX_BODY_BYTES: u64 = 256 * 1024 * 1024;
const CANCEL_POLL_INTERVAL: Duration = Duration::from_millis(200);
const MAX_CACHED_CLIENTS: usize = 8;

/// Resolve an explicit proxy or the first non-empty proxy environment variable.
#[must_use]
pub fn resolve_configured_proxy(explicit: Option<&str>) -> Option<String> {
    resolve_proxy_with(explicit, |key| std::env::var(key).ok())
}

fn resolve_proxy_with(
    explicit: Option<&str>,
    mut read_env: impl FnMut(&str) -> Option<String>,
) -> Option<String> {
    explicit
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .or_else(|| {
            PROXY_ENV_KEYS.into_iter().find_map(|key| {
                let value = read_env(key)?;
                let trimmed = value.trim();
                (!trimmed.is_empty()).then(|| trimmed.to_owned())
            })
        })
}

/// Validate a proxy URL and return the trimmed input.
///
/// # Errors
///
/// Returns [`TransportError::Protocol`] for a malformed URL, unsupported scheme,
/// missing host, internal whitespace, or control characters.
pub fn validate_proxy_url(raw: &str) -> Result<String, TransportError> {
    let parsed = parse_transport_proxy_url(raw)?;
    reqwest::Url::parse(parsed.raw)
        .map_err(|_| TransportError::Protocol("invalid proxy URL".to_owned()))?;
    Ok(parsed.raw.to_owned())
}

fn parse_proxy_url(raw: &str) -> Result<reqwest::Url, TransportError> {
    let parsed = parse_transport_proxy_url(raw)?;
    reqwest::Url::parse(parsed.raw)
        .map_err(|_| TransportError::Protocol("invalid proxy URL".to_owned()))
}

fn redact_proxy_url(proxy: &str) -> String {
    parse_proxy_url(proxy).map_or_else(
        |_| "[redacted]".to_owned(),
        |_| redact_transport_proxy_url(proxy),
    )
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct ClientCacheKey {
    follow_redirects: bool,
    proxy: Option<String>,
}

impl fmt::Debug for ClientCacheKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientCacheKey")
            .field("follow_redirects", &self.follow_redirects)
            .field("proxy", &self.proxy.as_deref().map(redact_proxy_url))
            .finish()
    }
}

/// Linux [`HttpClient`] implementation powered by `reqwest`.
///
/// Reuses pooled `reqwest::Client` instances across requests, supports `GET` and `HEAD`, bounded
/// redirects (`6`) or no redirects, optional proxies, responsive cancellation via [`AtomicBool`],
/// response size limits (default 256 MiB when `max_bytes` is `None`), and streaming progress
/// callbacks while redacting URL userinfo and sensitive header values from diagnostics.
#[derive(Clone)]
pub struct LinuxHttpClient {
    connect_timeout: Duration,
    default_timeout: Duration,
    default_proxy: Option<String>,
    clients: Arc<Mutex<HashMap<ClientCacheKey, reqwest::Client>>>,
}

impl fmt::Debug for LinuxHttpClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let clients = self.clients.lock().unwrap_or_else(PoisonError::into_inner);
        f.debug_struct("LinuxHttpClient")
            .field("connect_timeout", &self.connect_timeout)
            .field("default_timeout", &self.default_timeout)
            .field(
                "default_proxy",
                &self.default_proxy.as_deref().map(redact_proxy_url),
            )
            .field("client_keys", &clients.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl Default for LinuxHttpClient {
    fn default() -> Self {
        Self::new()
    }
}

impl LinuxHttpClient {
    /// Create a client with environment proxy defaults and 12 s connect and 300 s transfer timeouts.
    #[must_use]
    pub fn new() -> Self {
        Self::from_env()
    }

    /// Create a client using the proxy selected by [`resolve_configured_proxy`].
    #[must_use]
    pub fn from_env() -> Self {
        Self {
            connect_timeout: HTTP_CONNECT_TIMEOUT,
            default_timeout: HTTP_DEFAULT_TIMEOUT,
            default_proxy: resolve_configured_proxy(None),
            clients: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Set the fallback for requests without an explicit proxy. `None` clears the fallback.
    #[must_use]
    pub fn with_default_proxy(mut self, proxy: Option<String>) -> Self {
        self.default_proxy = proxy;
        self
    }

    /// Override the TCP/TLS connect timeout.
    #[must_use]
    pub fn with_connect_timeout(mut self, connect_timeout: Duration) -> Self {
        self.connect_timeout = connect_timeout;
        self.clients = Arc::new(Mutex::new(HashMap::new()));
        self
    }

    /// Override the fallback request timeout used when [`HttpRequest::timeout`] is `None`.
    #[must_use]
    pub const fn with_default_timeout(mut self, default_timeout: Duration) -> Self {
        self.default_timeout = default_timeout;
        self
    }

    fn get_or_build_client(
        &self,
        request: &HttpRequest,
    ) -> Result<reqwest::Client, TransportError> {
        let key = ClientCacheKey {
            follow_redirects: !matches!(request.redirect, HttpRedirectPolicy::None),
            proxy: request
                .proxy
                .as_deref()
                .or(self.default_proxy.as_deref())
                .map(str::to_owned),
        };
        {
            let guard = self.clients.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(existing) = guard.get(&key) {
                return Ok(existing.clone());
            }
        }

        let built = build_client(
            self.connect_timeout,
            key.follow_redirects,
            key.proxy.as_deref(),
        )?;
        let mut guard = self.clients.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.len() >= MAX_CACHED_CLIENTS && !guard.contains_key(&key) {
            guard.clear();
        }
        Ok(guard.entry(key).or_insert(built).clone())
    }
}

fn check_cancelled(cancel: Option<&AtomicBool>) -> Result<(), TransportError> {
    if cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
        return Err(TransportError::Cancelled(
            "http request cancelled".to_owned(),
        ));
    }
    Ok(())
}

async fn race_with_cancel<T>(
    fut: impl Future<Output = T>,
    cancel: Option<&AtomicBool>,
) -> Result<T, TransportError> {
    let Some(flag) = cancel else {
        return Ok(fut.await);
    };
    check_cancelled(Some(flag))?;
    tokio::pin!(fut);
    let mut tick = tokio::time::interval(CANCEL_POLL_INTERVAL);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Consume the immediate tick so polling starts after CANCEL_POLL_INTERVAL.
    tick.tick().await;
    loop {
        tokio::select! {
            biased;
            res = &mut fut => return Ok(res),
            _ = tick.tick() => {
                check_cancelled(Some(flag))?;
            }
        }
    }
}

fn map_reqwest_error(context: &str, url: &str, err: reqwest::Error) -> TransportError {
    let safe_url = redact_url_userinfo(url);
    let is_timeout = err.is_timeout();
    let sanitized = err.without_url();
    if is_timeout {
        TransportError::Timeout(format!("{context} timed out for {safe_url}"))
    } else {
        TransportError::Io(format!("{context} failed for {safe_url}: {sanitized}"))
    }
}

fn build_client(
    connect_timeout: Duration,
    follow_redirects: bool,
    proxy_url: Option<&str>,
) -> Result<reqwest::Client, TransportError> {
    let redirect = if follow_redirects {
        Policy::limited(HTTP_MAX_REDIRECTS)
    } else {
        Policy::none()
    };

    let mut builder = reqwest::Client::builder()
        .connect_timeout(connect_timeout)
        .redirect(redirect)
        .no_proxy();

    if let Some(proxy_url) = proxy_url {
        let proxy = reqwest::Proxy::all(parse_proxy_url(proxy_url)?)
            .map_err(|_| TransportError::Protocol("invalid proxy URL".to_owned()))?;
        builder = builder.proxy(proxy);
    }

    builder.build().map_err(|err| {
        TransportError::Io(format!("http client init failed: {}", err.without_url()))
    })
}

impl HttpClient for LinuxHttpClient {
    fn send<'a>(
        &'a self,
        request: &'a HttpRequest,
        cancel: Option<&'a AtomicBool>,
        on_progress: Option<HttpProgressCallback>,
    ) -> BoxFuture<'a, Result<HttpResponse, TransportError>> {
        Box::pin(async move {
            check_cancelled(cancel)?;

            let client = self.get_or_build_client(request)?;

            let mut req_builder = match request.method {
                HttpMethod::Get => client.get(&request.url),
                HttpMethod::Head => client.head(&request.url),
                _ => {
                    return Err(TransportError::Protocol(
                        "unsupported http method".to_owned(),
                    ));
                }
            }
            .timeout(request.timeout.unwrap_or(self.default_timeout));

            for (name, value) in &request.headers {
                let header_name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| {
                    TransportError::Protocol(format!("invalid http header name {name}"))
                })?;
                let header_value = HeaderValue::from_str(value).map_err(|_| {
                    TransportError::Protocol(format!("invalid http header value for {name}"))
                })?;
                req_builder = req_builder.header(header_name, header_value);
            }

            let resp = race_with_cancel(req_builder.send(), cancel)
                .await?
                .map_err(|err| map_reqwest_error("http request", &request.url, err))?;

            check_cancelled(cancel)?;

            let status = resp.status().as_u16();
            let headers = resp
                .headers()
                .iter()
                .filter_map(|(k, v)| {
                    v.to_str()
                        .ok()
                        .map(|val| (k.as_str().to_ascii_lowercase(), val.to_owned()))
                })
                .collect();

            let effective_limit = request.max_bytes.unwrap_or(DEFAULT_MAX_BODY_BYTES);
            let total = resp.content_length();
            if let Some(content_len) = total
                && content_len > effective_limit
            {
                return Err(TransportError::Protocol(format!(
                    "response exceeds max_bytes limit ({content_len} > {effective_limit})"
                )));
            }

            if request.method == HttpMethod::Head {
                return Ok(HttpResponse {
                    status,
                    headers,
                    body: Vec::new(),
                });
            }

            let initial_cap = total
                .and_then(|n| usize::try_from(n).ok())
                .map_or(16 * 1024, |n| n.min(MAX_PREALLOC_BYTES));
            let mut body = Vec::with_capacity(initial_cap);
            let mut stream = resp.bytes_stream();

            while let Some(chunk_res) = race_with_cancel(stream.next(), cancel).await? {
                check_cancelled(cancel)?;
                let chunk =
                    chunk_res.map_err(|err| map_reqwest_error("http stream", &request.url, err))?;
                let next_len = u64::try_from(body.len())
                    .unwrap_or(u64::MAX)
                    .saturating_add(u64::try_from(chunk.len()).unwrap_or(u64::MAX));
                if next_len > effective_limit {
                    return Err(TransportError::Protocol(format!(
                        "response exceeds max_bytes limit ({next_len} > {effective_limit})"
                    )));
                }
                body.extend_from_slice(&chunk);
                if let Some(cb) = on_progress.as_ref() {
                    cb(u64::try_from(body.len()).unwrap_or(u64::MAX), total);
                }
            }

            Ok(HttpResponse {
                status,
                headers,
                body,
            })
        })
    }
}

/// Split an `https://host[:port]/path` URL into `(host, port, path)`.
///
/// Supports IPv4, hostnames, and bracketed IPv6 literals (`https://[::1]/x`,
/// `https://[::1]:8443/x`).
///
/// # Errors
///
/// Returns [`TransportError::Protocol`] if the URL is not HTTPS, lacks a host, or has an invalid
/// port number or malformed IPv6 literal.
pub fn parse_https_url(url: &str) -> Result<(String, u16, String), TransportError> {
    let safe_url = redact_url_userinfo(url);
    let rest = url
        .strip_prefix("https://")
        .ok_or_else(|| TransportError::Protocol(format!("non-https url rejected: {safe_url}")))?;
    let (authority, path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, "/"),
    };
    let host_port = authority.rsplit_once('@').map_or(authority, |(_, hp)| hp);
    if host_port.is_empty() {
        return Err(TransportError::Protocol("url missing host".to_owned()));
    }
    let (host, port) = if let Some(rest_bracket) = host_port.strip_prefix('[') {
        let Some((ipv6_host, after_bracket)) = rest_bracket.split_once(']') else {
            return Err(TransportError::Protocol(format!(
                "unterminated ipv6 literal in {safe_url}"
            )));
        };
        if ipv6_host.is_empty() {
            return Err(TransportError::Protocol("url missing host".to_owned()));
        }
        let port = if after_bracket.is_empty() {
            443
        } else if let Some(port_str) = after_bracket.strip_prefix(':') {
            port_str
                .parse::<u16>()
                .map_err(|_| TransportError::Protocol(format!("invalid port in {safe_url}")))?
        } else {
            return Err(TransportError::Protocol(format!(
                "invalid authority in {safe_url}"
            )));
        };
        (format!("[{ipv6_host}]"), port)
    } else {
        match host_port.rsplit_once(':') {
            Some((h, p)) => (
                h.to_owned(),
                p.parse::<u16>()
                    .map_err(|_| TransportError::Protocol(format!("invalid port in {safe_url}")))?,
            ),
            None => (host_port.to_owned(), 443),
        }
    };
    if host.is_empty() {
        return Err(TransportError::Protocol("url missing host".to_owned()));
    }
    Ok((host, port, path.to_owned()))
}

/// Compute lowercase 8-character hex IEEE 802.3 `CRC-32`.
#[must_use]
pub fn crc32_hex(data: &[u8]) -> String {
    let mut crc: u32 = 0xFFFF_FFFF;
    for &byte in data {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    format!("{:08x}", !crc)
}

/// Encode bytes as a lowercase hexadecimal string.
#[must_use]
pub fn hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(char::from(HEX[usize::from(b >> 4)]));
        out.push(char::from(HEX[usize::from(b & 0x0f)]));
    }
    out
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use open_audioctl_transport::{HttpClient, HttpRequest, TransportError};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::{
        LinuxHttpClient, OPEN_AUDIOCTL_PROXY_ENV, crc32_hex, hex_lower, parse_https_url,
        resolve_proxy_with, validate_proxy_url,
    };

    #[test]
    fn validates_supported_proxy_urls() {
        for scheme in ["http", "https", "socks5", "socks5h", "SOCKS5H"] {
            let url = format!("{scheme}://proxy.test:8080");
            assert_eq!(
                validate_proxy_url(&format!(" {url} ")).expect("valid URL"),
                url
            );
            let client = LinuxHttpClient::new().with_default_proxy(Some(url));
            client
                .get_or_build_client(&HttpRequest::get("https://example.test/"))
                .expect("supported proxy");
        }
        for invalid in [
            "",
            "ftp://proxy.test",
            "http://",
            "http:///path",
            "socks5h:///path",
            "http://proxy .test",
            "http://proxy\t.test",
            "http://proxy.test\u{7f}",
        ] {
            assert!(matches!(
                validate_proxy_url(invalid),
                Err(TransportError::Protocol(_))
            ));
        }
    }

    #[test]
    fn client_debug_redacts_default_proxy_credentials() {
        let user = "fixture-account";
        let credential = "fixture-credential";
        let client = LinuxHttpClient::new().with_default_proxy(Some(format!(
            "socks5h://{user}:{credential}@proxy.test:1080"
        )));
        let debug = format!("{client:?}");
        assert!(debug.contains("[redacted]@proxy.test"));
        assert!(!debug.contains(user));
        assert!(!debug.contains(credential));
    }

    #[test]
    fn proxy_resolution_prefers_explicit_then_highest_priority_non_empty_env() {
        let environment = [
            (OPEN_AUDIOCTL_PROXY_ENV, " http://preferred.test "),
            ("HTTPS_PROXY", "http://https-upper.test"),
            ("https_proxy", "http://https-lower.test"),
            ("ALL_PROXY", "http://all-upper.test"),
            ("all_proxy", "http://all-lower.test"),
        ];
        let read = |key: &str| {
            environment
                .iter()
                .find(|(name, _)| *name == key)
                .map(|(_, value)| (*value).to_owned())
        };
        assert_eq!(
            resolve_proxy_with(Some(" http://explicit.test "), read).as_deref(),
            Some("http://explicit.test")
        );
        for (index, (_, expected)) in environment.iter().enumerate() {
            let resolved = resolve_proxy_with(Some("  "), |key| {
                environment
                    .iter()
                    .enumerate()
                    .find(|(_, (name, _))| *name == key)
                    .map(|(position, (_, value))| {
                        if position < index { " " } else { value }.to_owned()
                    })
            });
            assert_eq!(resolved.as_deref(), Some(expected.trim()));
        }
        assert_eq!(resolve_proxy_with(None, |_| None), None);
    }

    #[test]
    fn explicit_request_proxy_overrides_invalid_default() {
        let credential = "fixture-credential";
        let client = LinuxHttpClient::new()
            .with_default_proxy(Some(format!("ftp://user:{credential}@proxy.test")));
        let mut request = HttpRequest::get("https://example.test/");
        let error = client
            .get_or_build_client(&request)
            .expect_err("unsupported default proxy");
        assert!(matches!(error, TransportError::Protocol(_)));
        assert!(!error.to_string().contains(credential));

        request.proxy = Some("socks5h://proxy.test:1080".to_owned());
        client
            .get_or_build_client(&request)
            .expect("valid override");
    }

    #[test]
    fn client_debug_redacts_cached_proxy_credentials() {
        let client = LinuxHttpClient::new().with_default_proxy(None);
        let mut request = HttpRequest::get("https://example.test/");
        request.proxy = Some("http://fixture-user:fixture-password@proxy.test:8080".to_owned());
        client.get_or_build_client(&request).expect("valid proxy");

        let debug = format!("{client:?}");
        assert!(!debug.contains("fixture-user"));
        assert!(debug.contains("[redacted]@proxy.test"));
        assert!(!debug.contains("fixture-password"));
    }

    #[test]
    fn parses_https_url_and_rejects_http() {
        assert_eq!(
            parse_https_url("https://example.test/pinfo/model/").expect("valid https url"),
            ("example.test".to_owned(), 443, "/pinfo/model/".to_owned())
        );
        assert_eq!(
            parse_https_url("https://example.test:8443/fw.bin").expect("valid custom port"),
            ("example.test".to_owned(), 8443, "/fw.bin".to_owned())
        );
        assert_eq!(
            parse_https_url("https://[::1]/x").expect("valid ipv6 without port"),
            ("[::1]".to_owned(), 443, "/x".to_owned())
        );
        assert_eq!(
            parse_https_url("https://[::1]:8443/x").expect("valid ipv6 with port"),
            ("[::1]".to_owned(), 8443, "/x".to_owned())
        );
        assert_eq!(
            parse_https_url("https://[::1]").expect("valid ipv6 without path"),
            ("[::1]".to_owned(), 443, "/".to_owned())
        );
        assert!(parse_https_url("https://[::1/x").is_err());
        assert!(parse_https_url("https://[]/x").is_err());
        assert!(parse_https_url("https://[::1]extra/x").is_err());
        assert!(parse_https_url("http://example.test/pinfo/model/").is_err());

        let err = parse_https_url("http://user:topsecret@example.test/a")
            .expect_err("non-https rejected");
        assert!(!err.to_string().contains("topsecret"));
    }

    #[test]
    fn computes_ieee_crc32_and_hex() {
        assert_eq!(crc32_hex(b"123456789"), "cbf43926");
        assert_eq!(hex_lower(&[0x00, 0xab, 0xff]), "00abff");
    }

    #[tokio::test]
    async fn honors_pre_cancelled_flag_without_network() {
        let client = LinuxHttpClient::new().with_default_proxy(None);
        let req = HttpRequest::get("https://127.0.0.1:1/never-called");
        let cancelled = AtomicBool::new(true);
        let err = client
            .send(&req, Some(&cancelled), None)
            .await
            .expect_err("cancelled request must fail");
        assert!(matches!(err, TransportError::Cancelled(_)));
    }

    #[tokio::test]
    async fn streams_body_reports_progress_and_enforces_max_bytes() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback");
        let addr = listener.local_addr().expect("local addr");

        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut sock, _) = listener.accept().await.expect("accept");
                let mut req_buf = [0_u8; 512];
                drop(sock.read(&mut req_buf).await);
                let response =
                    b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\nConnection: close\r\n\r\n0123456789";
                sock.write_all(response).await.expect("write response");
            }
        });

        let client = LinuxHttpClient::new().with_default_proxy(None);
        let url = format!("http://{addr}/payload.bin");

        let progress_events = Arc::new(Mutex::new(Vec::<(u64, Option<u64>)>::new()));
        let progress_clone = Arc::clone(&progress_events);
        let cb = Arc::new(move |done: u64, total: Option<u64>| {
            if let Ok(mut guard) = progress_clone.lock() {
                guard.push((done, total));
            }
        });

        let cancel = AtomicBool::new(false);
        let resp = client
            .send(&HttpRequest::get(&url), Some(&cancel), Some(cb))
            .await
            .expect("download succeeds");
        assert_eq!(resp.status, 200);
        assert_eq!(resp.body, b"0123456789");
        assert!(
            progress_events
                .lock()
                .expect("lock progress")
                .last()
                .is_some_and(|&(done, total)| done == 10 && total == Some(10))
        );

        let mut capped = HttpRequest::get(&url);
        capped.max_bytes = Some(5);
        let err = client
            .send(&capped, Some(&cancel), None)
            .await
            .expect_err("response over max_bytes must fail");
        assert!(matches!(err, TransportError::Protocol(_)));
        assert!(!cancel.load(Ordering::Relaxed));

        server.await.expect("server join");
    }

    #[tokio::test]
    async fn head_no_redirect_returns_302_location_header() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback");
        let addr = listener.local_addr().expect("local addr");

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("accept");
            let mut req_buf = [0_u8; 512];
            drop(sock.read(&mut req_buf).await);
            let response = b"HTTP/1.1 302 Found\r\nLocation: https://cdn.example.test/fw.bin\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
            sock.write_all(response).await.expect("write redirect");
        });

        let client = LinuxHttpClient::new().with_default_proxy(None);
        let req = HttpRequest::head_no_redirect(format!("http://{addr}/latest"));
        let resp = client.get(&req).await.expect("head succeeds");
        assert_eq!(resp.status, 302);
        assert_eq!(
            resp.header("location"),
            Some("https://cdn.example.test/fw.bin")
        );
        assert_eq!(resp.body, Vec::<u8>::new());

        server.await.expect("server join");
    }

    #[tokio::test]
    async fn cancellation_interrupts_stalled_download_stream() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback");
        let addr = listener.local_addr().expect("local addr");

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("accept");
            let mut req_buf = [0_u8; 512];
            drop(sock.read(&mut req_buf).await);
            // Send headers claiming 1024 bytes, then stall the body indefinitely.
            let headers = b"HTTP/1.1 200 OK\r\nContent-Length: 1024\r\n\r\npartial";
            sock.write_all(headers).await.expect("write headers");
            tokio::time::sleep(Duration::from_secs(30)).await;
        });

        let client = LinuxHttpClient::new().with_default_proxy(None);
        let cancel = Arc::new(AtomicBool::new(false));
        let cancel_trigger = Arc::clone(&cancel);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            cancel_trigger.store(true, Ordering::Relaxed);
        });

        let req = HttpRequest::get(format!("http://{addr}/stalled.bin"));
        let res = tokio::time::timeout(
            Duration::from_secs(2),
            client.send(&req, Some(cancel.as_ref()), None),
        )
        .await
        .expect("cancel must interrupt stalled stream well within 2s");
        assert!(matches!(res, Err(TransportError::Cancelled(_))));

        server.abort();
    }
}
