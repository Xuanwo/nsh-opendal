//! NSH capability-enforcing [`opendal::HttpTransport`] backed by `reqwest`.
//!
//! Every request and every redirect hop is checked against the VM's
//! [`nsh_core::access::Access`] and optional [`RefuseConnections`] callback
//! before reaching the network. Redirects are followed manually (up to 20
//! hops). `https` to non-`https` downgrades are refused; cross-origin hops
//! strip `Host` and all sensitive headers (values marked sensitive via
//! [`HeaderValue::is_sensitive`] plus standard cloud credential headers such as
//! provider security tokens); method downgrades from `POST` or `303` to `GET`
//! strip entity headers and the body.
//!
//! # Shared client and connection pool
//!
//! Transports created with [`NshHttpTransport::new`] clone one process-wide
//! [`reqwest::Client`], sharing its HTTP/1.1 keep-alive and HTTP/2 connection
//! pools across VMs. Each VM's [`Access`] and [`RefuseConnections`] stay on the
//! transport and are checked before every hop, but idle connections and TLS
//! session state are shared. This trades per-VM connection isolation for
//! fewer handshakes and pools; use [`NshHttpTransport::with_timeouts`] when a
//! transport needs a dedicated client with non-default timeouts. Defaults apply
//! per hop of the built-in client: a 30-second connect timeout, a 60-second
//! idle read timeout (waiting for response headers and between body reads,
//! resetting after each successful read), and no total deadline (large
//! streaming transfers may legitimately run for a long time). A configured
//! total timeout is a per-hop request deadline through that hop's response
//! body, not an aggregate across redirects or a streaming operation. Timeouts
//! for `HostSingleHop` transports belong to the host transport.
//!
//! # Host transport contract
//!
//! Named registrations use the built-in per-VM NSH HTTP client by default and
//! never inspect or delegate to an operator's base HTTP transport.
//! [`NshHttpTransport::with_host_transport`] is only for the explicit
//! `NamedTransport::HostSingleHop` opt-in, which preserves a trusted
//! host-configured [`HttpTransporter`] (for example proxy, mTLS, or a custom
//! transport) while still enforcing this VM's policy before every request and
//! redirect hop.
//!
//! The wrapped host transport must be trusted to perform exactly one hop per
//! fetch: it must return `3xx` redirect responses unchanged instead of
//! following them internally, and must not use OpenDAL's
//! [`opendal::HttpRedirect`] extension. The wrapper authorizes each URL,
//! strips headers, and replays each hop through the host transport when the
//! host returns `3xx`. If the host transport follows a redirect internally,
//! OpenDAL's default `reqwest` transport marks the response with
//! [`opendal::HttpRedirect`]; this transport never emits `HttpRedirect` and
//! refuses any response carrying one, but that refusal happens after the host
//! transport already fetched the response. It is fail-closed, not a way to
//! make an auto-following transport satisfy per-hop pre-request authorization.
//! Host transports must also avoid re-adding credentials across origins
//! through their own default headers or cookie state; the wrapper strips
//! credentials from the request headers it forwards.

use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use futures_util::TryStreamExt;
use http::header::{
    CONTENT_ENCODING, CONTENT_LANGUAGE, CONTENT_LENGTH, CONTENT_LOCATION, CONTENT_TYPE, HOST,
    LOCATION, TRANSFER_ENCODING,
};
use http::{HeaderMap, Method, Request, Response, StatusCode};
use nsh_core::access::{Access, is_same_origin};
use nsh_core::element::RefuseConnections;
use opendal::{
    Buffer, Error, ErrorKind, HttpBody, HttpRedirect, HttpTransport, HttpTransporter, HttpUri,
    Result,
};
use url::Url;

use crate::error::TransportError;

/// Maximum redirects followed per HTTP request (matching NSH's own `fetch`).
const MAX_REDIRECTS: usize = 20;
/// Default connect timeout for outbound storage requests.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
/// Default idle read timeout for outbound storage requests.
pub const DEFAULT_READ_TIMEOUT: Duration = Duration::from_secs(60);

/// Formats a URL for diagnostics using OpenDAL's [`HttpUri`] redaction, which
/// masks URL userinfo and recognized cloud signing query values while keeping
/// origin, path, and non-secret parameters useful.
fn redacted_url(url: &str) -> String {
    HttpUri::new(url).redacted_uri().to_owned()
}

/// Timeouts applied per hop when building a [`reqwest::Client`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransportTimeouts {
    /// Deadline for each connection attempt to a hop's origin.
    pub connect: Option<Duration>,
    /// Idle timeout waiting for response headers or the next body read; resets
    /// after each successful read.
    pub read: Option<Duration>,
    /// Optional total deadline for one hop's request from connect through the
    /// end of its response body; it does not span redirect hops or a stream.
    pub total: Option<Duration>,
}

impl Default for TransportTimeouts {
    fn default() -> Self {
        Self {
            connect: Some(DEFAULT_CONNECT_TIMEOUT),
            read: Some(DEFAULT_READ_TIMEOUT),
            total: None,
        }
    }
}

#[derive(Clone)]
enum Backend {
    SharedClient(reqwest::Client),
    Host(HttpTransporter),
}

/// An [`HttpTransport`] bound to a single NSH VM's network access policy.
#[derive(Clone)]
pub struct NshHttpTransport {
    backend: Backend,
    access: Arc<Access>,
    refuse_connections: Option<RefuseConnections>,
}

impl NshHttpTransport {
    /// Creates a transport enforcing `access` and `refuse_connections`.
    ///
    /// The underlying [`reqwest::Client`] is cloned from a process-wide shared
    /// client so connection pools are reused across VMs.
    pub fn new(access: Arc<Access>, refuse_connections: Option<RefuseConnections>) -> Result<Self> {
        Ok(Self {
            backend: Backend::SharedClient(shared_client()?),
            access,
            refuse_connections,
        })
    }

    /// Creates a transport with a dedicated [`reqwest::Client`] configured
    /// with `timeouts`.
    ///
    /// This client is not shared because reqwest applies timeouts per client.
    /// Timeouts apply per hop: `connect` and `total` bound one request (with
    /// `total` ending after that hop's response body), while `read` resets
    /// after each successful read and never spans the redirect chain.
    pub fn with_timeouts(
        access: Arc<Access>,
        refuse_connections: Option<RefuseConnections>,
        timeouts: TransportTimeouts,
    ) -> Result<Self> {
        Ok(Self {
            backend: Backend::SharedClient(build_client(timeouts)?),
            access,
            refuse_connections,
        })
    }

    /// Creates a transport that preserves and wraps a trusted host-supplied
    /// single-hop transport while enforcing this VM's network policy before
    /// every request and redirect hop.
    ///
    /// Only use this for the explicit `NamedTransport::HostSingleHop` opt-in.
    /// See the module documentation for the host transport contract: `host`
    /// must return `3xx` redirect responses unchanged instead of following
    /// them internally, and must not use [`opendal::HttpRedirect`]. Refusing
    /// an `HttpRedirect` response after `host` returns is fail-closed and does
    /// not turn an auto-following transport into a safe per-hop delegate.
    pub fn with_host_transport(
        host: HttpTransporter,
        access: Arc<Access>,
        refuse_connections: Option<RefuseConnections>,
    ) -> Self {
        Self {
            backend: Backend::Host(host),
            access,
            refuse_connections,
        }
    }

    /// Wraps this transport in an [`HttpTransporter`] suitable for
    /// [`opendal::OperationContext::with_http_transport`].
    pub fn into_transporter(self) -> HttpTransporter {
        HttpTransporter::new(self)
    }

    /// Validates `method` and `url` against NSH's network capabilities and
    /// host connection policy, returning the checked URL serialization.
    pub(crate) fn authorize(&self, method: &str, url: &str) -> Result<String> {
        let checked = self
            .access
            .http_url(method, url)
            .ok_or_else(|| {
                let resource = redacted_url(url);
                let message = format!(
                    "network request `{method} {resource}` is not granted by capabilities.network"
                );
                Error::new(ErrorKind::PermissionDenied, message.clone())
                    .with_context("method", method)
                    .with_context("url", &resource)
                    .set_source(TransportError::NetworkDenied { message, resource })
            })?
            .into_owned();

        if let Some(refuse) = &self.refuse_connections {
            // RefuseConnections is an error-only callback whose real NSH
            // implementation echoes its target in the rejection message. Give
            // it the redacted diagnostic URL; `checked` above/below remains the
            // raw URL used for actual authorization and dispatch.
            let diagnostic = redacted_url(&checked);
            let error = refuse(&diagnostic);
            let message = error.message().to_owned();
            return Err(Error::new(ErrorKind::PermissionDenied, message)
                .with_context("url", &diagnostic)
                .set_source(TransportError::ConnectionRefused { error }));
        }

        Ok(checked)
    }
}

impl HttpTransport for NshHttpTransport {
    #[cfg(not(target_arch = "wasm32"))]
    async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
        self.fetch_inner(req).await
    }

    #[cfg(target_arch = "wasm32")]
    async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
        self.fetch_inner(req).await
    }
}

impl NshHttpTransport {
    async fn fetch_inner(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
        let (parts, body) = req.into_parts();
        let mut method = parts.method;
        let mut current_url = parts.uri.to_string();
        let mut headers = parts.headers;
        let version = parts.version;
        let mut extensions = parts.extensions;
        // Never forward stale redirect reuse metadata to a delegated transport.
        extensions.remove::<HttpRedirect>();
        let mut body_bytes = body.to_bytes();
        drop(body);

        for hop in 0..=MAX_REDIRECTS {
            let checked_url = self.authorize(method.as_str(), &current_url)?;
            let resp = self
                .send_hop(
                    &method,
                    &checked_url,
                    version,
                    &headers,
                    &body_bytes,
                    &extensions,
                )
                .await?;

            let status = resp.status();
            if is_redirect(status) {
                let Some(location) = resp.headers().get(LOCATION).and_then(|v| v.to_str().ok())
                else {
                    return Ok(resp);
                };
                if hop == MAX_REDIRECTS {
                    return Err(Error::new(
                        ErrorKind::Unexpected,
                        format!("too many redirects (limit {MAX_REDIRECTS})"),
                    ));
                }

                let next_url = resolve_redirect(&checked_url, location)?;
                if !is_same_origin(&checked_url, &next_url) {
                    strip_sensitive_headers(&mut headers);
                }

                // Follow Fetch/RFC 9110 redirect method rules.
                match status {
                    StatusCode::SEE_OTHER if method != Method::HEAD => {
                        method = Method::GET;
                        body_bytes = bytes::Bytes::new();
                        strip_entity_headers(&mut headers);
                    }
                    StatusCode::MOVED_PERMANENTLY | StatusCode::FOUND if method == Method::POST => {
                        method = Method::GET;
                        body_bytes = bytes::Bytes::new();
                        strip_entity_headers(&mut headers);
                    }
                    _ => {}
                }

                current_url = next_url;
                continue;
            }

            return Ok(resp);
        }

        Err(Error::new(
            ErrorKind::Unexpected,
            format!("too many redirects (limit {MAX_REDIRECTS})"),
        ))
    }

    async fn send_hop(
        &self,
        method: &Method,
        checked_url: &str,
        version: http::Version,
        headers: &HeaderMap,
        body_bytes: &bytes::Bytes,
        extensions: &http::Extensions,
    ) -> Result<Response<HttpBody>> {
        match &self.backend {
            Backend::SharedClient(client) => {
                let reqwest_method = reqwest::Method::from_bytes(method.as_str().as_bytes())
                    .map_err(|err| {
                        Error::new(ErrorKind::Unexpected, "invalid HTTP method").set_source(err)
                    })?;

                let mut builder = client.request(reqwest_method, checked_url);
                for (name, value) in headers {
                    // Clone the HeaderValue itself so its sensitivity mark survives.
                    builder = builder.header(name.clone(), value.clone());
                }
                if !body_bytes.is_empty() {
                    builder = builder.body(body_bytes.clone());
                }

                let safe_url = redacted_url(checked_url);
                let resp = builder.send().await.map_err(|err| {
                    Error::new(ErrorKind::Unexpected, "HTTP request failed")
                        .with_context("url", &safe_url)
                        .with_context("method", method.as_str())
                        .set_source(err.without_url())
                        .set_temporary()
                })?;

                into_opendal_response(resp)
            }
            Backend::Host(host) => {
                let uri = checked_url.parse::<http::Uri>().map_err(|err| {
                    Error::new(ErrorKind::Unexpected, "invalid HTTP URL").set_source(err)
                })?;
                let mut hop = Request::builder()
                    .method(method.clone())
                    .uri(uri)
                    .version(version)
                    .body(Buffer::from(body_bytes.clone()))
                    .map_err(|err| {
                        Error::new(ErrorKind::Unexpected, "failed to build HTTP request")
                            .set_source(err)
                    })?;
                *hop.headers_mut() = headers.clone();
                let mut hop_extensions = extensions.clone();
                hop_extensions.remove::<HttpRedirect>();
                *hop.extensions_mut() = hop_extensions;

                let resp = host.fetch(hop).await?;
                if let Some(redirect) = resp.extensions().get::<HttpRedirect>() {
                    let resource = redacted_url(redirect.uri().original_uri());
                    let message = format!(
                        "host HTTP transport followed a redirect to `{resource}`; HostSingleHop transports must return 3xx responses unchanged"
                    );
                    return Err(Error::new(ErrorKind::PermissionDenied, message.clone())
                        .with_context("url", &resource)
                        .set_source(TransportError::NetworkDenied { message, resource }));
                }
                Ok(resp)
            }
        }
    }
}

fn build_client(timeouts: TransportTimeouts) -> Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none());
    if let Some(timeout) = timeouts.connect {
        builder = builder.connect_timeout(timeout);
    }
    if let Some(timeout) = timeouts.read {
        builder = builder.read_timeout(timeout);
    }
    if let Some(timeout) = timeouts.total {
        builder = builder.timeout(timeout);
    }
    builder.build().map_err(|err| {
        Error::new(ErrorKind::Unexpected, "failed to build reqwest client").set_source(err)
    })
}

fn shared_client() -> Result<reqwest::Client> {
    static SHARED_CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    static SHARED_CLIENT_INIT: Mutex<()> = Mutex::new(());

    if let Some(client) = SHARED_CLIENT.get() {
        return Ok(client.clone());
    }
    let _initializing = SHARED_CLIENT_INIT
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    if let Some(client) = SHARED_CLIENT.get() {
        return Ok(client.clone());
    }
    let client = build_client(TransportTimeouts::default())?;
    let _ = SHARED_CLIENT.set(client);
    Ok(SHARED_CLIENT
        .get()
        .expect("shared reqwest client was just initialized")
        .clone())
}

fn is_redirect(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::MOVED_PERMANENTLY
            | StatusCode::FOUND
            | StatusCode::SEE_OTHER
            | StatusCode::TEMPORARY_REDIRECT
            | StatusCode::PERMANENT_REDIRECT
    )
}

/// Resolves a redirect `location` against `current_url`, refusing `https` to
/// non-`https` downgrades.
pub(crate) fn resolve_redirect(current_url: &str, location: &str) -> Result<String> {
    let base = Url::parse(current_url).map_err(|err| {
        Error::new(ErrorKind::Unexpected, "invalid base URL during redirect").set_source(err)
    })?;
    let next = base.join(location).map_err(|err| {
        Error::new(ErrorKind::Unexpected, "invalid redirect Location URL").set_source(err)
    })?;

    if base.scheme() == "https" && next.scheme() != "https" {
        let resource = redacted_url(next.as_str());
        let message = format!("refusing redirect downgrade from https to `{resource}`");
        return Err(Error::new(ErrorKind::PermissionDenied, message.clone())
            .with_context("url", &resource)
            .set_source(TransportError::NetworkDenied { message, resource }));
    }

    Ok(next.to_string())
}

fn is_sensitive_header_name(name: &http::HeaderName) -> bool {
    matches!(
        name.as_str(),
        "authorization"
            | "proxy-authorization"
            | "cookie"
            | "cookie2"
            | "x-amz-security-token"
            | "x-oss-security-token"
            | "x-cos-security-token"
            | "x-obs-security-token"
            | "x-tos-security-token"
            | "x-security-token"
            | "x-amz-s3session-token"
            | "x-amz-server-side-encryption-customer-key"
            | "x-amz-copy-source-server-side-encryption-customer-key"
            | "x-oss-server-side-encryption-key-id"
            | "x-ms-encryption-key"
            | "x-goog-encryption-key"
    )
}

/// Strips credentials (standard names and any header with a sensitive value)
/// and `Host` when a redirect crosses origins, keeping repeated non-sensitive
/// headers and their sensitivity marks intact.
fn strip_sensitive_headers(headers: &mut HeaderMap) {
    let mut remove = Vec::new();
    for (name, value) in headers.iter() {
        if (name == HOST || is_sensitive_header_name(name) || value.is_sensitive())
            && !remove.iter().any(|existing| existing == name)
        {
            remove.push(name.clone());
        }
    }
    for name in remove {
        headers.remove(name);
    }
}

/// Strips representation headers when a redirect downgrades the method and
/// clears its body.
fn strip_entity_headers(headers: &mut HeaderMap) {
    headers.remove(CONTENT_LENGTH);
    headers.remove(CONTENT_TYPE);
    headers.remove(CONTENT_ENCODING);
    headers.remove(CONTENT_LANGUAGE);
    headers.remove(CONTENT_LOCATION);
    headers.remove(TRANSFER_ENCODING);
    headers.remove("content-md5");
}

fn into_opendal_response(resp: reqwest::Response) -> Result<Response<HttpBody>> {
    let status = StatusCode::from_u16(resp.status().as_u16()).map_err(|err| {
        Error::new(ErrorKind::Unexpected, "invalid HTTP status code").set_source(err)
    })?;
    let content_length = resp.content_length();
    let response_headers = resp.headers().clone();
    let safe_url = redacted_url(resp.url().as_str());

    let stream = resp
        .bytes_stream()
        .map_ok(Buffer::from)
        .map_err(move |err| {
            Error::new(ErrorKind::Unexpected, "failed to read HTTP response stream")
                .with_context("url", &safe_url)
                .set_source(err.without_url())
                .set_temporary()
        });

    let body = HttpBody::new(stream, content_length);
    let mut response = Response::new(body);
    *response.status_mut() = status;
    *response.headers_mut() = response_headers;
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::mpsc;
    use std::thread;

    use futures_util::stream;
    use http::header::{AUTHORIZATION, COOKIE, PROXY_AUTHORIZATION};
    use nsh_core::access::{Capabilities, HostPattern};
    use nsh_core::element::JsError;
    use opendal::raw::{Operation, ServiceOperation};

    const CLOUD_CREDENTIAL_HEADERS: &[&str] = &[
        "x-amz-security-token",
        "x-oss-security-token",
        "x-cos-security-token",
        "x-obs-security-token",
        "x-tos-security-token",
        "x-security-token",
        "x-oss-server-side-encryption-key-id",
        "x-ms-encryption-key",
        "x-goog-encryption-key",
    ];

    #[derive(Clone, Debug)]
    struct SeenRequest {
        method: Method,
        uri: String,
        headers: HeaderMap,
        body: Vec<u8>,
        extensions: http::Extensions,
    }

    #[derive(Clone)]
    struct ScriptedTransport {
        responses: Arc<Mutex<VecDeque<Response<HttpBody>>>>,
        seen: Arc<Mutex<Vec<SeenRequest>>>,
    }

    impl ScriptedTransport {
        fn new(responses: Vec<Response<HttpBody>>) -> Self {
            Self {
                responses: Arc::new(Mutex::new(responses.into())),
                seen: Arc::new(Mutex::new(Vec::new())),
            }
        }

        fn seen(&self) -> Vec<SeenRequest> {
            self.seen.lock().unwrap().clone()
        }
    }

    impl HttpTransport for ScriptedTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            let (parts, body) = req.into_parts();
            self.seen.lock().unwrap().push(SeenRequest {
                method: parts.method,
                uri: parts.uri.to_string(),
                headers: parts.headers,
                body: body.to_vec(),
                extensions: parts.extensions,
            });
            self.responses
                .lock()
                .unwrap()
                .pop_front()
                .ok_or_else(|| Error::new(ErrorKind::Unexpected, "script exhausted"))
        }
    }

    fn response(
        status: StatusCode,
        headers: &[(&'static str, &'static str)],
        body: &'static str,
    ) -> Response<HttpBody> {
        let stream = stream::iter([Ok(Buffer::from(body))]);
        let mut resp = Response::new(HttpBody::new(stream, Some(body.len() as u64)));
        *resp.status_mut() = status;
        for &(name, value) in headers {
            resp.headers_mut()
                .insert(http::HeaderName::from_static(name), value.parse().unwrap());
        }
        resp
    }

    fn access_for(hosts: &[&str]) -> Arc<Access> {
        let mut caps = Capabilities::default();
        for host in hosts {
            caps.network.hosts.push(HostPattern::new(host).unwrap());
        }
        Arc::new(Access {
            declared: caps,
            granted: None,
        })
    }

    #[test]
    fn authorize_enforces_network_capabilities() {
        let transport = NshHttpTransport::new(access_for(&["s3.example.com"]), None).unwrap();

        assert!(
            transport
                .authorize("GET", "https://s3.example.com/bucket/key")
                .is_ok()
        );
        assert!(
            transport
                .authorize("PROPFIND", "https://s3.example.com/dav/")
                .is_ok()
        );
        let denied = transport
            .authorize("GET", "https://evil.example.net/secret")
            .unwrap_err();
        assert_eq!(denied.kind(), ErrorKind::PermissionDenied);
    }

    #[test]
    fn network_denial_survives_source_wrappers_as_typed_error() {
        let transport = NshHttpTransport::new(access_for(&["s3.example.com"]), None).unwrap();
        let inner = transport
            .authorize("GET", "https://evil.example.net/secret?token=dummy")
            .unwrap_err();
        // Simulate a retry/credential wrapper that changes the outer kind and
        // nests the transport error as a source.
        let wrapped = Error::new(ErrorKind::Unexpected, "wrapped").set_source(inner);
        let denied = crate::error::from_opendal(wrapped, "read", Some("bucket/key"));

        assert_eq!(denied.code(), Some("ERR_ACCESS_DENIED"));
        match denied {
            JsError::Fields(fields) => {
                assert_eq!(
                    fields.field("permission").and_then(|v| v.as_str()),
                    Some("network")
                );
                assert_eq!(
                    fields.field("resource").and_then(|v| v.as_str()),
                    Some("https://evil.example.net/secret?token=[REDACTED]")
                );
            }
            other => panic!("expected Fields, got {other:?}"),
        }
    }

    #[test]
    fn refuse_connections_preserves_host_js_error() {
        let refusal = JsError::Type("connection refused by host".into())
            .with_code("ERR_TEST_REFUSED")
            .with("detail", "dummy");
        let refusal_clone = refusal.clone();
        let targets = Arc::new(Mutex::new(Vec::new()));
        let targets_clone = targets.clone();
        let refuse: RefuseConnections = Arc::new(move |target: &str| {
            targets_clone.lock().unwrap().push(target.to_owned());
            refusal_clone.clone()
        });
        let transport =
            NshHttpTransport::new(access_for(&["s3.example.com"]), Some(refuse)).unwrap();

        let err = transport
            .authorize("GET", "https://s3.example.com/bucket/key")
            .unwrap_err();
        let recovered = crate::error::from_opendal(err, "read", Some("bucket/key"));

        assert_eq!(recovered, refusal);
        assert_eq!(
            targets.lock().unwrap().as_slice(),
            ["https://s3.example.com/bucket/key"]
        );
    }

    #[test]
    fn refuse_connections_echoes_redacted_target_and_preserves_error() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen_callback = seen.clone();
        let refuse: RefuseConnections = Arc::new(move |target: &str| {
            seen_callback.lock().unwrap().push(target.to_owned());
            JsError::Error(format!("{target}: refused")).with_code("ERR_TEST_REFUSED")
        });
        let transport =
            NshHttpTransport::new(access_for(&["s3.example.com"]), Some(refuse)).unwrap();
        let signed = "https://s3.example.com/bucket/key?sv=2024&sig=dummy-callback-secret";
        let err = transport.authorize("GET", signed).unwrap_err();
        let recovered = crate::error::from_opendal(err, "read", Some("key"));

        let redacted_target = "https://s3.example.com/bucket/key?sv=2024&sig=[REDACTED]";
        assert_eq!(seen.lock().unwrap().as_slice(), [redacted_target]);
        assert_eq!(
            recovered,
            JsError::Error(format!("{redacted_target}: refused")).with_code("ERR_TEST_REFUSED")
        );
        assert!(!recovered.message().contains("dummy-callback-secret"));
    }

    #[test]
    fn resolve_redirect_refuses_https_downgrade() {
        let ok = resolve_redirect("https://a.example.com/x", "/y").unwrap();
        assert_eq!(ok, "https://a.example.com/y");

        let err = resolve_redirect(
            "https://a.example.com/x",
            "http://a.example.com/y?sv=2024&sig=dummy-downgrade-secret",
        )
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
        let debug = format!("{err:?}");
        assert!(!debug.contains("dummy-downgrade-secret"));
        let denied = crate::error::from_opendal(err, "read", Some("key"));
        assert_eq!(denied.code(), Some("ERR_ACCESS_DENIED"));
        assert!(!denied.message().contains("dummy-downgrade-secret"));
        match denied {
            JsError::Fields(fields) => {
                let resource = fields.field("resource").and_then(|v| v.as_str()).unwrap();
                assert!(resource.contains("http://a.example.com/y"));
                assert!(resource.contains("sig=[REDACTED]"));
            }
            other => panic!("expected Fields, got {other:?}"),
        }
    }

    #[test]
    fn signed_url_denial_redacts_host_credentials_in_diagnostics() {
        let transport = NshHttpTransport::new(access_for(&["s3.example.com"]), None).unwrap();
        let err = transport
            .authorize(
                "GET",
                "https://user:dummy-password@blob.example.com/container/object?sv=2024&sig=dummy-signature&se=2099",
            )
            .unwrap_err();
        let debug = format!("{err:?}");
        assert!(!debug.contains("dummy-password"));
        assert!(!debug.contains("dummy-signature"));

        let denied = crate::error::from_opendal(err, "read", Some("key"));
        assert_eq!(denied.code(), Some("ERR_ACCESS_DENIED"));
        assert!(!denied.message().contains("dummy-password"));
        assert!(!denied.message().contains("dummy-signature"));
        match denied {
            JsError::Fields(fields) => {
                assert_eq!(
                    fields.field("permission").and_then(|v| v.as_str()),
                    Some("network")
                );
                let resource = fields.field("resource").and_then(|v| v.as_str()).unwrap();
                assert!(resource.contains("blob.example.com/container/object"));
                assert!(resource.contains("sig=[REDACTED]"));
                assert!(resource.contains("sv=2024"));
                assert!(!resource.contains("dummy-password"));
                assert!(!resource.contains("dummy-signature"));
                assert!(!resource.contains("user:"));
            }
            other => panic!("expected Fields, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn host_transport_redirect_strips_sensitive_and_entity_headers() {
        let scripted = ScriptedTransport::new(vec![
            response(
                StatusCode::FOUND,
                &[("location", "https://b.example.com/next")],
                "",
            ),
            response(StatusCode::OK, &[], "ok"),
        ]);
        let transport = NshHttpTransport::with_host_transport(
            HttpTransporter::new(scripted.clone()),
            access_for(&["a.example.com", "b.example.com"]),
            None,
        );

        let mut req = Request::builder()
            .method(Method::POST)
            .uri("https://a.example.com/start")
            .body(Buffer::from("payload"))
            .unwrap();
        let headers = req.headers_mut();
        headers.insert(AUTHORIZATION, "Bearer dummy".parse().unwrap());
        headers.insert(COOKIE, "session=dummy".parse().unwrap());
        headers.insert(PROXY_AUTHORIZATION, "Basic dummy".parse().unwrap());
        let mut sse_c = "sse-dummy".parse::<http::HeaderValue>().unwrap();
        sse_c.set_sensitive(true);
        headers.insert(
            http::HeaderName::from_static("x-amz-server-side-encryption-customer-key"),
            sse_c,
        );
        headers.insert(HOST, "a.example.com".parse().unwrap());
        headers.insert(CONTENT_TYPE, "application/xml".parse().unwrap());
        headers.insert(CONTENT_LENGTH, "7".parse().unwrap());
        headers.insert(CONTENT_ENCODING, "identity".parse().unwrap());
        headers.insert(CONTENT_LANGUAGE, "en".parse().unwrap());
        headers.insert(CONTENT_LOCATION, "/start".parse().unwrap());
        headers.insert(TRANSFER_ENCODING, "chunked".parse().unwrap());
        headers.insert(
            http::HeaderName::from_static("content-md5"),
            "dummy-md5".parse().unwrap(),
        );
        for &name in CLOUD_CREDENTIAL_HEADERS {
            headers.insert(
                http::HeaderName::from_static(name),
                "dummy-cloud-credential".parse().unwrap(),
            );
        }
        headers.append(
            http::HeaderName::from_static("x-custom"),
            "keep-1".parse().unwrap(),
        );
        headers.append(
            http::HeaderName::from_static("x-custom"),
            "keep-2".parse().unwrap(),
        );
        req.extensions_mut().insert(Operation::Read);
        req.extensions_mut().insert(ServiceOperation("Get"));
        req.extensions_mut().insert(HttpRedirect::new(
            "https://stale.example.net/ignored".parse().unwrap(),
        ));

        let resp = HttpTransporter::new(transport).send(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(resp.into_body().to_vec(), b"ok");

        let seen = scripted.seen();
        assert_eq!(seen.len(), 2);
        assert_eq!(seen[0].method, Method::POST);
        assert_eq!(seen[0].uri, "https://a.example.com/start");
        assert_eq!(seen[0].body, b"payload");
        assert!(seen[0].headers.get(AUTHORIZATION).unwrap().is_sensitive());
        assert_eq!(
            seen[0].extensions.get::<Operation>(),
            Some(&Operation::Read)
        );
        assert_eq!(
            seen[0].extensions.get::<ServiceOperation>(),
            Some(&ServiceOperation("Get"))
        );
        assert!(seen[0].extensions.get::<HttpRedirect>().is_none());
        assert!(
            seen[0]
                .headers
                .get("x-amz-server-side-encryption-customer-key")
                .unwrap()
                .is_sensitive()
        );

        let second = &seen[1];
        assert_eq!(second.method, Method::GET);
        assert_eq!(second.uri, "https://b.example.com/next");
        assert!(second.body.is_empty());
        for name in [
            AUTHORIZATION,
            COOKIE,
            PROXY_AUTHORIZATION,
            HOST,
            CONTENT_TYPE,
            CONTENT_LENGTH,
            CONTENT_ENCODING,
            CONTENT_LANGUAGE,
            CONTENT_LOCATION,
            TRANSFER_ENCODING,
        ] {
            assert!(second.headers.get(&name).is_none(), "leaked {name}");
        }
        assert!(
            second
                .headers
                .get("x-amz-server-side-encryption-customer-key")
                .is_none()
        );
        assert!(second.headers.get("content-md5").is_none());
        for &name in CLOUD_CREDENTIAL_HEADERS {
            assert!(second.headers.get(name).is_none(), "leaked {name}");
        }
        let kept: Vec<_> = second
            .headers
            .get_all("x-custom")
            .iter()
            .filter_map(|v| v.to_str().ok())
            .collect();
        assert_eq!(kept, ["keep-1", "keep-2"]);
        assert_eq!(second.extensions.get::<Operation>(), Some(&Operation::Read));
        assert_eq!(
            second.extensions.get::<ServiceOperation>(),
            Some(&ServiceOperation("Get"))
        );
        assert!(second.extensions.get::<HttpRedirect>().is_none());
    }

    #[tokio::test]
    async fn host_transport_same_origin_redirect_keeps_credentials() {
        let scripted = ScriptedTransport::new(vec![
            response(StatusCode::FOUND, &[("location", "/next")], ""),
            response(StatusCode::OK, &[], "ok"),
        ]);
        let transport = NshHttpTransport::with_host_transport(
            HttpTransporter::new(scripted.clone()),
            access_for(&["a.example.com"]),
            None,
        );
        let mut req = Request::builder()
            .method(Method::GET)
            .uri("https://a.example.com/start")
            .body(Buffer::new())
            .unwrap();
        let mut api_key = "dummy-key".parse::<http::HeaderValue>().unwrap();
        api_key.set_sensitive(true);
        req.headers_mut()
            .insert(AUTHORIZATION, "Bearer dummy".parse().unwrap());
        req.headers_mut()
            .insert(HOST, "a.example.com".parse().unwrap());
        req.headers_mut().insert("x-api-key", api_key);
        req.headers_mut()
            .insert("x-oss-security-token", "dummy-oss-token".parse().unwrap());

        HttpTransporter::new(transport).send(req).await.unwrap();

        let seen = scripted.seen();
        assert_eq!(seen.len(), 2);
        assert_eq!(seen[1].uri, "https://a.example.com/next");
        assert_eq!(
            seen[1]
                .headers
                .get(AUTHORIZATION)
                .and_then(|v| v.to_str().ok()),
            Some("Bearer dummy")
        );
        assert!(
            seen[1]
                .headers
                .get("x-api-key")
                .is_some_and(|v| v.is_sensitive())
        );
        assert_eq!(
            seen[1].headers.get(HOST).and_then(|v| v.to_str().ok()),
            Some("a.example.com")
        );
        assert_eq!(
            seen[1]
                .headers
                .get("x-oss-security-token")
                .and_then(|v| v.to_str().ok()),
            Some("dummy-oss-token")
        );
    }

    #[tokio::test]
    async fn delegated_redirect_hop_is_reauthorized_before_contacting_target() {
        let scripted = ScriptedTransport::new(vec![response(
            StatusCode::FOUND,
            &[(
                "location",
                "https://evil.example.net/steal?sv=2024&sig=dummy-hop-secret",
            )],
            "",
        )]);
        let transport = NshHttpTransport::with_host_transport(
            HttpTransporter::new(scripted.clone()),
            access_for(&["a.example.com"]),
            None,
        );
        let req = Request::get("https://a.example.com/start")
            .body(Buffer::new())
            .unwrap();

        let err = HttpTransporter::new(transport).send(req).await.unwrap_err();
        assert!(!format!("{err:?}").contains("dummy-hop-secret"));
        let denied = crate::error::from_opendal(err, "read", Some("key"));

        assert_eq!(denied.code(), Some("ERR_ACCESS_DENIED"));
        assert!(!denied.message().contains("dummy-hop-secret"));
        match denied {
            JsError::Fields(fields) => {
                assert_eq!(
                    fields.field("permission").and_then(|v| v.as_str()),
                    Some("network")
                );
                let resource = fields.field("resource").and_then(|v| v.as_str()).unwrap();
                assert!(resource.contains("evil.example.net/steal"));
                assert!(resource.contains("sig=[REDACTED]"));
                assert!(!resource.contains("dummy-hop-secret"));
            }
            other => panic!("expected Fields, got {other:?}"),
        }
        assert_eq!(scripted.seen().len(), 1);
    }

    #[tokio::test]
    async fn delegated_transport_refuses_internally_followed_redirect() {
        let mut redirected = response(StatusCode::OK, &[], "redirected");
        redirected.extensions_mut().insert(HttpRedirect::new(
            "https://b.example.com/final?sv=2024&sig=dummy-redirect-secret"
                .parse()
                .unwrap(),
        ));
        let scripted = ScriptedTransport::new(vec![redirected]);
        let transport = NshHttpTransport::with_host_transport(
            HttpTransporter::new(scripted.clone()),
            access_for(&["a.example.com", "b.example.com"]),
            None,
        );
        let req = Request::get("https://a.example.com/start")
            .body(Buffer::new())
            .unwrap();

        let err = HttpTransporter::new(transport).send(req).await.unwrap_err();
        let debug = format!("{err:?}");
        assert!(!debug.contains("dummy-redirect-secret"));
        let denied = crate::error::from_opendal(err, "read", Some("key"));

        assert_eq!(denied.code(), Some("ERR_ACCESS_DENIED"));
        assert!(!denied.message().contains("dummy-redirect-secret"));
        match denied {
            JsError::Fields(fields) => {
                let resource = fields.field("resource").and_then(|v| v.as_str()).unwrap();
                assert!(resource.contains("b.example.com/final"));
                assert!(resource.contains("sig=[REDACTED]"));
                assert!(!resource.contains("dummy-redirect-secret"));
            }
            other => panic!("expected Fields, got {other:?}"),
        }
        assert_eq!(scripted.seen().len(), 1);
    }

    #[tokio::test]
    async fn default_transports_share_connection_pool() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let accepted = Arc::new(AtomicUsize::new(0));
        let served = Arc::new(AtomicUsize::new(0));
        let stop = Arc::new(AtomicBool::new(false));

        let accepted_server = accepted.clone();
        let served_server = served.clone();
        let stop_server = stop.clone();
        let server = thread::spawn(move || {
            let mut handlers = Vec::new();
            while !stop_server.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        accepted_server.fetch_add(1, Ordering::SeqCst);
                        stream.set_nonblocking(false).unwrap();
                        stream
                            .set_read_timeout(Some(Duration::from_millis(500)))
                            .unwrap();
                        let served = served_server.clone();
                        handlers.push(thread::spawn(move || {
                            let mut reader = BufReader::new(stream.try_clone().unwrap());
                            let mut writer = stream;
                            loop {
                                let mut line = String::new();
                                match reader.read_line(&mut line) {
                                    Ok(0) | Err(_) => break,
                                    Ok(_) => {}
                                }
                                loop {
                                    let mut header = String::new();
                                    match reader.read_line(&mut header) {
                                        Ok(0) | Err(_) => return,
                                        Ok(_) if header == "\r\n" => break,
                                        Ok(_) => {}
                                    }
                                }
                                writer
                                    .write_all(
                                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok",
                                    )
                                    .unwrap();
                                writer.flush().unwrap();
                                if served.fetch_add(1, Ordering::SeqCst) + 1 >= 2 {
                                    break;
                                }
                            }
                        }));
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2));
                    }
                    Err(_) => break,
                }
            }
            for handler in handlers {
                let _ = handler.join();
            }
        });

        let access = access_for(&["127.0.0.1"]);
        for _ in 0..2 {
            let transport = NshHttpTransport::new(access.clone(), None).unwrap();
            let req = Request::get(format!("http://{addr}/pool"))
                .body(Buffer::new())
                .unwrap();
            let resp = HttpTransporter::new(transport).send(req).await.unwrap();
            assert_eq!(resp.into_body().to_vec(), b"ok");
        }
        assert_eq!(accepted.load(Ordering::SeqCst), 1);

        stop.store(true, Ordering::SeqCst);
        server.join().unwrap();
    }

    #[tokio::test]
    async fn configurable_read_timeout_aborts_stalled_body() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (release, wait) = mpsc::channel();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut seen = Vec::new();
            let mut buf = [0u8; 256];
            while !seen.windows(4).any(|w| w == b"\r\n\r\n") {
                let n = stream.read(&mut buf).unwrap();
                if n == 0 {
                    break;
                }
                seen.extend_from_slice(&buf[..n]);
            }
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 8\r\nConnection: close\r\n\r\n")
                .unwrap();
            stream.flush().unwrap();
            let _ = wait.recv_timeout(Duration::from_secs(3));
        });

        let timeouts = TransportTimeouts {
            read: Some(Duration::from_millis(500)),
            total: None,
            ..Default::default()
        };
        let transport =
            NshHttpTransport::with_timeouts(access_for(&["127.0.0.1"]), None, timeouts).unwrap();
        let req = Request::get(format!(
            "http://{addr}/stall?sv=2024&sig=dummy-timeout-secret"
        ))
        .body(Buffer::new())
        .unwrap();
        let transporter = HttpTransporter::new(transport);
        let mut response = tokio::time::timeout(Duration::from_secs(2), transporter.fetch(req))
            .await
            .expect("response headers timed out")
            .expect("response headers failed");
        assert_eq!(response.status(), StatusCode::OK);

        let err = tokio::time::timeout(Duration::from_secs(2), response.body_mut().to_buffer())
            .await
            .expect("read timeout did not abort stalled response body")
            .unwrap_err();
        let source = std::error::Error::source(&err)
            .and_then(|err| err.downcast_ref::<reqwest::Error>())
            .expect("body error should wrap the reqwest error");
        assert!(
            source.is_timeout(),
            "expected reqwest timeout, got {source:?}"
        );
        assert!(source.url().is_none());
        assert!(!format!("{err:?}").contains("dummy-timeout-secret"));
        let js = crate::error::from_opendal(err, "read", Some("key"));
        assert!(!js.message().contains("dummy-timeout-secret"));

        let _ = release.send(());
        server.join().unwrap();
    }

    #[tokio::test]
    async fn reqwest_send_errors_redact_signed_url() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut seen = Vec::new();
            let mut buf = [0u8; 256];
            while !seen.windows(4).any(|w| w == b"\r\n\r\n") {
                let n = stream.read(&mut buf).unwrap();
                if n == 0 {
                    break;
                }
                seen.extend_from_slice(&buf[..n]);
            }
            drop(stream);
        });

        let transport = NshHttpTransport::new(access_for(&["127.0.0.1"]), None).unwrap();
        let req = Request::get(format!(
            "http://{addr}/object?sv=2024&sig=dummy-send-secret"
        ))
        .body(Buffer::new())
        .unwrap();
        let err = HttpTransporter::new(transport).send(req).await.unwrap_err();
        let source = std::error::Error::source(&err)
            .and_then(|err| err.downcast_ref::<reqwest::Error>())
            .expect("send error should wrap the reqwest error");
        assert!(source.url().is_none());
        assert!(!format!("{err:?}").contains("dummy-send-secret"));
        let js = crate::error::from_opendal(err, "read", Some("key"));
        assert!(!js.message().contains("dummy-send-secret"));
        server.join().unwrap();
    }
}
