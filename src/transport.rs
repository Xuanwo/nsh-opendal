//! NSH capability-enforcing [`opendal::HttpTransport`] backed by `reqwest`.
//!
//! Every request and every redirect hop is checked against the VM's
//! [`nsh_core::access::Access`] and optional [`RefuseConnections`] callback
//! before reaching the network. Redirects are followed manually (up to 20
//! hops). `https` to non-`https` downgrades are refused; cross-origin hops
//! strip all sensitive headers (preserved via [`HeaderValue::is_sensitive`])
//! and `Host`; method downgrades from `POST` or `303` to `GET` strip entity
//! headers and the body.
//!
//! # Shared client and connection pool
//!
//! Transports created with [`NshHttpTransport::new`] clone one process-wide
//! [`reqwest::Client`], sharing its HTTP/1.1 keep-alive and HTTP/2 connection
//! pools across VMs. Each VM's [`Access`] and [`RefuseConnections`] stay on the
//! transport and are checked before every hop, but idle connections and TLS
//! session state are shared. This trades per-VM connection isolation for
//! fewer handshakes and pools; use [`NshHttpTransport::with_timeouts`] when a
//! transport needs a dedicated client with non-default timeouts. The defaults
//! are a 30-second connect timeout, a 60-second idle read timeout, and no
//! overall transfer deadline (large streaming transfers may legitimately run
//! for a long time).
//!
//! # Host transport contract
//!
//! [`NshHttpTransport::with_host_transport`] wraps a host-configured
//! [`HttpTransporter`] (for example the proxy, mTLS, or custom transport on a
//! named operator's `OperationContext`) instead of replacing it. The wrapper
//! authorizes each request URL and redirect hop itself, strips headers, and
//! replays each hop through the host transport. A wrapped host transport is
//! therefore required to return `3xx` redirect responses to the wrapper rather
//! than following them internally. OpenDAL's default `reqwest` transport
//! follows redirects internally; when it does so, OpenDAL marks the response
//! with an [`opendal::HttpRedirect`] extension. This transport never emits
//! `HttpRedirect` and refuses any response carrying one because the
//! intermediate hops could not be checked against `capabilities.network`.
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
    Buffer, Error, ErrorKind, HttpBody, HttpRedirect, HttpTransport, HttpTransporter, Result,
};
use url::Url;

use crate::error::TransportError;

/// Maximum redirects followed per HTTP request (matching NSH's own `fetch`).
const MAX_REDIRECTS: usize = 20;
/// Default connect timeout for outbound storage requests.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
/// Default idle read timeout for outbound storage requests.
pub const DEFAULT_READ_TIMEOUT: Duration = Duration::from_secs(60);

/// Timeouts applied when building a dedicated [`reqwest::Client`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransportTimeouts {
    /// Deadline for connecting to the origin.
    pub connect: Option<Duration>,
    /// Idle timeout for each read; resets after a successful read.
    pub read: Option<Duration>,
    /// Optional total deadline through the end of the response body.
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

    /// Creates a transport that preserves and wraps `host` while enforcing
    /// this VM's network policy on every request and redirect hop.
    ///
    /// See the module documentation for the host transport contract: `host`
    /// must return redirect responses to this wrapper instead of following
    /// them internally, and must not emit [`opendal::HttpRedirect`].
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
                let message = format!(
                    "network request `{method} {url}` is not granted by capabilities.network"
                );
                Error::new(ErrorKind::PermissionDenied, message.clone())
                    .with_context("method", method)
                    .with_context("url", url)
                    .set_source(TransportError::NetworkDenied {
                        message,
                        resource: url.to_owned(),
                    })
            })?
            .into_owned();

        if let Some(refuse) = &self.refuse_connections {
            let error = refuse(&checked);
            let message = error.message().to_owned();
            return Err(Error::new(ErrorKind::PermissionDenied, message)
                .with_context("url", &checked)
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
        if req.extensions().get::<HttpRedirect>().is_some() {
            let url = req.uri().to_string();
            let message =
                "NshHttpTransport does not support delegated HttpRedirect reuse".to_owned();
            return Err(Error::new(ErrorKind::Unsupported, message.clone())
                .with_context("url", &url)
                .set_source(TransportError::NetworkDenied {
                    message,
                    resource: url,
                }));
        }

        let (parts, body) = req.into_parts();
        let mut method = parts.method;
        let mut current_url = parts.uri.to_string();
        let mut headers = parts.headers;
        let version = parts.version;
        let mut body_bytes = body.to_bytes();
        drop(body);

        for hop in 0..=MAX_REDIRECTS {
            let checked_url = self.authorize(method.as_str(), &current_url)?;
            let resp = self
                .send_hop(&method, &checked_url, version, &headers, &body_bytes)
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

                let resp = builder.send().await.map_err(|err| {
                    Error::new(ErrorKind::Unexpected, "HTTP request failed")
                        .with_context("url", checked_url)
                        .with_context("method", method.as_str())
                        .set_source(err)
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

                let resp = host.fetch(hop).await?;
                if let Some(redirect) = resp.extensions().get::<HttpRedirect>() {
                    let target = redirect.uri().original_uri().to_owned();
                    let message = format!(
                        "host HTTP transport followed a redirect to `{target}` without per-hop NSH network checks; configure it to return 3xx responses instead"
                    );
                    return Err(Error::new(ErrorKind::PermissionDenied, message.clone())
                        .with_context("url", &target)
                        .set_source(TransportError::NetworkDenied {
                            message,
                            resource: target,
                        }));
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
        let resource = next.to_string();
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
        "authorization" | "proxy-authorization" | "cookie" | "cookie2"
    )
}

/// Strips credentials (standard names and any header marked sensitive) and
/// `Host` when a redirect crosses origins.
fn strip_sensitive_headers(headers: &mut HeaderMap) {
    headers.retain(|name, value| {
        name != HOST && !is_sensitive_header_name(name) && !value.is_sensitive()
    });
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
}

fn into_opendal_response(resp: reqwest::Response) -> Result<Response<HttpBody>> {
    let status = StatusCode::from_u16(resp.status().as_u16()).map_err(|err| {
        Error::new(ErrorKind::Unexpected, "invalid HTTP status code").set_source(err)
    })?;
    let content_length = resp.content_length();
    let response_headers = resp.headers().clone();

    let stream = resp.bytes_stream().map_ok(Buffer::from).map_err(|err| {
        Error::new(ErrorKind::Unexpected, "failed to read HTTP response stream")
            .set_source(err)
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

    #[derive(Clone, Debug)]
    struct SeenRequest {
        method: Method,
        uri: String,
        headers: HeaderMap,
        body: Vec<u8>,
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
                    Some("https://evil.example.net/secret?token=dummy")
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
    fn resolve_redirect_refuses_https_downgrade() {
        let ok = resolve_redirect("https://a.example.com/x", "/y").unwrap();
        assert_eq!(ok, "https://a.example.com/y");

        let err =
            resolve_redirect("https://a.example.com/x", "http://a.example.com/y").unwrap_err();
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
        let denied = crate::error::from_opendal(err, "read", Some("key"));
        assert_eq!(denied.code(), Some("ERR_ACCESS_DENIED"));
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
            http::HeaderName::from_static("x-custom"),
            "keep".parse().unwrap(),
        );

        let resp = HttpTransporter::new(transport).send(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(resp.into_body().to_vec(), b"ok");

        let seen = scripted.seen();
        assert_eq!(seen.len(), 2);
        assert_eq!(seen[0].method, Method::POST);
        assert_eq!(seen[0].uri, "https://a.example.com/start");
        assert_eq!(seen[0].body, b"payload");
        assert!(seen[0].headers.get(AUTHORIZATION).unwrap().is_sensitive());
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
        assert_eq!(
            second.headers.get("x-custom").and_then(|v| v.to_str().ok()),
            Some("keep")
        );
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
    }

    #[tokio::test]
    async fn delegated_redirect_hop_is_reauthorized_before_contacting_target() {
        let scripted = ScriptedTransport::new(vec![response(
            StatusCode::FOUND,
            &[("location", "https://evil.example.net/steal")],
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
        let denied = crate::error::from_opendal(err, "read", Some("key"));

        assert_eq!(denied.code(), Some("ERR_ACCESS_DENIED"));
        match denied {
            JsError::Fields(fields) => {
                assert_eq!(
                    fields.field("permission").and_then(|v| v.as_str()),
                    Some("network")
                );
                assert_eq!(
                    fields.field("resource").and_then(|v| v.as_str()),
                    Some("https://evil.example.net/steal")
                );
            }
            other => panic!("expected Fields, got {other:?}"),
        }
        assert_eq!(scripted.seen().len(), 1);
    }

    #[tokio::test]
    async fn delegated_transport_refuses_internally_followed_redirect() {
        let mut redirected = response(StatusCode::OK, &[], "redirected");
        redirected.extensions_mut().insert(HttpRedirect::new(
            "https://b.example.com/final".parse().unwrap(),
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
        let denied = crate::error::from_opendal(err, "read", Some("key"));

        assert_eq!(denied.code(), Some("ERR_ACCESS_DENIED"));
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
            let _ = wait.recv_timeout(Duration::from_secs(2));
        });

        let timeouts = TransportTimeouts {
            read: Some(Duration::from_millis(100)),
            total: None,
            ..Default::default()
        };
        let transport =
            NshHttpTransport::with_timeouts(access_for(&["127.0.0.1"]), None, timeouts).unwrap();
        let req = Request::get(format!("http://{addr}/stall"))
            .body(Buffer::new())
            .unwrap();
        let result = tokio::time::timeout(
            Duration::from_millis(750),
            HttpTransporter::new(transport).send(req),
        )
        .await
        .expect("read timeout did not abort stalled response body");
        assert!(result.is_err());

        let _ = release.send(());
        server.join().unwrap();
    }
}
