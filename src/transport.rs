//! NSH capability-enforcing [`opendal::HttpTransport`] backed by `reqwest`.
//!
//! Every request and every redirect hop is checked against the VM's
//! [`nsh_core::access::Access`] and optional [`RefuseConnections`] callback
//! before reaching the network. Redirects are followed manually (up to 20
//! hops), refusing `https` to `http` downgrades and stripping `Authorization`,
//! `Cookie`, and `Proxy-Authorization` across origins.

use std::sync::Arc;
use std::time::Duration;

use futures_util::TryStreamExt;
use http::header::{AUTHORIZATION, COOKIE, LOCATION, PROXY_AUTHORIZATION};
use http::{HeaderMap, HeaderValue, Method, Request, Response, StatusCode};
use nsh_core::access::{Access, is_same_origin};
use nsh_core::element::RefuseConnections;
use opendal::{Buffer, Error, ErrorKind, HttpBody, HttpTransport, HttpTransporter, Result};
use url::Url;

/// Maximum redirects followed per HTTP request (matching NSH's own `fetch`).
const MAX_REDIRECTS: usize = 20;
/// Default connect timeout for outbound storage requests.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// An [`HttpTransport`] bound to a single NSH VM's network access policy.
#[derive(Clone)]
pub struct NshHttpTransport {
    client: reqwest::Client,
    access: Arc<Access>,
    refuse_connections: Option<RefuseConnections>,
}

impl NshHttpTransport {
    /// Creates a transport enforcing `access` and `refuse_connections`.
    pub fn new(access: Arc<Access>, refuse_connections: Option<RefuseConnections>) -> Result<Self> {
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(CONNECT_TIMEOUT)
            .build()
            .map_err(|err| {
                Error::new(ErrorKind::Unexpected, "failed to build reqwest client").set_source(err)
            })?;
        Ok(Self {
            client,
            access,
            refuse_connections,
        })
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
                Error::new(
                    ErrorKind::PermissionDenied,
                    format!(
                        "network request `{method} {url}` is not granted by capabilities.network"
                    ),
                )
            })?
            .into_owned();

        if let Some(refuse) = &self.refuse_connections {
            let msg = match refuse(&checked) {
                nsh_core::element::JsError::Type(m)
                | nsh_core::element::JsError::Range(m)
                | nsh_core::element::JsError::Error(m) => m,
                nsh_core::element::JsError::Fields(f) => f.message,
            };
            return Err(Error::new(ErrorKind::PermissionDenied, msg));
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
        let mut body_bytes = body.to_bytes();

        for hop in 0..=MAX_REDIRECTS {
            let checked_url = self.authorize(method.as_str(), &current_url)?;

            let reqwest_method =
                reqwest::Method::from_bytes(method.as_str().as_bytes()).map_err(|err| {
                    Error::new(ErrorKind::Unexpected, "invalid HTTP method").set_source(err)
                })?;

            let mut builder = self.client.request(reqwest_method, &checked_url);
            for (name, value) in &headers {
                builder = builder.header(name.as_str(), value.as_bytes());
            }
            if !body_bytes.is_empty() {
                builder = builder.body(body_bytes.clone());
            }

            let resp = builder.send().await.map_err(|err| {
                Error::new(ErrorKind::Unexpected, "HTTP request failed")
                    .with_context("url", &checked_url)
                    .set_source(err)
                    .set_temporary()
            })?;

            let status = StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::OK);
            if is_redirect(status) {
                let Some(location) = resp.headers().get(LOCATION).and_then(|v| v.to_str().ok())
                else {
                    return into_opendal_response(resp);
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
                    }
                    StatusCode::MOVED_PERMANENTLY | StatusCode::FOUND if method == Method::POST => {
                        method = Method::GET;
                        body_bytes = bytes::Bytes::new();
                    }
                    _ => {}
                }

                current_url = next_url;
                continue;
            }

            return into_opendal_response(resp);
        }

        Err(Error::new(
            ErrorKind::Unexpected,
            format!("too many redirects (limit {MAX_REDIRECTS})"),
        ))
    }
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
/// `http` downgrades.
pub(crate) fn resolve_redirect(current_url: &str, location: &str) -> Result<String> {
    let base = Url::parse(current_url).map_err(|err| {
        Error::new(ErrorKind::Unexpected, "invalid base URL during redirect").set_source(err)
    })?;
    let next = base.join(location).map_err(|err| {
        Error::new(ErrorKind::Unexpected, "invalid redirect Location URL").set_source(err)
    })?;

    if base.scheme() == "https" && next.scheme() != "https" {
        return Err(Error::new(
            ErrorKind::PermissionDenied,
            format!("refusing redirect downgrade from https to `{next}`"),
        ));
    }

    Ok(next.to_string())
}

fn strip_sensitive_headers(headers: &mut HeaderMap) {
    headers.remove(AUTHORIZATION);
    headers.remove(COOKIE);
    headers.remove(PROXY_AUTHORIZATION);
}

fn into_opendal_response(resp: reqwest::Response) -> Result<Response<HttpBody>> {
    let status = StatusCode::from_u16(resp.status().as_u16()).map_err(|err| {
        Error::new(ErrorKind::Unexpected, "invalid HTTP status code").set_source(err)
    })?;
    let content_length = resp.content_length();

    let mut builder = Response::builder().status(status);
    for (name, value) in resp.headers() {
        if let Ok(header_value) = HeaderValue::from_bytes(value.as_bytes()) {
            builder = builder.header(name.as_str(), header_value);
        }
    }

    let stream = resp.bytes_stream().map_ok(Buffer::from).map_err(|err| {
        Error::new(ErrorKind::Unexpected, "failed to read HTTP response stream")
            .set_source(err)
            .set_temporary()
    });

    let body = HttpBody::new(stream, content_length);
    builder.body(body).map_err(|err| {
        Error::new(ErrorKind::Unexpected, "failed to construct HTTP response").set_source(err)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use nsh_core::access::{Capabilities, HostPattern};

    #[test]
    fn authorize_enforces_network_capabilities() {
        let mut caps = Capabilities::default();
        caps.network
            .hosts
            .push(HostPattern::new("s3.example.com").unwrap());
        let access = Arc::new(Access {
            declared: caps,
            granted: None,
        });
        let transport = NshHttpTransport::new(access, None).unwrap();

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
    fn resolve_redirect_refuses_https_downgrade() {
        let ok = resolve_redirect("https://a.example.com/x", "/y").unwrap();
        assert_eq!(ok, "https://a.example.com/y");

        let err =
            resolve_redirect("https://a.example.com/x", "http://a.example.com/y").unwrap_err();
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
    }
}
