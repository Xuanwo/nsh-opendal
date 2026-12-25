//! Service discovery, operator construction, and host-managed named operators.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, LazyLock, RwLock};

use nsh_core::element::{JsError, System};
use opendal::Operator;

use crate::error;

/// Transport policy for an operator registered by name.
///
/// [`NamedTransport::BuiltIn`] is the default. `OpenDAL.named` attaches the
/// built-in per-VM NSH HTTP client (shared `reqwest::Client`, manual redirects,
/// and per-hop capability checks) and does not inspect or call the
/// operator's base HTTP transport.
///
/// [`NamedTransport::HostSingleHop`] is an explicit opt-in for a trusted host
/// transport configured on the operator's `OperationContext` (for example
/// proxy or mTLS). NSH wraps that transport, checks the current VM's
/// `capabilities.network` before every request and redirect hop, strips
/// sensitive headers and `Host` across origins, and replays each hop through
/// the host transport. The host transport must return `3xx` redirect
/// responses unchanged instead of following them internally, and must not use
/// OpenDAL's `HttpRedirect` extension. NSH refuses an `HttpRedirect` response,
/// but since the host transport has already fetched it by then, that refusal
/// is fail-closed rather than a way to make an auto-following transport safe.
/// Only opt in when the host transport is trusted to satisfy this single-hop
/// contract.
///
/// In builds without the `http-client` feature (even if OpenDAL services gain
/// HTTP features through dependency feature unification), JS `OpenDAL.named`
/// resolution installs a denying HTTP transport instead of passing through a
/// host transport. Local services remain usable and the Rust host's stored
/// operator is not modified.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum NamedTransport {
    /// Use the built-in per-VM NSH HTTP client (default).
    #[default]
    BuiltIn,
    /// Preserve and wrap the operator's host-supplied single-hop transport.
    HostSingleHop,
}

#[derive(Clone)]
struct NamedEntry {
    operator: Operator,
    transport: NamedTransport,
}

/// Named operators scoped to one NSH engine.
///
/// Provide a scope to an engine by inserting it into its context:
///
/// ```ignore
/// let named = nsh_opendal::NamedOperators::new();
/// named.register("uploads", operator);
/// config.context = config.context.with(named);
/// ```
///
/// While an engine runs with a scoped [`NamedOperators`], `OpenDAL.named(name)`
/// and [`named_operator`] read only that scope and never fall back to the
/// process-wide table used by [`register_named`]. Clones share the same map,
/// so the host can keep a handle for later [`NamedOperators::register`] or
/// [`NamedOperators::unregister`] calls.
#[derive(Clone, Default)]
pub struct NamedOperators {
    inner: Arc<RwLock<HashMap<String, NamedEntry>>>,
}

impl NamedOperators {
    /// Creates an empty engine-scoped operator map.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers or replaces `operator` under `name` in this scope using the
    /// built-in per-VM NSH HTTP client.
    pub fn register(&self, name: impl Into<String>, operator: Operator) {
        self.register_with(name, operator, NamedTransport::BuiltIn);
    }

    /// Registers or replaces `operator` under `name` in this scope with an
    /// explicit [`NamedTransport`] policy.
    pub fn register_with(
        &self,
        name: impl Into<String>,
        operator: Operator,
        transport: NamedTransport,
    ) {
        self.inner
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(
                name.into(),
                NamedEntry {
                    operator,
                    transport,
                },
            );
    }

    /// Removes the operator under `name`, returning it if present.
    pub fn unregister(&self, name: &str) -> Option<Operator> {
        self.inner
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .remove(name)
            .map(|entry| entry.operator)
    }

    /// Returns the operator under `name`, if registered in this scope.
    pub fn get(&self, name: &str) -> Option<Operator> {
        self.get_entry(name).map(|entry| entry.operator)
    }

    fn get_entry(&self, name: &str) -> Option<NamedEntry> {
        self.inner
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(name)
            .cloned()
    }
}

/// Process-wide named operators registered by Rust host code so TSX can open
/// pre-authenticated storages by name (`OpenDAL.named("uploads")`) without
/// passing cloud credentials into JavaScript.
static GLOBAL_NAMED_OPERATORS: LazyLock<NamedOperators> = LazyLock::new(NamedOperators::new);

/// Registers a Rust-constructed [`Operator`] under `name` in the process-wide
/// map using the built-in per-VM NSH HTTP client.
///
/// Engines configured with an engine-scoped [`NamedOperators`] do not read
/// this process-wide map. Replacing an existing name updates the stored
/// operator for subsequent `named()` calls. Use [`register_named_with`] with
/// [`NamedTransport::HostSingleHop`] to preserve a trusted host single-hop
/// HTTP transport.
pub fn register_named(name: impl Into<String>, operator: Operator) {
    GLOBAL_NAMED_OPERATORS.register(name, operator);
}

/// Registers a Rust-constructed [`Operator`] under `name` in the process-wide
/// map with an explicit [`NamedTransport`] policy.
pub fn register_named_with(name: impl Into<String>, operator: Operator, transport: NamedTransport) {
    GLOBAL_NAMED_OPERATORS.register_with(name, operator, transport);
}

/// Removes a previously registered process-wide named operator, returning it
/// if present.
pub fn unregister_named(name: &str) -> Option<Operator> {
    GLOBAL_NAMED_OPERATORS.unregister(name)
}

/// Looks up a previously registered named operator.
///
/// Reads the current engine's [`NamedOperators`] when one is present and
/// returns `None` if `name` is absent from that scope; only engines without a
/// scope fall back to the process-wide table seeded by [`register_named`].
pub fn named_operator(name: &str) -> Option<Operator> {
    named_registration(name).map(|(operator, _)| operator)
}

pub(crate) fn named_registration(name: &str) -> Option<(Operator, NamedTransport)> {
    let entry = if let Some(operators) = nsh_core::element::engine_context::<NamedOperators>() {
        operators.get_entry(name)
    } else {
        GLOBAL_NAMED_OPERATORS.get_entry(name)
    };
    entry.map(|entry| (entry.operator, entry.transport))
}

/// Returns the list of OpenDAL service scheme names compiled into this build.
pub fn available_services() -> Vec<String> {
    const SERVICES: &[&str] = &[
        #[cfg(feature = "memory")]
        "memory",
        #[cfg(feature = "s3")]
        "s3",
        #[cfg(feature = "r2")]
        "r2",
        #[cfg(feature = "oss")]
        "oss",
        #[cfg(feature = "gcs")]
        "gcs",
        #[cfg(feature = "azblob")]
        "azblob",
        #[cfg(feature = "webdav")]
        "webdav",
        #[cfg(feature = "http")]
        "http",
        #[cfg(feature = "gdrive")]
        "gdrive",
        #[cfg(feature = "dropbox")]
        "dropbox",
        #[cfg(feature = "onedrive")]
        "onedrive",
        #[cfg(feature = "github")]
        "github",
        #[cfg(feature = "fs")]
        "fs",
    ];
    SERVICES.iter().map(|s| (*s).to_owned()).collect()
}

/// Returns whether `scheme` is enabled in this build.
pub fn is_service_available(scheme: &str) -> bool {
    let scheme = normalize_scheme(scheme);
    available_services().iter().any(|s| s == &scheme)
}

/// Normalizes an input scheme name (trim + ASCII lowercase + `_` to `-`).
fn normalize_scheme(scheme: &str) -> String {
    scheme.trim().to_ascii_lowercase().replace('_', "-")
}

/// Ensures OpenDAL's built-in service registry and Tokio executor (when
/// enabled) are initialized.
pub(crate) fn ensure_opendal_initialized() {
    opendal::install_default();
}

/// Opens an [`Operator`] requested from JS with NSH capability enforcement
/// and security hardening:
///
/// - Refuses schemes not compiled into this build with
///   `ERR_FEATURE_UNAVAILABLE_ON_PLATFORM`.
/// - For S3-compatible services, disables implicit environment / config file /
///   EC2 metadata credential loading so untrusted JS cannot read host secrets.
/// - For `fs`, validates `root` against `capabilities.fs` (both read and write
///   anchors) via `sys.access.authorize_file_with_paths`.
/// - Attaches a per-VM [`crate::transport::NshHttpTransport`] when
///   `http-client` is enabled so every outbound HTTP request and redirect hop
///   is checked against `capabilities.network`.
pub(crate) fn open_from_js(
    scheme: &str,
    config: BTreeMap<String, String>,
    sys: &System,
) -> Result<Operator, JsError> {
    let scheme = normalize_scheme(scheme);
    if scheme.is_empty() {
        return Err(JsError::Type(
            "OpenDAL.open: scheme must not be empty".into(),
        ));
    }
    if !is_service_available(&scheme) {
        return Err(error::service_unavailable(&scheme));
    }

    ensure_opendal_initialized();

    let mut cfg = config;
    match scheme.as_str() {
        "s3" | "r2" => {
            // Prevent JS from implicitly reading host ~/.aws/credentials,
            // process environment variables, or cloud IMDS endpoints.
            cfg.insert("disable_config_load".into(), "true".into());
            cfg.insert("disable_ec2_metadata".into(), "true".into());
        }
        "fs" => {
            validate_fs_root(&mut cfg, sys)?;
        }
        _ => {}
    }

    let op = Operator::via_iter(scheme.as_str(), cfg)
        .map_err(|err| error::from_opendal(err, "open", None))?;

    attach_vm_transport(op, sys)
}

#[cfg(not(feature = "http-client"))]
#[derive(Debug, Clone, Copy)]
struct DenyHttpTransport;

#[cfg(not(feature = "http-client"))]
impl opendal::HttpTransport for DenyHttpTransport {
    #[cfg(not(target_arch = "wasm32"))]
    async fn fetch(
        &self,
        req: http::Request<opendal::Buffer>,
    ) -> opendal::Result<http::Response<opendal::HttpBody>> {
        Err(deny_js_http(req))
    }

    #[cfg(target_arch = "wasm32")]
    async fn fetch(
        &self,
        req: http::Request<opendal::Buffer>,
    ) -> opendal::Result<http::Response<opendal::HttpBody>> {
        Err(deny_js_http(req))
    }
}

#[cfg(not(feature = "http-client"))]
fn deny_js_http(req: http::Request<opendal::Buffer>) -> opendal::Error {
    let method = req.method().as_str();
    let resource = opendal::HttpUri::new(req.uri().to_string())
        .redacted_uri()
        .to_owned();
    let message = format!(
        "network request `{method} {resource}` is denied because this build does not include the NSH HTTP transport"
    );
    opendal::Error::new(opendal::ErrorKind::PermissionDenied, message.clone())
        .with_context("method", method)
        .with_context("url", &resource)
        .set_source(crate::error::TransportError::NetworkDenied { message, resource })
}

#[cfg(not(feature = "http-client"))]
fn attach_denied_transport(op: Operator) -> Operator {
    let ctx = op
        .base_context()
        .with_http_transport(opendal::HttpTransporter::new(DenyHttpTransport));
    op.with_context(ctx)
}

/// Attaches the built-in per-VM capability-checked HTTP transport when
/// `http-client` is enabled. Used for operators opened from JS configuration
/// and for default named registrations; the operator's existing base HTTP
/// transport is replaced rather than inspected.
#[cfg(feature = "http-client")]
pub(crate) fn attach_vm_transport(op: Operator, sys: &System) -> Result<Operator, JsError> {
    let transport =
        crate::transport::NshHttpTransport::new(sys.access.clone(), sys.refuse_connections.clone())
            .map_err(|err| error::from_opendal(err, "open", None))?;
    let ctx = op
        .base_context()
        .with_http_transport(transport.into_transporter());
    Ok(op.with_context(ctx))
}

#[cfg(not(feature = "http-client"))]
pub(crate) fn attach_vm_transport(op: Operator, _sys: &System) -> Result<Operator, JsError> {
    Ok(attach_denied_transport(op))
}

/// Wraps the operator's existing host-configured HTTP transport as the
/// per-hop delegate for a registration explicitly opting into
/// [`NamedTransport::HostSingleHop`]. See [`crate::transport`] for the host
/// single-hop contract.
#[cfg(feature = "http-client")]
pub(crate) fn attach_host_transport(op: Operator, sys: &System) -> Result<Operator, JsError> {
    let base_ctx = op.base_context().clone();
    let transport = crate::transport::NshHttpTransport::with_host_transport(
        base_ctx.http_transport().clone(),
        sys.access.clone(),
        sys.refuse_connections.clone(),
    );
    let ctx = base_ctx.with_http_transport(transport.into_transporter());
    Ok(op.with_context(ctx))
}

#[cfg(not(feature = "http-client"))]
pub(crate) fn attach_host_transport(op: Operator, _sys: &System) -> Result<Operator, JsError> {
    Ok(attach_denied_transport(op))
}

fn validate_fs_root(cfg: &mut BTreeMap<String, String>, sys: &System) -> Result<(), JsError> {
    let Some(raw_root) = cfg.get("root").cloned() else {
        return Err(JsError::Type(
            "OpenDAL.open(\"fs\"): `root` option is required".into(),
        ));
    };
    let Some(data_dir) = sys.data_dir.as_deref() else {
        return Err(JsError::access_denied(
            "filesystem access requires a configured app data directory",
            "fs",
            &raw_root,
        ));
    };

    let path = std::path::Path::new(&raw_root);
    let resolved = sys
        .access
        .authorize_file_with_paths(path, data_dir, &sys.paths, false)
        .map_err(|refusal| JsError::access_denied(refusal.to_string(), "fs", &raw_root))?;

    // Check write permission too if the caller is opening an unrestricted fs
    // operator (unless they explicitly asked for read-only via capabilities;
    // OpenDAL `fs` operator allows writes once opened).
    sys.access
        .authorize_file_with_paths(path, data_dir, &sys.paths, true)
        .map_err(|refusal| JsError::access_denied(refusal.to_string(), "fs", &raw_root))?;

    cfg.insert("root".into(), resolved.to_string_lossy().into_owned());
    Ok(())
}

#[cfg(all(test, feature = "http-client", feature = "memory"))]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::{SocketAddr, TcpListener};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::thread;
    use std::time::Duration;

    use futures_util::stream;
    use http::{Request, Response, StatusCode};
    use nsh_core::access::{Access, Capabilities, HostPattern};
    use nsh_core::element::EngineContext;
    use opendal::{Buffer, HttpBody, HttpTransport, HttpTransporter};

    use crate::storage::OpenDAL;

    struct MarkerTransport {
        called: Arc<AtomicBool>,
    }

    impl HttpTransport for MarkerTransport {
        async fn fetch(&self, _req: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
            self.called.store(true, Ordering::SeqCst);
            let body = HttpBody::new(stream::iter([Ok(Buffer::from("ok"))]), Some(2));
            Ok(Response::builder()
                .status(StatusCode::OK)
                .body(body)
                .unwrap())
        }
    }

    fn memory_operator_with_host_transport(called: &Arc<AtomicBool>) -> Operator {
        ensure_opendal_initialized();
        let host = HttpTransporter::new(MarkerTransport {
            called: called.clone(),
        });
        let op = Operator::via_iter("memory", std::iter::empty::<(String, String)>()).unwrap();
        let base_ctx = op.base_context().with_http_transport(host);
        op.with_context(base_ctx)
    }

    fn allow_hosts(hosts: &[&str]) -> System {
        let mut caps = Capabilities::default();
        for host in hosts {
            caps.network.hosts.push(HostPattern::new(host).unwrap());
        }
        let mut sys = System::default();
        sys.access = Arc::new(Access {
            declared: caps,
            granted: None,
        });
        sys
    }

    fn spawn_redirect_response(location: &'static str) -> (SocketAddr, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            let mut seen = Vec::new();
            let mut buf = [0u8; 256];
            while !seen.windows(4).any(|w| w == b"\r\n\r\n") {
                let n = stream.read(&mut buf).unwrap();
                if n == 0 {
                    break;
                }
                seen.extend_from_slice(&buf[..n]);
            }
            write!(
                stream,
                "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            )
            .unwrap();
            stream.flush().unwrap();
        });
        (addr, server)
    }

    async fn assert_default_named_denies_redirect(name: &str, scope: Option<&NamedOperators>) {
        let host_called = Arc::new(AtomicBool::new(false));
        let operator = memory_operator_with_host_transport(&host_called);
        match scope {
            Some(scope) => scope.register(name, operator),
            None => register_named(name, operator),
        }
        let _guard = scope.map(|scope| EngineContext::default().with(scope.clone()).enter());

        let (addr, server) = spawn_redirect_response("https://evil.example.net/steal");
        let sys = allow_hosts(&["127.0.0.1"]);
        let storage = OpenDAL::named(name.into(), sys).unwrap();
        let req = Request::get(format!("http://{addr}/start"))
            .body(Buffer::new())
            .unwrap();
        let err = storage
            .operator()
            .base_context()
            .http_transport()
            .send(req)
            .await
            .unwrap_err();
        let denied = crate::error::from_opendal(err, "read", Some("key"));

        assert_eq!(denied.code(), Some("ERR_ACCESS_DENIED"));
        assert_eq!(
            match denied {
                nsh_core::element::JsError::Fields(fields) => fields
                    .field("resource")
                    .and_then(|v| v.as_str())
                    .map(str::to_owned),
                _ => None,
            },
            Some("https://evil.example.net/steal".to_owned())
        );
        assert!(!host_called.load(Ordering::SeqCst));
        if scope.is_none() {
            assert!(unregister_named(name).is_some());
        }
        server.join().unwrap();
    }

    #[tokio::test]
    async fn default_named_selection_uses_builtin_transport() {
        let scope = NamedOperators::new();
        assert_default_named_denies_redirect("scoped-default", Some(&scope)).await;
        assert_default_named_denies_redirect("global-default", None).await;
    }

    #[tokio::test]
    async fn host_single_hop_opt_in_preserves_host_transport() {
        ensure_opendal_initialized();

        let scoped_called = Arc::new(AtomicBool::new(false));
        let scope = NamedOperators::new();
        scope.register_with(
            "scoped-host",
            memory_operator_with_host_transport(&scoped_called),
            NamedTransport::HostSingleHop,
        );
        let sys = allow_hosts(&["s3.example.com"]);
        {
            let _guard = EngineContext::default().with(scope).enter();
            let storage = OpenDAL::named("scoped-host".into(), sys.clone()).unwrap();
            let req = Request::get("https://s3.example.com/key")
                .body(Buffer::new())
                .unwrap();
            let resp = storage
                .operator()
                .base_context()
                .http_transport()
                .send(req)
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            assert_eq!(resp.into_body().to_vec(), b"ok");
        }
        assert!(scoped_called.load(Ordering::SeqCst));

        let global_called = Arc::new(AtomicBool::new(false));
        register_named_with(
            "global-host",
            memory_operator_with_host_transport(&global_called),
            NamedTransport::HostSingleHop,
        );
        let storage = OpenDAL::named("global-host".into(), sys).unwrap();
        let req = Request::get("https://s3.example.com/key")
            .body(Buffer::new())
            .unwrap();
        let resp = storage
            .operator()
            .base_context()
            .http_transport()
            .send(req)
            .await
            .unwrap();
        assert_eq!(resp.into_body().to_vec(), b"ok");
        assert!(global_called.load(Ordering::SeqCst));
        assert!(unregister_named("global-host").is_some());
    }
}

#[cfg(all(test, feature = "memory", not(feature = "http-client")))]
mod no_http_client_tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    use http::{Request, Response};
    use nsh_core::access::Access;
    use nsh_core::element::EngineContext;
    use opendal::{Buffer, Error, ErrorKind, HttpBody, HttpTransport, HttpTransporter};

    use crate::storage::OpenDAL;

    struct DummyTransport {
        called: Arc<AtomicBool>,
    }

    impl DummyTransport {
        fn record(&self) -> opendal::Result<Response<HttpBody>> {
            self.called.store(true, Ordering::SeqCst);
            Err(Error::new(ErrorKind::Unexpected, "dummy transport reached"))
        }
    }

    impl HttpTransport for DummyTransport {
        #[cfg(not(target_arch = "wasm32"))]
        async fn fetch(&self, _req: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
            self.record()
        }

        #[cfg(target_arch = "wasm32")]
        async fn fetch(&self, _req: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
            self.record()
        }
    }

    fn memory_operator_with_dummy(called: &Arc<AtomicBool>) -> Operator {
        ensure_opendal_initialized();
        let op = Operator::via_iter("memory", std::iter::empty::<(String, String)>()).unwrap();
        let host = HttpTransporter::new(DummyTransport {
            called: called.clone(),
        });
        let base_ctx = op.base_context().with_http_transport(host);
        op.with_context(base_ctx)
    }

    #[tokio::test]
    async fn feature_off_js_named_denies_http_and_keeps_local_and_rust_operator() {
        for (name, scoped, transport) in [
            ("off-global", false, NamedTransport::BuiltIn),
            ("off-scoped", true, NamedTransport::BuiltIn),
            ("off-host", false, NamedTransport::HostSingleHop),
        ] {
            let dummy_called = Arc::new(AtomicBool::new(false));
            let operator = memory_operator_with_dummy(&dummy_called);
            let scope = NamedOperators::new();
            if scoped {
                scope.register_with(name, operator, transport);
            } else {
                register_named_with(name, operator, transport);
            }
            let _guard = scoped.then(|| EngineContext::default().with(scope.clone()).enter());

            let mut sys = System::default();
            sys.access = Arc::new(Access::all());
            let storage = OpenDAL::named(name.into(), sys).unwrap();
            let req = Request::get("https://blob.example.com/object?sv=2024&sig=dummy-off-secret")
                .body(Buffer::new())
                .unwrap();
            let err = storage
                .operator()
                .base_context()
                .http_transport()
                .send(req)
                .await
                .unwrap_err();
            let denied = crate::error::from_opendal(err, "read", Some("key"));

            assert_eq!(denied.code(), Some("ERR_ACCESS_DENIED"));
            match &denied {
                JsError::Fields(fields) => {
                    assert_eq!(
                        fields.field("permission").and_then(|v| v.as_str()),
                        Some("network")
                    );
                    let resource = fields.field("resource").and_then(|v| v.as_str()).unwrap();
                    assert!(resource.contains("blob.example.com/object"));
                    assert!(resource.contains("sig=[REDACTED]"));
                    assert!(!resource.contains("dummy-off-secret"));
                }
                other => panic!("expected Fields, got {other:?}"),
            }
            assert!(!dummy_called.load(Ordering::SeqCst));

            storage
                .operator()
                .write("value.txt", "local")
                .await
                .unwrap();
            let value = storage.operator().read("value.txt").await.unwrap();
            assert_eq!(value.to_vec(), b"local");

            let rust_operator = if scoped {
                scope.get(name).unwrap()
            } else {
                named_operator(name).unwrap()
            };
            let req = Request::get("https://blob.example.com/key")
                .body(Buffer::new())
                .unwrap();
            let err = rust_operator
                .base_context()
                .http_transport()
                .send(req)
                .await
                .unwrap_err();
            assert!(dummy_called.load(Ordering::SeqCst));
            assert!(err.to_string().contains("dummy transport reached"));

            drop(_guard);
            if !scoped {
                assert!(unregister_named(name).is_some());
            }
        }
    }
}
