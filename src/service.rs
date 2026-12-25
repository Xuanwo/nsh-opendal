//! Service discovery, operator construction, and host-managed named operators.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, LazyLock, RwLock};

use nsh_core::element::{JsError, System};
use opendal::Operator;

use crate::error;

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
    inner: Arc<RwLock<HashMap<String, Operator>>>,
}

impl NamedOperators {
    /// Creates an empty engine-scoped operator map.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers or replaces `operator` under `name` in this scope.
    pub fn register(&self, name: impl Into<String>, operator: Operator) {
        self.inner
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(name.into(), operator);
    }

    /// Removes the operator under `name`, returning it if present.
    pub fn unregister(&self, name: &str) -> Option<Operator> {
        self.inner
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .remove(name)
    }

    /// Returns the operator under `name`, if registered in this scope.
    pub fn get(&self, name: &str) -> Option<Operator> {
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
/// map so TSX (and Rust) code can obtain it via `OpenDAL.named(name)` /
/// [`named_operator`].
///
/// Engines configured with an engine-scoped [`NamedOperators`] do not read
/// this process-wide map. Replacing an existing name updates the stored
/// operator for subsequent `named()` calls.
pub fn register_named(name: impl Into<String>, operator: Operator) {
    GLOBAL_NAMED_OPERATORS.register(name, operator);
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
    if let Some(operators) = nsh_core::element::engine_context::<NamedOperators>() {
        return operators.get(name);
    }
    GLOBAL_NAMED_OPERATORS.get(name)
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

/// Attaches the per-VM capability-checked HTTP transport when `http-client`
/// is enabled. Used for operators opened from JS configuration.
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
    Ok(op)
}

/// Attaches a per-VM capability-checked transport while preserving the
/// operator's existing host-configured HTTP transport (proxy, mTLS, or custom
/// transport) as the per-hop delegate. See [`crate::transport`] for the host
/// transport contract.
#[cfg(feature = "http-client")]
pub(crate) fn attach_named_transport(op: Operator, sys: &System) -> Result<Operator, JsError> {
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
pub(crate) fn attach_named_transport(op: Operator, _sys: &System) -> Result<Operator, JsError> {
    Ok(op)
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
    use std::sync::atomic::{AtomicBool, Ordering};

    use futures_util::stream;
    use http::{Request, Response, StatusCode};
    use nsh_core::access::Access;
    use opendal::{Buffer, HttpBody, HttpTransport, HttpTransporter};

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

    #[tokio::test]
    async fn named_transport_preserves_host_configured_transport() {
        ensure_opendal_initialized();
        let called = Arc::new(AtomicBool::new(false));
        let host = HttpTransporter::new(MarkerTransport {
            called: called.clone(),
        });
        let op = Operator::via_iter("memory", std::iter::empty::<(String, String)>()).unwrap();
        let base_ctx = op.base_context().with_http_transport(host);
        let op = op.with_context(base_ctx);

        let mut sys = System::default();
        sys.access = Arc::new(Access::all());
        let op = attach_named_transport(op, &sys).unwrap();

        let req = Request::get("https://s3.example.com/key")
            .body(Buffer::new())
            .unwrap();
        let resp = op.base_context().http_transport().send(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(resp.into_body().to_vec(), b"ok");
        assert!(called.load(Ordering::SeqCst));
    }
}
