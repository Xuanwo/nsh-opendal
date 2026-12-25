//! Service discovery, operator construction, and host-managed named operators.

use std::collections::{BTreeMap, HashMap};
use std::sync::{LazyLock, RwLock};

use nsh_core::element::{JsError, System};
use opendal::Operator;

use crate::error;

/// Process-wide named operators registered by Rust host code so TSX can open
/// pre-authenticated storages by name (`OpenDAL.named("uploads")`) without
/// passing cloud credentials into JavaScript.
static NAMED_OPERATORS: LazyLock<RwLock<HashMap<String, Operator>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

/// Registers a Rust-constructed [`Operator`] under `name` so TSX (and Rust)
/// code can obtain it via `OpenDAL.named(name)` / [`named_operator`].
///
/// Replacing an existing name updates the stored operator for subsequent
/// `named()` calls.
pub fn register_named(name: impl Into<String>, operator: Operator) {
    NAMED_OPERATORS
        .write()
        .unwrap_or_else(|e| e.into_inner())
        .insert(name.into(), operator);
}

/// Removes a previously registered named operator, returning it if present.
pub fn unregister_named(name: &str) -> Option<Operator> {
    NAMED_OPERATORS
        .write()
        .unwrap_or_else(|e| e.into_inner())
        .remove(name)
}

/// Looks up a previously registered named operator.
pub fn named_operator(name: &str) -> Option<Operator> {
    NAMED_OPERATORS
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .get(name)
        .cloned()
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
/// - For cloud services, constructs typed OpenDAL builders with explicit
///   inline credentials or anonymous access only; host environment variables,
///   local credential files, metadata endpoints, and external CLI tools are
///   never consulted.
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

    #[cfg(any(
        feature = "s3",
        feature = "r2",
        feature = "oss",
        feature = "gcs",
        feature = "azblob",
        feature = "gdrive"
    ))]
    if let Some(result) = crate::cloud::open(&scheme, &config) {
        let op = result?;
        return attach_vm_transport(op, sys);
    }

    let mut cfg = config;
    if scheme == "fs" {
        validate_fs_root(&mut cfg, sys)?;
    }

    let op = Operator::via_iter(scheme.as_str(), cfg)
        .map_err(|err| error::from_opendal(err, "open", None))?;

    attach_vm_transport(op, sys)
}

/// Attaches the per-VM capability-checked HTTP transport when `http-client`
/// is enabled.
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
