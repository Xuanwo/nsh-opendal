//! Service discovery, operator construction, and host-managed named operators.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, LazyLock, RwLock};

use nsh_core::element::{JsError, engine_context};
use opendal::Operator;

use crate::error;

/// Engine-scoped registry of host-constructed [`Operator`] instances.
///
/// Inject a `NamedOperators` into an engine via `EngineContext::default().with(named)`
/// (`EngineConfig::context`) to isolate `OpenDAL.named(...)` per engine in
/// multi-engine processes. When present in the engine context, `OpenDAL.named`
/// reads only from that scope and does not fall back to the process-wide
/// [`register_named`] table.
#[derive(Clone, Default)]
pub struct NamedOperators {
    entries: Arc<RwLock<HashMap<String, Operator>>>,
}

impl std::fmt::Debug for NamedOperators {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let count = self.entries.read().unwrap_or_else(|e| e.into_inner()).len();
        f.debug_struct("NamedOperators")
            .field("count", &count)
            .finish()
    }
}

impl NamedOperators {
    /// Creates an empty engine-scoped registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers `operator` under `name`, replacing any existing entry.
    pub fn register(&self, name: impl Into<String>, operator: Operator) {
        self.entries
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(name.into(), operator);
    }

    /// Removes and returns the operator registered under `name`, if any.
    pub fn unregister(&self, name: &str) -> Option<Operator> {
        self.entries
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .remove(name)
    }

    /// Returns a clone of the operator registered under `name`, if any.
    pub fn get(&self, name: &str) -> Option<Operator> {
        self.entries
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(name)
            .cloned()
    }
}

/// Process-wide named operators registered by Rust host code so TSX can open
/// pre-authenticated storages by name (`OpenDAL.named("uploads")`) without
/// passing cloud credentials into JavaScript.
static NAMED_OPERATORS: LazyLock<NamedOperators> = LazyLock::new(NamedOperators::new);

/// Registers a Rust-constructed [`Operator`] under `name` in the process-wide
/// table so TSX (and Rust) code can obtain it via `OpenDAL.named(name)` /
/// [`named_operator`].
pub fn register_named(name: impl Into<String>, operator: Operator) {
    NAMED_OPERATORS.register(name, operator);
}

/// Removes a previously registered process-wide named operator, returning it
/// if present.
pub fn unregister_named(name: &str) -> Option<Operator> {
    NAMED_OPERATORS.unregister(name)
}

/// Looks up a previously registered process-wide named operator.
pub fn named_operator(name: &str) -> Option<Operator> {
    NAMED_OPERATORS.get(name)
}

/// Resolves a named operator for JS `OpenDAL.named(name)`.
///
/// Uses the current engine's [`NamedOperators`] context when configured (with
/// no fallback to the process-wide table), otherwise falls back to the
/// process-wide table.
pub(crate) fn resolve_named(name: &str) -> Option<Operator> {
    if let Some(scoped) = engine_context::<NamedOperators>() {
        scoped.get(name)
    } else {
        named_operator(name)
    }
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

#[cfg(target_arch = "wasm32")]
struct WasmExecutor;

#[cfg(target_arch = "wasm32")]
impl opendal::Execute for WasmExecutor {
    fn execute(&self, f: opendal::raw::BoxedStaticFuture<()>) {
        wasm_bindgen_futures::spawn_local(f);
    }
}

/// Ensures OpenDAL's built-in service registry, HTTP transport, and platform
/// executor are initialized.
pub(crate) fn ensure_opendal_initialized() {
    #[cfg(target_arch = "wasm32")]
    opendal::Executor::install_default(WasmExecutor);
    opendal::install_default();
}

/// Opens an [`Operator`] requested from JS via [`Operator::via_iter`].
pub(crate) fn open_from_js(
    scheme: &str,
    config: BTreeMap<String, String>,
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
    Operator::via_iter(scheme.as_str(), config)
        .map_err(|err| error::from_opendal(err, "open", None))
}

#[cfg(all(test, feature = "r2"))]
mod tests {
    use super::*;

    #[test]
    fn open_from_js_accepts_r2_config() {
        let mut cfg = BTreeMap::new();
        cfg.insert("bucket".into(), "example-bucket".into());
        cfg.insert("account_id".into(), "example-account".into());
        cfg.insert("access_key_id".into(), "example-ak".into());
        cfg.insert("secret_access_key".into(), "example-sk".into());

        let op = open_from_js("r2", cfg).expect("r2 should open cleanly");
        assert_eq!(op.info().scheme(), "r2");
        let capability = op.info().capability();
        assert!(capability.presign_read());
        assert!(capability.delete_with_recursive());
        assert!(capability.delete_with_if_match());
        assert!(capability.copy_with_if_not_exists());
        assert!(capability.copy_with_if_match());
        assert!(capability.stat_with_if_match());
    }
}
