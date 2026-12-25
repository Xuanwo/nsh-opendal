//! Error conversion between Apache OpenDAL and NSH's typed `JsError`.

#[cfg(feature = "http-client")]
use std::fmt;

use nsh_core::element::{JsError, codes};

/// A structured transport-policy failure carried as an [`opendal::Error`]
/// source until [`from_opendal`] recovers it.
#[cfg(feature = "http-client")]
#[derive(Debug)]
pub(crate) enum TransportError {
    /// The transport refused a request or redirect hop against
    /// `capabilities.network`.
    NetworkDenied { message: String, resource: String },
    /// The host's `RefuseConnections` callback refused a request; its original
    /// [`JsError`] (class, message, and fields) is preserved verbatim.
    ConnectionRefused { error: JsError },
}

#[cfg(feature = "http-client")]
impl TransportError {
    fn to_js_error(&self) -> JsError {
        match self {
            Self::NetworkDenied { message, resource } => {
                JsError::access_denied(message.clone(), "network", resource.clone())
            }
            Self::ConnectionRefused { error } => error.clone(),
        }
    }
}

#[cfg(feature = "http-client")]
impl fmt::Display for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NetworkDenied { message, .. } => f.write_str(message),
            Self::ConnectionRefused { error } => f.write_str(error.message()),
        }
    }
}

#[cfg(feature = "http-client")]
impl std::error::Error for TransportError {}

/// Maps an [`opendal::Error`] to an NSH [`JsError`] with a stable Node/NSH
/// error `code`.
pub(crate) fn from_opendal(err: opendal::Error, op: &'static str, path: Option<&str>) -> JsError {
    use opendal::ErrorKind;

    #[cfg(feature = "http-client")]
    if let Some(transport) = find_transport_error(&err) {
        return transport.to_js_error();
    }

    let message = err.to_string();
    let mut js = match err.kind() {
        ErrorKind::NotFound => JsError::Error(message).with_code("ENOENT"),
        ErrorKind::PermissionDenied => JsError::Error(message).with_code("EACCES"),
        ErrorKind::AlreadyExists => JsError::Error(message).with_code("EEXIST"),
        ErrorKind::IsADirectory => JsError::Error(message).with_code("EISDIR"),
        ErrorKind::NotADirectory => JsError::Error(message).with_code("ENOTDIR"),
        ErrorKind::Unsupported => JsError::Error(message).with_code("ENOTSUP"),
        ErrorKind::RangeNotSatisfied => JsError::Range(message).with_code("ERR_OUT_OF_RANGE"),
        ErrorKind::ConfigInvalid => JsError::Type(message).with_code("EINVAL"),
        ErrorKind::IsSameFile => JsError::Error(message).with_code("EINVAL"),
        ErrorKind::ConditionNotMatch => JsError::Error(message).with_code("EAGAIN"),
        ErrorKind::RateLimited => JsError::Error(message).with_code("EAGAIN"),
        _ => JsError::Error(message).with_code("EIO"),
    };

    js = js.with("syscall", op);
    if let Some(path) = path {
        js = js.with("path", path);
    }
    js
}

/// Walks the full source chain because retry, layer, and credential wrappers
/// may change the outer OpenDAL error kind to `Unexpected` while preserving
/// the transport failure underneath.
#[cfg(feature = "http-client")]
fn find_transport_error(err: &opendal::Error) -> Option<&TransportError> {
    let mut source: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(current) = source {
        if let Some(found) = current.downcast_ref::<TransportError>() {
            return Some(found);
        }
        source = current.source();
    }
    None
}

/// Constructs an `ERR_NSH_QUOTA_EXCEEDED` error.
pub(crate) fn quota_exceeded(message: impl Into<String>) -> JsError {
    JsError::Error(message.into()).with_code(codes::QUOTA_EXCEEDED)
}

/// Constructs an `ERR_FEATURE_UNAVAILABLE_ON_PLATFORM` error for a service
/// that is not compiled into this host.
pub(crate) fn service_unavailable(scheme: &str) -> JsError {
    JsError::Error(format!(
        "opendal service `{scheme}` is not enabled in this build (enable its Cargo feature in nsh.json)"
    ))
    .with_code(codes::UNAVAILABLE)
}
