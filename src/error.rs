//! Error conversion between Apache OpenDAL and NSH's typed `JsError`.

use nsh_core::element::{JsError, codes};

/// Maps an [`opendal::Error`] to an NSH [`JsError`] with a stable Node/NSH
/// error `code`.
pub(crate) fn from_opendal(err: opendal::Error, op: &'static str, path: Option<&str>) -> JsError {
    use opendal::ErrorKind;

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
