//! Error conversion between Apache OpenDAL and NSH's typed `JsError`.

use nsh_core::element::{JsError, codes};

/// Maps an [`opendal::Error`] to an NSH [`JsError`] with a stable Node/NSH
/// error `code`, the raw OpenDAL error `kind`, and OpenDAL's `temporary` retry
/// classification.
///
/// `ConditionNotMatch` reports a failed explicit precondition rather than a
/// retryable condition, so it uses `ERR_CONDITION_NOT_MATCH`; `RateLimited`
/// keeps `EAGAIN`. Code and kind are separate contracts.
pub(crate) fn from_opendal(err: opendal::Error, op: &'static str, path: Option<&str>) -> JsError {
    use opendal::ErrorKind;

    let kind = err.kind();
    let message = err.to_string();
    let mut js = match kind {
        ErrorKind::NotFound => JsError::Error(message).with_code("ENOENT"),
        ErrorKind::PermissionDenied => JsError::Error(message).with_code("EACCES"),
        ErrorKind::AlreadyExists => JsError::Error(message).with_code("EEXIST"),
        ErrorKind::IsADirectory => JsError::Error(message).with_code("EISDIR"),
        ErrorKind::NotADirectory => JsError::Error(message).with_code("ENOTDIR"),
        ErrorKind::Unsupported => JsError::Error(message).with_code("ENOTSUP"),
        ErrorKind::RangeNotSatisfied => JsError::Range(message).with_code("ERR_OUT_OF_RANGE"),
        ErrorKind::ConfigInvalid => JsError::Type(message).with_code("EINVAL"),
        ErrorKind::IsSameFile => JsError::Error(message).with_code("EINVAL"),
        ErrorKind::ConditionNotMatch => {
            JsError::Error(message).with_code("ERR_CONDITION_NOT_MATCH")
        }
        ErrorKind::RateLimited => JsError::Error(message).with_code("EAGAIN"),
        _ => JsError::Error(message).with_code("EIO"),
    };

    js = js.with("syscall", op);
    if let Some(path) = path {
        js = js.with("path", path);
    }
    js.with("kind", kind.into_static())
        .with("temporary", err.is_temporary())
}

/// Constructs an `ERR_FEATURE_UNAVAILABLE_ON_PLATFORM` error for a service
/// that is not compiled into this host.
pub(crate) fn service_unavailable(scheme: &str) -> JsError {
    JsError::Error(format!(
        "opendal service `{scheme}` is not enabled in this build (enable its Cargo feature in nsh.json)"
    ))
    .with_code(codes::UNAVAILABLE)
}

#[cfg(test)]
mod tests {
    use super::from_opendal;
    use nsh_core::element::{ErrorClass, JsError};
    use opendal::{Error, ErrorKind};

    fn assert_read_error(js: JsError, class: ErrorClass, code: &str, kind: &str, temporary: bool) {
        let JsError::Fields(fields) = js else {
            panic!("expected an error with fields");
        };
        assert_eq!(fields.class, class);
        assert_eq!(fields.field("code").and_then(|v| v.as_str()), Some(code));
        assert_eq!(fields.field("kind").and_then(|v| v.as_str()), Some(kind));
        assert_eq!(
            fields.field("temporary").and_then(|v| v.as_bool()),
            Some(temporary)
        );
        assert_eq!(
            fields.field("syscall").and_then(|v| v.as_str()),
            Some("read")
        );
        assert_eq!(
            fields.field("path").and_then(|v| v.as_str()),
            Some("bucket/key")
        );
    }

    #[test]
    fn maps_codes_and_exposes_kind_and_temporary() {
        let mappings = [
            (
                ErrorKind::Unexpected,
                ErrorClass::Error,
                "EIO",
                "Unexpected",
            ),
            (
                ErrorKind::Unsupported,
                ErrorClass::Error,
                "ENOTSUP",
                "Unsupported",
            ),
            (
                ErrorKind::ConfigInvalid,
                ErrorClass::Type,
                "EINVAL",
                "ConfigInvalid",
            ),
            (ErrorKind::NotFound, ErrorClass::Error, "ENOENT", "NotFound"),
            (
                ErrorKind::PermissionDenied,
                ErrorClass::Error,
                "EACCES",
                "PermissionDenied",
            ),
            (
                ErrorKind::IsADirectory,
                ErrorClass::Error,
                "EISDIR",
                "IsADirectory",
            ),
            (
                ErrorKind::NotADirectory,
                ErrorClass::Error,
                "ENOTDIR",
                "NotADirectory",
            ),
            (
                ErrorKind::AlreadyExists,
                ErrorClass::Error,
                "EEXIST",
                "AlreadyExists",
            ),
            (
                ErrorKind::RateLimited,
                ErrorClass::Error,
                "EAGAIN",
                "RateLimited",
            ),
            (
                ErrorKind::IsSameFile,
                ErrorClass::Error,
                "EINVAL",
                "IsSameFile",
            ),
            (
                ErrorKind::ConditionNotMatch,
                ErrorClass::Error,
                "ERR_CONDITION_NOT_MATCH",
                "ConditionNotMatch",
            ),
            (
                ErrorKind::RangeNotSatisfied,
                ErrorClass::Range,
                "ERR_OUT_OF_RANGE",
                "RangeNotSatisfied",
            ),
            (ErrorKind::Conflict, ErrorClass::Error, "EIO", "Conflict"),
            (
                ErrorKind::ChecksumMismatch,
                ErrorClass::Error,
                "EIO",
                "ChecksumMismatch",
            ),
        ];

        for (kind, class, code, kind_name) in mappings {
            let err = Error::new(kind, "test failure");
            let js = from_opendal(err, "read", Some("bucket/key"));
            assert_read_error(js, class, code, kind_name, false);
        }
    }

    #[test]
    fn temporary_follows_opendal_status_not_kind() {
        let limited = Error::new(ErrorKind::RateLimited, "slow down").set_temporary();
        assert!(limited.is_temporary());
        assert_read_error(
            from_opendal(limited, "read", Some("bucket/key")),
            ErrorClass::Error,
            "EAGAIN",
            "RateLimited",
            true,
        );

        let condition = Error::new(ErrorKind::ConditionNotMatch, "etag mismatch");
        assert!(!condition.is_temporary());
        assert_read_error(
            from_opendal(condition, "read", Some("bucket/key")),
            ErrorClass::Error,
            "ERR_CONDITION_NOT_MATCH",
            "ConditionNotMatch",
            false,
        );

        let unexpected = Error::new(ErrorKind::Unexpected, "retry later").set_temporary();
        assert!(unexpected.is_temporary());
        assert_read_error(
            from_opendal(unexpected, "read", Some("bucket/key")),
            ErrorClass::Error,
            "EIO",
            "Unexpected",
            true,
        );

        let persistent = Error::new(ErrorKind::RateLimited, "still limited").set_persistent();
        assert!(!persistent.is_temporary());
        assert_read_error(
            from_opendal(persistent, "read", Some("bucket/key")),
            ErrorClass::Error,
            "EAGAIN",
            "RateLimited",
            false,
        );
    }

    #[test]
    fn open_error_omits_path_when_absent() {
        let err = Error::new(ErrorKind::ConfigInvalid, "bad config");
        let JsError::Fields(fields) = from_opendal(err, "open", None) else {
            panic!("expected an error with fields");
        };
        assert_eq!(fields.class, ErrorClass::Type);
        assert_eq!(
            fields.field("code").and_then(|v| v.as_str()),
            Some("EINVAL")
        );
        assert_eq!(
            fields.field("kind").and_then(|v| v.as_str()),
            Some("ConfigInvalid")
        );
        assert_eq!(
            fields.field("temporary").and_then(|v| v.as_bool()),
            Some(false)
        );
        assert_eq!(
            fields.field("syscall").and_then(|v| v.as_str()),
            Some("open")
        );
        assert!(fields.field("path").is_none());
    }
}
