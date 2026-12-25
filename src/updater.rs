//! Private object-storage transport for NSH's `nsh/updater`.
//!
//! NSH's updater validates that feed and asset URLs use `https:` (or loopback
//! `http:` for local testing), and passes every download (app archives, APKs,
//! OTA `.nshpkg`, extension `.nshpkg`, delta patches, manifests, signatures,
//! and release notes) through [`nsh_core::runtime::set_updater_transport`].
//!
//! [`UpdaterRouter`] maps trusted HTTPS URL prefixes to OpenDAL [`Operator`]
//! instances and streams bytes with range resume (`from`), `If-Match` when
//! supported, HTTP 416 handling, and permanent error mapping (`HTTP 403` /
//! `HTTP 404`) so NSH's retry loop does not repeatedly retry permanent errors.

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use futures_util::TryStreamExt;
use nsh_core::runtime::{UpdaterSink, set_updater_transport};
use opendal::{ErrorKind, Operator};
use percent_encoding::percent_decode_str;
use url::Url;

/// Default per-chunk / request stall timeout when reading update objects.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(60);

/// A single HTTPS prefix route backed by an OpenDAL [`Operator`].
#[derive(Clone)]
struct Route {
    origin: String,
    url_prefix: String,
    key_prefix: String,
    operator: Operator,
}

/// Routes NSH updater HTTPS URLs to one or more OpenDAL [`Operator`] backends.
#[derive(Clone)]
pub struct UpdaterRouter {
    routes: Vec<Route>,
    timeout: Duration,
}

impl Default for UpdaterRouter {
    fn default() -> Self {
        Self::new()
    }
}

impl UpdaterRouter {
    /// Creates an empty router with a 60-second I/O stall timeout.
    pub fn new() -> Self {
        Self {
            routes: Vec::new(),
            timeout: DEFAULT_TIMEOUT,
        }
    }

    /// Overrides the per-operation / per-chunk stall timeout.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Maps HTTPS URLs matching `base_url` (exact origin + path prefix) to
    /// `operator` under `key_prefix`.
    ///
    /// For example, mapping `"https://updates.example.com/releases/"` to
    /// `key_prefix = "releases/"` routes
    /// `"https://updates.example.com/releases/latest.json"` to
    /// `"releases/latest.json"` on `operator`.
    pub fn route(
        mut self,
        base_url: &str,
        operator: Operator,
        key_prefix: impl Into<String>,
    ) -> Result<Self, String> {
        let parsed = Url::parse(base_url).map_err(|e| format!("invalid base URL: {e}"))?;
        if !matches!(parsed.scheme(), "https" | "http") {
            return Err(format!(
                "updater route must use https or http scheme, got `{}`",
                parsed.scheme()
            ));
        }
        let origin = parsed.origin().ascii_serialization();
        let mut url_prefix = parsed.path().to_owned();
        if !url_prefix.ends_with('/') {
            url_prefix.push('/');
        }
        let key_prefix = key_prefix.into().trim_start_matches('/').to_owned();
        self.routes.push(Route {
            origin,
            url_prefix,
            key_prefix,
            operator,
        });
        Ok(self)
    }

    /// Resolves `url` to the matching `(Operator, object_key)`, rejecting any
    /// unconfigured origin, prefix, empty or unsafe decoded path segment.
    pub fn resolve(&self, url: &str) -> Result<(Operator, String), String> {
        let parsed = Url::parse(url).map_err(|e| format!("invalid update URL `{url}`: {e}"))?;
        let origin = parsed.origin().ascii_serialization();
        let path = parsed.path();

        for route in &self.routes {
            if route.origin != origin {
                continue;
            }
            let Some(rest) = path.strip_prefix(&route.url_prefix) else {
                continue;
            };
            let decoded = decode_path_segments(rest).map_err(|reason| {
                log::warn!("forbidden update path `{url}`: {reason}");
                "HTTP 403".to_owned()
            })?;
            let key = if route.key_prefix.is_empty() {
                decoded
            } else if route.key_prefix.ends_with('/') {
                format!("{}{decoded}", route.key_prefix)
            } else {
                format!("{}/{decoded}", route.key_prefix)
            };
            return Ok((route.operator.clone(), key));
        }

        log::warn!("forbidden update URL `{url}`: no OpenDAL updater route matches");
        Err("HTTP 403".to_owned())
    }

    /// Executes a synchronous updater download from byte offset `from`,
    /// streaming chunks into `sink`.
    pub fn fetch(&self, url: &str, from: u64, sink: UpdaterSink<'_>) -> Result<(), String> {
        let (op, key) = self.resolve(url)?;
        let timeout = self.timeout;
        shared_runtime()?.block_on(stream_object(&op, &key, from, timeout, sink))
    }

    /// Installs this router as NSH's process-wide updater transport via
    /// [`nsh_core::runtime::set_updater_transport`].
    ///
    /// Call this inside `Registry::setup` (or at host startup before the first
    /// update check). Only the first call in a process takes effect.
    pub fn install(self) {
        let router = Arc::new(self);
        set_updater_transport(move |url, from, sink| router.fetch(url, from, sink));
    }
}

/// Convenience helper equivalent to `router.install()`.
pub fn install_updater_transport(router: UpdaterRouter) {
    router.install();
}

/// Decodes each URL path segment exactly once before building the OpenDAL
/// object key, rejecting empty segments and decoded path traversal or
/// separator characters.
fn decode_path_segments(rest: &str) -> Result<String, &'static str> {
    let mut decoded = String::with_capacity(rest.len());
    for raw in rest.split('/') {
        if raw.is_empty() {
            return Err("empty path segment");
        }
        let segment = percent_decode_str(raw)
            .decode_utf8()
            .map_err(|_| "path segment is not valid UTF-8")?;
        if segment.is_empty()
            || segment == "."
            || segment == ".."
            || segment.contains('/')
            || segment.contains('\\')
        {
            return Err("unsafe path segment");
        }
        if !decoded.is_empty() {
            decoded.push('/');
        }
        decoded.push_str(&segment);
    }
    Ok(decoded)
}

fn shared_runtime() -> Result<&'static tokio::runtime::Runtime, String> {
    static RUNTIME: OnceLock<Result<tokio::runtime::Runtime, String>> = OnceLock::new();
    let rt = RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("nsh-opendal-updater")
            .enable_all()
            .build()
            .map_err(|e| format!("failed to start updater tokio runtime: {e}"))
    });
    rt.as_ref().map_err(Clone::clone)
}

async fn stream_object(
    op: &Operator,
    key: &str,
    from: u64,
    timeout: Duration,
    sink: UpdaterSink<'_>,
) -> Result<(), String> {
    let meta = tokio::time::timeout(timeout, op.stat(key))
        .await
        .map_err(|_| format!("timed out stating update object `{key}`"))?
        .map_err(|err| format_updater_error(err, key))?;

    if !meta.is_file() {
        log::debug!("update object `{key}` is not a file");
        return Err("HTTP 404".to_owned());
    }

    let total = meta.content_length();
    if from >= total {
        // NSH treats a successful transfer with no bytes at `from >= total` as
        // HTTP 416 / already-complete resume and validates the partial file.
        return Ok(());
    }

    let mut req = op.reader_with(key);
    if op.info().capability().read_with_if_match()
        && let Some(etag) = meta.etag()
    {
        req = req.if_match(etag);
    }

    let reader = tokio::time::timeout(timeout, req)
        .await
        .map_err(|_| format!("timed out opening update object `{key}`"))?
        .map_err(|err| format_updater_error(err, key))?;

    let mut stream = tokio::time::timeout(timeout, reader.into_bytes_stream(from..total))
        .await
        .map_err(|_| format!("timed out starting update stream `{key}`"))?
        .map_err(|err| format_updater_error(err, key))?;

    let mut at = from;
    while let Some(chunk) = tokio::time::timeout(timeout, stream.try_next())
        .await
        .map_err(|_| format!("timed out reading update stream `{key}`"))?
        .map_err(|err| format_updater_io_error(err, key))?
    {
        if chunk.is_empty() {
            continue;
        }
        // Propagate sink errors verbatim (cancel, size overflow, disk error).
        sink(at, &chunk, Some(total))?;
        at += chunk.len() as u64;
    }

    if at != total {
        return Err(format!(
            "truncated update object `{key}`: expected {total} bytes, got {at}"
        ));
    }

    Ok(())
}

/// Formats permanent OpenDAL errors as exact HTTP status strings recognized by
/// NSH's `is_transient` retry classifier so 403/404 are not retried 5 times.
fn format_updater_error(err: opendal::Error, key: &str) -> String {
    match err.kind() {
        ErrorKind::NotFound => {
            log::debug!("update object `{key}` not found: {err}");
            "HTTP 404".to_owned()
        }
        ErrorKind::PermissionDenied => {
            log::warn!("permission denied reading update object `{key}`: {err}");
            "HTTP 403".to_owned()
        }
        _ => format!("failed to fetch update object `{key}`: {err}"),
    }
}

/// Maps stream read errors surfaced as `std::io::Error` with the same exact
/// permanent status strings as [`format_updater_error`].
fn format_updater_io_error(err: std::io::Error, key: &str) -> String {
    match err.kind() {
        std::io::ErrorKind::NotFound => {
            log::debug!("update object `{key}` not found while reading: {err}");
            "HTTP 404".to_owned()
        }
        std::io::ErrorKind::PermissionDenied => {
            log::warn!("permission denied reading update object `{key}`: {err}");
            "HTTP 403".to_owned()
        }
        _ => format!("failed reading update stream `{key}`: {err}"),
    }
}

#[cfg(all(test, feature = "memory"))]
mod tests {
    use super::*;

    fn mem_op() -> Operator {
        crate::service::ensure_opendal_initialized();
        Operator::via_iter("memory", std::iter::empty::<(String, String)>()).unwrap()
    }

    #[test]
    fn routes_and_streams_full_and_resumed_updates() {
        let op = mem_op();
        shared_runtime()
            .unwrap()
            .block_on(op.write("releases/app.nshpkg", b"0123456789".to_vec()))
            .unwrap();

        let router = UpdaterRouter::new()
            .route("https://updates.example.com/pkg/", op, "releases/")
            .unwrap();

        // Full read.
        let mut received = Vec::new();
        let mut seen_total = None;
        router
            .fetch(
                "https://updates.example.com/pkg/app.nshpkg",
                0,
                &mut |offset, chunk, total| {
                    assert_eq!(offset as usize, received.len());
                    received.extend_from_slice(chunk);
                    seen_total = total;
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(received, b"0123456789");
        assert_eq!(seen_total, Some(10));

        // Resumed read from offset 4.
        let mut tail = Vec::new();
        router
            .fetch(
                "https://updates.example.com/pkg/app.nshpkg",
                4,
                &mut |offset, chunk, total| {
                    assert_eq!(offset, 4 + tail.len() as u64);
                    assert_eq!(total, Some(10));
                    tail.extend_from_slice(chunk);
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(tail, b"456789");

        // Offset >= total returns Ok(()) without invoking sink (416 semantics).
        let mut called = false;
        router
            .fetch(
                "https://updates.example.com/pkg/app.nshpkg",
                10,
                &mut |_, _, _| {
                    called = true;
                    Ok(())
                },
            )
            .unwrap();
        assert!(!called);
    }

    fn resolve_key(router: &UpdaterRouter, url: &str) -> String {
        match router.resolve(url) {
            Ok((_, key)) => key,
            Err(err) => panic!("expected `{url}` to resolve, got `{err}`"),
        }
    }

    fn resolve_error(router: &UpdaterRouter, url: &str) -> String {
        match router.resolve(url) {
            Ok((_, key)) => panic!("expected `{url}` to be forbidden, got key `{key}`"),
            Err(err) => err,
        }
    }

    #[test]
    fn rejects_traversal_and_returns_exact_http_statuses() {
        let op = mem_op();
        let router = UpdaterRouter::new()
            .route("https://updates.example.com/pkg/", op, "releases/")
            .unwrap();

        assert_eq!(
            resolve_error(&router, "https://other.example.com/pkg/a"),
            "HTTP 403"
        );
        for url in [
            "https://updates.example.com/pkg/../secret.txt",
            "https://updates.example.com/pkg/%2e%2e/secret.txt",
            "https://updates.example.com/pkg/..%2fsecret.txt",
            "https://updates.example.com/pkg/a%2Fb.txt",
            "https://updates.example.com/pkg/a%5Cb.txt",
            "https://updates.example.com/pkg/nested//file.txt",
        ] {
            assert_eq!(resolve_error(&router, url), "HTTP 403", "{url}");
        }

        let err = router
            .fetch(
                "https://updates.example.com/pkg/missing.json",
                0,
                &mut |_, _, _| Ok(()),
            )
            .unwrap_err();
        assert_eq!(err, "HTTP 404");
    }

    #[test]
    fn percent_decodes_each_path_segment_once() {
        let op = mem_op();
        shared_runtime().unwrap().block_on(async {
            op.write("releases/nested/app 1.nshpkg", b"space".to_vec())
                .await
                .unwrap();
            op.write("releases/a%20b.txt", b"literal-percent".to_vec())
                .await
                .unwrap();
            op.write("releases/a+b.txt", b"plus".to_vec())
                .await
                .unwrap();
        });

        let router = UpdaterRouter::new()
            .route("https://updates.example.com/pkg/", op, "releases/")
            .unwrap();

        assert_eq!(
            resolve_key(
                &router,
                "https://updates.example.com/pkg/nested/app%201.nshpkg"
            ),
            "releases/nested/app 1.nshpkg"
        );
        // Decode once: `%2520` -> literal `%20`, not a second decode to space.
        assert_eq!(
            resolve_key(&router, "https://updates.example.com/pkg/a%2520b.txt"),
            "releases/a%20b.txt"
        );
        // Percent decoding is not form decoding: `+` stays `+`.
        assert_eq!(
            resolve_key(&router, "https://updates.example.com/pkg/a+b.txt"),
            "releases/a+b.txt"
        );

        for (url, expected) in [
            (
                "https://updates.example.com/pkg/nested/app%201.nshpkg",
                &b"space"[..],
            ),
            (
                "https://updates.example.com/pkg/a%2520b.txt",
                &b"literal-percent"[..],
            ),
            ("https://updates.example.com/pkg/a%2Bb.txt", &b"plus"[..]),
        ] {
            let mut received = Vec::new();
            router
                .fetch(url, 0, &mut |_, chunk, _| {
                    received.extend_from_slice(chunk);
                    Ok(())
                })
                .unwrap();
            assert_eq!(received, expected, "{url}");
        }
    }

    #[test]
    fn maps_permanent_errors_to_exact_http_statuses() {
        let not_found = opendal::Error::new(ErrorKind::NotFound, "missing object details");
        assert_eq!(
            format_updater_error(not_found, "releases/app.nshpkg"),
            "HTTP 404"
        );
        let denied = opendal::Error::new(ErrorKind::PermissionDenied, "permission details");
        assert_eq!(
            format_updater_error(denied, "releases/app.nshpkg"),
            "HTTP 403"
        );

        let stream_not_found =
            std::io::Error::new(std::io::ErrorKind::NotFound, "stream disappeared");
        assert_eq!(
            format_updater_io_error(stream_not_found, "releases/app.nshpkg"),
            "HTTP 404"
        );
        let stream_denied = std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "stream permission details",
        );
        assert_eq!(
            format_updater_io_error(stream_denied, "releases/app.nshpkg"),
            "HTTP 403"
        );
    }
}
