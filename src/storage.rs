//! NSH `#[module]` and `#[class]` bindings for Apache OpenDAL.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures_core::Stream;
use nsh_core::element::{
    ClassDef, Held, JsError, JsHost, JsObject, JsOwned, Later, PropError, Quotas, Ret, System,
    TsTypes, class, module,
};
use opendal::{EntryMode, Operator};
use tokio::sync::Mutex;

use crate::{error, service};

/// Default maximum bytes returned by a single `read` / `readText` call (64 MiB).
pub const DEFAULT_MAX_READ_BYTES: usize = 64 * 1024 * 1024;
/// Default maximum entries returned by a single `list` call.
pub const DEFAULT_MAX_LIST_ENTRIES: usize = 10_000;
/// Maximum concurrent OpenDAL operations per VM.
const MAX_PENDING_OPS: usize = 1024;
/// Maximum in-flight bytes per VM across concurrent reads/writes (64 MiB).
const MAX_IN_FLIGHT_BYTES: usize = 64 * 1024 * 1024;
/// Maximum bytes buffered into one allocation step of a read or stream chunk.
const READ_CHUNK_BYTES: usize = 1024 * 1024;
/// Quota bucket for pending operations.
const QUOTA_PENDING: &str = "opendal.pending";
/// Quota bucket for in-flight bytes.
const QUOTA_BYTES: &str = "opendal.bytes";

fn take_pending(sys: &System) -> Result<Held, JsError> {
    sys.quotas
        .take(QUOTA_PENDING, MAX_PENDING_OPS)
        .ok_or_else(|| {
            error::quota_exceeded(format!(
                "opendal exceeded the per-runtime limit of {MAX_PENDING_OPS} pending operations"
            ))
        })
}

fn reserve_quota(quotas: &Quotas, len: usize) -> Result<Held, JsError> {
    quotas
        .reserve(QUOTA_BYTES, len, MAX_IN_FLIGHT_BYTES)
        .ok_or_else(|| {
            error::quota_exceeded(format!(
                "opendal exceeded the per-runtime limit of {MAX_IN_FLIGHT_BYTES} bytes in flight"
            ))
        })
}

fn reserve_bytes(sys: &System, len: usize) -> Result<Held, JsError> {
    reserve_quota(&sys.quotas, len)
}

/// A byte result that keeps the VM's in-flight byte quota held until JavaScript
/// takes the value.
#[derive(Debug)]
pub struct Holding<T> {
    value: T,
    _held: Vec<Held>,
}

impl<T> Holding<T> {
    fn new(value: T, held: Vec<Held>) -> Self {
        Self { value, _held: held }
    }

    fn unheld(value: T) -> Self {
        Self {
            value,
            _held: Vec::new(),
        }
    }
}

impl<T: Ret> Ret for Holding<T> {
    fn ts_type(types: &mut TsTypes) -> String {
        T::ts_type(types)
    }

    fn into_js<'a>(self, host: &'a dyn JsHost) -> Result<JsOwned<'a>, PropError> {
        // The quota stays held while the value is converted and is released
        // once JavaScript owns the result.
        let Holding { value, _held } = self;
        value.into_js(host)
    }

    fn classes(out: &mut Vec<&'static ClassDef>) {
        T::classes(out);
    }
}

/// Unified cloud and object storage powered by Apache OpenDAL.
#[module]
pub struct OpenDAL;

#[module]
impl OpenDAL {
    /// Returns the OpenDAL service schemes compiled into this build (for
    /// example `["memory", "s3"]`).
    pub fn available_services() -> Vec<String> {
        service::available_services()
    }

    /// Opens a storage operator for `scheme` with optional key-value `config`.
    ///
    /// Outbound HTTP requests enforce the app's `capabilities.network` grants
    /// on every request and redirect hop. For S3-compatible services, implicit
    /// host environment and EC2 metadata credential loading is disabled.
    pub fn open(
        scheme: String,
        config: Option<BTreeMap<String, String>>,
        sys: System,
    ) -> Result<Storage, JsError> {
        let op = service::open_from_js(&scheme, config.unwrap_or_default(), &sys)?;
        Ok(Storage::from_operator(op))
    }

    /// Opens a storage operator previously registered by the Rust host via
    /// `nsh_opendal::register_named(name, operator)` /
    /// [`register_named_with`](crate::register_named_with), or in the current
    /// engine's `NamedOperators` scope when one was injected through the
    /// engine context.
    ///
    /// Default registrations use the built-in per-VM NSH HTTP client with
    /// manual redirects and per-hop checks, ignoring any transport on the
    /// operator's base context. Registrations explicitly opting into
    /// `NamedTransport::HostSingleHop` preserve their trusted host-configured
    /// HTTP transport (proxy, mTLS, or custom) and wrap it with this VM's
    /// per-hop `capabilities.network` checks. In builds without `http-client`,
    /// JS named HTTP requests are denied while local services and the stored
    /// Rust host operator remain usable. Rejects with `ENOENT` if no operator
    /// is registered under `name` in the applicable scope.
    pub fn named(name: String, sys: System) -> Result<Storage, JsError> {
        let Some((op, transport)) = service::named_registration(&name) else {
            return Err(
                JsError::Error(format!("no registered OpenDAL operator named `{name}`"))
                    .with_code("ENOENT"),
            );
        };
        let op = match transport {
            service::NamedTransport::BuiltIn => service::attach_vm_transport(op, &sys)?,
            service::NamedTransport::HostSingleHop => service::attach_host_transport(op, &sys)?,
        };
        Ok(Storage::from_operator(op))
    }
}

/// Options for `Storage.read`, `Storage.readText`, and `Storage.openReader`.
#[derive(Debug, Clone, Default, PartialEq, JsObject)]
#[prop(exact)]
pub struct ReadOptions {
    /// Byte offset to start reading from (inclusive).
    pub offset: Option<u64>,
    /// Maximum number of bytes to read. Defaults to 64 MiB for `read` and
    /// `readText`. An explicit length returns fewer bytes at EOF instead of
    /// failing; `length: 0` returns empty bytes.
    pub length: Option<u64>,
    /// Optional ETag to pass as `If-Match`.
    pub if_match: Option<String>,
    /// Optional ETag to pass as `If-None-Match`.
    pub if_none_match: Option<String>,
    /// Object version identifier (for versioned buckets).
    pub version: Option<String>,
}

/// Options for `Storage.write`, `Storage.writeText`, and `Storage.openWriter`.
#[derive(Debug, Clone, Default, PartialEq, JsObject)]
#[prop(exact)]
pub struct WriteOptions {
    /// MIME content type (for example `"application/json"`).
    pub content_type: Option<String>,
    /// Cache-Control header value.
    pub cache_control: Option<String>,
    /// Content-Disposition header value.
    pub content_disposition: Option<String>,
    /// Write only when the target object does not already exist.
    pub if_not_exists: Option<bool>,
    /// Optional ETag to pass as `If-Match`.
    pub if_match: Option<String>,
}

/// Options for `Storage.list`.
#[derive(Debug, Clone, Default, PartialEq, JsObject)]
#[prop(exact)]
pub struct ListOptions {
    /// List descendants recursively instead of only direct children.
    pub recursive: Option<bool>,
    /// Maximum number of entries to return (capped at 10 000).
    pub limit: Option<u32>,
    /// Return entries lexicographically after this key.
    pub start_after: Option<String>,
}

/// Metadata of a single object or directory returned by `Storage.stat`.
#[derive(Debug, Clone, PartialEq, JsObject)]
pub struct Stat {
    /// Entry kind: `"file"`, `"dir"`, or `"unknown"`.
    pub mode: String,
    /// Whether this entry is a regular file / object.
    pub is_file: bool,
    /// Whether this entry is a directory / prefix.
    pub is_dir: bool,
    /// Content length in bytes.
    pub content_length: u64,
    /// MIME content type, if known.
    #[prop(skip_none)]
    pub content_type: Option<String>,
    /// Entity tag, if known.
    #[prop(skip_none)]
    pub etag: Option<String>,
    /// Last modification timestamp in milliseconds since the Unix epoch, if
    /// known.
    #[prop(skip_none)]
    pub last_modified_ms: Option<f64>,
    /// Object version identifier, if known.
    #[prop(skip_none)]
    pub version: Option<String>,
}

/// A single entry returned by `Storage.list`.
#[derive(Debug, Clone, PartialEq, JsObject)]
pub struct Entry {
    /// Full path relative to the operator root.
    pub path: String,
    /// Base name of the entry.
    pub name: String,
    /// Entry kind: `"file"`, `"dir"`, or `"unknown"`.
    pub mode: String,
    /// Whether this entry is a regular file / object.
    pub is_file: bool,
    /// Whether this entry is a directory / prefix.
    pub is_dir: bool,
    /// Content length in bytes when provided by listing metadata.
    pub content_length: u64,
}

/// A presigned HTTP request returned by `Storage.presignRead` or
/// `Storage.presignWrite`.
#[derive(Debug, Clone, PartialEq, JsObject)]
pub struct PresignedRequest {
    /// HTTP method (`"GET"`, `"PUT"`, ...).
    pub method: String,
    /// Presigned URL.
    pub url: String,
    /// Required HTTP headers to include with the request.
    pub headers: BTreeMap<String, String>,
}

/// Capabilities declared by a `Storage` operator.
#[derive(Debug, Clone, PartialEq, JsObject)]
pub struct StorageCapabilities {
    /// Supports reading objects.
    pub read: bool,
    /// Supports writing objects.
    pub write: bool,
    /// Supports multi-chunk streaming writes.
    pub write_can_multi: bool,
    /// Supports deleting objects.
    pub delete: bool,
    /// Supports listing prefixes.
    pub list: bool,
    /// Supports querying metadata.
    pub stat: bool,
    /// Supports server-side copy.
    pub copy: bool,
    /// Supports server-side rename.
    pub rename: bool,
    /// Supports creating directories.
    pub create_dir: bool,
    /// Supports presigning read URLs.
    pub presign_read: bool,
    /// Supports presigning write URLs.
    pub presign_write: bool,
}

/// An OpenDAL storage operator handle exposed to both Rust and TSX.
#[class]
pub struct Storage {
    op: Operator,
    read_only: bool,
}

impl Storage {
    /// Wraps an existing [`opendal::Operator`] as an NSH `Storage` class.
    pub fn from_operator(op: Operator) -> Self {
        let read_only = op.info().scheme() == "fs" && !op.info().capability().write();
        Self { op, read_only }
    }

    fn ensure_writable(&self, syscall: &'static str, path: &str) -> Result<(), JsError> {
        if !self.read_only {
            return Ok(());
        }
        Err(JsError::access_denied(
            format!(
                "`{path}` is not writable: this fs operator was opened with a read-only capabilities.fs grant"
            ),
            "fs",
            path,
        )
        .with("syscall", syscall)
        .with("path", path))
    }

    /// Returns a reference to the underlying [`opendal::Operator`].
    pub fn operator(&self) -> &Operator {
        &self.op
    }
}

#[class]
impl Storage {
    /// The storage scheme name (for example `"s3"`, `"memory"`, `"webdav"`).
    #[getter]
    pub fn scheme(&self) -> String {
        self.op.info().scheme().to_owned()
    }

    /// The operator's root path.
    #[getter]
    pub fn root(&self) -> String {
        self.op.info().root()
    }

    /// Capabilities supported by this operator.
    pub fn capabilities(&self) -> StorageCapabilities {
        let cap = self.op.info().capability();
        StorageCapabilities {
            read: cap.read(),
            write: cap.write(),
            write_can_multi: cap.write_can_multi(),
            delete: cap.delete(),
            list: cap.list(),
            stat: cap.stat(),
            copy: cap.copy(),
            rename: cap.rename(),
            create_dir: cap.create_dir(),
            presign_read: cap.presign_read(),
            presign_write: cap.presign_write(),
        }
    }

    /// Reads an object's bytes (up to `length` or 64 MiB by default).
    ///
    /// An explicit `length` returns up to that many bytes and accepts EOF
    /// early; unbounded reads reject with `ERR_FS_FILE_TOO_LARGE` when the
    /// object exceeds the 64 MiB read limit. The returned bytes hold the VM's
    /// in-flight byte quota until JavaScript takes the result.
    pub fn read(
        &self,
        path: String,
        options: Option<ReadOptions>,
        sys: System,
    ) -> Result<Later<Holding<Vec<u8>>>, JsError> {
        let op = self.op.clone();
        let opts = options.unwrap_or_default();
        let max_bytes = validate_read_limit(opts.length)?;
        let pending = take_pending(&sys)?;
        let quotas = sys.quotas.clone();
        Ok(Later::new(async move {
            let _pending = pending;
            read_bounded(&op, &path, &opts, max_bytes, &quotas).await
        }))
    }

    /// Reads an object as UTF-8 text (up to `length` or 64 MiB by default).
    ///
    /// Range and quota behavior matches `read`; invalid UTF-8 rejects with
    /// `EILSEQ`.
    pub fn read_text(
        &self,
        path: String,
        options: Option<ReadOptions>,
        sys: System,
    ) -> Result<Later<Holding<String>>, JsError> {
        let op = self.op.clone();
        let opts = options.unwrap_or_default();
        let max_bytes = validate_read_limit(opts.length)?;
        let pending = take_pending(&sys)?;
        let quotas = sys.quotas.clone();
        Ok(Later::new(async move {
            let _pending = pending;
            let Holding {
                value: bytes,
                _held,
            } = read_bounded(&op, &path, &opts, max_bytes, &quotas).await?;
            match String::from_utf8(bytes) {
                Ok(text) => Ok(Holding::new(text, _held)),
                Err(err) => Err(
                    JsError::Error(format!("`{path}` is not valid UTF-8: {err}"))
                        .with_code("EILSEQ")
                        .with("syscall", "readText")
                        .with("path", path.as_str()),
                ),
            }
        }))
    }

    /// Writes raw bytes to `path`, creating or replacing the object.
    pub fn write(
        &self,
        path: String,
        data: Vec<u8>,
        options: Option<WriteOptions>,
        sys: System,
    ) -> Result<Later<()>, JsError> {
        self.ensure_writable("write", &path)?;
        let op = self.op.clone();
        let opts = options.unwrap_or_default();
        let pending = take_pending(&sys)?;
        let held = reserve_bytes(&sys, data.len())?;
        Ok(Later::new(async move {
            let _guards = (pending, held);
            write_with_options(&op, &path, data, &opts).await
        }))
    }

    /// Writes UTF-8 text to `path`, creating or replacing the object.
    pub fn write_text(
        &self,
        path: String,
        text: String,
        options: Option<WriteOptions>,
        sys: System,
    ) -> Result<Later<()>, JsError> {
        self.write(path, text.into_bytes(), options, sys)
    }

    /// Returns metadata for `path`.
    pub fn stat(&self, path: String, sys: System) -> Result<Later<Stat>, JsError> {
        let op = self.op.clone();
        let pending = take_pending(&sys)?;
        Ok(Later::new::<JsError>(async move {
            let _pending = pending;
            let meta = op
                .stat(&path)
                .await
                .map_err(|err| error::from_opendal(err, "stat", Some(&path)))?;
            Ok(stat_from_meta(&meta))
        }))
    }

    /// Returns whether `path` exists.
    pub fn exists(&self, path: String, sys: System) -> Result<Later<bool>, JsError> {
        let op = self.op.clone();
        let pending = take_pending(&sys)?;
        Ok(Later::new(async move {
            let _pending = pending;
            op.exists(&path)
                .await
                .map_err(|err| error::from_opendal(err, "exists", Some(&path)))
        }))
    }

    /// Lists entries under `path` (bounded by `limit`, capped at 10 000).
    pub fn list(
        &self,
        path: String,
        options: Option<ListOptions>,
        sys: System,
    ) -> Result<Later<Vec<Entry>>, JsError> {
        let op = self.op.clone();
        let opts = options.unwrap_or_default();
        let max_entries = match opts.limit {
            Some(0) => {
                return Err(JsError::Range("list: `limit` must be at least 1".into())
                    .with_code("ERR_OUT_OF_RANGE"));
            }
            Some(n) if (n as usize) > DEFAULT_MAX_LIST_ENTRIES => {
                return Err(JsError::Range(format!(
                    "list: `limit` {n} exceeds the maximum of {DEFAULT_MAX_LIST_ENTRIES}"
                ))
                .with_code("ERR_OUT_OF_RANGE"));
            }
            Some(n) => n as usize,
            None => DEFAULT_MAX_LIST_ENTRIES,
        };
        let pending = take_pending(&sys)?;
        Ok(Later::new(async move {
            let _pending = pending;
            list_bounded(&op, &path, &opts, max_entries).await
        }))
    }

    /// Deletes a single object or empty directory at `path`.
    pub fn delete(&self, path: String, sys: System) -> Result<Later<()>, JsError> {
        self.ensure_writable("delete", &path)?;
        let op = self.op.clone();
        let pending = take_pending(&sys)?;
        Ok(Later::new(async move {
            let _pending = pending;
            op.delete(&path)
                .await
                .map_err(|err| error::from_opendal(err, "delete", Some(&path)))
        }))
    }

    /// Recursively removes `path` and all entries under it.
    pub fn remove_all(&self, path: String, sys: System) -> Result<Later<()>, JsError> {
        self.ensure_writable("removeAll", &path)?;
        let op = self.op.clone();
        let pending = take_pending(&sys)?;
        Ok(Later::new(async move {
            let _pending = pending;
            op.delete_with(&path)
                .recursive(true)
                .await
                .map_err(|err| error::from_opendal(err, "removeAll", Some(&path)))
        }))
    }

    /// Creates a directory marker at `path` (a trailing `/` is appended if
    /// missing).
    pub fn create_dir(&self, path: String, sys: System) -> Result<Later<()>, JsError> {
        self.ensure_writable("createDir", &path)?;
        let op = self.op.clone();
        let dir_path = if path.ends_with('/') {
            path
        } else {
            format!("{path}/")
        };
        let pending = take_pending(&sys)?;
        Ok(Later::new(async move {
            let _pending = pending;
            op.create_dir(&dir_path)
                .await
                .map_err(|err| error::from_opendal(err, "createDir", Some(&dir_path)))
        }))
    }

    /// Copies an object from `from` to `to`.
    pub fn copy(&self, from: String, to: String, sys: System) -> Result<Later<()>, JsError> {
        self.ensure_writable("copy", &to)?;
        let op = self.op.clone();
        let pending = take_pending(&sys)?;
        Ok(Later::new(async move {
            let _pending = pending;
            op.copy(&from, &to)
                .await
                .map(|_| ())
                .map_err(|err| error::from_opendal(err, "copy", Some(&from)))
        }))
    }

    /// Renames (moves) an object from `from` to `to`.
    pub fn rename(&self, from: String, to: String, sys: System) -> Result<Later<()>, JsError> {
        self.ensure_writable("rename", &to)?;
        let op = self.op.clone();
        let pending = take_pending(&sys)?;
        Ok(Later::new(async move {
            let _pending = pending;
            op.rename(&from, &to)
                .await
                .map_err(|err| error::from_opendal(err, "rename", Some(&from)))
        }))
    }

    /// Generates a presigned HTTP request for reading `path`, valid for
    /// `expiresSecs` seconds.
    pub fn presign_read(
        &self,
        path: String,
        expires_secs: u64,
        sys: System,
    ) -> Result<Later<PresignedRequest>, JsError> {
        if expires_secs == 0 {
            return Err(
                JsError::Range("presignRead: `expiresSecs` must be greater than 0".into())
                    .with_code("ERR_OUT_OF_RANGE"),
            );
        }
        let op = self.op.clone();
        let pending = take_pending(&sys)?;
        Ok(Later::new::<JsError>(async move {
            let _pending = pending;
            let req = op
                .presign_read(&path, Duration::from_secs(expires_secs))
                .await
                .map_err(|err| error::from_opendal(err, "presignRead", Some(&path)))?;
            Ok(presigned_from_opendal(req))
        }))
    }

    /// Generates a presigned HTTP request for writing `path`, valid for
    /// `expiresSecs` seconds.
    pub fn presign_write(
        &self,
        path: String,
        expires_secs: u64,
        sys: System,
    ) -> Result<Later<PresignedRequest>, JsError> {
        if expires_secs == 0 {
            return Err(JsError::Range(
                "presignWrite: `expiresSecs` must be greater than 0".into(),
            )
            .with_code("ERR_OUT_OF_RANGE"));
        }
        self.ensure_writable("presignWrite", &path)?;
        let op = self.op.clone();
        let pending = take_pending(&sys)?;
        Ok(Later::new::<JsError>(async move {
            let _pending = pending;
            let req = op
                .presign_write(&path, Duration::from_secs(expires_secs))
                .await
                .map_err(|err| error::from_opendal(err, "presignWrite", Some(&path)))?;
            Ok(presigned_from_opendal(req))
        }))
    }

    /// Opens a streaming reader for `path` (reads in chunks via `next()`).
    ///
    /// An explicit `length` returns at most that many bytes from `offset` and
    /// ends cleanly at EOF. See `Storage.read` for the shared range options.
    pub fn open_reader(
        &self,
        path: String,
        options: Option<ReadOptions>,
        sys: System,
    ) -> Result<Later<StorageReader>, JsError> {
        let op = self.op.clone();
        let opts = options.unwrap_or_default();
        let pending = take_pending(&sys)?;
        Ok(Later::new::<JsError>(async move {
            let _pending = pending;
            open_reader_inner(&op, path, opts).await
        }))
    }

    /// Opens a streaming writer for `path`. Call `write()` / `writeText()`
    /// followed by `close()` to commit, or `abort()` to cancel.
    ///
    /// `close()` and `abort()` can be retried after a failure, and an
    /// abandoned writer starts a best-effort background abort when its final
    /// owner is dropped.
    pub fn open_writer(
        &self,
        path: String,
        options: Option<WriteOptions>,
        sys: System,
    ) -> Result<Later<StorageWriter>, JsError> {
        self.ensure_writable("openWriter", &path)?;
        let op = self.op.clone();
        let opts = options.unwrap_or_default();
        let pending = take_pending(&sys)?;
        Ok(Later::new::<JsError>(async move {
            let _pending = pending;
            open_writer_inner(&op, path, opts).await
        }))
    }
}

async fn open_reader_inner(
    op: &Operator,
    path: String,
    opts: ReadOptions,
) -> Result<StorageReader, JsError> {
    let start = opts.offset.unwrap_or(0);
    if let Some(len) = opts.length {
        start.checked_add(len).ok_or_else(|| {
            JsError::Range("openReader: offset + length overflow".into())
                .with_code("ERR_OUT_OF_RANGE")
        })?;
    }

    let mut req = op.reader_with(&path);
    if let Some(ref etag) = opts.if_match {
        req = req.if_match(etag);
    }
    if let Some(ref etag) = opts.if_none_match {
        req = req.if_none_match(etag);
    }
    if let Some(ref version) = opts.version {
        req = req.version(version);
    }
    let reader = req
        .await
        .map_err(|err| error::from_opendal(err, "openReader", Some(&path)))?;

    let stream = if opts.length == Some(0) {
        None
    } else {
        Some(
            reader
                .into_stream(start..)
                .await
                .map_err(|err| error::from_opendal(err, "openReader", Some(&path)))?,
        )
    };
    Ok(StorageReader {
        state: Arc::new(ReaderState {
            path,
            inner: Mutex::new(ReaderInner {
                stream,
                pending: None,
                remaining: opts.length,
            }),
            reading: AtomicBool::new(false),
        }),
    })
}

async fn open_writer_inner(
    op: &Operator,
    path: String,
    opts: WriteOptions,
) -> Result<StorageWriter, JsError> {
    let runtime = tokio::runtime::Handle::try_current().ok();
    let mut req = op.writer_with(&path);
    if let Some(ref ct) = opts.content_type {
        req = req.content_type(ct);
    }
    if let Some(ref cc) = opts.cache_control {
        req = req.cache_control(cc);
    }
    if let Some(ref cd) = opts.content_disposition {
        req = req.content_disposition(cd);
    }
    if opts.if_not_exists.unwrap_or(false) {
        req = req.if_not_exists(true);
    }
    if let Some(ref etag) = opts.if_match {
        req = req.if_match(etag);
    }
    let writer = req
        .await
        .map_err(|err| error::from_opendal(err, "openWriter", Some(&path)))?;
    Ok(StorageWriter {
        state: Arc::new(WriterState {
            path,
            writer: Mutex::new(Some(writer)),
            runtime,
        }),
    })
}

/// State shared by all clones of a streaming reader handle.
struct ReaderState {
    path: String,
    inner: Mutex<ReaderInner>,
    reading: AtomicBool,
}

struct ReaderInner {
    stream: Option<opendal::BufferStream>,
    pending: Option<opendal::Buffer>,
    remaining: Option<u64>,
}

/// Marks one `next()` call in progress and clears it on drop, including task
/// cancellation.
struct ReaderReading(Arc<ReaderState>);

impl Drop for ReaderReading {
    fn drop(&mut self) {
        self.0.reading.store(false, Ordering::Release);
    }
}

impl ReaderState {
    fn start_next(self: &Arc<Self>) -> Result<ReaderReading, JsError> {
        if self.reading.swap(true, Ordering::AcqRel) {
            return Err(JsError::Type(
                "StorageReader.next() already has an outstanding read".into(),
            ));
        }
        Ok(ReaderReading(self.clone()))
    }
}

/// A chunked streaming reader returned by `Storage.openReader`.
#[class]
pub struct StorageReader {
    state: Arc<ReaderState>,
}

#[class]
impl StorageReader {
    /// Reads the next chunk of bytes, or resolves with `null` at EOF or after
    /// `close()`. Overlapping calls reject immediately with a `TypeError`.
    pub fn next(&self, sys: System) -> Result<Later<Holding<Option<Vec<u8>>>>, JsError> {
        let reading = self.state.start_next()?;
        let pending = take_pending(&sys)?;
        let state = self.state.clone();
        let quotas = sys.quotas.clone();
        Ok(Later::new(async move {
            let _pending = pending;
            let _reading = reading;
            next_reader_chunk(&state, &quotas).await
        }))
    }

    /// Closes the reader and releases its underlying stream.
    pub fn close(&self) -> Result<Later<()>, JsError> {
        let state = self.state.clone();
        Ok(Later::new::<JsError>(async move {
            let mut inner = state.inner.lock().await;
            inner.stream = None;
            inner.pending = None;
            inner.remaining = Some(0);
            Ok(())
        }))
    }
}

async fn next_reader_chunk(
    state: &ReaderState,
    quotas: &Quotas,
) -> Result<Holding<Option<Vec<u8>>>, JsError> {
    let mut inner = state.inner.lock().await;
    loop {
        if let Some(pending_len) = inner.pending.as_ref().map(opendal::Buffer::len) {
            if pending_len == 0 {
                inner.pending = None;
                continue;
            }
            let take = match inner.remaining {
                Some(0) => {
                    inner.pending = None;
                    inner.stream = None;
                    return Ok(Holding::unheld(None));
                }
                Some(remaining) => {
                    (remaining.min(READ_CHUNK_BYTES as u64) as usize).min(pending_len)
                }
                None => pending_len.min(READ_CHUNK_BYTES),
            };
            let guard = reserve_quota(quotas, take)?;
            let pending = inner.pending.take().expect("pending buffer must exist");
            let (head, tail) = split_buffer(pending, take);
            let bytes = head.to_vec();
            if let Some(remaining) = inner.remaining.as_mut() {
                *remaining -= take as u64;
            }
            if inner.remaining == Some(0) {
                inner.pending = None;
                inner.stream = None;
            } else {
                inner.pending = tail;
            }
            return Ok(Holding::new(Some(bytes), vec![guard]));
        }

        let Some(stream) = inner.stream.as_mut() else {
            return Ok(Holding::unheld(None));
        };
        let next = std::future::poll_fn(|cx| std::pin::Pin::new(&mut *stream).poll_next(cx)).await;
        match next {
            Some(Ok(buf)) => {
                if buf.is_empty() {
                    continue;
                }
                if inner.remaining == Some(0) {
                    inner.stream = None;
                    return Ok(Holding::unheld(None));
                }
                inner.pending = Some(buf);
            }
            Some(Err(err)) if err.kind() == opendal::ErrorKind::RangeNotSatisfied => {
                inner.stream = None;
                return Ok(Holding::unheld(None));
            }
            Some(Err(err)) => return Err(error::from_opendal(err, "read", Some(&state.path))),
            None => {
                inner.stream = None;
                return Ok(Holding::unheld(None));
            }
        }
    }
}

fn split_buffer(buf: opendal::Buffer, take: usize) -> (opendal::Buffer, Option<opendal::Buffer>) {
    if take < buf.len() {
        let head = buf.slice(..take);
        let tail = buf.slice(take..);
        (head, Some(tail))
    } else {
        (buf, None)
    }
}

/// State shared by all owners of a streaming writer handle.
struct WriterState {
    path: String,
    writer: Mutex<Option<opendal::Writer>>,
    runtime: Option<tokio::runtime::Handle>,
}

impl WriterState {
    async fn write(&self, data: Vec<u8>) -> Result<(), JsError> {
        let mut guard = self.writer.lock().await;
        let Some(inner) = guard.as_mut() else {
            return Err(JsError::Error("StorageWriter is already closed".into())
                .with_code("EINVAL")
                .with("syscall", "write")
                .with("path", self.path.as_str()));
        };
        inner
            .write(data)
            .await
            .map_err(|err| error::from_opendal(err, "write", Some(&self.path)))
    }

    async fn close(&self) -> Result<(), JsError> {
        let mut guard = self.writer.lock().await;
        let Some(inner) = guard.as_mut() else {
            return Ok(());
        };
        inner
            .close()
            .await
            .map(|_| ())
            .map_err(|err| error::from_opendal(err, "close", Some(&self.path)))?;
        *guard = None;
        Ok(())
    }

    async fn abort(&self) -> Result<(), JsError> {
        let mut guard = self.writer.lock().await;
        let Some(inner) = guard.as_mut() else {
            return Ok(());
        };
        inner
            .abort()
            .await
            .map_err(|err| error::from_opendal(err, "abort", Some(&self.path)))?;
        *guard = None;
        Ok(())
    }
}

impl Drop for WriterState {
    fn drop(&mut self) {
        let Some(mut writer) = self.writer.get_mut().take() else {
            return;
        };
        let Some(runtime) = self.runtime.take() else {
            return;
        };
        let path = self.path.clone();
        runtime.spawn(async move {
            if let Err(err) = writer.abort().await {
                log::warn!("nsh-opendal: failed to abort abandoned writer for `{path}`: {err}");
            }
        });
    }
}

/// A streaming writer returned by `Storage.openWriter`.
#[class]
pub struct StorageWriter {
    state: Arc<WriterState>,
}

#[class]
impl StorageWriter {
    /// Appends raw bytes to the writer. Call `close()` to commit all written
    /// data.
    pub fn write(&self, data: Vec<u8>, sys: System) -> Result<Later<()>, JsError> {
        let state = self.state.clone();
        let pending = take_pending(&sys)?;
        let held = reserve_bytes(&sys, data.len())?;
        Ok(Later::new(async move {
            let _guards = (pending, held);
            state.write(data).await
        }))
    }

    /// Appends UTF-8 text to the writer. Call `close()` to commit.
    pub fn write_text(&self, text: String, sys: System) -> Result<Later<()>, JsError> {
        self.write(text.into_bytes(), sys)
    }

    /// Commits the written object and closes the writer. A failed or cancelled
    /// close keeps the writer available for `abort()`.
    pub fn close(&self, sys: System) -> Result<Later<()>, JsError> {
        let state = self.state.clone();
        let pending = take_pending(&sys)?;
        Ok(Later::new(async move {
            let _pending = pending;
            state.close().await
        }))
    }

    /// Aborts the in-progress write and discards uncommitted uploads where
    /// supported by the backend. A failed abort can be retried.
    pub fn abort(&self, sys: System) -> Result<Later<()>, JsError> {
        let state = self.state.clone();
        let pending = take_pending(&sys)?;
        Ok(Later::new(async move {
            let _pending = pending;
            state.abort().await
        }))
    }
}

fn validate_read_limit(length: Option<u64>) -> Result<usize, JsError> {
    match length {
        Some(len) if len > DEFAULT_MAX_READ_BYTES as u64 => Err(JsError::Range(format!(
            "read: requested length {len} exceeds the {DEFAULT_MAX_READ_BYTES}-byte limit"
        ))
        .with_code("ERR_OUT_OF_RANGE")),
        Some(len) => Ok(len as usize),
        None => Ok(DEFAULT_MAX_READ_BYTES),
    }
}

fn read_too_large(path: &str, max_bytes: usize) -> JsError {
    JsError::Range(format!("`{path}` is over the {max_bytes}-byte read limit"))
        .with_code("ERR_FS_FILE_TOO_LARGE")
        .with("syscall", "read")
        .with("path", path)
}

fn append_buffer(
    bytes: &mut Vec<u8>,
    held: &mut Vec<Held>,
    quotas: &Quotas,
    buf: &opendal::Buffer,
) -> Result<(), JsError> {
    for chunk in buf.chunks(READ_CHUNK_BYTES) {
        if chunk.is_empty() {
            continue;
        }
        let guard = reserve_quota(quotas, chunk.len())?;
        let piece = chunk.to_bytes();
        bytes.extend_from_slice(&piece[..]);
        held.push(guard);
    }
    Ok(())
}

async fn read_bounded(
    op: &Operator,
    path: &str,
    opts: &ReadOptions,
    max_bytes: usize,
    quotas: &Quotas,
) -> Result<Holding<Vec<u8>>, JsError> {
    if let (Some(offset), Some(length)) = (opts.offset, opts.length) {
        offset.checked_add(length).ok_or_else(|| {
            JsError::Range("read: offset + length overflow".into()).with_code("ERR_OUT_OF_RANGE")
        })?;
    }

    let mut req = op.reader_with(path);
    if let Some(ref etag) = opts.if_match {
        req = req.if_match(etag);
    }
    if let Some(ref etag) = opts.if_none_match {
        req = req.if_none_match(etag);
    }
    if let Some(ref version) = opts.version {
        req = req.version(version);
    }
    let reader = req
        .await
        .map_err(|err| error::from_opendal(err, "read", Some(path)))?;
    if opts.length == Some(0) {
        return Ok(Holding::unheld(Vec::new()));
    }

    let start = opts.offset.unwrap_or(0);
    let mut stream = reader
        .into_stream(start..)
        .await
        .map_err(|err| error::from_opendal(err, "read", Some(path)))?;
    let explicit = opts.length.map(|len| len as usize);
    let mut bytes = Vec::new();
    let mut held = Vec::new();

    loop {
        if explicit.is_some_and(|len| bytes.len() >= len) {
            break;
        }
        let next = std::future::poll_fn(|cx| std::pin::Pin::new(&mut stream).poll_next(cx)).await;
        let buf = match next {
            Some(Ok(buf)) => buf,
            Some(Err(err)) if err.kind() == opendal::ErrorKind::RangeNotSatisfied => break,
            Some(Err(err)) => return Err(error::from_opendal(err, "read", Some(path))),
            None => break,
        };
        if buf.is_empty() {
            continue;
        }
        match explicit {
            Some(len) => {
                let remaining = len - bytes.len();
                if buf.len() > remaining {
                    let head = buf.slice(..remaining);
                    append_buffer(&mut bytes, &mut held, quotas, &head)?;
                    break;
                }
                append_buffer(&mut bytes, &mut held, quotas, &buf)?;
                if bytes.len() == len {
                    break;
                }
            }
            None => {
                let remaining = max_bytes - bytes.len();
                if buf.len() > remaining {
                    return Err(read_too_large(path, max_bytes));
                }
                append_buffer(&mut bytes, &mut held, quotas, &buf)?;
            }
        }
    }
    Ok(Holding::new(bytes, held))
}

async fn write_with_options(
    op: &Operator,
    path: &str,
    data: Vec<u8>,
    opts: &WriteOptions,
) -> Result<(), JsError> {
    let mut req = op.write_with(path, data);
    if let Some(ref ct) = opts.content_type {
        req = req.content_type(ct);
    }
    if let Some(ref cc) = opts.cache_control {
        req = req.cache_control(cc);
    }
    if let Some(ref cd) = opts.content_disposition {
        req = req.content_disposition(cd);
    }
    if opts.if_not_exists.unwrap_or(false) {
        req = req.if_not_exists(true);
    }
    if let Some(ref etag) = opts.if_match {
        req = req.if_match(etag);
    }
    req.await
        .map(|_| ())
        .map_err(|err| error::from_opendal(err, "write", Some(path)))
}

async fn list_bounded(
    op: &Operator,
    path: &str,
    opts: &ListOptions,
    max_entries: usize,
) -> Result<Vec<Entry>, JsError> {
    let mut req = op.lister_with(path);
    if opts.recursive.unwrap_or(false) {
        req = req.recursive(true);
    }
    if let Some(ref start_after) = opts.start_after {
        req = req.start_after(start_after);
    }
    let mut lister = req
        .await
        .map_err(|err| error::from_opendal(err, "list", Some(path)))?;

    let mut entries = Vec::new();
    while let Some(item) =
        std::future::poll_fn(|cx| std::pin::Pin::new(&mut lister).poll_next(cx)).await
    {
        let entry = item.map_err(|err| error::from_opendal(err, "list", Some(path)))?;
        let meta = entry.metadata();
        let mode = meta.mode();
        entries.push(Entry {
            path: entry.path().to_owned(),
            name: entry.name().to_owned(),
            mode: mode_name(mode).to_owned(),
            is_file: mode.is_file(),
            is_dir: mode.is_dir(),
            content_length: meta.content_length(),
        });
        if entries.len() >= max_entries {
            break;
        }
    }
    Ok(entries)
}

fn mode_name(mode: EntryMode) -> &'static str {
    match mode {
        EntryMode::FILE => "file",
        EntryMode::DIR => "dir",
        EntryMode::Unknown => "unknown",
    }
}

fn stat_from_meta(meta: &opendal::Metadata) -> Stat {
    let mode = meta.mode();
    let last_modified_ms = meta.last_modified().map(|ts| {
        let secs = ts.into_inner().as_second() as f64;
        let subsec_nanos = ts.into_inner().subsec_nanosecond() as f64;
        secs * 1000.0 + subsec_nanos / 1_000_000.0
    });
    Stat {
        mode: mode_name(mode).to_owned(),
        is_file: mode.is_file(),
        is_dir: mode.is_dir(),
        content_length: meta.content_length(),
        content_type: meta.content_type().map(str::to_owned),
        etag: meta.etag().map(str::to_owned),
        last_modified_ms,
        version: meta.version().map(str::to_owned),
    }
}

fn presigned_from_opendal(req: opendal::raw::PresignedRequest) -> PresignedRequest {
    let mut headers = BTreeMap::new();
    for (name, value) in req.header() {
        if let Ok(val) = value.to_str() {
            headers.insert(name.as_str().to_owned(), val.to_owned());
        }
    }
    PresignedRequest {
        method: req.method().as_str().to_owned(),
        url: req.uri().to_string(),
        headers,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;

    use nsh_core::JsonValue;
    use nsh_core::element::{CallbackHandle, ClassInstance, JsKind, JsRaw, codes};
    use opendal::raw::{
        OpCopy, OpCreateDir, OpList, OpPresign, OpRead, OpRename, OpStat, OpWrite, RpCreateDir,
        RpPresign, RpRename, RpStat, ServiceInfo, oio,
    };
    use opendal::{
        Buffer, Capability, ErrorKind, Hints, Metadata, MetadataBuilder, OperationContext,
        Operator, Result as OdResult,
    };
    use tokio::sync::Notify;

    use super::*;

    fn read_options(offset: Option<u64>, length: Option<u64>) -> ReadOptions {
        ReadOptions {
            offset,
            length,
            ..ReadOptions::default()
        }
    }

    async fn memory_operator() -> Operator {
        opendal::install_default();
        Operator::via_iter("memory", std::iter::empty::<(String, String)>()).unwrap()
    }

    async fn read_value(
        op: &Operator,
        path: &str,
        opts: ReadOptions,
        max_bytes: usize,
        quotas: &Quotas,
    ) -> Result<Vec<u8>, JsError> {
        let holding = read_bounded(op, path, &opts, max_bytes, quotas).await?;
        assert_eq!(quotas.held(QUOTA_BYTES), holding.value.len());
        Ok(holding.value.clone())
    }

    #[tokio::test]
    async fn explicit_length_reads_accept_short_and_empty_objects_and_offsets() {
        let op = memory_operator().await;
        op.write("obj", "0123456789").await.unwrap();
        op.write("empty", "").await.unwrap();
        let quotas = Quotas::default();

        struct Case {
            path: &'static str,
            offset: Option<u64>,
            length: Option<u64>,
            max_bytes: usize,
            expected: &'static [u8],
        }
        let cases = [
            Case {
                path: "obj",
                offset: Some(2),
                length: Some(4),
                max_bytes: 4,
                expected: b"2345",
            },
            Case {
                path: "obj",
                offset: Some(8),
                length: Some(10),
                max_bytes: 10,
                expected: b"89",
            },
            Case {
                path: "obj",
                offset: None,
                length: Some(100),
                max_bytes: 100,
                expected: b"0123456789",
            },
            Case {
                path: "obj",
                offset: Some(5),
                length: None,
                max_bytes: DEFAULT_MAX_READ_BYTES,
                expected: b"56789",
            },
            Case {
                path: "obj",
                offset: Some(10),
                length: Some(5),
                max_bytes: 5,
                expected: b"",
            },
            Case {
                path: "obj",
                offset: Some(20),
                length: Some(5),
                max_bytes: 5,
                expected: b"",
            },
            Case {
                path: "obj",
                offset: Some(20),
                length: None,
                max_bytes: DEFAULT_MAX_READ_BYTES,
                expected: b"",
            },
            Case {
                path: "obj",
                offset: Some(2),
                length: Some(0),
                max_bytes: 0,
                expected: b"",
            },
            Case {
                path: "empty",
                offset: None,
                length: Some(5),
                max_bytes: 5,
                expected: b"",
            },
            Case {
                path: "empty",
                offset: Some(0),
                length: None,
                max_bytes: DEFAULT_MAX_READ_BYTES,
                expected: b"",
            },
        ];
        for case in cases {
            let actual = read_value(
                &op,
                case.path,
                read_options(case.offset, case.length),
                case.max_bytes,
                &quotas,
            )
            .await
            .unwrap_or_else(|err| {
                panic!("{} {:?}/{:?}: {err:?}", case.path, case.offset, case.length)
            });
            assert_eq!(
                actual, case.expected,
                "{} {:?}/{:?}",
                case.path, case.offset, case.length
            );
            assert_eq!(quotas.held(QUOTA_BYTES), 0);
        }

        let err = read_value(
            &op,
            "obj",
            read_options(Some(u64::MAX), Some(1)),
            1,
            &quotas,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), Some("ERR_OUT_OF_RANGE"));
        assert!(
            read_value(
                &op,
                "obj",
                read_options(Some(u64::MAX), Some(0)),
                0,
                &quotas,
            )
            .await
            .unwrap()
            .is_empty()
        );

        let too_large = validate_read_limit(Some(DEFAULT_MAX_READ_BYTES as u64 + 1)).unwrap_err();
        assert_eq!(too_large.code(), Some("ERR_OUT_OF_RANGE"));
    }

    #[tokio::test]
    async fn unbounded_reads_stream_reject_overflow_and_keep_quota_until_drop() {
        let op = memory_operator().await;
        op.write("obj", "0123456789").await.unwrap();
        let quotas = Quotas::default();

        let err = read_bounded(&op, "obj", &read_options(None, None), 8, &quotas)
            .await
            .unwrap_err();
        assert_eq!(err.code(), Some("ERR_FS_FILE_TOO_LARGE"));
        assert_eq!(quotas.held(QUOTA_BYTES), 0);

        let err = read_bounded(&op, "obj", &read_options(Some(2), None), 7, &quotas)
            .await
            .unwrap_err();
        assert_eq!(err.code(), Some("ERR_FS_FILE_TOO_LARGE"));
        assert_eq!(quotas.held(QUOTA_BYTES), 0);

        let holding = read_bounded(&op, "obj", &read_options(Some(2), None), 8, &quotas)
            .await
            .unwrap();
        assert_eq!(holding.value, b"23456789");
        assert_eq!(quotas.held(QUOTA_BYTES), 8);
        drop(holding);
        assert_eq!(quotas.held(QUOTA_BYTES), 0);
    }

    #[tokio::test]
    async fn read_quota_is_reserved_incrementally_and_released_on_failure() {
        let op = memory_operator().await;
        op.write("large", vec![b'x'; READ_CHUNK_BYTES * 2])
            .await
            .unwrap();
        let quotas = Quotas::default();
        let pre_reserved = MAX_IN_FLIGHT_BYTES - (READ_CHUNK_BYTES + 1);
        let pre = quotas
            .reserve(QUOTA_BYTES, pre_reserved, MAX_IN_FLIGHT_BYTES)
            .unwrap();

        let err = read_bounded(
            &op,
            "large",
            &read_options(None, None),
            DEFAULT_MAX_READ_BYTES,
            &quotas,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), Some(codes::QUOTA_EXCEEDED));
        assert_eq!(quotas.held(QUOTA_BYTES), pre_reserved);
        drop(pre);
        assert_eq!(quotas.held(QUOTA_BYTES), 0);

        op.write("small", "hello").await.unwrap();
        let holding = read_bounded(
            &op,
            "small",
            &read_options(None, None),
            DEFAULT_MAX_READ_BYTES,
            &quotas,
        )
        .await
        .unwrap();
        assert_eq!(holding.value, b"hello");
        assert_eq!(quotas.held(QUOTA_BYTES), 5);
        drop(holding);
        assert_eq!(quotas.held(QUOTA_BYTES), 0);
    }

    struct QuotaProbe {
        quotas: Quotas,
        expected: usize,
    }

    impl Ret for QuotaProbe {
        fn ts_type(_types: &mut TsTypes) -> String {
            "never".into()
        }

        fn into_js<'a>(self, _host: &'a dyn JsHost) -> Result<JsOwned<'a>, PropError> {
            assert_eq!(self.quotas.held(QUOTA_BYTES), self.expected);
            Err(PropError("probe done".into()))
        }
    }

    struct DummyHost;

    impl JsHost for DummyHost {
        fn kind(&self, _v: JsRaw) -> JsKind {
            unimplemented!()
        }
        fn bool(&self, _v: JsRaw) -> Option<bool> {
            unimplemented!()
        }
        fn number(&self, _v: JsRaw) -> Option<f64> {
            unimplemented!()
        }
        fn string(&self, _v: JsRaw) -> Option<String> {
            unimplemented!()
        }
        fn bytes(&self, _v: JsRaw) -> Option<Vec<u8>> {
            unimplemented!()
        }
        fn len(&self, _v: JsRaw) -> Result<Option<usize>, PropError> {
            unimplemented!()
        }
        fn index(&self, _v: JsRaw, _i: usize) -> Result<JsRaw, PropError> {
            unimplemented!()
        }
        fn field(&self, _v: JsRaw, _key: &str) -> Result<JsRaw, PropError> {
            unimplemented!()
        }
        fn keys(&self, _v: JsRaw) -> Result<Vec<String>, PropError> {
            unimplemented!()
        }
        fn date(&self, _v: JsRaw) -> Option<f64> {
            unimplemented!()
        }
        fn to_json(&self, _v: JsRaw) -> Result<JsonValue, PropError> {
            unimplemented!()
        }
        fn describe(&self, _v: JsRaw) -> String {
            unimplemented!()
        }
        fn style(&self, _v: JsRaw) -> Result<nsh_core::StylePatch, PropError> {
            unimplemented!()
        }
        fn node(&self, _v: JsRaw) -> Option<nsh_core::NodeId> {
            unimplemented!()
        }
        fn node_value(&self, _id: nsh_core::NodeId) -> JsRaw {
            unimplemented!()
        }
        fn instance(&self, _v: JsRaw) -> Option<std::rc::Rc<dyn ClassInstance>> {
            unimplemented!()
        }
        fn callback(&self, _v: JsRaw) -> Option<std::rc::Rc<dyn CallbackHandle>> {
            unimplemented!()
        }
        fn free(&self, _v: JsRaw) {}
        fn undefined(&self) -> JsRaw {
            unimplemented!()
        }
        fn null(&self) -> JsRaw {
            unimplemented!()
        }
        fn new_bool(&self, _b: bool) -> JsRaw {
            unimplemented!()
        }
        fn new_number(&self, _n: f64) -> JsRaw {
            unimplemented!()
        }
        fn new_string(&self, _s: &str) -> Result<JsRaw, PropError> {
            unimplemented!()
        }
        fn new_bytes(&self, _bytes: &[u8]) -> Result<JsRaw, PropError> {
            unimplemented!()
        }
        fn new_date(&self, _millis: f64) -> Result<JsRaw, PropError> {
            unimplemented!()
        }
        fn new_array(&self, _items: Vec<JsRaw>) -> Result<JsRaw, PropError> {
            unimplemented!()
        }
        fn new_object(&self) -> Result<JsRaw, PropError> {
            unimplemented!()
        }
        fn set_field(&self, _obj: JsRaw, _key: &str, _value: JsRaw) -> Result<(), PropError> {
            unimplemented!()
        }
        fn json(&self, _v: &JsonValue) -> Result<JsRaw, PropError> {
            unimplemented!()
        }
        fn wrap(&self, _instance: std::rc::Rc<dyn ClassInstance>) -> Result<JsRaw, PropError> {
            unimplemented!()
        }
        fn arg(&self, _i: usize) -> JsRaw {
            unimplemented!()
        }
        fn this(&self) -> JsRaw {
            unimplemented!()
        }
        fn construct(&self, _instance: std::rc::Rc<dyn ClassInstance>) -> Result<JsRaw, PropError> {
            unimplemented!()
        }
    }

    #[test]
    fn holding_keeps_quota_during_js_conversion_and_releases_after_handoff() {
        let quotas = Quotas::default();
        let held = quotas.reserve(QUOTA_BYTES, 7, MAX_IN_FLIGHT_BYTES).unwrap();
        let holding = Holding::new(
            QuotaProbe {
                quotas: quotas.clone(),
                expected: 7,
            },
            vec![held],
        );
        assert_eq!(quotas.held(QUOTA_BYTES), 7);
        let err = holding.into_js(&DummyHost).unwrap_err();
        assert_eq!(err.0, "probe done");
        assert_eq!(quotas.held(QUOTA_BYTES), 0);
    }

    #[derive(Debug)]
    struct MockWriteState {
        close_fail_once: AtomicBool,
        abort_fail_once: AtomicBool,
        block_close: AtomicBool,
        close_started: Notify,
        aborted: Notify,
        close_calls: AtomicUsize,
        abort_calls: AtomicUsize,
    }

    impl MockWriteState {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                close_fail_once: AtomicBool::new(false),
                abort_fail_once: AtomicBool::new(false),
                block_close: AtomicBool::new(false),
                close_started: Notify::new(),
                aborted: Notify::new(),
                close_calls: AtomicUsize::new(0),
                abort_calls: AtomicUsize::new(0),
            })
        }
    }

    #[derive(Debug)]
    struct MockWriteService {
        state: Arc<MockWriteState>,
    }

    struct MockWriter {
        state: Arc<MockWriteState>,
    }

    impl oio::Write for MockWriter {
        async fn write(&mut self, _bs: Buffer) -> OdResult<()> {
            Ok(())
        }

        async fn close(&mut self) -> OdResult<Metadata> {
            self.state.close_calls.fetch_add(1, Ordering::SeqCst);
            if self.state.block_close.load(Ordering::SeqCst) {
                self.state.close_started.notify_one();
                std::future::pending::<()>().await;
            }
            if self.state.close_fail_once.swap(false, Ordering::SeqCst) {
                return Err(opendal::Error::new(
                    ErrorKind::Unexpected,
                    "injected close failure",
                ));
            }
            Ok(MetadataBuilder::unknown().build())
        }

        async fn abort(&mut self) -> OdResult<()> {
            self.state.abort_calls.fetch_add(1, Ordering::SeqCst);
            if self.state.abort_fail_once.swap(false, Ordering::SeqCst) {
                return Err(opendal::Error::new(
                    ErrorKind::Unexpected,
                    "injected abort failure",
                ));
            }
            self.state.aborted.notify_one();
            Ok(())
        }
    }

    fn unsupported() -> opendal::Error {
        opendal::Error::new(ErrorKind::Unsupported, "unsupported in writer test")
    }

    impl opendal::raw::Service for MockWriteService {
        type Reader = ();
        type Writer = MockWriter;
        type Lister = ();
        type Deleter = ();
        type Copier = ();
        type Composer = ();

        fn info(&self) -> ServiceInfo {
            ServiceInfo::new("mock", "/", "mock-writer")
        }

        fn capability(&self) -> Capability {
            Capability::new()
                .with_write(true)
                .with_write_can_multi(true)
                .with_write_can_empty(true)
        }

        fn hints(&self) -> Hints {
            Hints::new()
        }

        async fn create_dir(
            &self,
            _ctx: &OperationContext,
            _path: &str,
            _args: OpCreateDir,
        ) -> OdResult<RpCreateDir> {
            Err(unsupported())
        }

        async fn stat(
            &self,
            _ctx: &OperationContext,
            _path: &str,
            _args: OpStat,
        ) -> OdResult<RpStat> {
            Err(unsupported())
        }

        fn read(
            &self,
            _ctx: &OperationContext,
            _path: &str,
            _args: OpRead,
        ) -> OdResult<Self::Reader> {
            Err(unsupported())
        }

        fn write(
            &self,
            _ctx: &OperationContext,
            _path: &str,
            _args: OpWrite,
        ) -> OdResult<Self::Writer> {
            Ok(MockWriter {
                state: self.state.clone(),
            })
        }

        fn delete(&self, _ctx: &OperationContext) -> OdResult<Self::Deleter> {
            Err(unsupported())
        }

        fn list(
            &self,
            _ctx: &OperationContext,
            _path: &str,
            _args: OpList,
        ) -> OdResult<Self::Lister> {
            Err(unsupported())
        }

        fn copy(
            &self,
            _ctx: &OperationContext,
            _from: &str,
            _to: &str,
            _args: OpCopy,
        ) -> OdResult<Self::Copier> {
            Err(unsupported())
        }

        async fn rename(
            &self,
            _ctx: &OperationContext,
            _from: &str,
            _to: &str,
            _args: OpRename,
        ) -> OdResult<RpRename> {
            Err(unsupported())
        }

        async fn presign(
            &self,
            _ctx: &OperationContext,
            _path: &str,
            _args: OpPresign,
        ) -> OdResult<RpPresign> {
            Err(unsupported())
        }
    }

    fn writer_operator(state: Arc<MockWriteState>) -> Operator {
        Operator::from_parts(
            OperationContext::new(),
            Arc::new(MockWriteService { state }),
        )
    }

    async fn open_mock_writer(state: Arc<MockWriteState>) -> StorageWriter {
        let op = writer_operator(state);
        open_writer_inner(&op, "target".into(), WriteOptions::default())
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn writer_close_failure_keeps_writer_for_abort_recovery() {
        let state = MockWriteState::new();
        state.close_fail_once.store(true, Ordering::SeqCst);
        let writer = open_mock_writer(state.clone()).await;
        writer.state.write(b"hello".to_vec()).await.unwrap();

        let err = writer.state.close().await.unwrap_err();
        assert_eq!(err.code(), Some("EIO"));
        assert_eq!(state.close_calls.load(Ordering::SeqCst), 1);
        assert_eq!(state.abort_calls.load(Ordering::SeqCst), 0);

        writer.state.abort().await.unwrap();
        assert_eq!(state.abort_calls.load(Ordering::SeqCst), 1);
        drop(writer);
        assert_eq!(state.abort_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn writer_failed_abort_can_be_retried() {
        let state = MockWriteState::new();
        state.abort_fail_once.store(true, Ordering::SeqCst);
        let writer = open_mock_writer(state.clone()).await;
        writer.state.write(b"hello".to_vec()).await.unwrap();

        let err = writer.state.abort().await.unwrap_err();
        assert_eq!(err.code(), Some("EIO"));
        assert_eq!(state.abort_calls.load(Ordering::SeqCst), 1);

        writer.state.abort().await.unwrap();
        assert_eq!(state.abort_calls.load(Ordering::SeqCst), 2);
        writer.state.abort().await.unwrap();
        assert_eq!(state.abort_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn cancelled_close_keeps_writer_available_for_abort() {
        let state = MockWriteState::new();
        state.block_close.store(true, Ordering::SeqCst);
        let writer = open_mock_writer(state.clone()).await;
        writer.state.write(b"hello".to_vec()).await.unwrap();

        let started = state.close_started.notified();
        tokio::pin!(started);
        let mut close = Box::pin(writer.state.close());
        tokio::select! {
            () = &mut started => {}
            result = &mut close => panic!("close unexpectedly completed: {result:?}"),
        }
        drop(close);
        assert_eq!(state.close_calls.load(Ordering::SeqCst), 1);
        assert_eq!(state.abort_calls.load(Ordering::SeqCst), 0);

        writer.state.abort().await.unwrap();
        assert_eq!(state.abort_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn abandoned_writer_aborts_on_final_drop_from_outside_runtime() {
        let state = MockWriteState::new();
        let writer = open_mock_writer(state.clone()).await;
        writer.state.write(b"hello".to_vec()).await.unwrap();
        let owner = writer.state.clone();

        std::thread::spawn(move || drop(writer)).join().unwrap();
        assert_eq!(state.abort_calls.load(Ordering::SeqCst), 0);

        std::thread::spawn(move || drop(owner)).join().unwrap();
        tokio::time::timeout(Duration::from_secs(5), state.aborted.notified())
            .await
            .expect("final owner drop should schedule abort");
        assert_eq!(state.abort_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn reader_rejects_overlapping_next_and_releases_guard_on_drop() {
        let op = memory_operator().await;
        op.write("obj", "0123456789").await.unwrap();
        let reader = open_reader_inner(&op, "obj".into(), ReadOptions::default())
            .await
            .unwrap();
        let sys = System::default();

        let first = reader.next(sys.clone()).unwrap();
        let err = reader.next(sys.clone()).unwrap_err();
        assert!(matches!(err, JsError::Type(_)));
        drop(first);
        assert!(reader.next(sys).is_ok());
    }

    #[tokio::test]
    async fn reader_handles_short_ranges_empty_objects_and_overflow() {
        let op = memory_operator().await;
        op.write("obj", "0123456789").await.unwrap();
        op.write("empty", "").await.unwrap();
        let quotas = Quotas::default();

        struct Case {
            path: &'static str,
            offset: Option<u64>,
            length: Option<u64>,
            expected: &'static [u8],
        }
        let cases = [
            Case {
                path: "obj",
                offset: Some(8),
                length: Some(5),
                expected: b"89",
            },
            Case {
                path: "obj",
                offset: Some(20),
                length: Some(5),
                expected: b"",
            },
            Case {
                path: "obj",
                offset: Some(10),
                length: None,
                expected: b"",
            },
            Case {
                path: "obj",
                offset: Some(2),
                length: Some(0),
                expected: b"",
            },
            Case {
                path: "empty",
                offset: None,
                length: Some(5),
                expected: b"",
            },
        ];
        for case in cases {
            let reader = open_reader_inner(
                &op,
                case.path.into(),
                read_options(case.offset, case.length),
            )
            .await
            .unwrap();
            let mut actual = Vec::new();
            loop {
                let chunk = next_reader_chunk(&reader.state, &quotas).await.unwrap();
                let Some(bytes) = chunk.value else {
                    break;
                };
                actual.extend_from_slice(&bytes);
            }
            assert_eq!(
                actual, case.expected,
                "{} {:?}/{:?}",
                case.path, case.offset, case.length
            );
            assert_eq!(quotas.held(QUOTA_BYTES), 0);
        }

        let err = match open_reader_inner(&op, "obj".into(), read_options(Some(u64::MAX), Some(1)))
            .await
        {
            Ok(_) => panic!("offset + length overflow must fail"),
            Err(err) => err,
        };
        assert_eq!(err.code(), Some("ERR_OUT_OF_RANGE"));
    }

    #[tokio::test]
    async fn reader_applies_quota_per_chunk_and_limits_to_length() {
        let op = memory_operator().await;
        op.write("large", vec![b'y'; READ_CHUNK_BYTES + 5])
            .await
            .unwrap();
        let quotas = Quotas::default();
        let reader = open_reader_inner(
            &op,
            "large".into(),
            read_options(Some(1), Some(READ_CHUNK_BYTES as u64 + 2)),
        )
        .await
        .unwrap();

        let first = next_reader_chunk(&reader.state, &quotas).await.unwrap();
        let value = first.value.clone().unwrap();
        assert_eq!(value.len(), READ_CHUNK_BYTES);
        assert_eq!(quotas.held(QUOTA_BYTES), READ_CHUNK_BYTES);
        drop(first);
        assert_eq!(quotas.held(QUOTA_BYTES), 0);

        let second = next_reader_chunk(&reader.state, &quotas).await.unwrap();
        let value = second.value.clone().unwrap();
        assert_eq!(value.len(), 2);
        assert_eq!(quotas.held(QUOTA_BYTES), 2);
        drop(second);
        assert_eq!(quotas.held(QUOTA_BYTES), 0);

        let end = next_reader_chunk(&reader.state, &quotas).await.unwrap();
        assert!(end.value.is_none());
    }
}
