//! NSH `#[module]` and `#[class]` bindings for Apache OpenDAL.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use futures_core::Stream;
use nsh_core::element::{Held, JsError, JsObject, Later, System, class, module};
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

fn reserve_bytes(sys: &System, len: usize) -> Result<Held, JsError> {
    sys.quotas
        .reserve(QUOTA_BYTES, len, MAX_IN_FLIGHT_BYTES)
        .ok_or_else(|| {
            error::quota_exceeded(format!(
                "opendal exceeded the per-runtime limit of {MAX_IN_FLIGHT_BYTES} bytes in flight"
            ))
        })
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
    /// on every request and redirect hop. Cloud services use only explicit
    /// inline credentials or anonymous access; host environment variables,
    /// local credential files, metadata endpoints, and external CLI tools are
    /// never read. Host-managed credentials should be registered as named
    /// operators from Rust and opened with [`OpenDAL::named`].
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
    /// `readText`.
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
    pub fn read(
        &self,
        path: String,
        options: Option<ReadOptions>,
        sys: System,
    ) -> Result<Later<Vec<u8>>, JsError> {
        let op = self.op.clone();
        let opts = options.unwrap_or_default();
        let max_bytes = validate_read_limit(opts.length)?;
        let pending = take_pending(&sys)?;
        let quotas = sys.quotas.clone();
        Ok(Later::new::<JsError>(async move {
            let _pending = pending;
            let bytes = read_bounded(&op, &path, &opts, max_bytes).await?;
            let _held = quotas
                .reserve(QUOTA_BYTES, bytes.len(), MAX_IN_FLIGHT_BYTES)
                .ok_or_else(|| {
                    error::quota_exceeded(format!(
                        "opendal exceeded the per-runtime limit of {MAX_IN_FLIGHT_BYTES} bytes in flight"
                    ))
                })?;
            Ok(bytes)
        }))
    }

    /// Reads an object as UTF-8 text (up to `length` or 64 MiB by default).
    pub fn read_text(
        &self,
        path: String,
        options: Option<ReadOptions>,
        sys: System,
    ) -> Result<Later<String>, JsError> {
        let op = self.op.clone();
        let opts = options.unwrap_or_default();
        let max_bytes = validate_read_limit(opts.length)?;
        let pending = take_pending(&sys)?;
        let quotas = sys.quotas.clone();
        Ok(Later::new(async move {
            let _pending = pending;
            let bytes = read_bounded(&op, &path, &opts, max_bytes).await?;
            let _held = quotas
                .reserve(QUOTA_BYTES, bytes.len(), MAX_IN_FLIGHT_BYTES)
                .ok_or_else(|| {
                    error::quota_exceeded(format!(
                        "opendal exceeded the per-runtime limit of {MAX_IN_FLIGHT_BYTES} bytes in flight"
                    ))
                })?;
            String::from_utf8(bytes).map_err(|err| {
                JsError::Error(format!("`{path}` is not valid UTF-8: {err}"))
                    .with_code("EILSEQ")
                    .with("syscall", "readText")
                    .with("path", path.as_str())
            })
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

            let start = opts.offset.unwrap_or(0);
            let stream = match opts.length {
                Some(len) => {
                    let end = start.checked_add(len).ok_or_else(|| {
                        JsError::Range("openReader: offset + length overflow".into())
                            .with_code("ERR_OUT_OF_RANGE")
                    })?;
                    reader.into_stream(start..end).await
                }
                None => reader.into_stream(start..).await,
            }
            .map_err(|err| error::from_opendal(err, "openReader", Some(&path)))?;

            Ok(StorageReader {
                path,
                stream: Arc::new(Mutex::new(Some(stream))),
            })
        }))
    }

    /// Opens a streaming writer for `path`. Call `write()` / `writeText()`
    /// followed by `close()` to commit, or `abort()` to cancel.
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
                path,
                writer: Arc::new(Mutex::new(Some(writer))),
            })
        }))
    }
}

/// A chunked streaming reader returned by `Storage.openReader`.
#[class]
pub struct StorageReader {
    path: String,
    stream: Arc<Mutex<Option<opendal::BufferStream>>>,
}

#[class]
impl StorageReader {
    /// Reads the next chunk of bytes, or resolves with `null` at EOF or after
    /// `close()`.
    pub fn next(&self, sys: System) -> Result<Later<Option<Vec<u8>>>, JsError> {
        let stream = self.stream.clone();
        let path = self.path.clone();
        let pending = take_pending(&sys)?;
        Ok(Later::new(async move {
            let _pending = pending;
            let mut guard = stream.lock().await;
            let Some(inner) = guard.as_mut() else {
                return Ok(None);
            };
            match std::future::poll_fn(|cx| std::pin::Pin::new(&mut *inner).poll_next(cx)).await {
                Some(Ok(buf)) => Ok(Some(buf.to_vec())),
                Some(Err(err)) => Err(error::from_opendal(err, "read", Some(&path))),
                None => {
                    *guard = None;
                    Ok(None)
                }
            }
        }))
    }

    /// Closes the reader and releases its underlying stream.
    pub fn close(&self) -> Result<Later<()>, JsError> {
        let stream = self.stream.clone();
        Ok(Later::new::<JsError>(async move {
            *stream.lock().await = None;
            Ok(())
        }))
    }
}

/// A streaming writer returned by `Storage.openWriter`.
#[class]
pub struct StorageWriter {
    path: String,
    writer: Arc<Mutex<Option<opendal::Writer>>>,
}

#[class]
impl StorageWriter {
    /// Appends raw bytes to the writer. Call `close()` to commit all written
    /// data.
    pub fn write(&self, data: Vec<u8>, sys: System) -> Result<Later<()>, JsError> {
        let writer = self.writer.clone();
        let path = self.path.clone();
        let pending = take_pending(&sys)?;
        let held = reserve_bytes(&sys, data.len())?;
        Ok(Later::new(async move {
            let _guards = (pending, held);
            let mut guard = writer.lock().await;
            let Some(inner) = guard.as_mut() else {
                return Err(JsError::Error("StorageWriter is already closed".into())
                    .with_code("EINVAL")
                    .with("syscall", "write")
                    .with("path", path.as_str()));
            };
            inner
                .write(data)
                .await
                .map_err(|err| error::from_opendal(err, "write", Some(&path)))
        }))
    }

    /// Appends UTF-8 text to the writer. Call `close()` to commit.
    pub fn write_text(&self, text: String, sys: System) -> Result<Later<()>, JsError> {
        self.write(text.into_bytes(), sys)
    }

    /// Commits the written object and closes the writer.
    pub fn close(&self, sys: System) -> Result<Later<()>, JsError> {
        let writer = self.writer.clone();
        let path = self.path.clone();
        let pending = take_pending(&sys)?;
        Ok(Later::new(async move {
            let _pending = pending;
            let mut guard = writer.lock().await;
            let Some(mut inner) = guard.take() else {
                return Ok(());
            };
            inner
                .close()
                .await
                .map(|_| ())
                .map_err(|err| error::from_opendal(err, "close", Some(&path)))
        }))
    }

    /// Aborts the in-progress write and discards uncommitted uploads where
    /// supported by the backend.
    pub fn abort(&self, sys: System) -> Result<Later<()>, JsError> {
        let writer = self.writer.clone();
        let path = self.path.clone();
        let pending = take_pending(&sys)?;
        Ok(Later::new(async move {
            let _pending = pending;
            let mut guard = writer.lock().await;
            let Some(mut inner) = guard.take() else {
                return Ok(());
            };
            inner
                .abort()
                .await
                .map_err(|err| error::from_opendal(err, "abort", Some(&path)))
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

async fn read_bounded(
    op: &Operator,
    path: &str,
    opts: &ReadOptions,
    max_bytes: usize,
) -> Result<Vec<u8>, JsError> {
    let mut req = op.read_with(path);
    if let Some(ref etag) = opts.if_match {
        req = req.if_match(etag);
    }
    if let Some(ref etag) = opts.if_none_match {
        req = req.if_none_match(etag);
    }
    if let Some(ref version) = opts.version {
        req = req.version(version);
    }

    match (opts.offset, opts.length) {
        (Some(offset), Some(length)) => {
            let end = offset.checked_add(length).ok_or_else(|| {
                JsError::Range("read: offset + length overflow".into())
                    .with_code("ERR_OUT_OF_RANGE")
            })?;
            req = req.range(offset..end);
        }
        (Some(offset), None) => {
            req = req.range(offset..);
        }
        (None, Some(length)) => {
            req = req.range(0..length);
        }
        (None, None) => {
            // Check size up front when no explicit range is given so huge
            // objects are rejected before buffering into memory.
            let meta = op
                .stat(path)
                .await
                .map_err(|err| error::from_opendal(err, "read", Some(path)))?;
            if meta.content_length() > max_bytes as u64 {
                return Err(JsError::Range(format!(
                    "`{path}` is {} bytes, over the {max_bytes}-byte read limit",
                    meta.content_length()
                ))
                .with_code("ERR_FS_FILE_TOO_LARGE")
                .with("syscall", "read")
                .with("path", path));
            }
        }
    }

    let buf = req
        .await
        .map_err(|err| error::from_opendal(err, "read", Some(path)))?;
    let bytes = buf.to_vec();
    if bytes.len() > max_bytes {
        return Err(JsError::Range(format!(
            "`{path}` returned {} bytes, over the {max_bytes}-byte read limit",
            bytes.len()
        ))
        .with_code("ERR_FS_FILE_TOO_LARGE")
        .with("syscall", "read")
        .with("path", path));
    }
    Ok(bytes)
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
