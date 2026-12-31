//! NSH `#[module]` and `#[class]` bindings for Apache OpenDAL.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures_core::Stream;
use nsh_core::element::{JsError, JsObject, Later, class, module};
use opendal::{EntryMode, Operator};
use tokio::sync::Mutex;

use crate::signal::{AbortSignal, aborted, with_signal};
use crate::{error, service};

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

    /// Opens a storage operator for `scheme` with optional key-value `config`
    /// passed directly to `opendal::Operator::via_iter`. Enabled schemes come
    /// from Cargo features (`memory`, `s3`, `r2`, `oss`, `gcs`, `azblob`,
    /// `webdav`, `http`, `gdrive`, `dropbox`, `onedrive`, `github`, `fs`);
    /// uncompiled schemes throw `ERR_FEATURE_UNAVAILABLE_ON_PLATFORM`.
    pub fn open(
        scheme: String,
        config: Option<BTreeMap<String, String>>,
    ) -> Result<Storage, JsError> {
        let op = service::open_from_js(&scheme, config.unwrap_or_default())?;
        Ok(Storage::from_operator(op))
    }

    /// Opens a storage operator registered from Rust via
    /// `nsh_opendal::register_named(name, operator)` or an engine-scoped
    /// `NamedOperators` registry. Prefer this over `open()` when keeping cloud
    /// credentials or custom OpenDAL layers out of JavaScript. Throws `ENOENT`
    /// if no operator is registered under `name`.
    pub fn named(name: String) -> Result<Storage, JsError> {
        let Some(op) = service::resolve_named(&name) else {
            return Err(
                JsError::Error(format!("no registered OpenDAL operator named `{name}`"))
                    .with_code("ENOENT"),
            );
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
    /// Maximum number of bytes to read. Returns fewer bytes at EOF instead of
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
    /// Content-Encoding header value (for example `"gzip"`).
    pub content_encoding: Option<String>,
    /// Content-Language header value (for example `"en"`).
    pub content_language: Option<String>,
    /// Custom user metadata entries. Requires backend support for
    /// `write_with_user_metadata`; unsupported backends reject with `ENOTSUP`.
    pub user_metadata: Option<BTreeMap<String, String>>,
    /// Write only when the target object does not already exist.
    pub if_not_exists: Option<bool>,
    /// Optional ETag to pass as `If-Match`.
    pub if_match: Option<String>,
    /// Multipart part size in bytes. Must be a positive integer.
    pub chunk: Option<u64>,
    /// Maximum concurrent in-flight multipart uploads. Must be a positive
    /// integer.
    pub concurrent: Option<u64>,
}

/// Options for `Storage.list` and `Storage.openLister`.
#[derive(Debug, Clone, Default, PartialEq, JsObject)]
#[prop(exact)]
pub struct ListOptions {
    /// List descendants recursively instead of only direct children.
    pub recursive: Option<bool>,
    /// Maximum number of entries to return.
    pub limit: Option<u32>,
    /// Forwarded to OpenDAL `list_with(...).start_after(...)` on backends that
    /// support it; other backends reject with `ENOTSUP`. Entry order is
    /// backend-defined and not a generic pagination cursor.
    pub start_after: Option<String>,
}

/// Options for `Storage.delete`.
///
/// Deletion is not transactional. Conditions combined with `recursive` are
/// not a portable guard for descendants: OpenDAL's simulated recursion
/// forwards them to each matched item (so a later failure can leave earlier
/// deletions applied), while a backend with native recursive delete can issue
/// one conditional DELETE for the collection/prefix (for example WebDAV),
/// where a matching collection ETag does not protect modified children.
/// Delete individual objects with conditions when each child must be checked.
/// On WebDAV, DELETE on a collection is always `Depth: infinity`, so even
/// non-recursive `delete("dir/")` and collection paths in `deleteMany` remove
/// the collection's members.
#[derive(Debug, Clone, Default, PartialEq, JsObject)]
#[prop(exact)]
pub struct DeleteOptions {
    /// Delete `path` and all entries under it via OpenDAL `delete_with`.
    /// Requires backend support (`ENOTSUP` otherwise). Use a trailing `/` when
    /// targeting a directory: without it, prefix-based services such as
    /// `memory` also match sibling prefixes (`"a"` also matches `"ab/"`).
    /// Conditions with `recursive` do not protect descendants on native
    /// recursive backends.
    pub recursive: Option<bool>,
    /// Delete this stored version instead of the current object. Requires a
    /// backend that supports versioned deletes. With `recursive`, it is not a
    /// portable per-descendant guard on native recursive backends.
    pub version: Option<String>,
    /// Delete only when the current ETag matches. Requires a backend that
    /// supports conditional deletes. With `recursive`, simulated recursion
    /// checks each matched item, while native recursive backends such as
    /// WebDAV can send one conditional DELETE on the collection, so modified
    /// children may still be deleted when the collection ETag matches.
    pub if_match: Option<String>,
}

/// Options for `Storage.presignRead`.
///
/// Response override support varies by backend; overrides are forwarded to
/// OpenDAL's `presign_read_with` and only the parameters the signing backend
/// implements take effect. Azblob user-delegation presigning rejects a
/// content-disposition override with `ENOTSUP` in OpenDAL 0.60 because
/// delegation signing accepts no query options.
#[derive(Debug, Clone, Default, PartialEq, JsObject)]
#[prop(exact)]
pub struct PresignReadOptions {
    /// Override the response `Content-Type` query parameter.
    pub override_content_type: Option<String>,
    /// Override the response `Content-Disposition` query parameter.
    pub override_content_disposition: Option<String>,
    /// Override the response `Cache-Control` query parameter.
    pub override_cache_control: Option<String>,
}

/// Options for `Storage.copy`.
#[derive(Default, JsObject)]
#[prop(exact)]
pub struct CopyOptions {
    /// Copy only when no object exists at the destination.
    pub if_not_exists: Option<bool>,
    /// Copy only when the destination ETag matches.
    pub if_match: Option<String>,
    /// Copy only when the destination ETag does not match.
    pub if_none_match: Option<String>,
    /// Optional JS `AbortSignal` to stop waiting cooperatively. Aborting drops
    /// pending async work but does not cancel a copy already accepted by the
    /// service, including blocking `fs` copies and remote multipart
    /// copies/uploads, which may still finish or leave remote state.
    pub(crate) signal: Option<AbortSignal>,
}

/// Options for `Storage.stat`.
#[derive(Default, JsObject)]
#[prop(exact)]
pub struct StatOptions {
    /// Stat this stored version instead of the current object.
    pub version: Option<String>,
    /// Stat only when the current ETag matches.
    pub if_match: Option<String>,
    /// Stat only when the current ETag does not match.
    pub if_none_match: Option<String>,
    /// Optional JS `AbortSignal` to stop waiting cooperatively. Aborting drops
    /// pending async work without rolling back any remote state; already
    /// started blocking `fs` metadata work may continue.
    pub(crate) signal: Option<AbortSignal>,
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
    /// Cache-Control header value, if known.
    #[prop(skip_none)]
    pub cache_control: Option<String>,
    /// Content-Disposition header value, if known.
    #[prop(skip_none)]
    pub content_disposition: Option<String>,
    /// Content-Encoding header value, if known.
    #[prop(skip_none)]
    pub content_encoding: Option<String>,
    /// Content-Language header value, if known.
    #[prop(skip_none)]
    pub content_language: Option<String>,
    /// Content-MD5 value reported by the backend, if known.
    #[prop(skip_none)]
    pub content_md5: Option<String>,
    /// Custom user metadata entries reported by the backend, if known.
    #[prop(skip_none)]
    pub user_metadata: Option<BTreeMap<String, String>>,
}

/// A single entry returned by `Storage.list` and `Storage.openLister`.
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
    /// Last modification timestamp in milliseconds since the Unix epoch, when
    /// provided by listing metadata.
    #[prop(skip_none)]
    pub last_modified_ms: Option<f64>,
    /// Entity tag from listing metadata, if known.
    #[prop(skip_none)]
    pub etag: Option<String>,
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
}

impl Storage {
    /// Wraps an existing [`opendal::Operator`] as an NSH `Storage` class.
    pub fn from_operator(op: Operator) -> Self {
        Self { op }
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

    /// Reads an object's bytes. An explicit `length` returns up to that many
    /// bytes and stops cleanly at EOF; `length: 0` returns empty bytes.
    pub fn read(
        &self,
        path: String,
        options: Option<ReadOptions>,
    ) -> Result<Later<Vec<u8>>, JsError> {
        let op = self.op.clone();
        let opts = options.unwrap_or_default();
        Ok(Later::new(
            async move { read_bytes(&op, &path, &opts).await },
        ))
    }

    /// Reads an object as UTF-8 text. Invalid UTF-8 rejects with `EILSEQ`.
    pub fn read_text(
        &self,
        path: String,
        options: Option<ReadOptions>,
    ) -> Result<Later<String>, JsError> {
        let op = self.op.clone();
        let opts = options.unwrap_or_default();
        Ok(Later::new(async move {
            let bytes = read_bytes(&op, &path, &opts).await?;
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
    ) -> Result<Later<()>, JsError> {
        let op = self.op.clone();
        let opts = options.unwrap_or_default();
        let tuning = WriteTuning::from_options(&opts, "write")?;
        Ok(Later::new(async move {
            write_with_options(&op, &path, data, &opts, tuning).await
        }))
    }

    /// Writes UTF-8 text to `path`, creating or replacing the object.
    pub fn write_text(
        &self,
        path: String,
        text: String,
        options: Option<WriteOptions>,
    ) -> Result<Later<()>, JsError> {
        self.write(path, text.into_bytes(), options)
    }

    /// Returns metadata for `path`. Optional `version`, `ifMatch`, and
    /// `ifNoneMatch` conditions reject with `ENOTSUP` when the backend lacks
    /// that capability; an optional `signal` stops waiting cooperatively.
    /// With OpenDAL `auto-simulate`, unconditional directory `stat` (path
    /// ending `/`) may resolve via listing on backends without native
    /// directory stat, and `exists` follows that result.
    pub fn stat(&self, path: String, options: Option<StatOptions>) -> Result<Later<Stat>, JsError> {
        let StatOptions {
            version,
            if_match,
            if_none_match,
            signal,
        } = options.unwrap_or_default();
        if signal.as_ref().is_some_and(AbortSignal::is_aborted) {
            return Err(aborted());
        }
        let op = self.op.clone();
        Ok(Later::new::<JsError>(async move {
            let work = async {
                let mut req = op.stat_with(&path);
                if let Some(ref version) = version {
                    req = req.version(version);
                }
                if let Some(ref etag) = if_match {
                    req = req.if_match(etag);
                }
                if let Some(ref etag) = if_none_match {
                    req = req.if_none_match(etag);
                }
                let meta = req
                    .await
                    .map_err(|err| error::from_opendal(err, "stat", Some(&path)))?;
                Ok(stat_from_meta(&meta))
            };
            with_signal(signal, work).await
        }))
    }

    /// Returns whether `path` exists.
    pub fn exists(&self, path: String) -> Result<Later<bool>, JsError> {
        let op = self.op.clone();
        Ok(Later::new(async move {
            op.exists(&path)
                .await
                .map_err(|err| error::from_opendal(err, "exists", Some(&path)))
        }))
    }

    /// Lists entries under `path`. Pass `{ recursive: true }` for all
    /// descendants; `startAfter` is forwarded where supported by the backend
    /// with no universal ordering guarantee.
    pub fn list(
        &self,
        path: String,
        options: Option<ListOptions>,
    ) -> Result<Later<Vec<Entry>>, JsError> {
        let op = self.op.clone();
        let opts = options.unwrap_or_default();
        if opts.limit == Some(0) {
            return Err(JsError::Range("list: `limit` must be at least 1".into())
                .with_code("ERR_OUT_OF_RANGE"));
        }
        Ok(Later::new(
            async move { list_entries(&op, &path, &opts).await },
        ))
    }

    /// Deletes an object or directory at `path`, optionally recursively or
    /// with version and ETag conditions. Unsupported options reject with
    /// `ENOTSUP`. Use a trailing `/` for directory prefixes; deletion is not
    /// transactional and can partially apply before a failure. Recursive
    /// conditions are not a portable guard for descendants: simulated
    /// recursion checks each matched item, while native recursive backends
    /// (such as WebDAV) can apply one conditional DELETE to the collection.
    /// On WebDAV, deleting a collection path removes its members regardless of
    /// `recursive`.
    pub fn delete(
        &self,
        path: String,
        options: Option<DeleteOptions>,
    ) -> Result<Later<()>, JsError> {
        let DeleteOptions {
            recursive,
            version,
            if_match,
        } = options.unwrap_or_default();
        let op = self.op.clone();
        Ok(Later::new(async move {
            let mut req = op.delete_with(&path);
            if recursive.unwrap_or(false) {
                req = req.recursive(true);
            }
            if let Some(ref version) = version {
                req = req.version(version);
            }
            if let Some(ref etag) = if_match {
                req = req.if_match(etag);
            }
            req.await
                .map_err(|err| error::from_opendal(err, "delete", Some(&path)))
        }))
    }

    /// Deletes multiple paths using OpenDAL `delete_iter` / `Deleter`, which
    /// uses backend batch deletion where supported. Paths carry no per-item
    /// options or conditions, and deletion is not atomic: an error can leave
    /// earlier paths deleted, or a backend batch partially applied, with no
    /// rollback. On WebDAV, a collection path deletes its members even though
    /// `deleteMany` has no recursive option.
    pub fn delete_many(&self, paths: Vec<String>) -> Result<Later<()>, JsError> {
        let op = self.op.clone();
        Ok(Later::new(async move {
            op.delete_iter(paths)
                .await
                .map_err(|err| error::from_opendal(err, "deleteMany", None))
        }))
    }

    /// Creates a directory marker at `path` (a trailing `/` is appended if
    /// missing).
    pub fn create_dir(&self, path: String) -> Result<Later<()>, JsError> {
        let op = self.op.clone();
        let dir_path = if path.ends_with('/') {
            path
        } else {
            format!("{path}/")
        };
        Ok(Later::new(async move {
            op.create_dir(&dir_path)
                .await
                .map_err(|err| error::from_opendal(err, "createDir", Some(&dir_path)))
        }))
    }

    /// Copies an object from `from` to `to`. Optional destination conditions
    /// reject with `ENOTSUP` when the backend lacks that capability; an
    /// optional `signal` stops waiting cooperatively. Already-started blocking
    /// `fs` copies and remote multipart copies/uploads may continue or leave
    /// remote state after abort.
    pub fn copy(
        &self,
        from: String,
        to: String,
        options: Option<CopyOptions>,
    ) -> Result<Later<()>, JsError> {
        let CopyOptions {
            if_not_exists,
            if_match,
            if_none_match,
            signal,
        } = options.unwrap_or_default();
        if signal.as_ref().is_some_and(AbortSignal::is_aborted) {
            return Err(aborted());
        }
        let op = self.op.clone();
        Ok(Later::new(async move {
            let work = async {
                let mut req = op.copy_with(&from, &to);
                if if_not_exists.unwrap_or(false) {
                    req = req.if_not_exists(true);
                }
                if let Some(ref etag) = if_match {
                    req = req.if_match(etag);
                }
                if let Some(ref etag) = if_none_match {
                    req = req.if_none_match(etag);
                }
                req.await
                    .map(|_| ())
                    .map_err(|err| error::from_opendal(err, "copy", Some(&from)))
            };
            with_signal(signal, work).await
        }))
    }

    /// Renames (moves) an object from `from` to `to`.
    pub fn rename(&self, from: String, to: String) -> Result<Later<()>, JsError> {
        let op = self.op.clone();
        Ok(Later::new(async move {
            op.rename(&from, &to)
                .await
                .map_err(|err| error::from_opendal(err, "rename", Some(&from)))
        }))
    }

    /// Generates a presigned HTTP request for reading `path`, valid for
    /// `expiresSecs` seconds, optionally overriding response headers through
    /// `presign_read_with`. Response override support varies by signing
    /// backend; Azblob user-delegation presigning rejects content-disposition
    /// overrides with `ENOTSUP`. Rejects with `ENOTSUP` on backends without
    /// presign support (check `capabilities().presignRead`, or fall back to
    /// `read()` with a Blob URL).
    pub fn presign_read(
        &self,
        path: String,
        expires_secs: u64,
        options: Option<PresignReadOptions>,
    ) -> Result<Later<PresignedRequest>, JsError> {
        if expires_secs == 0 {
            return Err(
                JsError::Range("presignRead: `expiresSecs` must be greater than 0".into())
                    .with_code("ERR_OUT_OF_RANGE"),
            );
        }
        let PresignReadOptions {
            override_content_type,
            override_content_disposition,
            override_cache_control,
        } = options.unwrap_or_default();
        let op = self.op.clone();
        Ok(Later::new::<JsError>(async move {
            let mut req = op.presign_read_with(&path, Duration::from_secs(expires_secs));
            if let Some(ref value) = override_content_type {
                req = req.override_content_type(value);
            }
            if let Some(ref value) = override_content_disposition {
                req = req.override_content_disposition(value);
            }
            if let Some(ref value) = override_cache_control {
                req = req.override_cache_control(value);
            }
            let req = req
                .await
                .map_err(|err| error::from_opendal(err, "presignRead", Some(&path)))?;
            Ok(presigned_from_opendal(req))
        }))
    }

    /// Generates a presigned HTTP request for writing `path`, valid for
    /// `expiresSecs` seconds. Rejects with `ENOTSUP` on backends without
    /// presign support (check `capabilities().presignWrite`).
    pub fn presign_write(
        &self,
        path: String,
        expires_secs: u64,
    ) -> Result<Later<PresignedRequest>, JsError> {
        if expires_secs == 0 {
            return Err(JsError::Range(
                "presignWrite: `expiresSecs` must be greater than 0".into(),
            )
            .with_code("ERR_OUT_OF_RANGE"));
        }
        let op = self.op.clone();
        Ok(Later::new::<JsError>(async move {
            let req = op
                .presign_write(&path, Duration::from_secs(expires_secs))
                .await
                .map_err(|err| error::from_opendal(err, "presignWrite", Some(&path)))?;
            Ok(presigned_from_opendal(req))
        }))
    }

    /// Opens a streaming lister for `path` (yields entries incrementally via
    /// `next()`). Prefer this over `list()` for large prefixes.
    pub fn open_lister(
        &self,
        path: String,
        options: Option<ListOptions>,
    ) -> Result<Later<StorageLister>, JsError> {
        let op = self.op.clone();
        let opts = options.unwrap_or_default();
        if opts.limit == Some(0) {
            return Err(
                JsError::Range("openLister: `limit` must be at least 1".into())
                    .with_code("ERR_OUT_OF_RANGE"),
            );
        }
        Ok(Later::new(async move {
            open_lister_inner(&op, path, opts).await
        }))
    }

    /// Opens a streaming reader for `path` (reads chunks sequentially via
    /// `next()`). Prefer this over `read()` for large objects.
    pub fn open_reader(
        &self,
        path: String,
        options: Option<ReadOptions>,
    ) -> Result<Later<StorageReader>, JsError> {
        let op = self.op.clone();
        let opts = options.unwrap_or_default();
        Ok(Later::new(async move {
            open_reader_inner(&op, path, opts).await
        }))
    }

    /// Opens a streaming writer for `path`. Call `write()` / `writeText()`
    /// followed by `close()` to commit, or `abort()` to cancel. Check
    /// `capabilities().writeCanMulti` before streaming multiple chunks.
    pub fn open_writer(
        &self,
        path: String,
        options: Option<WriteOptions>,
    ) -> Result<Later<StorageWriter>, JsError> {
        let op = self.op.clone();
        let opts = options.unwrap_or_default();
        let tuning = WriteTuning::from_options(&opts, "openWriter")?;
        Ok(Later::new(async move {
            open_writer_inner(&op, path, opts, tuning).await
        }))
    }
}

struct ListerState {
    path: String,
    inner: Mutex<ListerInner>,
    listing: AtomicBool,
}

struct ListerInner {
    lister: Option<opendal::Lister>,
    remaining: Option<usize>,
    done: bool,
}

struct ListerReading(Arc<ListerState>);

impl Drop for ListerReading {
    fn drop(&mut self) {
        self.0.listing.store(false, Ordering::Release);
    }
}

impl ListerState {
    fn start_next(self: &Arc<Self>) -> Result<ListerReading, JsError> {
        if self.listing.swap(true, Ordering::AcqRel) {
            return Err(JsError::Type(
                "StorageLister.next() already has an outstanding read".into(),
            ));
        }
        Ok(ListerReading(self.clone()))
    }
}

/// A streaming directory lister returned by `Storage.openLister`.
#[class]
pub struct StorageLister {
    state: Arc<ListerState>,
}

#[class]
impl StorageLister {
    /// Reads the next entry, or resolves with `null` at the end of the listing
    /// or after `close()`. Overlapping calls reject immediately with a
    /// `TypeError`.
    pub fn next(&self) -> Result<Later<Option<Entry>>, JsError> {
        let reading = self.state.start_next()?;
        let state = self.state.clone();
        Ok(Later::new(async move {
            let _reading = reading;
            next_lister_entry(&state).await
        }))
    }

    /// Closes the lister and releases its underlying stream.
    pub fn close(&self) -> Result<Later<()>, JsError> {
        let state = self.state.clone();
        Ok(Later::new::<JsError>(async move {
            let mut inner = state.inner.lock().await;
            inner.lister = None;
            inner.remaining = Some(0);
            inner.done = true;
            Ok(())
        }))
    }
}

async fn open_lister_inner(
    op: &Operator,
    path: String,
    opts: ListOptions,
) -> Result<StorageLister, JsError> {
    let mut req = op.lister_with(&path);
    if opts.recursive.unwrap_or(false) {
        req = req.recursive(true);
    }
    if let Some(limit) = opts.limit {
        req = req.limit(limit as usize);
    }
    if let Some(ref start_after) = opts.start_after {
        req = req.start_after(start_after);
    }
    let lister = req
        .await
        .map_err(|err| error::from_opendal(err, "openLister", Some(&path)))?;

    Ok(StorageLister {
        #[cfg_attr(target_arch = "wasm32", allow(clippy::arc_with_non_send_sync))]
        state: Arc::new(ListerState {
            path,
            inner: Mutex::new(ListerInner {
                lister: Some(lister),
                remaining: opts.limit.map(|n| n as usize),
                done: false,
            }),
            listing: AtomicBool::new(false),
        }),
    })
}

async fn next_lister_entry(state: &ListerState) -> Result<Option<Entry>, JsError> {
    let mut inner = state.inner.lock().await;
    if inner.done || inner.remaining == Some(0) {
        inner.lister = None;
        inner.done = true;
        return Ok(None);
    }
    let Some(lister) = inner.lister.as_mut() else {
        inner.done = true;
        return Ok(None);
    };
    let next = std::future::poll_fn(|cx| std::pin::Pin::new(&mut *lister).poll_next(cx)).await;
    match next {
        Some(Ok(entry)) => {
            if let Some(rem) = inner.remaining.as_mut() {
                *rem = rem.saturating_sub(1);
                if *rem == 0 {
                    inner.lister = None;
                    inner.done = true;
                }
            }
            Ok(Some(entry_from_opendal(&entry)))
        }
        Some(Err(err)) => {
            inner.lister = None;
            inner.done = true;
            Err(error::from_opendal(err, "list", Some(&state.path)))
        }
        None => {
            inner.lister = None;
            inner.done = true;
            Ok(None)
        }
    }
}

struct ReaderState {
    path: String,
    inner: Mutex<ReaderInner>,
    reading: AtomicBool,
}

struct ReaderInner {
    stream: Option<opendal::BufferStream>,
    skip: u64,
    remaining: Option<u64>,
    done: bool,
}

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
    pub fn next(&self) -> Result<Later<Option<Vec<u8>>>, JsError> {
        let reading = self.state.start_next()?;
        let state = self.state.clone();
        Ok(Later::new(async move {
            let _reading = reading;
            next_reader_chunk(&state).await
        }))
    }

    /// Closes the reader and releases its underlying stream.
    pub fn close(&self) -> Result<Later<()>, JsError> {
        let state = self.state.clone();
        Ok(Later::new::<JsError>(async move {
            let mut inner = state.inner.lock().await;
            inner.stream = None;
            inner.skip = 0;
            inner.remaining = Some(0);
            inner.done = true;
            Ok(())
        }))
    }
}

async fn open_reader_inner(
    op: &Operator,
    path: String,
    opts: ReadOptions,
) -> Result<StorageReader, JsError> {
    if let (Some(offset), Some(length)) = (opts.offset, opts.length) {
        offset.checked_add(length).ok_or_else(|| {
            JsError::Range("openReader: offset + length overflow".into())
                .with_code("ERR_OUT_OF_RANGE")
        })?;
    }

    let reader = build_reader(op, &path, &opts, "openReader").await?;
    let (stream, skip, remaining, done) = if opts.length == Some(0) {
        (None, 0, Some(0), true)
    } else {
        let (stream, skip) = open_read_stream(op, reader, &path, &opts, "openReader").await?;
        (Some(stream), skip, opts.length, false)
    };
    Ok(StorageReader {
        #[cfg_attr(target_arch = "wasm32", allow(clippy::arc_with_non_send_sync))]
        state: Arc::new(ReaderState {
            path,
            inner: Mutex::new(ReaderInner {
                stream,
                skip,
                remaining,
                done,
            }),
            reading: AtomicBool::new(false),
        }),
    })
}

async fn next_reader_chunk(state: &ReaderState) -> Result<Option<Vec<u8>>, JsError> {
    let mut inner = state.inner.lock().await;
    loop {
        if inner.done {
            return Ok(None);
        }
        let Some(stream) = inner.stream.as_mut() else {
            inner.done = true;
            return Ok(None);
        };
        let mut buf = match next_stream_chunk(stream).await {
            Some(Ok(buf)) => buf,
            Some(Err(err)) if err.kind() == opendal::ErrorKind::RangeNotSatisfied => {
                inner.stream = None;
                inner.done = true;
                return Ok(None);
            }
            Some(Err(err)) => {
                inner.stream = None;
                inner.done = true;
                return Err(error::from_opendal(err, "read", Some(&state.path)));
            }
            None => {
                inner.stream = None;
                inner.done = true;
                return Ok(None);
            }
        };
        if buf.is_empty() {
            continue;
        }
        if inner.skip > 0 {
            let len = buf.len() as u64;
            if inner.skip >= len {
                inner.skip -= len;
                continue;
            }
            let start = inner.skip as usize;
            inner.skip = 0;
            buf = buf.slice(start..);
            if buf.is_empty() {
                continue;
            }
        }
        if let Some(remaining) = inner.remaining.as_mut() {
            if *remaining == 0 {
                inner.stream = None;
                inner.done = true;
                return Ok(None);
            }
            let take = usize::try_from((*remaining).min(buf.len() as u64)).unwrap_or(buf.len());
            *remaining -= take as u64;
            if *remaining == 0 {
                inner.stream = None;
                inner.done = true;
            }
            return Ok(Some(buf.slice(..take).to_vec()));
        }
        return Ok(Some(buf.to_vec()));
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WriterPhase {
    Open,
    Closing,
    CloseBlocked,
    Aborting,
    AbortBlocked,
    Closed,
    Aborted,
}

struct WriterInner {
    writer: Option<opendal::Writer>,
    phase: WriterPhase,
}

struct WriterState {
    path: String,
    inner: Mutex<WriterInner>,
    #[cfg(not(target_arch = "wasm32"))]
    runtime: Option<tokio::runtime::Handle>,
}

impl WriterState {
    fn blocked_write(&self, phase: WriterPhase) -> JsError {
        let message = match phase {
            WriterPhase::Closed | WriterPhase::Aborted => "StorageWriter is already closed",
            _ => "StorageWriter must be aborted before further writes",
        };
        JsError::Error(message.into())
            .with_code("EINVAL")
            .with("syscall", "write")
            .with("path", self.path.as_str())
    }

    fn blocked_close(&self) -> JsError {
        JsError::Error(
            "StorageWriter close was already attempted or interrupted; abort before closing again"
                .into(),
        )
        .with_code("EINVAL")
        .with("syscall", "close")
        .with("path", self.path.as_str())
    }

    async fn write(&self, data: Vec<u8>) -> Result<(), JsError> {
        let mut inner = self.inner.lock().await;
        if inner.phase != WriterPhase::Open {
            return Err(self.blocked_write(inner.phase));
        }
        let Some(writer) = inner.writer.as_mut() else {
            return Err(self.blocked_write(WriterPhase::Closed));
        };
        writer
            .write(data)
            .await
            .map_err(|err| error::from_opendal(err, "write", Some(&self.path)))
    }

    async fn close(&self) -> Result<(), JsError> {
        let mut inner = self.inner.lock().await;
        match inner.phase {
            WriterPhase::Closed | WriterPhase::Aborted => return Ok(()),
            WriterPhase::Open => {}
            _ => return Err(self.blocked_close()),
        }
        inner.phase = WriterPhase::Closing;
        let result = inner
            .writer
            .as_mut()
            .expect("open writer must exist while closing")
            .close()
            .await;
        match result {
            Ok(_) => {
                inner.writer = None;
                inner.phase = WriterPhase::Closed;
                Ok(())
            }
            Err(err) => {
                inner.phase = WriterPhase::CloseBlocked;
                Err(error::from_opendal(err, "close", Some(&self.path)))
            }
        }
    }

    async fn abort(&self) -> Result<(), JsError> {
        let mut inner = self.inner.lock().await;
        if matches!(inner.phase, WriterPhase::Closed | WriterPhase::Aborted) {
            return Ok(());
        }
        inner.phase = WriterPhase::Aborting;
        let Some(writer) = inner.writer.as_mut() else {
            inner.phase = WriterPhase::Aborted;
            return Ok(());
        };
        let result = writer.abort().await;
        match result {
            Ok(()) => {
                inner.writer = None;
                inner.phase = WriterPhase::Aborted;
                Ok(())
            }
            Err(err) => {
                inner.phase = WriterPhase::AbortBlocked;
                Err(error::from_opendal(err, "abort", Some(&self.path)))
            }
        }
    }
}

impl Drop for WriterState {
    fn drop(&mut self) {
        let inner = self.inner.get_mut();
        let Some(mut writer) = inner.writer.take() else {
            return;
        };
        inner.phase = WriterPhase::Aborted;
        #[cfg(not(target_arch = "wasm32"))]
        {
            let Some(runtime) = self.runtime.take() else {
                return;
            };
            runtime.spawn(async move {
                if writer.abort().await.is_err() {
                    log::warn!("nsh-opendal: background abort of an abandoned writer failed");
                }
            });
        }
        #[cfg(target_arch = "wasm32")]
        {
            wasm_bindgen_futures::spawn_local(async move {
                if writer.abort().await.is_err() {
                    log::warn!("nsh-opendal: background abort of an abandoned writer failed");
                }
            });
        }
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
    pub fn write(&self, data: Vec<u8>) -> Result<Later<()>, JsError> {
        let state = self.state.clone();
        Ok(Later::new(async move { state.write(data).await }))
    }

    /// Appends UTF-8 text to the writer. Call `close()` to commit.
    pub fn write_text(&self, text: String) -> Result<Later<()>, JsError> {
        self.write(text.into_bytes())
    }

    /// Commits the written object and closes the writer. A failed or cancelled
    /// close keeps the writer available for `abort()`, while blocking further
    /// writes and closes until `abort()` succeeds.
    pub fn close(&self) -> Result<Later<()>, JsError> {
        let state = self.state.clone();
        Ok(Later::new(async move { state.close().await }))
    }

    /// Aborts the in-progress write and discards uncommitted uploads where
    /// supported by the backend. A failed or cancelled abort can be retried.
    pub fn abort(&self) -> Result<Later<()>, JsError> {
        let state = self.state.clone();
        Ok(Later::new(async move { state.abort().await }))
    }
}

async fn open_writer_inner(
    op: &Operator,
    path: String,
    opts: WriteOptions,
    tuning: WriteTuning,
) -> Result<StorageWriter, JsError> {
    #[cfg(not(target_arch = "wasm32"))]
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
    if let Some(ref ce) = opts.content_encoding {
        req = req.content_encoding(ce);
    }
    if let Some(ref cl) = opts.content_language {
        req = req.content_language(cl);
    }
    if let Some(ref metadata) = opts.user_metadata {
        req = req.user_metadata(metadata.clone());
    }
    if opts.if_not_exists.unwrap_or(false) {
        req = req.if_not_exists(true);
    }
    if let Some(ref etag) = opts.if_match {
        req = req.if_match(etag);
    }
    if let Some(chunk) = tuning.chunk {
        req = req.chunk(chunk);
    }
    if let Some(concurrent) = tuning.concurrent {
        req = req.concurrent(concurrent);
    }
    let writer = req
        .await
        .map_err(|err| error::from_opendal(err, "openWriter", Some(&path)))?;
    Ok(StorageWriter {
        state: Arc::new(WriterState {
            path,
            inner: Mutex::new(WriterInner {
                writer: Some(writer),
                phase: WriterPhase::Open,
            }),
            #[cfg(not(target_arch = "wasm32"))]
            runtime,
        }),
    })
}

async fn build_reader(
    op: &Operator,
    path: &str,
    opts: &ReadOptions,
    syscall: &'static str,
) -> Result<opendal::Reader, JsError> {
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
    req.await
        .map_err(|err| error::from_opendal(err, syscall, Some(path)))
}

fn uses_full_stream(op: &Operator) -> bool {
    matches!(op.info().scheme(), "github" | "http")
}

async fn open_read_stream(
    op: &Operator,
    reader: opendal::Reader,
    path: &str,
    opts: &ReadOptions,
    syscall: &'static str,
) -> Result<(opendal::BufferStream, u64), JsError> {
    let start = opts.offset.unwrap_or(0);
    if uses_full_stream(op) {
        let stream = reader
            .into_stream(opendal::BytesRange::default())
            .await
            .map_err(|err| error::from_opendal(err, syscall, Some(path)))?;
        Ok((stream, start))
    } else {
        let stream = reader
            .into_stream(start..)
            .await
            .map_err(|err| error::from_opendal(err, syscall, Some(path)))?;
        Ok((stream, 0))
    }
}

async fn next_stream_chunk(
    stream: &mut opendal::BufferStream,
) -> Option<opendal::Result<opendal::Buffer>> {
    std::future::poll_fn(|cx| std::pin::Pin::new(&mut *stream).poll_next(cx)).await
}

async fn read_bytes(op: &Operator, path: &str, opts: &ReadOptions) -> Result<Vec<u8>, JsError> {
    if let (Some(offset), Some(length)) = (opts.offset, opts.length) {
        offset.checked_add(length).ok_or_else(|| {
            JsError::Range("read: offset + length overflow".into()).with_code("ERR_OUT_OF_RANGE")
        })?;
    }

    let reader = build_reader(op, path, opts, "read").await?;
    if opts.length == Some(0) {
        return Ok(Vec::new());
    }

    let (mut stream, mut skip) = open_read_stream(op, reader, path, opts, "read").await?;
    let mut remaining = opts.length;
    let mut out = Vec::new();

    loop {
        if remaining == Some(0) {
            break;
        }
        let mut buf = match next_stream_chunk(&mut stream).await {
            Some(Ok(buf)) => buf,
            Some(Err(err)) if err.kind() == opendal::ErrorKind::RangeNotSatisfied => break,
            Some(Err(err)) => return Err(error::from_opendal(err, "read", Some(path))),
            None => break,
        };
        if buf.is_empty() {
            continue;
        }
        if skip > 0 {
            let len = buf.len() as u64;
            if skip >= len {
                skip -= len;
                continue;
            }
            let start = skip as usize;
            skip = 0;
            buf = buf.slice(start..);
            if buf.is_empty() {
                continue;
            }
        }
        if let Some(rem) = remaining.as_mut() {
            let take = usize::try_from((*rem).min(buf.len() as u64)).unwrap_or(buf.len());
            out.extend_from_slice(&buf.slice(..take).to_vec());
            *rem -= take as u64;
        } else {
            out.extend_from_slice(&buf.to_vec());
        }
    }

    Ok(out)
}

async fn write_with_options(
    op: &Operator,
    path: &str,
    data: Vec<u8>,
    opts: &WriteOptions,
    tuning: WriteTuning,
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
    if let Some(ref ce) = opts.content_encoding {
        req = req.content_encoding(ce);
    }
    if let Some(ref cl) = opts.content_language {
        req = req.content_language(cl);
    }
    if let Some(ref metadata) = opts.user_metadata {
        req = req.user_metadata(metadata.clone());
    }
    if opts.if_not_exists.unwrap_or(false) {
        req = req.if_not_exists(true);
    }
    if let Some(ref etag) = opts.if_match {
        req = req.if_match(etag);
    }
    if let Some(chunk) = tuning.chunk {
        req = req.chunk(chunk);
    }
    if let Some(concurrent) = tuning.concurrent {
        req = req.concurrent(concurrent);
    }
    req.await
        .map(|_| ())
        .map_err(|err| error::from_opendal(err, "write", Some(path)))
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct WriteTuning {
    chunk: Option<usize>,
    concurrent: Option<usize>,
}

impl WriteTuning {
    fn from_options(opts: &WriteOptions, syscall: &'static str) -> Result<Self, JsError> {
        Ok(Self {
            chunk: positive_usize(opts.chunk, syscall, "chunk")?,
            concurrent: positive_usize(opts.concurrent, syscall, "concurrent")?,
        })
    }
}

fn positive_usize(
    value: Option<u64>,
    syscall: &'static str,
    field: &str,
) -> Result<Option<usize>, JsError> {
    let Some(value) = value else {
        return Ok(None);
    };
    if value == 0 {
        return Err(
            JsError::Range(format!("{syscall}: `{field}` must be a positive integer"))
                .with_code("ERR_OUT_OF_RANGE"),
        );
    }
    usize::try_from(value).map(Some).map_err(|_| {
        JsError::Range(format!(
            "{syscall}: `{field}` is too large for this platform"
        ))
        .with_code("ERR_OUT_OF_RANGE")
    })
}

async fn list_entries(
    op: &Operator,
    path: &str,
    opts: &ListOptions,
) -> Result<Vec<Entry>, JsError> {
    let mut req = op.list_with(path);
    if opts.recursive.unwrap_or(false) {
        req = req.recursive(true);
    }
    if let Some(limit) = opts.limit {
        req = req.limit(limit as usize);
    }
    if let Some(ref start_after) = opts.start_after {
        req = req.start_after(start_after);
    }

    let entries = req
        .await
        .map_err(|err| error::from_opendal(err, "list", Some(path)))?;

    let mut out = Vec::with_capacity(entries.len());
    for entry in entries {
        if let Some(limit) = opts.limit
            && out.len() >= limit as usize
        {
            break;
        }
        out.push(entry_from_opendal(&entry));
    }
    Ok(out)
}

fn entry_from_opendal(entry: &opendal::Entry) -> Entry {
    let meta = entry.metadata();
    Entry {
        path: entry.path().to_owned(),
        name: entry.name().to_owned(),
        mode: mode_str(meta.mode()).to_owned(),
        is_file: meta.is_file(),
        is_dir: meta.is_dir(),
        content_length: meta.content_length(),
        last_modified_ms: last_modified_ms(meta),
        etag: meta.etag().map(str::to_owned),
    }
}

fn last_modified_ms(meta: &opendal::Metadata) -> Option<f64> {
    meta.last_modified()
        .map(|ts| ts.into_inner().as_millisecond() as f64)
}

fn mode_str(mode: EntryMode) -> &'static str {
    match mode {
        EntryMode::FILE => "file",
        EntryMode::DIR => "dir",
        EntryMode::Unknown => "unknown",
    }
}

fn stat_from_meta(meta: &opendal::Metadata) -> Stat {
    Stat {
        mode: mode_str(meta.mode()).to_owned(),
        is_file: meta.is_file(),
        is_dir: meta.is_dir(),
        content_length: meta.content_length(),
        content_type: meta.content_type().map(str::to_owned),
        etag: meta.etag().map(str::to_owned),
        last_modified_ms: last_modified_ms(meta),
        version: meta.version().map(str::to_owned),
        cache_control: meta.cache_control().map(str::to_owned),
        content_disposition: meta.content_disposition().map(str::to_owned),
        content_encoding: meta.content_encoding().map(str::to_owned),
        content_language: meta.content_language().map(str::to_owned),
        content_md5: meta.content_md5().map(str::to_owned),
        user_metadata: meta.user_metadata().map(|metadata| {
            metadata
                .into_iter()
                .map(|(key, value)| (key.to_owned(), value.to_owned()))
                .collect()
        }),
    }
}

fn presigned_from_opendal(req: opendal::raw::PresignedRequest) -> PresignedRequest {
    let mut headers = BTreeMap::new();
    for (name, value) in req.header() {
        if let Ok(v) = value.to_str() {
            headers.insert(name.as_str().to_owned(), v.to_owned());
        }
    }
    PresignedRequest {
        method: req.method().as_str().to_owned(),
        url: req.uri().to_string(),
        headers,
    }
}

#[cfg(all(test, feature = "memory"))]
mod tests {
    use super::*;

    fn mem_op() -> Operator {
        service::ensure_opendal_initialized();
        Operator::via_iter("memory", std::iter::empty::<(String, String)>()).unwrap()
    }

    #[tokio::test]
    async fn read_handles_short_ranges_zero_length_and_empty_objects() {
        let op = mem_op();
        op.write("short.txt", "hello").await.unwrap();
        op.write("empty.txt", "").await.unwrap();

        let bytes = read_bytes(
            &op,
            "short.txt",
            &ReadOptions {
                length: Some(100),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(bytes, b"hello");

        let slice = read_bytes(
            &op,
            "short.txt",
            &ReadOptions {
                offset: Some(2),
                length: Some(100),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(slice, b"llo");

        let zero = read_bytes(
            &op,
            "short.txt",
            &ReadOptions {
                length: Some(0),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert!(zero.is_empty());

        let empty = read_bytes(&op, "empty.txt", &ReadOptions::default())
            .await
            .unwrap();
        assert!(empty.is_empty());
    }

    #[tokio::test]
    async fn lister_streams_respects_limit_close_and_rejects_overlap() {
        let op = mem_op();
        op.write("dir/a.txt", "a").await.unwrap();
        op.write("dir/b.txt", "b").await.unwrap();
        op.write("dir/c.txt", "c").await.unwrap();

        let lister = open_lister_inner(&op, "dir/".into(), ListOptions::default())
            .await
            .unwrap();
        let mut names = Vec::new();
        while let Some(entry) = next_lister_entry(&lister.state).await.unwrap() {
            names.push(entry.name);
        }
        names.sort();
        assert_eq!(names, ["a.txt", "b.txt", "c.txt"]);

        let limited = open_lister_inner(
            &op,
            "dir/".into(),
            ListOptions {
                limit: Some(2),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let mut count = 0;
        while next_lister_entry(&limited.state).await.unwrap().is_some() {
            count += 1;
        }
        assert_eq!(count, 2);

        let overlapping = open_lister_inner(&op, "dir/".into(), ListOptions::default())
            .await
            .unwrap();
        let _guard = overlapping.state.start_next().unwrap();
        let err = overlapping.state.start_next().err().unwrap();
        assert!(matches!(err, JsError::Type(_)));
    }

    #[tokio::test]
    async fn reader_rejects_overlapping_next_calls() {
        let op = mem_op();
        op.write("file.txt", "abcdef").await.unwrap();
        let reader = open_reader_inner(&op, "file.txt".into(), ReadOptions::default())
            .await
            .unwrap();

        let _guard = reader.state.start_next().unwrap();
        let err = reader.state.start_next().err().unwrap();
        assert!(matches!(err, JsError::Type(_)));
    }

    #[tokio::test]
    async fn writer_allows_abort_after_failed_close() {
        let op = mem_op();
        let writer = open_writer_inner(
            &op,
            "upload.bin".into(),
            WriteOptions::default(),
            WriteTuning::default(),
        )
        .await
        .unwrap();
        writer.state.write(b"partial".to_vec()).await.unwrap();

        {
            let mut inner = writer.state.inner.lock().await;
            inner.phase = WriterPhase::CloseBlocked;
        }
        assert!(writer.state.write(b"more".to_vec()).await.is_err());
        assert!(writer.state.close().await.is_err());

        writer.state.abort().await.unwrap();
        assert!(writer.state.inner.lock().await.writer.is_none());
    }

    #[test]
    fn write_tuning_validates_positive_integers_before_usize_conversion() {
        let err = WriteTuning::from_options(
            &WriteOptions {
                chunk: Some(0),
                ..Default::default()
            },
            "write",
        )
        .unwrap_err();
        assert_eq!(err.code(), Some("ERR_OUT_OF_RANGE"));
        assert!(err.message().contains("chunk"));

        let err = WriteTuning::from_options(
            &WriteOptions {
                concurrent: Some(0),
                ..Default::default()
            },
            "openWriter",
        )
        .unwrap_err();
        assert_eq!(err.code(), Some("ERR_OUT_OF_RANGE"));
        assert!(err.message().contains("concurrent"));
        assert!(err.message().contains("openWriter"));

        let tuning = WriteTuning::from_options(
            &WriteOptions {
                chunk: Some(1),
                concurrent: Some(usize::MAX as u64),
                ..Default::default()
            },
            "write",
        )
        .unwrap();
        assert_eq!(tuning.chunk, Some(1));
        assert_eq!(tuning.concurrent, Some(usize::MAX));

        #[cfg(target_pointer_width = "32")]
        {
            let err = WriteTuning::from_options(
                &WriteOptions {
                    chunk: Some(u64::from(u32::MAX) + 1),
                    ..Default::default()
                },
                "write",
            )
            .unwrap_err();
            assert_eq!(err.code(), Some("ERR_OUT_OF_RANGE"));
        }
    }

    #[test]
    fn stat_from_meta_exposes_http_and_user_metadata() {
        let mut builder = opendal::MetadataBuilder::file(42);
        builder
            .content_type("text/plain")
            .cache_control("max-age=60")
            .content_disposition("attachment; filename=\"a.txt\"")
            .content_encoding("gzip")
            .content_language("en, fr")
            .content_md5("md5-value")
            .etag("\"etag\"")
            .last_modified(opendal::raw::Timestamp::from_millisecond(1_700_000_000_123).unwrap())
            .user_metadata([("owner".to_string(), "opendal".to_string())]);
        let stat = stat_from_meta(&builder.build());

        assert_eq!(stat.content_type.as_deref(), Some("text/plain"));
        assert_eq!(stat.cache_control.as_deref(), Some("max-age=60"));
        assert_eq!(
            stat.content_disposition.as_deref(),
            Some("attachment; filename=\"a.txt\"")
        );
        assert_eq!(stat.content_encoding.as_deref(), Some("gzip"));
        assert_eq!(stat.content_language.as_deref(), Some("en, fr"));
        assert_eq!(stat.content_md5.as_deref(), Some("md5-value"));
        assert_eq!(stat.etag.as_deref(), Some("\"etag\""));
        assert_eq!(stat.last_modified_ms, Some(1_700_000_000_123.0));
        assert_eq!(
            stat.user_metadata,
            Some(BTreeMap::from([(
                "owner".to_string(),
                "opendal".to_string()
            )]))
        );
    }

    #[tokio::test]
    async fn write_and_writer_forward_http_metadata_and_multipart_tuning() {
        let op = mem_op();
        let opts = WriteOptions {
            content_type: Some("text/plain".into()),
            cache_control: Some("max-age=60".into()),
            content_disposition: Some("attachment".into()),
            content_encoding: Some("gzip".into()),
            content_language: Some("en".into()),
            user_metadata: Some(BTreeMap::from([(
                "owner".to_string(),
                "opendal".to_string(),
            )])),
            chunk: Some(4),
            concurrent: Some(2),
            ..Default::default()
        };

        let tuning = WriteTuning::from_options(&opts, "write").unwrap();
        write_with_options(&op, "written.txt", b"hello".to_vec(), &opts, tuning)
            .await
            .unwrap();
        let written = op.stat("written.txt").await.unwrap();
        assert_eq!(written.content_type(), Some("text/plain"));
        assert_eq!(written.cache_control(), Some("max-age=60"));
        assert_eq!(written.content_disposition(), Some("attachment"));
        assert_eq!(written.content_encoding(), Some("gzip"));
        assert_eq!(written.content_language(), Some("en"));
        assert_eq!(
            written
                .user_metadata()
                .and_then(|metadata| metadata.get("owner")),
            Some("opendal")
        );

        let tuning = WriteTuning::from_options(&opts, "openWriter").unwrap();
        let writer = open_writer_inner(&op, "streamed.txt".into(), opts, tuning)
            .await
            .unwrap();
        writer.state.write(b"hello".to_vec()).await.unwrap();
        writer.state.close().await.unwrap();
        let streamed = op.stat("streamed.txt").await.unwrap();
        assert_eq!(streamed.content_type(), Some("text/plain"));
        assert_eq!(streamed.cache_control(), Some("max-age=60"));
        assert_eq!(streamed.content_disposition(), Some("attachment"));
        assert_eq!(streamed.content_encoding(), Some("gzip"));
        assert_eq!(streamed.content_language(), Some("en"));
        assert_eq!(
            streamed
                .user_metadata()
                .and_then(|metadata| metadata.get("owner")),
            Some("opendal")
        );
    }
}
