# API Reference

Matches `nsh-api/types/nsh-opendal.d.ts` and crate-root Rust exports.

`openLister` / `StorageLister`, listing `Entry` metadata, and the expanded `Stat`/`WriteOptions` fields below require `nsh-opendal` 0.0.3+ or a source checkout containing them; the published 0.0.2 release does not include them, and existing 0.0.2 TSX calls remain compatible because the added fields are optional. Rust callers matching `Entry`/`Stat`/`WriteOptions` exhaustively or using struct literals must add the new fields: use `..` in patterns and `..Default::default()` when constructing `WriteOptions` (or specify the new fields).

## TSX Module: `"nsh-opendal"`

### `OpenDAL`

| Method | Signature | Notes |
|---|---|---|
| `availableServices` | `() => string[]` | Compiled-in OpenDAL service scheme names. |
| `open` | `(scheme: string, config?: Record<string, string> \| null) => Storage` | Delegates to `opendal::Operator::via_iter`. Throws `ERR_FEATURE_UNAVAILABLE_ON_PLATFORM` if scheme is not enabled. |
| `named` | `(name: string) => Storage` | Opens a Rust-registered operator (engine-scoped `NamedOperators` if configured, else global `register_named`). Throws `ENOENT` if missing. |

### `Storage`

| Member | Signature | Notes |
|---|---|---|
| `scheme` (getter) | `string` | Active scheme name (e.g. `"s3"`, `"r2"`, `"memory"`). |
| `root` (getter) | `string` | Operator root path. |
| `capabilities()` | `() => StorageCapabilities` | Runtime feature flags (`read`, `write`, `writeCanMulti`, `delete`, `list`, `stat`, `copy`, `rename`, `createDir`, `presignRead`, `presignWrite`). |
| `read(path, options?)` | `Promise<Uint8Array>` | Explicit `length` stops cleanly at EOF; `length: 0` returns empty bytes. |
| `readText(path, options?)` | `Promise<string>` | UTF-8 text; invalid UTF-8 rejects with `EILSEQ`. |
| `write(path, data, options?)` | `Promise<void>` | Creates or replaces object; forwards all `WriteOptions`. |
| `writeText(path, text, options?)` | `Promise<void>` | UTF-8 write helper; forwards all `WriteOptions`. |
| `stat(path)` | `Promise<Stat>` | `mode`, `isFile`, `isDir`, `contentLength`, optional `contentType`, `etag`, `lastModifiedMs`, `version`, `cacheControl`, `contentDisposition`, `contentEncoding`, `contentLanguage`, `contentMd5`, `userMetadata`. |
| `exists(path)` | `Promise<boolean>` | Whether `path` exists. |
| `list(path, options?)` | `Promise<Entry[]>` | `options`: `{ recursive?, limit?, startAfter? }`. Collects entries across pages before truncating to `limit`; `limit: 0` rejects with `ERR_OUT_OF_RANGE`. Entries include listing `lastModifiedMs`/`etag` when provided by the backend. |
| `delete(path)` | `Promise<void>` | Deletes a single object or empty directory. |
| `removeAll(path)` | `Promise<void>` | Recursively removes `path` and descendants. |
| `createDir(path)` | `Promise<void>` | Creates directory marker (appends trailing `/` if missing). |
| `copy(from, to)` | `Promise<void>` | Server-side copy (check `capabilities().copy`). |
| `rename(from, to)` | `Promise<void>` | Server-side rename (check `capabilities().rename`). |
| `presignRead(path, expiresSecs)` | `Promise<PresignedRequest>` | `{ method, url, headers }`; `expiresSecs` must be `> 0`. |
| `presignWrite(path, expiresSecs)` | `Promise<PresignedRequest>` | `{ method, url, headers }`; `expiresSecs` must be `> 0`. |
| `openLister(path, options?)` | `Promise<StorageLister>` | Streaming directory lister; same `ListOptions` as `list()`. `limit: 0` rejects with `ERR_OUT_OF_RANGE`. Prefer this over `list()` for large prefixes or early exit. |
| `openReader(path, options?)` | `Promise<StorageReader>` | Streaming chunk reader. |
| `openWriter(path, options?)` | `Promise<StorageWriter>` | Streaming chunk writer. |
| `dispose()` / `[Symbol.dispose]()` | `void` | Frees the Rust handle immediately. |

### `StorageLister`

- `next(): Promise<Entry | null>` — Returns next entry or `null` at EOF / after `close()`. Concurrent `next()` rejects immediately with `TypeError`.
- `close(): Promise<void>` — Releases the underlying lister. Waits for any pending `next()` to finish and does not cancel an in-flight request.
- `dispose()` / `[Symbol.dispose]()`

`openLister()` yields entries incrementally instead of collecting them like `list()`. The same `startAfter` rules apply: unsupported backends reject with `ENOTSUP`, and entry order is backend-defined, not a generic pagination cursor.

### `StorageReader`

- `next(): Promise<Uint8Array | null>` — Returns next chunk or `null` at EOF / after `close()`. Concurrent `next()` rejects immediately with `TypeError`.
- `close(): Promise<void>` — Releases the underlying stream.
- `dispose()` / `[Symbol.dispose]()`

### `StorageWriter`

- `write(data: Uint8Array): Promise<void>`
- `writeText(text: string): Promise<void>`
- `close(): Promise<void>` — Commits upload. If `close()` fails or is cancelled, further `write()`/`close()` calls reject until `abort()` succeeds.
- `abort(): Promise<void>` — Discards uncommitted multipart upload; retryable on failure.
- `dispose()` / `[Symbol.dispose]()` — Dropping an unclosed writer starts a best-effort background `abort()` if opened on a Tokio runtime.

### Option types

- **`ReadOptions`**: `{ offset?, length?, ifMatch?, ifNoneMatch?, version? }`
- **`WriteOptions`**: `{ contentType?, cacheControl?, contentDisposition?, contentEncoding?, contentLanguage?, userMetadata?, ifNotExists?, ifMatch?, chunk?, concurrent? }`
  - `userMetadata` is `Record<string, string>` and requires backend `write_with_user_metadata` support (`ENOTSUP` otherwise), including when passing `{}`.
  - `chunk` and `concurrent` are multipart tuning options: accept whole JS numbers that fit `u64`, then convert to platform `usize`. `0` rejects with `ERR_OUT_OF_RANGE`; negative, fractional, non-finite, or out-of-`u64` numbers fail JS argument conversion with `TypeError` (no `code`); a whole number that fits `u64` but exceeds `usize::MAX` on a 32-bit target rejects with `ERR_OUT_OF_RANGE` before OpenDAL is called.
- **`Stat` optional fields**: `contentType`, `etag`, `lastModifiedMs`, `version`, `cacheControl`, `contentDisposition`, `contentEncoding`, `contentLanguage`, `contentMd5`, and `userMetadata` are omitted when the backend does not report them.
- **`Entry`**: `{ path, name, mode, isFile, isDir, contentLength, lastModifiedMs?, etag? }`; `lastModifiedMs` and `etag` come from listing metadata on both `list()` and `openLister()` without extra `stat()` calls and are omitted when unavailable.
- **`ListOptions`**: `{ recursive?, limit?, startAfter? }`

## Error codes

All OpenDAL errors reject with `Error & { code, kind, temporary, syscall, path? }`:

- `code`: stable Node/NSH-style code from the table below; branch on it independently of `kind` (`code` is the NSH/Node-style classification, while `kind` is OpenDAL's raw `ErrorKind`).
- `kind`: OpenDAL `ErrorKind` name (`"NotFound"`, `"ConditionNotMatch"`, `"RateLimited"`, ...).
- `temporary`: boolean from `opendal::Error::is_temporary()`. OpenDAL marks an error temporary when a layer that retains state can safely replay the same operation method; it is a retry classification hint, not a guarantee that an arbitrary JS call or broader workflow can be safely retried. Permanent and persistent errors are `false`.
- `syscall`: failed operation name; `path` is present when the operation has one.

`ConditionNotMatch` rejects with `code: "ERR_CONDITION_NOT_MATCH"` (`kind: "ConditionNotMatch"`, `temporary: false`): a supplied precondition (`ifNotExists`, `ifMatch`, ...) failed, so fail and re-evaluate the current state instead of retrying the same call unchanged. `RateLimited` retains `code: "EAGAIN"`. Treat `temporary` only as an OpenDAL retry classification hint, and retry at the application level only when the operation can be safely replayed with fresh state: reader and lister streams end after a backend error (a later `next()` returns `null`), and a failed writer `close()` blocks further writes and closes until `abort()` succeeds.

Migration from 0.0.2: condition failures previously used `code: "EAGAIN"`, shared with rate limiting. Switch conditional-operation branches from `EAGAIN` to `ERR_CONDITION_NOT_MATCH` and re-evaluate state instead of retrying unchanged; `EAGAIN` now means rate limiting. `kind`, `temporary`, and `ERR_CONDITION_NOT_MATCH` require a source checkout containing this change; published 0.0.2 and earlier source builds expose only `code`, `syscall`, and `path`. Binding-side errors such as `EILSEQ`, argument `ERR_OUT_OF_RANGE`, a missing `OpenDAL.named` operator, and `ERR_FEATURE_UNAVAILABLE_ON_PLATFORM` do not include `kind` or `temporary`.

| Code | Meaning |
|---|---|
| `ENOENT` | Object or named operator not found |
| `EACCES` | Permission denied by storage backend |
| `EEXIST` | Object already exists (`AlreadyExists`) |
| `EISDIR` / `ENOTDIR` | Entry type mismatch |
| `ENOTSUP` | Unsupported backend operation |
| `EINVAL` | Invalid config, same-file operation, or closed/blocked writer |
| `EAGAIN` | Rate limited (`RateLimited`) |
| `ERR_CONDITION_NOT_MATCH` | A supplied precondition (`ifNotExists` / `ifMatch`) failed; re-evaluate state instead of retrying unchanged |
| `EILSEQ` | Invalid UTF-8 in `readText` |
| `ERR_OUT_OF_RANGE` | Range overflow, `limit: 0`, `expiresSecs: 0`, zero `chunk`/`concurrent`, or `chunk`/`concurrent` above platform `usize` on 32-bit |
| `ERR_FEATURE_UNAVAILABLE_ON_PLATFORM` | Service feature not enabled at compile time |
| `EIO` | Other backend or transport failure |

Negative, fractional, non-finite, or out-of-`u64` JS numbers for `chunk`/`concurrent` fail argument conversion with `TypeError` (no `code`) instead of one of these codes.

## Rust exports (`nsh_opendal`)

- `nsh_opendal::opendal` — Re-export of `opendal 0.60`.
- `Storage::from_operator(op)` / `storage.operator()` — Convert between `opendal::Operator` and JS-exposed `Storage`.
- `register_named(name, op)` / `unregister_named(name)` / `named_operator(name)` — Process-wide named operators.
- `NamedOperators` — Engine-scoped registry (`EngineContext::default().with(named)`).
- `available_services()` / `is_service_available(scheme)` — Compiled service discovery.
- `nsh_opendal::updater::{UpdaterRouter, install_updater_transport}` (`updater` feature) — Private object-storage transport for `nsh/updater`.
