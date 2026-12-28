# API Reference

Matches `nsh-api/types/nsh-opendal.d.ts` and crate-root Rust exports.

`openLister` / `StorageLister`, listing `Entry` metadata, and the expanded `Stat`/`WriteOptions` fields below require `nsh-opendal` 0.0.3+ or a source checkout containing them; the published 0.0.2 release does not include them, and existing 0.0.2 TSX calls remain compatible because the added fields are optional. Rust callers matching `Entry`/`Stat`/`WriteOptions` exhaustively or using struct literals must add the new fields: use `..` in patterns and `..Default::default()` when constructing `WriteOptions` (or specify the new fields).

`deleteMany`, the `delete`/`copy`/`stat` options, `PresignReadOptions`, and `AbortSignal` cancellation also require `nsh-opendal` 0.0.3+ or a source checkout containing them. When migrating from 0.0.2, replace TSX `removeAll(path)` with `delete(path, { recursive: true })`; Rust callers must replace `Storage::remove_all` with `Storage::delete(path, Some(DeleteOptions { recursive: Some(true), ..Default::default() }))` and add the new trailing `Option<...>` argument (`None` for old behavior) to `Storage::{delete, stat, copy, presign_read}` (or use `opendal::Operator` directly).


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
| `stat(path, options?)` | `Promise<Stat>` | `mode`, `isFile`, `isDir`, `contentLength`, optional `contentType`, `etag`, `lastModifiedMs`, `version`, `cacheControl`, `contentDisposition`, `contentEncoding`, `contentLanguage`, `contentMd5`, `userMetadata`. `options`: `{ version?, ifMatch?, ifNoneMatch?, signal? }`; unsupported conditions reject with `ENOTSUP`. With `auto-simulate`, unconditional directory `stat("dir/")` (and `exists`) may resolve via listing on backends without native directory stat. |
| `exists(path)` | `Promise<boolean>` | Whether `path` exists. |
| `list(path, options?)` | `Promise<Entry[]>` | `options`: `{ recursive?, limit?, startAfter? }`. Collects entries across pages before truncating to `limit`; `limit: 0` rejects with `ERR_OUT_OF_RANGE`. Entries include listing `lastModifiedMs`/`etag` when provided by the backend. |
| `delete(path, options?)` | `Promise<void>` | Deletes an object or directory. `options`: `{ recursive?, version?, ifMatch? }` via OpenDAL `delete_with`; unsupported options reject with `ENOTSUP`. Use `{ recursive: true }` with a trailing `/` for directory prefixes (without `/`, `memory` also matches sibling prefixes like `ab/`). Deletion is not atomic. Recursive conditions are not a portable descendant guard: simulated recursion checks each matched item, while native recursive backends such as WebDAV can issue one conditional collection DELETE and delete modified children when the collection ETag matches. WebDAV collection DELETE is always `Depth: infinity`, so non-recursive collection paths and `deleteMany` collection entries also remove members. |
| `deleteMany(paths)` | `Promise<void>` | Deletes multiple paths via OpenDAL `delete_iter` / `Deleter` (backend batch deletion where supported). No per-item options/conditions; not atomic, so errors can leave earlier paths or part of a batch deleted with no rollback. |
| `createDir(path)` | `Promise<void>` | Creates directory marker (appends trailing `/` if missing). |
| `copy(from, to, options?)` | `Promise<void>` | Server-side copy (check `capabilities().copy`). `options`: `{ ifNotExists?, ifMatch?, ifNoneMatch?, signal? }`; unsupported conditions reject with `ENOTSUP`. |
| `rename(from, to)` | `Promise<void>` | Server-side rename (check `capabilities().rename`). |
| `presignRead(path, expiresSecs, options?)` | `Promise<PresignedRequest>` | `{ method, url, headers }`; `expiresSecs` must be `> 0`. `options`: `{ overrideContentType?, overrideContentDisposition?, overrideCacheControl? }`; override support is backend-specific, and Azblob user-delegation rejects disposition overrides with `ENOTSUP` in OpenDAL 0.60. |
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

- **`DeleteOptions`**: `{ recursive?, version?, ifMatch? }`
- **`PresignReadOptions`**: `{ overrideContentType?, overrideContentDisposition?, overrideCacheControl? }`
- **`CopyOptions`**: `{ ifNotExists?, ifMatch?, ifNoneMatch?, signal? }`
- **`StatOptions`**: `{ version?, ifMatch?, ifNoneMatch?, signal? }`

`DeleteOptions` recursive deletion should use a trailing `/` for directory prefixes: without it prefix-based services such as `memory` also match sibling prefixes (`"a"` matches `"ab/"`). `delete`/`deleteMany` are not transactional. Conditions with `recursive` are not a portable descendant guard: simulated recursion forwards them per matched item (partial failure possible), while native recursive backends such as WebDAV can apply one conditional DELETE to the collection, so a matching collection ETag does not protect modified children; WebDAV collection DELETE is always `Depth: infinity`, so non-recursive collection paths and `deleteMany` collection entries also remove members. Delete individual objects with conditions when each child must be checked.

### Cooperative cancellation

`copy` and `stat` accept `signal?: AbortSignal`. Cancellation is checked before work on every poll. Aborting drops the pending Rust future and rejects with `code: "ABORT_ERR"` and `name: "AbortError"`. A pre-aborted signal rejects before starting work; listeners are detached after normal completion, error, or abort (already when a custom `addEventListener` registers then throws); and one signal can cancel multiple concurrent operations. A malformed signal (for example an unusable `removeEventListener`/`bind`) rejects before subscribing or starting work.

Cancellation is cooperative and bounded by work already started: blocking `fs` copy work may finish creating/writing the destination after `ABORT_ERR`, and a remote request or multipart copy/upload already accepted can complete or leave remote multipart state because dropping the future does not issue an abort or rollback. `openWriter` multipart uploads use `StorageWriter.abort()`; `stat` only stops waiting.

## Error codes

All OpenDAL errors reject with `Error & { code, kind, temporary, syscall, path? }`:

- `code`: stable Node/NSH-style code from the table below; branch on it independently of `kind` (`code` is the NSH/Node-style classification, while `kind` is OpenDAL's raw `ErrorKind`).
- `kind`: OpenDAL `ErrorKind` name (`"NotFound"`, `"ConditionNotMatch"`, `"RateLimited"`, ...).
- `temporary`: boolean from `opendal::Error::is_temporary()`, independent of `code` and `kind`. OpenDAL marks an error temporary when a layer that retains state can safely replay the same operation method; it is a retry classification hint, not a guarantee that an arbitrary JS call or broader workflow can be safely retried. Permanent and persistent errors are `false`. A service can mark the same kind temporary in some responses (for example, OpenDAL's TOS service can mark a 409 `ConditionNotMatch` temporary), so do not infer `temporary` from `kind` or `code`.
- `syscall`: failed operation name; `path` is present when the operation has one.

`ConditionNotMatch` rejects with `code: "ERR_CONDITION_NOT_MATCH"` (`kind: "ConditionNotMatch"`): a supplied precondition (`ifNotExists`, `ifMatch`, ...) failed, so fail and re-evaluate the current state instead of retrying the same call unchanged. `temporary` is independent of `code` and `kind`: some services can mark a `ConditionNotMatch` temporary (for example TOS can mark a 409 condition mismatch temporary), but it remains only an OpenDAL retry classification hint; retry only when the application can safely replay the operation with fresh state. `RateLimited` retains `code: "EAGAIN"`. Reader and lister streams end after a backend error (a later `next()` returns `null`), and a failed writer `close()` blocks further writes and closes until `abort()` succeeds.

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
