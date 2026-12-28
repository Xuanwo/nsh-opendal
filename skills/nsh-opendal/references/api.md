# API Reference

Matches `nsh-api/types/nsh-opendal.d.ts` and crate-root Rust exports.

`openLister` / `StorageLister` require `nsh-opendal` 0.0.3+ or a source checkout containing them; the published 0.0.2 release does not include them.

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
| `write(path, data, options?)` | `Promise<void>` | Creates or replaces object. |
| `writeText(path, text, options?)` | `Promise<void>` | UTF-8 write helper. |
| `stat(path, options?)` | `Promise<Stat>` | `mode`, `isFile`, `isDir`, `contentLength`, optional `contentType`, `etag`, `lastModifiedMs`, `version`. `options`: `{ version?, ifMatch?, ifNoneMatch?, signal? }`; unsupported conditions reject with `ENOTSUP`. With `auto-simulate`, unconditional directory `stat("dir/")` (and `exists`) may resolve via listing on backends without native directory stat. |
| `exists(path)` | `Promise<boolean>` | Whether `path` exists. |
| `list(path, options?)` | `Promise<Entry[]>` | `options`: `{ recursive?, limit?, startAfter? }`. Collects entries across pages before truncating to `limit`; `limit: 0` rejects with `ERR_OUT_OF_RANGE`. |
| `delete(path, options?)` | `Promise<void>` | Deletes an object or directory. `options`: `{ recursive?, version?, ifMatch? }` via OpenDAL `delete_with`; unsupported options reject with `ENOTSUP`. Use `{ recursive: true }` with a trailing `/` for directory prefixes (without `/`, `memory` also matches sibling prefixes like `ab/`). Deletion is not atomic. Recursive conditions are not a portable descendant guard: simulated recursion checks each matched item, while native recursive backends such as WebDAV can issue one conditional collection DELETE and delete modified children when the collection ETag matches. |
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
- **`WriteOptions`**: `{ contentType?, cacheControl?, contentDisposition?, ifNotExists?, ifMatch? }`
- **`ListOptions`**: `{ recursive?, limit?, startAfter? }`
- **`DeleteOptions`**: `{ recursive?, version?, ifMatch? }`
- **`PresignReadOptions`**: `{ overrideContentType?, overrideContentDisposition?, overrideCacheControl? }`
- **`CopyOptions`**: `{ ifNotExists?, ifMatch?, ifNoneMatch?, signal? }`
- **`StatOptions`**: `{ version?, ifMatch?, ifNoneMatch?, signal? }`

`DeleteOptions` recursive deletion should use a trailing `/` for directory prefixes: without it prefix-based services such as `memory` also match sibling prefixes (`"a"` matches `"ab/"`). `delete`/`deleteMany` are not transactional. Conditions with `recursive` are not a portable guard for descendants: simulated recursion forwards them per matched item (partial failure possible), while native recursive backends such as WebDAV can apply one conditional DELETE to the collection, so a matching collection ETag does not protect modified children. Delete individual objects with conditions when each child must be checked.

### Cooperative cancellation

`copy` and `stat` accept `signal?: AbortSignal`. Cancellation is checked before work on every poll. Aborting drops the pending Rust future and rejects with `code: "ABORT_ERR"` and `name: "AbortError"`. A pre-aborted signal rejects before starting work; listeners are detached after normal completion, error, or abort (also when a custom `addEventListener` registers then throws); and one signal can cancel multiple concurrent operations. A malformed signal (for example an unusable `removeEventListener`/`bind`) rejects before subscribing or starting work.

Cancellation is cooperative and bounded by work already started: blocking `fs` copy work may finish creating/writing the destination after `ABORT_ERR`, and a remote request or multipart copy/upload already accepted can complete or leave remote multipart state because dropping the future does not issue an abort or rollback. `openWriter` multipart uploads use `StorageWriter.abort()`; `stat` only stops waiting.

## Error codes

All OpenDAL errors reject with `Error & { code, syscall, path? }`:

| Code | Meaning |
|---|---|
| `ENOENT` | Object or named operator not found |
| `EACCES` | Permission denied by storage backend |
| `EEXIST` | Object already exists (`AlreadyExists`) |
| `EISDIR` / `ENOTDIR` | Entry type mismatch |
| `ENOTSUP` | Unsupported backend operation |
| `EINVAL` | Invalid config, same-file operation, or closed/blocked writer |
| `EAGAIN` | Condition not matched (`ifNotExists` / `ifMatch`) or rate limited |
| `EILSEQ` | Invalid UTF-8 in `readText` |
| `ERR_OUT_OF_RANGE` | Range overflow, `limit: 0`, or `expiresSecs: 0` |
| `ERR_FEATURE_UNAVAILABLE_ON_PLATFORM` | Service feature not enabled at compile time |
| `EIO` | Other backend or transport failure |

## Rust exports (`nsh_opendal`)

- `nsh_opendal::opendal` — Re-export of `opendal 0.60`.
- `Storage::from_operator(op)` / `storage.operator()` — Convert between `opendal::Operator` and JS-exposed `Storage`.
- `register_named(name, op)` / `unregister_named(name)` / `named_operator(name)` — Process-wide named operators.
- `NamedOperators` — Engine-scoped registry (`EngineContext::default().with(named)`).
- `available_services()` / `is_service_available(scheme)` — Compiled service discovery.
- `nsh_opendal::updater::{UpdaterRouter, install_updater_transport}` (`updater` feature) — Private object-storage transport for `nsh/updater`.
