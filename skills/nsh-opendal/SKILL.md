---
name: nsh-opendal
description: 'Cloud and object storage in Native Shell (NSH) apps with the nsh-opendal nshm (Apache OpenDAL 0.60 for NSH 0.11): S3, Cloudflare R2, MinIO, Aliyun OSS, GCS, Azure Blob, WebDAV, HTTP, Google Drive, Dropbox, OneDrive, GitHub, local fs, and memory. Use when nsh.json "dependencies" or Cargo.toml includes nsh-opendal, when code imports from "nsh-opendal", or when adding cloud/object storage or private object-storage OTA updates to an NSH app.'
---

# nsh-opendal

Thin [Apache OpenDAL](https://opendal.apache.org) binding for Native Shell (NSH) apps. Works from TSX, mixed TSX+Rust, and pure Rust apps on NSH 0.11 (OpenDAL 0.60). Works alongside the `nsh` skill.

Resolve `references/` paths relative to this skill's directory. Never invent OpenDAL config keys or method names: check [references/services.md](references/services.md) and [references/api.md](references/api.md) first.

## Detect and install

- **Already installed**: `nsh.json` `"dependencies"` or `Cargo.toml` lists `nsh-opendal`, or code imports from `"nsh-opendal"` / `use nsh_opendal::…`.
- **Install** (always enable the backend features the app needs; only `memory` is enabled by default):

```sh
nsh add nsh-opendal --features s3
nsh add nsh-opendal --features s3,r2,webdav
nsh add github:native-shell/nsh-opendal --features s3
```

The published 0.0.2 release does not include `openLister` / `StorageLister`; that API requires `nsh-opendal` 0.0.3+ or a source checkout containing it. To install from a local source checkout with `openLister`:

```sh
nsh add --path ../nsh-opendal --features s3
```

In `nsh.json`, features are recorded under `"dependencies"`:

```json
{
  "dependencies": {
    "nsh-opendal": { "version": "^0.0.2", "features": ["s3", "r2"] }
  }
}
```

The `"version": "^0.0.2"` example is registry-only: it resolves the published 0.0.2 crate and cannot use source-only APIs (`openLister`, listing entry metadata, expanded `Stat`/`WriteOptions` metadata, `chunk`/`concurrent`, operation options, `deleteMany`, presign overrides, or `signal` cancellation). For a source checkout, use the source install above (`nsh add --path ../nsh-opendal --features s3`) or `nsh add github:native-shell/nsh-opendal --features s3`; existing 0.0.2 TSX consumers keep working unchanged, while Rust struct literals and exhaustive patterns need the new fields as noted below.

- **Targets**: HTTP-backed services use OpenDAL's native `reqwest` + Tokio runtime. For apps that also build `--target web`, either scope `nsh-opendal` to native targets in `nsh.json` (`"targets": ["macos", "windows", "linux", "ios", "android"]`) with a `"resolve": { "alias": { "nsh-opendal": "./src/storage-web.ts" } }` shim, or verify your chosen features on `wasm32-unknown-unknown`.
- **JS crypto compatibility**: `s3`, `r2`, and `oss` use `reqsign`'s default HMAC signer and resolve cleanly with NSH's default `js` feature. `gcs`, `gdrive`, and `azblob` pull `opendal/reqsign-rustcrypto` (`rsa 0.10.0`), which currently conflicts with `nsh-js`'s `crypto` feature (`rsa 0.10.0-rc.19`).

## Choose `OpenDAL.open` vs `OpenDAL.named`

| Pattern | Use when |
|---|---|
| `OpenDAL.open(scheme, config)` | User-entered connection profiles (bucket browsers, BYO-storage sync, WebDAV/S3 settings), local `memory` tests, or quick prototypes. |
| `OpenDAL.named(name)` + Rust `register_named` / `NamedOperators` | App-owned credentials that must stay out of JS bundles, custom OpenDAL layers (`RetryLayer`, `TimeoutLayer`, `LoggingLayer`), or multi-engine isolation. |
| `nsh_opendal::opendal` directly | Pure Rust NSH apps or Rust `ext/` crates that do not need the JS class wrapper. |
| `UpdaterRouter` (`updater` feature) | Serving NSH OTA / extension updates from a private S3/R2/OSS bucket through `nsh/updater`. |

## Quick recipes

### 1. Open and read/write from TSX

```tsx
import { OpenDAL } from "nsh-opendal";

const store = OpenDAL.open("s3", {
  bucket: "my-bucket",
  region: "us-east-1",
  endpoint: "https://s3.us-east-1.amazonaws.com",
  access_key_id: ak,
  secret_access_key: sk,
});

await store.writeText("notes/hello.txt", "hello");
const text = await store.readText("notes/hello.txt");
const entries = await store.list("notes/", { limit: 100 });
store.dispose();
```

Check [references/services.md](references/services.md) for exact config keys (`r2`, MinIO/path-style S3, `oss`, `webdav`, `fs`, etc.). Remember: `OpenDAL.open` forwards `config` directly to `opendal::Operator::via_iter`, so config values are always strings (booleans as `"true"` / `"false"`).

### 2. Stream large objects and listings

Use `openReader` / `openWriter` instead of buffering large files in `read()` / `write()`. Check `store.capabilities().writeCanMulti` before writing multiple chunks (backends using one-shot writers, such as `webdav`, reject a second `writer.write()` call with `ENOTSUP`; use a single `store.write()` call there):

```tsx
if (store.capabilities().writeCanMulti) {
  const writer = await store.openWriter("backups/archive.tar");
  try {
    for (const chunk of chunks) {
      await writer.write(chunk);
    }
    await writer.close();
  } catch (err) {
    await writer.abort();
    throw err;
  } finally {
    writer.dispose();
  }
} else {
  await store.write("backups/archive.tar", singleBuffer);
}

const reader = await store.openReader("backups/archive.tar");
try {
  for (;;) {
    const chunk = await reader.next();
    if (chunk === null) break;
    // process Uint8Array chunk
  }
} finally {
  await reader.close();
  reader.dispose();
}
```

`openLister` / `StorageLister` require `nsh-opendal` 0.0.3+ or a source checkout containing them; the published 0.0.2 release only provides `list()`.

For large or early-exit directory listings, use `openLister` instead of `list()`. `list()` collects entries across pages before truncating to `limit`, while `openLister` yields entries incrementally from `next()`:

```tsx
const lister = await store.openLister("backups/", { recursive: true, limit: 100 });
try {
  for (;;) {
    const entry = await lister.next();
    if (entry === null) break;
    // handle Entry
  }
} finally {
  await lister.close();
  lister.dispose();
}
```

`next()` resolves to `null` at EOF or after `close()`; overlapping `next()` calls reject immediately with `TypeError`, and `limit: 0` rejects with `ERR_OUT_OF_RANGE`. `close()` waits for any pending `next()` to finish and does not cancel an in-flight request. Entries from both `list()` and `openLister()` include `lastModifiedMs` and `etag` when the backend provides them in listing metadata, without extra `stat()` calls (source-only until the next release).

### 3. Render private images in `<Image>`

Check `capabilities().presignRead` first — `presignRead` throws `ENOTSUP` on backends like `webdav`, `github`, `dropbox`, or `fs`:

```tsx
if (store.capabilities().presignRead) {
  const { url } = await store.presignRead("avatars/alice.png", 300);
  // <Image src={url} />
} else {
  const bytes = await store.read("avatars/alice.png");
  const blobUrl = URL.createObjectURL(new Blob([bytes], { type: "image/png" }));
  // <Image src={blobUrl} /> — call URL.revokeObjectURL(blobUrl) on cleanup
}
```

To override response headers on a presigned GET, pass the optional third argument. Support is backend-specific: S3, R2, and GCS apply `overrideContentType`, `overrideContentDisposition`, and `overrideCacheControl`; OSS applies disposition and cache control; Azblob applies disposition only (user-delegation credentials reject it with `ENOTSUP` in OpenDAL 0.60); HTTP ignores them. `PresignReadOptions` requires `nsh-opendal` 0.0.3+ or a source checkout; published 0.0.2 accepts only `presignRead(path, expiresSecs)`.

```tsx
const { url } = await store.presignRead("reports/q4.pdf", 300, {
  overrideContentType: "application/pdf",
  overrideContentDisposition: 'attachment; filename="q4.pdf"',
  overrideCacheControl: "private, max-age=300",
});
```

### 4. Host-managed credentials in Rust (`NamedOperators`)

```rust
use nsh_core::element::EngineContext;
use nsh_opendal::{NamedOperators, opendal};

opendal::install_default();
let op = opendal::Operator::via_iter(
    "r2",
    [
        ("bucket", "app-assets"),
        ("account_id", account_id),
        ("access_key_id", ak),
        ("secret_access_key", sk),
    ]
    .into_iter()
    .map(|(k, v)| (k.into(), v.into())),
)?;

// Single-engine app: nsh_opendal::register_named("assets", op);
// Multi-engine app: inject per-engine scope via EngineConfig::context
let named = NamedOperators::new();
named.register("assets", op);
let context = EngineContext::default().with(named);
```

When an engine has a `NamedOperators` in its context, `OpenDAL.named()` reads only that scope and never falls back to the process-wide table.

### 5. Write HTTP metadata and tune multipart uploads

The expanded `Entry`, `Stat`, and `WriteOptions` fields are source-only until the next release (not in published 0.0.2). Existing TSX calls remain compatible because the added fields are optional. Rust callers that construct these structs with struct literals or destructure them exhaustively must account for the new fields: use `..` in patterns and `..Default::default()` when building `WriteOptions` (or specify the new fields).

```tsx
const writer = await store.openWriter("archive.tar", {
  contentType: "application/x-tar",
  contentEncoding: "identity",
  contentLanguage: "en",
  userMetadata: { owner: "alice" },
  chunk: 8 * 1024 * 1024,
  concurrent: 4,
});
try {
  await writer.write(chunkBytes);
  await writer.close();
} finally {
  writer.dispose();
}

const meta = await store.stat("archive.tar");
meta.contentEncoding; // "identity" when returned by the backend
meta.userMetadata; // { owner: "alice" }
```

`write`, `writeText`, and `openWriter` forward `contentEncoding`, `contentLanguage`, `userMetadata`, `chunk`, and `concurrent`. `stat()` exposes `cacheControl`, `contentDisposition`, `contentEncoding`, `contentLanguage`, `contentMd5`, and `userMetadata` when reported. `chunk`/`concurrent` accept whole JS numbers that fit `u64`, then convert to platform `usize`: `0` rejects with `ERR_OUT_OF_RANGE`; negative, fractional, non-finite, or out-of-`u64` numbers fail JS argument conversion with `TypeError`; and a whole number that fits `u64` but exceeds `usize::MAX` on a 32-bit target rejects with `ERR_OUT_OF_RANGE` before OpenDAL is called. Supplying `userMetadata` (including `{}`) requires backend support (`write_with_user_metadata`) and rejects with `ENOTSUP` otherwise.

### 6. Private OTA updates (`updater` feature)

Enable `features = ["s3", "updater"]`, then install `UpdaterRouter` once inside `Registry::setup`:

```rust
use nsh_opendal::updater::UpdaterRouter;

UpdaterRouter::new()
    .route("https://updates.example.com/releases/", op, "releases/")?
    .install();
```

### 6. Delete options, conditional copy/stat, and cancellation

`deleteMany(paths)` uses OpenDAL `delete_iter` / `Deleter` (backend batch deletion where supported). `delete(path, options)` forwards `recursive`, `version`, and `ifMatch` to `delete_with`; recursive deletion uses `delete(path, { recursive: true })` (the older `removeAll(path)` is removed). `copy(from, to, options)` and `stat(path, options)` forward conditional options and accept an optional JS `AbortSignal` as `signal`.

```tsx
await store.deleteMany(["tmp/a.txt", "tmp/b.txt"]);
await store.delete("reports/2025/", { recursive: true });

const controller = new AbortController();
await store.copy("uploads/draft.bin", "uploads/final.bin", {
  ifNotExists: true,
  signal: controller.signal,
});
const st = await store.stat("uploads/final.bin", {
  ifMatch: etag,
  signal: controller.signal,
});
```

Unsupported conditional or recursive options reject with `ENOTSUP`; options are never silently dropped. `deleteMany` has no per-item conditions or options and is not atomic; errors can leave earlier paths (or part of a backend batch) deleted, with no rollback. Use a trailing `/` when recursively deleting a directory prefix: without it prefix-based services such as `memory` also match sibling prefixes (`"a"` matches `"ab/"`). Recursive delete is not transactional and conditions with `recursive` are not a portable guard for descendants: simulated recursion checks conditions per matched item (partial failure possible), while native recursive backends can send one conditional DELETE on the collection. WebDAV applies a collection `If-Match` to one DELETE, so a matching collection ETag does not protect modified children, and WebDAV collection DELETE is always `Depth: infinity` (non-recursive `delete("dir/")` and collection paths in `deleteMany` also remove members); delete individual objects with conditions when children must be checked.

Aborting rejects with `code: "ABORT_ERR"` and `name: "AbortError"` and drops pending async work; cancellation wins over blocked work on every poll. A pre-aborted signal rejects before work starts; listeners are detached after completion, error, or abort (including a custom `addEventListener` that registers then throws); and shared signals abort all concurrent operations using them. Cancellation is cooperative and limited by work already started: blocking `fs` copy work may still finish/write the destination, and remote requests or multipart copies/uploads already accepted may continue or leave remote state because dropping the future does not abort or roll them back. `openWriter` uses `StorageWriter.abort()`, and `stat` only stops waiting.

`deleteMany`, `delete`/`copy`/`stat` options, and `signal` require `nsh-opendal` 0.0.3+ or a source checkout; published 0.0.2 only has single-path `delete(path)`, `removeAll(path)`, plain `copy(from, to)`, and plain `stat(path)`. When migrating from 0.0.2, replace TSX `removeAll(path)` with `delete(path, { recursive: true })`; Rust callers must remove `Storage::remove_all` and add the trailing `Option<...>` argument (`None` for old behavior) to `Storage::{delete, stat, copy, presign_read}`.

## Sharp edges and rules

- **Always enable the service feature**: calling `OpenDAL.open("s3", ...)` without `"s3"` in `features` throws `ERR_FEATURE_UNAVAILABLE_ON_PLATFORM`. Check `OpenDAL.availableServices()` when supporting user-selected backends.
- **Classify OpenDAL errors with `code`, `kind`, and `temporary`**: `ConditionNotMatch` uses `ERR_CONDITION_NOT_MATCH`: a supplied precondition failed, so fail and re-evaluate current state instead of retrying the same call unchanged. `RateLimited` keeps `EAGAIN`. `code` is the stable Node/NSH branch contract; `kind` is the raw OpenDAL `ErrorKind`; `temporary` is `opendal::Error::is_temporary()`, independent of `code` and `kind`: OpenDAL marks an error temporary when a layer with retained state can safely replay the same operation method, not when an arbitrary JS call or broader workflow is safe to retry. A service can mark the same kind temporary in some responses (for example, OpenDAL's TOS service can mark a 409 `ConditionNotMatch` temporary), so do not infer `temporary` from `kind` or `code`. Retry only when the application can safely replay the call with fresh state, including transient `Unexpected`/`EIO` errors that can also be `temporary: true`. Reader and lister streams end after a backend error (a later `next()` returns `null`), and a failed writer `close()` blocks further writes and closes until `abort()` succeeds. Migration from 0.0.2: condition failures previously used `EAGAIN`; switch those branches to `ERR_CONDITION_NOT_MATCH` and re-evaluate state instead of retrying unchanged. `kind`, `temporary`, and `ERR_CONDITION_NOT_MATCH` require a source checkout containing this change; published 0.0.2 only exposes `code`, `syscall`, and `path`.
- **No hidden quotas or sandbox interception**: `nsh-opendal` is a thin binding. Do not expect it to enforce NSH `capabilities.network` / `capabilities.fs` or 64 MiB read caps. If you need retries, timeouts, or concurrency limits, add OpenDAL layers on a Rust-constructed `Operator` and expose it via `OpenDAL.named()`.
- **Dispose handles**: call `storage.dispose()`, `reader.dispose()`, `lister.dispose()`, and `writer.dispose()` when finished (or use `using`) instead of waiting for GC.
- **Never overlap `reader.next()` or `lister.next()`**: concurrent `next()` calls on the same handle immediately reject with `TypeError`.
- **Lister lifecycle**: `next()` resolves `null` at EOF or after `close()`. `close()` releases the underlying lister but waits for any pending `next()` to finish and does not cancel an in-flight request. Use `openLister()` instead of `list()` when you may stop early.
- **Abort after failed `writer.close()`**: a failed or cancelled `close()` blocks further `write()`/`close()` calls until `abort()` succeeds; `abort()` can be retried.
- **Listing options and entry metadata (`limit`, `startAfter`)**: `limit` and `startAfter` apply to both `list()` and `openLister()`. `list()` collects entries across pages before truncating to `limit`; use `openLister()` for large prefixes or early exit. `startAfter` is forwarded to backends that support it, but OpenDAL does not provide a universal sorted order across entries (for example, S3/R2/OSS/GCS group directories and files separately within a page, and `azblob`, `webdav`, `gdrive`, `dropbox`, and `github` reject `startAfter` with `ENOTSUP`). Do not treat the last entry's `path` as a generic pagination cursor. Both listing paths populate `lastModifiedMs` and `etag` from listing metadata when present without extra `stat()` calls; these fields are source-only until the next release.
- **Write metadata and multipart tuning**: `WriteOptions` forwards `contentEncoding`, `contentLanguage`, `userMetadata`, and `chunk`/`concurrent` to `write`, `writeText`, and `openWriter`. `chunk`/`concurrent` accept whole JS numbers that fit `u64`: `0` rejects with `ERR_OUT_OF_RANGE`; negative, fractional, non-finite, or out-of-`u64` numbers fail JS argument conversion with `TypeError`; and values above `usize::MAX` on 32-bit reject with `ERR_OUT_OF_RANGE`. `userMetadata` (including `{}`) needs backend `write_with_user_metadata` support or rejects with `ENOTSUP`. Expanded `Entry`/`Stat`/`WriteOptions` fields are source-only until the next release, absent from published 0.0.2.
- **Rust and TSX compatibility**: TSX calls remain compatible because all added fields are optional. Rust callers matching `Entry`/`Stat`/`WriteOptions` exhaustively or using struct literals must add the new fields; use `..` in patterns and `..Default::default()` when constructing `WriteOptions`.
- **Check capabilities before optional ops**: `writeCanMulti`, `copy`, `rename`, `createDir`, `presignRead`, and `presignWrite` vary by backend (`memory` rejects `copy` with `ENOTSUP`, and `webdav` uses a one-shot writer so multi-chunk `writer.write()` rejects with `ENOTSUP`). Conditional delete/copy/stat options and recursive delete also reject with `ENOTSUP` when the backend lacks that capability; see [references/services.md](references/services.md).
- **Presign response overrides are backend-specific**: OpenDAL only applies the override query parameters implemented by the signing service; unsupported overrides are not applied. Azblob user-delegation presign rejects disposition overrides with `ENOTSUP` in OpenDAL 0.60.
- **Recursive delete and simulation**: `delete(path, { recursive: true })` replaces `removeAll`. Always use a trailing `/` for directory prefixes; without it `memory` also removes sibling prefixes (`"a"` matches `"ab/"`). Conditions with `recursive` are not a portable descendant guard: simulated recursion checks each matched item (partial failure possible), while native recursive backends such as WebDAV can send one conditional DELETE on the collection and delete modified children when the collection ETag matches. WebDAV collection DELETE is always `Depth: infinity`, so non-recursive collection paths and `deleteMany` collection entries also remove members. `deleteMany` has no per-item conditions/options and can partially delete before an error.
- **Simulated directory stat/exists**: `auto-simulate` derives unconditional `stat("dir/")` and `exists("dir/")` via listing on backends without native directory stat (extra listing call; a non-empty prefix may report as a directory); conditional/versioned stat is not simulated.
- **Cooperative cancellation**: `copy` and `stat` accept `signal`; abort wins before work on every poll and detaches the listener. It cannot stop already-started blocking `fs` copy work or abort remote requests/multipart copies/uploads, which may finish or leave remote state; `stat` only stops waiting. Malformed signals reject before subscribing or starting work.
- **Keep `nsh-api/` in sync when modifying the crate itself**: CI runs `nsh compat check --features memory`.

## References

- [references/services.md](references/services.md) — Cargo features, exact OpenDAL 0.60 config keys, S3/R2/MinIO/OSS/WebDAV recipes, and capability matrix.
- [references/api.md](references/api.md) — Complete TSX & Rust API summary and error code table.
