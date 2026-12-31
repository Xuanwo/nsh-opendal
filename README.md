# nsh-opendal

[![crates.io](https://img.shields.io/crates/v/nsh-opendal.svg)](https://crates.io/crates/nsh-opendal)
[![docs.rs](https://docs.rs/nsh-opendal/badge.svg)](https://docs.rs/nsh-opendal)

Unified cloud and object storage for [Native Shell (NSH)](https://github.com/longbridge/nsh) apps, powered by [Apache OpenDAL](https://opendal.apache.org).

Read, write, stream, list, and presign objects across S3, Cloudflare R2, MinIO, Aliyun OSS, GCS, Azure Blob, WebDAV, HTTP, Google Drive, Dropbox, OneDrive, GitHub, local filesystem, and in-memory storage — with one API from TSX and Rust.

It is an [nshm](https://longbridge.github.io/nsh/docs/nshm), so a TSX app needs no Rust code of its own. The crate targets **NSH 0.12** and **Apache OpenDAL 0.60**.

## Quick start

Install with the storage features your app uses (only `memory` is enabled by default):

```sh
nsh add nsh-opendal --features s3
```

Or from GitHub:

```sh
nsh add github:native-shell/nsh-opendal --features s3
```

To install from a local source checkout:

```sh
nsh add --path ../nsh-opendal --features s3
```

Open a storage and read/write from TSX:

```tsx
import { OpenDAL } from "nsh-opendal";

const store = OpenDAL.open("s3", {
  bucket: "my-bucket",
  region: "us-east-1",
  endpoint: "https://s3.us-east-1.amazonaws.com",
  access_key_id: "...",
  secret_access_key: "...",
});

await store.writeText("notes/hello.txt", "Hello from NSH + OpenDAL!");
const text = await store.readText("notes/hello.txt");
const entries = await store.list("notes/", { recursive: true });
store.dispose();
```

## Common tasks

### Connect to R2, MinIO, OSS, or WebDAV

`OpenDAL.open(scheme, config)` forwards `config` directly to `opendal::Operator::via_iter` (all values are strings):

```tsx
// Cloudflare R2 (--features r2)
const r2 = OpenDAL.open("r2", {
  bucket: "my-bucket",
  account_id: "<cloudflare-account-id>",
  access_key_id: "...",
  secret_access_key: "...",
});

// MinIO / self-hosted S3 (--features s3)
const minio = OpenDAL.open("s3", {
  bucket: "my-bucket",
  region: "us-east-1",
  endpoint: "http://127.0.0.1:9000",
  access_key_id: "minioadmin",
  secret_access_key: "minioadmin",
  enable_virtual_host_style: "false",
});

// Aliyun OSS (--features oss)
const oss = OpenDAL.open("oss", {
  bucket: "my-bucket",
  endpoint: "https://oss-cn-hangzhou.aliyuncs.com",
  access_key_id: "...",
  access_key_secret: "...",
});

// WebDAV (--features webdav)
const dav = OpenDAL.open("webdav", {
  endpoint: "https://dav.example.com/remote.php/dav/files/alice",
  username: "alice",
  password: "...",
});
```

See [skills/nsh-opendal/references/services.md](skills/nsh-opendal/references/services.md) for all 13 services and their exact OpenDAL 0.60 config keys.

### Stream large objects

Use `openWriter` and `openReader` to avoid buffering large files in memory. Check `store.capabilities().writeCanMulti` before writing multiple chunks (backends such as WebDAV use one-shot writers and reject a second `write()` call with `ENOTSUP`; fall back to a single `store.write()` call there):

```tsx
const writer = await store.openWriter("logs/session.log");
try {
  await writer.writeText("line 1\n");
  await writer.writeText("line 2\n");
  await writer.close();
} catch (err) {
  await writer.abort();
  throw err;
} finally {
  writer.dispose();
}

const reader = await store.openReader("logs/session.log");
try {
  for (;;) {
    const chunk = await reader.next();
    if (chunk === null) break;
    // chunk is a Uint8Array
  }
} finally {
  await reader.close();
  reader.dispose();
}
```

### Stream large directory listings

Use `openLister` instead of `list()` for large prefixes or when you may stop early. `list()` collects entries across pages before truncating to `limit`, while `openLister` yields entries incrementally from `next()`:

```tsx
const lister = await store.openLister("logs/", { recursive: true, limit: 100 });
try {
  for (;;) {
    const entry = await lister.next();
    if (entry === null) break;
    // process entry: entry.lastModifiedMs / entry.etag come from listing metadata when available
  }
} finally {
  await lister.close();
  lister.dispose();
}
```

`next()` resolves to `null` at EOF or after `close()`; overlapping `next()` calls reject immediately with `TypeError`, and `limit: 0` rejects with `ERR_OUT_OF_RANGE`. `close()` waits for any pending `next()` to finish and does not cancel an in-flight request. `startAfter` follows the same rules as `list()`: backends that do not support it reject with `ENOTSUP`, and entry order is backend-defined, not a generic pagination cursor.

Entries from both `list()` and `openLister()` include `lastModifiedMs` and `etag` when the backend provides them in listing metadata, without extra `stat()` calls. These fields are omitted when the backend does not report them.

### Write HTTP metadata and tune multipart uploads

Existing TSX calls remain compatible because the optional fields are backward-compatible. Rust callers that construct `Entry`, `Stat`, or `WriteOptions` with struct literals or destructure them exhaustively must account for the fields added in 0.0.3: use `..` in patterns and `..Default::default()` when building `WriteOptions` (or specify the fields).

`write`, `writeText`, and `openWriter` accept HTTP metadata (`contentEncoding`, `contentLanguage`), custom `userMetadata`, and multipart tuning (`chunk`, `concurrent`). `stat()` returns `cacheControl`, `contentDisposition`, `contentEncoding`, `contentLanguage`, `contentMd5`, and `userMetadata` when the backend provides them:

```tsx
const writer = await store.openWriter("archive.tar", {
  contentType: "application/x-tar",
  contentEncoding: "identity",
  contentLanguage: "en",
  userMetadata: { owner: "alice", project: "backups" },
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
// meta.contentEncoding === "identity"
// meta.userMetadata.owner === "alice"
```

`chunk` and `concurrent` accept whole JS numbers that fit `u64`, then convert to platform `usize`: `0` rejects with `ERR_OUT_OF_RANGE`; negative, fractional, non-finite, or out-of-`u64` numbers fail JS argument conversion with `TypeError` (no error `code`); and a whole number that fits `u64` but exceeds `usize::MAX` on a 32-bit target rejects with `ERR_OUT_OF_RANGE` before OpenDAL is called. On 64-bit targets every `u64` value fits `usize`. Supplying `userMetadata` (including an empty object) requires backend support for OpenDAL's `write_with_user_metadata`; unsupported backends reject with `ENOTSUP`. Optional metadata fields the backend does not report are omitted from the returned objects.

### Delete objects and prefixes

Use `deleteMany(paths)` to remove several keys through OpenDAL's `delete_iter` (which uses backend batch deletion where supported). Paths carry no per-item options or conditions, and deletion is not atomic: an error can leave earlier paths deleted (or part of a backend batch applied) with no rollback. `delete(path, options)` forwards `recursive`, `version`, and `ifMatch` to OpenDAL's `delete_with`; options the backend does not support reject with `ENOTSUP`. The older `removeAll(path)` method is removed; use `delete(path, { recursive: true })` for recursive deletion.

Use a trailing `/` when deleting a directory prefix. Without it, prefix-based services such as `memory` also match sibling prefixes (`delete("a", { recursive: true })` also removes `ab/...`). Recursive deletion is not transactional, and conditions with `recursive` are not a portable guard for descendants: OpenDAL's simulated recursion forwards conditions to each matched item (a later failure leaves earlier deletions applied), while a backend with native recursive delete can issue one conditional DELETE on the collection. For example, WebDAV applies the collection's `If-Match` to a single collection DELETE, so a matching collection ETag does not protect modified children. On WebDAV, DELETE on a collection is always `Depth: infinity`, so a non-recursive `delete("dir/")` and collection paths passed to `deleteMany` also remove the collection's members. Delete individual objects with conditions when child-level checks are required.

```tsx
await store.deleteMany(["tmp/a.txt", "tmp/b.txt"]);
await store.delete("reports/2025/", { recursive: true });
await store.delete("lock.json", { ifMatch: etag });
```

Migration from 0.0.2: replace `removeAll(path)` with `delete(path, { recursive: true })`.

### Copy, conditional stat, and cooperative cancellation

`copy(from, to, options)` and `stat(path, options)` accept OpenDAL's conditional options (`ifNotExists`, `ifMatch`, and `ifNoneMatch` on copy; `version`, `ifMatch`, and `ifNoneMatch` on stat) plus an optional JavaScript `AbortSignal` as `signal`. Conditions the backend does not support reject with `ENOTSUP` instead of being silently ignored.

```tsx
const controller = new AbortController();
try {
  await store.copy("uploads/draft.bin", "uploads/final.bin", {
    ifNotExists: true,
    signal: controller.signal,
  });
  const st = await store.stat("uploads/final.bin", {
    ifMatch: etag,
    signal: controller.signal,
  });
} catch (err) {
  if (err.code === "ABORT_ERR") {
    // err.name is "AbortError"; pending async work was dropped.
  }
}
```

Aborting rejects with `code: "ABORT_ERR"` and `name: "AbortError"` and drops the pending Rust future. Cancellation is checked before work on every poll, so work blocked when the abort arrives does not advance afterward. A pre-aborted signal rejects before starting work; listeners are detached after normal completion, error, or abort (including when a custom `addEventListener` registers the listener and then throws); and one signal can be shared by concurrent operations. A malformed signal (for example a broken `removeEventListener`/`bind`) rejects before subscribing or starting work.

Cancellation is cooperative and limited by work already started. A blocking `fs` copy may finish creating or writing the destination after `ABORT_ERR`; a remote request, multipart copy, or multipart upload already accepted by a service may continue or leave remote multipart state, because dropping the future does not issue an abort or roll back. `openWriter` multipart uploads use `StorageWriter.abort()`, not `AbortSignal`, and `stat` only stops waiting.

`CopyOptions`, `StatOptions`, and `signal` were added in 0.0.3; existing `copy(from, to)` and `stat(path)` calls keep working with the options argument omitted.

### Display private images in `<Image>`

Use `presignRead` when the backend supports presigning (S3, R2, OSS, GCS, Azblob), or fall back to reading bytes into a Blob URL (for WebDAV, Dropbox, GitHub, etc.):

```tsx
if (store.capabilities().presignRead) {
  const { url } = await store.presignRead("avatars/alice.png", 300);
  // <Image src={url} />
} else {
  const bytes = await store.read("avatars/alice.png");
  const url = URL.createObjectURL(new Blob([bytes], { type: "image/png" }));
  // <Image src={url} /> — call URL.revokeObjectURL(url) on cleanup
}
```

Pass response header overrides as the optional third argument:

```tsx
const { url } = await store.presignRead("reports/q4.pdf", 300, {
  overrideContentType: "application/pdf",
  overrideContentDisposition: 'attachment; filename="q4.pdf"',
  overrideCacheControl: "private, max-age=300",
});
```

OpenDAL forwards overrides to the signing backend, and support varies by service: S3, R2, and GCS support all three; OSS applies content disposition and cache control; Azblob applies content disposition only; HTTP ignores them. Azblob user-delegation credentials reject `overrideContentDisposition` with `ENOTSUP` in OpenDAL 0.60 because delegation signing accepts no query options. `PresignReadOptions` was added in 0.0.3; `presignRead(path, expiresSecs)` remains valid when no overrides are needed.

### Keep credentials and layers in Rust (`OpenDAL.named`)

To keep cloud secrets out of JavaScript or attach custom OpenDAL layers (`RetryLayer`, `TimeoutLayer`, `LoggingLayer`), build the `opendal::Operator` in Rust and register it by name:

```rust
use nsh_opendal::{opendal, register_named};

opendal::install_default();
let op = opendal::Operator::via_iter(
    "s3",
    [
        ("bucket", "my-bucket"),
        ("region", "us-east-1"),
    ]
    .into_iter()
    .map(|(k, v)| (k.into(), v.into())),
)?;
register_named("uploads", op);
```

Then open it from TSX without credentials:

```tsx
import { OpenDAL } from "nsh-opendal";

const uploads = OpenDAL.named("uploads");
const data = await uploads.read("reports/q4.pdf");
```

In a process running multiple NSH engines, inject an engine-scoped `NamedOperators` via `EngineConfig::context`:

```rust
use nsh_core::element::EngineContext;
use nsh_opendal::NamedOperators;

let named = NamedOperators::new();
named.register("uploads", op);
let context = EngineContext::default().with(named);
```

When an engine has a scoped `NamedOperators`, `OpenDAL.named` reads only from that scope and does not fall back to the process-wide table.

### Use from Rust

`nsh add nsh-opendal` works for Rust NSH apps too, or add `nsh-opendal` to `Cargo.toml`. `nsh_opendal::opendal` re-exports Apache OpenDAL directly, and `Storage::from_operator` wraps any `opendal::Operator`:

```rust
use nsh_core::prelude::*;
use nsh_opendal::opendal;

#[component]
fn CloudGreeting() -> impl IntoElement {
    let text_val = signal(String::from("loading..."));
    spawn(async move {
        opendal::install_default();
        let op = opendal::Operator::via_iter("memory", std::iter::empty::<(String, String)>())
            .unwrap();
        op.write("greeting.txt", "Hello from Rust + OpenDAL!").await.unwrap();
        let data = op.read("greeting.txt").await.unwrap();
        text_val.set(String::from_utf8(data.to_vec()).unwrap());
    });
    view().child(text(move || text_val.get()))
}
```

### Private OTA and extension updates (`updater` feature)

Enable the `updater` feature to serve NSH's `nsh/updater` downloads (app archives, APKs, OTA `.nshpkg`, extension `.nshpkg`, delta patches, manifests, and signatures) from a private OpenDAL backend while keeping NSH's Ed25519 signature and SHA-256 verification intact:

```rust
use nsh_core::prelude::*;
use nsh_opendal::updater::UpdaterRouter;

#[native_module("my-app/updater")]
fn native(registry: &mut Registry) {
    registry.setup(|| {
        let op = build_private_s3_operator();
        UpdaterRouter::new()
            .route("https://updates.example.com/releases/", op, "releases/")
            .expect("valid updater route")
            .install();
    });
}
```

`UpdaterRouter` matches only explicitly registered origins and prefixes, percent-decodes each path segment once, rejects traversal segments (`..`), supports range resume and `If-Match`, and maps permanent 403/404 errors to exact `"HTTP 403"` / `"HTTP 404"` strings so NSH's updater does not retry them.

## Features

Only the features you enable are compiled into your app:

| Feature | Default | What it enables |
|---|---|---|
| `memory` | yes | In-memory storage (`"memory"`) |
| `s3` | no | Amazon S3 and S3-compatible services (`"s3"`) |
| `r2` | no | Cloudflare R2 (`"r2"`) |
| `oss` | no | Aliyun OSS (`"oss"`) |
| `gcs` | no | Google Cloud Storage (`"gcs"`) |
| `azblob` | no | Azure Blob Storage (`"azblob"`) |
| `webdav` | no | WebDAV (`"webdav"`) |
| `http` | no | Read-only HTTP (`"http"`) |
| `gdrive` | no | Google Drive (`"gdrive"`) |
| `dropbox` | no | Dropbox (`"dropbox"`) |
| `onedrive` | no | Microsoft OneDrive (`"onedrive"`) |
| `github` | no | GitHub repository contents (`"github"`) |
| `fs` | no | Local filesystem (`"fs"`, native targets only — does not compile for `wasm32`) |
| `updater` | no | `nsh_opendal::updater::UpdaterRouter` for private OTA / extension updates (native targets only) |

## Error codes

OpenDAL failures reject with an `Error` carrying Node/NSH-style `code`, `kind`, `temporary`, `syscall`, and `path` fields:

- `code`: stable Node/NSH-style code from the table below; branch on it independently of `kind` (`code` is the NSH/Node-style classification, while `kind` is OpenDAL's raw `ErrorKind`).
- `kind`: the OpenDAL `ErrorKind` name (for example `"NotFound"`, `"ConditionNotMatch"`, or `"RateLimited"`).
- `temporary`: the boolean from `opendal::Error::is_temporary()`, independent of `code` and `kind`. OpenDAL marks an error temporary when a layer that retains state can safely replay the same operation method; it does not mean an arbitrary JS call or broader workflow is safe to retry. Permanent and persistent errors are `false`. A service may mark the same kind temporary in some responses (for example, OpenDAL's TOS service can mark a 409 `ConditionNotMatch` temporary), so do not infer `temporary` from `kind` or `code`.
- `syscall`: the operation that failed (`"read"`, `"write"`, `"open"`, ...).
- `path`: the requested path when the operation has one.

`ConditionNotMatch` rejects with `code: "ERR_CONDITION_NOT_MATCH"` (`kind: "ConditionNotMatch"`): a caller-supplied precondition (`ifNotExists`, `ifMatch`, ...) failed, so fail and re-evaluate the current state (for example, re-stat and refresh the ETag or version) instead of retrying the same call unchanged. `temporary` is independent of `code` and `kind`: some services can mark a `ConditionNotMatch` temporary, but it remains only a hint about OpenDAL's retry classification; retry only when the application can safely replay the call with fresh state. `RateLimited` retains `code: "EAGAIN"`:

```tsx
try {
  await store.writeText("state.json", data, { ifNotExists: true });
} catch (err) {
  if (err.code === "ERR_CONDITION_NOT_MATCH") {
    // Failed precondition (kind: "ConditionNotMatch"). temporary is separate
    // (some services can mark a 409 condition mismatch temporary).
    // Do not retry this write unchanged; fail, or re-evaluate current state.
  } else if (err.code === "EAGAIN" && err.temporary) {
    // Rate limited (kind: "RateLimited"). Retry with backoff only if the
    // application can safely replay this call with fresh state.
  }
}
```

A failed reader or lister stream ends, so later `next()` calls return `null`; a failed `StorageWriter.close()` blocks further writes and closes until `abort()` succeeds. These handles do not transparently resume or replay a failed call.

Migration from 0.0.2: condition failures previously used `code: "EAGAIN"`, shared with rate limiting. Switch conditional-operation branches from `EAGAIN` to `ERR_CONDITION_NOT_MATCH` and re-evaluate state instead of retrying unchanged; `EAGAIN` now means rate limiting. `kind`, `temporary`, and `ERR_CONDITION_NOT_MATCH` were introduced in 0.0.3. Binding-generated errors (such as `EILSEQ`, argument validation `ERR_OUT_OF_RANGE`, a missing `OpenDAL.named` operator, or `ERR_FEATURE_UNAVAILABLE_ON_PLATFORM`) omit `kind` and `temporary`.

| Code | Meaning |
|---|---|
| `ENOENT` | Object or named operator not found |
| `EACCES` | Permission denied by storage backend |
| `EEXIST` | Target already exists (`AlreadyExists`) |
| `EISDIR` / `ENOTDIR` | Entry type mismatch |
| `ENOTSUP` | Operation not supported by the selected backend |
| `EINVAL` | Invalid configuration, same-file operation, or closed writer |
| `EAGAIN` | Rate limited (`RateLimited`) |
| `ERR_CONDITION_NOT_MATCH` | A supplied precondition (`ifNotExists` / `ifMatch`) failed; re-evaluate state instead of retrying unchanged |
| `EILSEQ` | Invalid UTF-8 in `readText` |
| `ERR_OUT_OF_RANGE` | Invalid range, zero `limit`, zero `expiresSecs`, zero `chunk`/`concurrent`, or `chunk`/`concurrent` above platform `usize` on 32-bit |
| `ERR_FEATURE_UNAVAILABLE_ON_PLATFORM` | Requested scheme was not enabled at compile time |
| `EIO` | Other backend or transport error |

Negative, fractional, non-finite, or out-of-`u64` JS numbers for `chunk`/`concurrent` fail argument conversion with `TypeError` instead of one of these codes.

## Agent skill

This repository ships an agent skill in [`skills/nsh-opendal/`](skills/nsh-opendal/SKILL.md) (alongside service config and API references) for coding agents working on NSH apps with `nsh-opendal`.

## Good to know

- **Thin binding by design.** `OpenDAL.open(scheme, config)` delegates directly to `opendal::Operator::via_iter` and uses OpenDAL's built-in `reqwest` HTTP transport. There are no hardcoded read/list/in-flight byte limits and no binding-level network, filesystem, or credential interception.
- **Platforms and Web target.** Desktop (macOS, Windows, Linux), mobile (iOS, Android), and Web (`--target web` / `wasm32-unknown-unknown`) are supported. On Web, all services except `fs` compile and run via `reqwest`'s browser `fetch` transport and `wasm-bindgen-futures`; remote storage endpoints must allow browser CORS (and your page CSP `connect-src` must allow those origins). `fs` and `updater` are native-only (`fs` fails to compile for `wasm32`, while `updater` is omitted on `wasm32`), so keep `fs` out of Web target features. When building `--target web`, ensure `wasm-bindgen` on `PATH` matches the `wasm-bindgen` crate version resolved in your lockfile if `nsh`'s bundled CLI version differs.
- **Range reads.** An explicit `length` in `read` / `readText` / `openReader` returns up to `length` bytes and stops cleanly at EOF rather than failing on shorter objects; `length: 0` returns empty bytes.
- **Streaming lifecycle.** `StorageReader.next()` and `StorageLister.next()` reject overlapping calls immediately with a `TypeError`. `StorageLister.close()` waits for any pending `next()` to finish and does not cancel an in-flight request; `next()` resolves `null` at EOF or after `close()`. On `StorageWriter`, a failed or cancelled `close()` keeps the writer available for `abort()` while blocking further writes and closes until `abort()` succeeds; dropping an unclosed writer starts a best-effort background `abort()` (on a Tokio runtime on native targets, or via `wasm-bindgen-futures` on Web).
- **Simulated capabilities (`auto-simulate`).** The crate enables OpenDAL's standard simulation layer. Recursive delete is derived from native list + delete on services supporting both. On services without native directory stat, an unconditional `stat("dir/")` (path ending in `/`) and `exists("dir/")` are derived via a one-entry listing, so they may issue an extra listing request and report a non-empty prefix as a directory; conditional/versioned stat is not simulated and follows service capability. Use a trailing `/` for directory paths.
- **Features and NSH JS crypto.** `s3`, `r2`, and `oss` enable only `reqsign`'s HMAC signer instead of the full RustCrypto RSA/P-256 bundle; `gcs`, `gdrive`, and `azblob` enable `opendal/reqsign-rustcrypto`. NSH 0.12's `quickjs-jit-stdlib` uses `rsa 0.10.0`, so all features can be enabled alongside NSH's default `js` crypto (NSH 0.11 could not combine `gcs`/`gdrive`/`azblob` with `js` crypto).

## Migrating from 0.0.3

Upgrade the app's Native Shell CLI and host to 0.12 before using `nsh-opendal` 0.0.4. This release depends on `nsh-core = "0.12"`; 0.0.3 requires `nsh-core ^0.11` and cannot share types with a 0.12 host.

Cargo treats `0.0.x` versions as incompatible, so `^0.0.3` only accepts `0.0.3` and `nsh update` will not select `0.0.4`. Update the requirement explicitly:

```sh
nsh add nsh-opendal@0.0.4
```

`nsh add` keeps the features already listed for `nsh-opendal`. Alternatively, change the requirement in `nsh.json` to `^0.0.4` and run `nsh update nsh-opendal`. For an app with its own Rust crate, `nsh add` also updates that crate's `Cargo.toml`; a standalone host should update `nsh-opendal = "0.0.4"` and its direct `nsh-core`/`nsh-base` requirements to `^0.12`.

TSX and `nsh-opendal` Rust APIs are unchanged from 0.0.3. The `nsh-api/` TypeScript declarations and the API introduction versions in `nsh-api/since.txt` are unchanged. The binding still targets Apache OpenDAL 0.60. NSH 0.12 itself has separate breaking changes; follow its upgrade guide for the rest of the app.

NSH 0.12 updated `quickjs-jit-stdlib` to `rsa 0.10.0`, so `gcs`, `gdrive`, and `azblob` can now be enabled together with NSH's default `js` crypto feature. On NSH 0.11 those features conflicted.

## Migrating from 0.0.2

- **TSX**: `removeAll(path)` is removed; use `delete(path, { recursive: true })`. Existing `delete(path)`, `stat(path)`, `copy(from, to)`, and `presignRead(path, expiresSecs)` calls keep working; the new options argument is optional. `deleteMany(paths)`, conditional options, presign response overrides, `signal` cancellation, listing metadata, expanded `Stat`/`WriteOptions` fields, and multipart tuning are new in 0.0.3.
- **Rust**: `Storage::remove_all` is removed; use `Storage::delete(path, Some(DeleteOptions { recursive: Some(true), ..Default::default() }))`. `Storage::{delete, stat, copy, presign_read}` now take an explicit trailing `Option<...>` options argument; pass `None` for the previous behavior, or use the re-exported `opendal::Operator` directly. `Storage::delete_many(paths)` is new. Expanded `Entry`/`Stat`/`WriteOptions` fields require updating struct literals and exhaustive patterns (`..` / `..Default::default()`).
- **Recursive delete limits**: do not use `delete(path, { recursive: true, ifMatch })` or a version as a guard for children. Simulated recursion checks conditions per matched item and can partially delete; native recursive backends such as WebDAV can send one conditional DELETE for the collection, so a matching collection ETag does not prevent deletion of modified children. WebDAV collection DELETE is always `Depth: infinity`, so even non-recursive collection paths and `deleteMany` collection entries remove members. Use trailing `/`, and delete individual objects with conditions when each child needs protection.
- **Errors**: `ConditionNotMatch` now uses `ERR_CONDITION_NOT_MATCH`; `EAGAIN` means rate limiting. `kind` and `temporary` are independent OpenDAL fields; `temporary` can be true for `ConditionNotMatch` on services such as TOS. Re-evaluate state instead of retrying a failed precondition unchanged; see [Error codes](#error-codes).

## License

Apache-2.0, as NSH and Apache OpenDAL.
