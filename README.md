# nsh-opendal

[![crates.io](https://img.shields.io/crates/v/nsh-opendal.svg)](https://crates.io/crates/nsh-opendal)
[![docs.rs](https://docs.rs/nsh-opendal/badge.svg)](https://docs.rs/nsh-opendal)

Unified cloud and object storage for [Native Shell (NSH)](https://github.com/longbridge/nsh) apps, powered by [Apache OpenDAL](https://opendal.apache.org).

Read, write, stream, list, and presign objects across S3, Cloudflare R2, Aliyun OSS, GCS, Azure Blob, WebDAV, HTTP, Google Drive, Dropbox, OneDrive, GitHub, local filesystem, and in-memory storage — with one API across TSX and Rust.

It is an [nshm](https://longbridge.github.io/nsh/docs/nshm), so a TSX app needs no Rust code of its own.

`nsh-opendal` 0.0.2 targets NSH 0.11 and Apache OpenDAL 0.60.

## Features

Only the services you enable are compiled into your app:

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
| `fs` | no | Local filesystem (`"fs"`) |
| `updater` | no | `nsh_opendal::updater::UpdaterRouter` for private OTA / extension updates via `nsh/updater` |

## Install

```sh
nsh add nsh-opendal --features s3
```

Or directly from GitHub:

```sh
nsh add github:native-shell/nsh-opendal --features s3
```

Enable multiple backends as needed, for example `--features s3,r2,webdav`.

## Use from TSX

```tsx
import { OpenDAL } from "nsh-opendal";

// Inspect services compiled into this build.
console.log(OpenDAL.availableServices());

// Open a storage operator directly (config keys match OpenDAL's service config):
const storage = OpenDAL.open("s3", {
  bucket: "my-bucket",
  region: "us-east-1",
  endpoint: "https://s3.us-east-1.amazonaws.com",
  access_key_id: "...",
  secret_access_key: "...",
});

// Read, write, stat, and list:
await storage.writeText("notes/hello.txt", "Hello from NSH + OpenDAL!");
const text = await storage.readText("notes/hello.txt");
const slice = await storage.read("notes/hello.txt", { offset: 0, length: 5 });
const info = await storage.stat("notes/hello.txt");
const entries = await storage.list("notes/", { recursive: true });

// Check backend capabilities at runtime:
const caps = storage.capabilities();
if (caps.copy) {
  await storage.copy("notes/hello.txt", "notes/hello-copy.txt");
}

// Stream large objects in chunks:
const writer = await storage.openWriter("logs/session.log");
await writer.writeText("line 1\n");
await writer.writeText("line 2\n");
await writer.close();

const reader = await storage.openReader("logs/session.log");
for (;;) {
  const chunk = await reader.next();
  if (chunk === null) break;
  // chunk is a Uint8Array
}
await reader.close();

// Display private images without exposing credentials to <Image>:
// Option A: presigned URL
const signed = await storage.presignRead("avatars/alice.png", 300);
// <Image src={signed.url} />

// Option B: read bytes into a Blob URL
const bytes = await storage.read("avatars/alice.png");
const url = URL.createObjectURL(new Blob([bytes], { type: "image/png" }));
// <Image src={url} /> — call URL.revokeObjectURL(url) on cleanup

storage.dispose();
```

### Host-managed named storages

To keep cloud credentials or custom OpenDAL layers (retry, timeout, logging, caching) in Rust, construct an `opendal::Operator` in Rust and register it by name:

```rust
use nsh_opendal::{opendal, register_named};

let op = opendal::Operator::via_iter("s3", [
    ("bucket", "my-bucket"),
    ("region", "us-east-1"),
])?;
register_named("uploads", op);
```

Then open it from TSX without passing credentials:

```tsx
import { OpenDAL } from "nsh-opendal";

const uploads = OpenDAL.named("uploads");
const data = await uploads.read("reports/q4.pdf");
```

In a process running multiple NSH engines, inject a per-engine `NamedOperators` scope via `EngineConfig::context`:

```rust
use nsh_core::element::EngineContext;
use nsh_opendal::NamedOperators;

let named = NamedOperators::new();
named.register("uploads", op);
let context = EngineContext::default().with(named);
```

When an engine has a scoped `NamedOperators`, `OpenDAL.named` reads only from that scope and does not fall back to the process-wide table.

## Use from Rust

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

## Private OTA and extension updates (`updater` feature)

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

NSH's updater requires `https:` URLs in `nsh.json` and manifests; `UpdaterRouter` matches only explicitly registered origins and prefixes, percent-decodes each path segment once, rejects traversal segments (`..`), supports range resume and `If-Match`, and maps permanent 403/404 errors to exact `"HTTP 403"` / `"HTTP 404"` strings so NSH's updater does not retry them.

## Error codes

OpenDAL failures reject with an `Error` carrying Node/NSH-style `code`, `syscall`, and `path` fields:

| Code | Meaning |
|---|---|
| `ENOENT` | Object or named operator not found |
| `EACCES` | Permission denied by storage backend |
| `EEXIST` | Target already exists (for example `ifNotExists: true`) |
| `EISDIR` / `ENOTDIR` | Entry type mismatch |
| `ENOTSUP` | Operation not supported by the selected backend |
| `EINVAL` | Invalid configuration, same-file operation, or closed writer |
| `EAGAIN` | Precondition failed (`If-Match`) or rate limited |
| `EILSEQ` | Invalid UTF-8 in `readText` |
| `ERR_OUT_OF_RANGE` | Invalid range, zero `limit`, or zero `expiresSecs` |
| `ERR_FEATURE_UNAVAILABLE_ON_PLATFORM` | Requested scheme was not enabled at compile time |
| `EIO` | Other backend or transport error |

## Good to know

- **Thin binding by design.** `OpenDAL.open(scheme, config)` delegates directly to `opendal::Operator::via_iter` and uses OpenDAL's built-in `reqwest` HTTP transport. There are no hardcoded read/list/in-flight byte limits and no binding-level network, filesystem, or credential interception. If your app needs custom layers, timeouts, or host-managed credentials, construct the `Operator` in Rust and expose it through `register_named` or `NamedOperators`.
- **Range reads.** An explicit `length` in `read` / `readText` / `openReader` returns up to `length` bytes and stops cleanly at EOF rather than failing on shorter objects; `length: 0` returns empty bytes.
- **Streaming reader and writer lifecycle.** `StorageReader.next()` rejects overlapping calls immediately with a `TypeError`. On `StorageWriter`, a failed or cancelled `close()` keeps the writer available for `abort()` while blocking further writes and closes until `abort()` succeeds; dropping an unclosed writer starts a best-effort background `abort()` when opened on a Tokio runtime.
- **Feature compatibility with NSH JS crypto.** `s3`, `r2`, and `oss` enable only `reqsign`'s default HMAC signer so they resolve cleanly alongside `nsh-engine`'s default `js` feature. `gcs`, `gdrive`, and `azblob` enable `opendal/reqsign-rustcrypto`, which currently requires `rsa 0.10.0` (conflicting with `nsh-js`'s `crypto` feature on `rsa 0.10.0-rc.19`).

## License

Apache-2.0, as NSH and Apache OpenDAL.
