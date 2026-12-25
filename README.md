# nsh-opendal

[![crates.io](https://img.shields.io/crates/v/nsh-opendal.svg)](https://crates.io/crates/nsh-opendal)

Unified cloud and object storage for [Native Shell (NSH)](https://github.com/longbridge/nsh) apps, powered by [Apache OpenDAL](https://opendal.apache.org).

Read, write, stream, list, and presign objects across S3, Cloudflare R2, Aliyun OSS, GCS, Azure Blob, WebDAV, HTTP, Google Drive, Dropbox, OneDrive, GitHub, local filesystem, and in-memory storage — with one API across TSX and Rust.

It is an [nshm](https://nsh.dev/docs/nshm), so a TSX app needs no Rust code of its own.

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
nsh add github:Xuanwo/nsh-opendal --features s3
```

## Use from TSX

```tsx
import { OpenDAL } from "nsh-opendal";

// Check which services are compiled into this host.
console.log(OpenDAL.availableServices());

// Open a storage operator directly:
const storage = OpenDAL.open("s3", {
  bucket: "my-bucket",
  region: "us-east-1",
  endpoint: "https://s3.us-east-1.amazonaws.com",
  access_key_id: "...",
  secret_access_key: "...",
});

await storage.writeText("notes/hello.txt", "Hello from NSH + OpenDAL!");
const text = await storage.readText("notes/hello.txt");
const info = await storage.stat("notes/hello.txt");
const entries = await storage.list("notes/");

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

To keep cloud credentials or custom OpenDAL layers in Rust, construct an `opendal::Operator` in Rust and register it by name:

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

NSH's updater requires `https:` URLs in `nsh.json` and manifests; `UpdaterRouter` matches only explicitly registered origins and prefixes, percent-decodes each path segment once, rejects traversal segments (`..`), and maps permanent 403/404 errors to exact `"HTTP 403"` / `"HTTP 404"` strings so NSH's updater does not retry them.

## License

Apache-2.0, as NSH and Apache OpenDAL.
