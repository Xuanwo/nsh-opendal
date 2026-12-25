# nsh-opendal

[![crates.io](https://img.shields.io/crates/v/nsh-opendal.svg)](https://crates.io/crates/nsh-opendal)

Unified cloud and object storage for [Native Shell (NSH)](https://github.com/longbridge/nsh) apps, powered by [Apache OpenDAL](https://opendal.apache.org).

Read, write, stream, list, and presign objects across S3, Cloudflare R2, Aliyun OSS, GCS, Azure Blob, WebDAV, HTTP, Google Drive, Dropbox, OneDrive, GitHub, in-memory storage, and more — with one API across TSX and Rust, and every outbound HTTP request checked against NSH's `capabilities.network`.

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
| `fs` | no | Local filesystem (`"fs"`, gated by `capabilities.fs`) |
| `updater` | no | `nsh_opendal::updater::UpdaterRouter` for private OTA / extension updates via `nsh/updater` |

## Install

```sh
nsh add nsh-opendal --features s3
```

Or directly from GitHub:

```sh
nsh add github:Xuanwo/nsh-opendal --features s3
```

If your app declares `"capabilities"` in `nsh.json`, grant the storage endpoints under `capabilities.network`:

```json
{
  "capabilities": {
    "network": {
      "hosts": ["s3.us-east-1.amazonaws.com", "*.r2.cloudflarestorage.com"]
    }
  }
}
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

### Host-managed named storages (recommended for credentials)

To avoid passing cloud credentials into JavaScript, construct the `opendal::Operator` in Rust and register it by name:

```rust
use nsh_opendal::{opendal, register_named};

let op = opendal::Operator::via_iter("s3", [
    ("bucket", "my-bucket"),
    ("region", "us-east-1"),
])?;
register_named("uploads", op);
```

Then open it from TSX without credentials:

```tsx
import { OpenDAL } from "nsh-opendal";

const uploads = OpenDAL.named("uploads");
const data = await uploads.read("reports/q4.pdf");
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

NSH's updater requires `https:` URLs in `nsh.json` and manifests; `UpdaterRouter` matches only explicitly registered origins and prefixes and rejects traversal segments (`..`).

## Good to know

- **Network capabilities are enforced per VM.** Every HTTP request and every redirect hop (up to 20 hops, refusing `https` to `http` downgrades and stripping `Authorization`/`Cookie`/`Proxy-Authorization` across origins) is checked against `capabilities.network`.
- **No implicit host credentials from JS.** When `OpenDAL.open("s3", ...)` or `OpenDAL.open("r2", ...)` is called from JS, `disable_config_load` and `disable_ec2_metadata` are enabled so JS cannot read host `~/.aws/credentials`, environment variables, or cloud IMDS endpoints.
- **Local `fs` security note.** `OpenDAL.open("fs", { root })` checks `root` against `capabilities.fs`, but OpenDAL's `services::Fs` performs lexical path confinement and follows symlinks on the host OS. Use NSH's built-in `fs/promises` when strict `cap-std` symlink confinement is required.
- **Android TLS note.** When packaging an Android release app that uses HTTP-backed OpenDAL services with `rustls-platform-verifier`, ensure the app keeps NSH's `websocket` feature enabled if your NSH version gates Android verifier JNI initialization behind it.
- **Ranges and read limits.** `read` / `readText` accept `{ offset, length }`. An explicit `length` returns up to that many bytes and returns fewer at EOF (empty bytes for `length: 0` or empty objects), while unbounded reads are capped at 64 MiB and reject larger objects with `ERR_FS_FILE_TOO_LARGE` while streaming; use `openReader` for larger objects. Reader chunks are at most 1 MiB, and overlapping `next()` calls reject with a `TypeError`.
- **Streaming writer lifecycle.** `openWriter` keeps operations sequential. A failed or cancelled `close()` / `abort()` keeps the writer available to retry or abort, and dropping an unclosed writer starts a best-effort background abort when it was opened on a Tokio runtime.
- **Resource limits.** `list` is capped at 10 000 entries. Concurrent operations and in-flight bytes are accounted in the VM's `Quotas`; byte quotas stay held for `read` / `readText` results and `openReader` chunks until JavaScript takes the result.

## License

Apache-2.0, as NSH and Apache OpenDAL.
