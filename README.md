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

`register_named` and `NamedOperators::register` use the built-in per-VM NSH HTTP client by default (shared connection pool, manual redirects, and per-hop `capabilities.network` checks); any HTTP transport on the operator's base context is ignored. For a trusted host-configured single-hop transport, such as a custom proxy or mTLS setup, opt in per registration:

```rust
use nsh_opendal::{NamedTransport, register_named_with};

register_named_with("private", op, NamedTransport::HostSingleHop);
// Or on an engine scope:
// named.register_with("private", op, NamedTransport::HostSingleHop);
```

`HostSingleHop` preserves the operator's base HTTP transport and wraps it with per-VM checks before every request and redirect hop. The host transport must return `3xx` redirect responses unchanged instead of following them internally and must not use OpenDAL's `HttpRedirect` extension. NSH refuses an `HttpRedirect` response, but that check happens after the host transport has already fetched it, so only opt in with a transport trusted to honor the single-hop contract.

When `nsh-opendal` is built without the `http-client` feature, JS `OpenDAL.named` resolves a denying HTTP transport even if the host application enables OpenDAL HTTP services through Cargo feature unification. Local services remain usable, and the Rust host's stored operator keeps its own transport for direct Rust use.

In a process running multiple NSH engines, inject a `NamedOperators` scope per engine through the engine context instead of relying on the process-wide table:

```rust
use nsh_core::element::EngineContext;
use nsh_opendal::NamedOperators;

let named = NamedOperators::new();
named.register("uploads", op);
let context = EngineContext::default().with(named);
// Pass `context` via EngineConfig::context for that engine.
```

When an engine has a scoped `NamedOperators`, `OpenDAL.named` reads only that scope and never falls back to `register_named`'s process-wide table. Engines without a scope keep using the process-wide table.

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

- **Network capabilities are enforced per VM.** Every HTTP request and every redirect hop (up to 20 hops) is checked against `capabilities.network`. Redirects refuse `https` to `http` downgrades, strip all sensitive headers and `Host` across origins while preserving header sensitivity, and strip entity headers when `POST` or `303` redirects downgrade to `GET`. Cross-origin redirects also strip standard cloud credential headers even when upstream left them unmarked (such as `x-oss-security-token` and similar security tokens). Network denials and host `RefuseConnections` failures surface as typed NSH errors (`ERR_ACCESS_DENIED` with `permission: "network"` and `resource`, or the host's `JsError`) for ordinary storage requests and for explicit credential exchanges whose upstream helper preserves the transport error source (verified for Azure client-secret/user-delegation exchanges and OSS STS `role_arn`). The upstream S3 STS `AssumeRole` helper currently discards that source, so VM-denied S3 `role_arn` exchanges fail closed as generic `EIO` signing errors instead of typed network denials; the `RefuseConnections` callback receives the redacted diagnostic URL so echoed targets do not leak signing query credentials. Built-in transports (JS `open` and default named registrations) share one `reqwest::Client` connection pool across VMs (each hop still checks its own VM's policy; dedicated timeout clients are the exception), with per-hop defaults of 30-second connect and 60-second idle read timeouts and no total deadline. A configured total timeout applies per hop request through that hop's response body, not across redirects or streaming; timeouts for `HostSingleHop` transports belong to the host transport.
- **Named HTTP transport is explicit.** Default `register_named` and engine-scoped `register` ignore any HTTP transport on the operator's base context and attach the built-in per-VM NSH client with manual redirects and per-hop checks. Only a registration explicitly opting into `NamedTransport::HostSingleHop` preserves and wraps a trusted host-configured transport (proxy, mTLS, or custom). That host transport must return `3xx` redirect responses unchanged instead of following them internally; NSH authorizes, strips credentials, and replays each hop through it. If a host transport follows a redirect internally and returns OpenDAL's `HttpRedirect` extension, the wrapper refuses the response, but this fail-closed check cannot undo network I/O already performed, so auto-following transports must not be opted in.
- **No implicit host credentials from JS.** `OpenDAL.open(...)` for cloud services (`s3`, `r2`, `oss`, `gcs`, `azblob`, `gdrive`) uses typed OpenDAL builders with only explicit inline credentials or anonymous access. It never reads host environment variables, local credential files, cloud metadata endpoints, or external CLI tools. Host-managed authentication options that rely on host state — such as S3 profiles or container credentials, OSS OIDC token files, and file-based Google credential paths — are rejected. Explicit static keys with S3/OSS `role_arn` remain supported using only those keys as the base credential. Inline Google `credential` JSON is restricted to `service_account`, `authorized_user`, and `impersonated_service_account`; `external_account` is rejected. Configure the credentials explicitly inline, or construct the operator in Rust and open it with `OpenDAL.named(...)` so credentials stay out of JavaScript.
- **Explicit S3 signing region.** `OpenDAL.open("s3", ...)` requires an explicit `region` (or `default_region`) option; it does not read `AWS_REGION` or `AWS_DEFAULT_REGION`.
- **R2 endpoint compatibility limits.** R2 uses the isolated S3 builder to keep explicit inline credentials redacted and block host credential discovery. Endpoints whose native R2 resolution cannot be preserved exactly through that builder are rejected with `EINVAL` instead of being silently rerouted: the bare `https://s3.amazonaws.com` endpoint (which S3 rewrites to a region endpoint), endpoints with repeated trailing slashes or non-canonical paths, and bucket names requiring URL path escaping.
- **Local `fs` security note.** `OpenDAL.open("fs", { root })` checks `root` against `capabilities.fs`, rejects `atomic_write_dir`, and enforces read-only grants for JS mutating operations; a read-only `root` must already exist. OpenDAL's `services::Fs` performs lexical path confinement and follows symlinks on the host OS. Use NSH's built-in `fs/promises` when strict `cap-std` symlink confinement is required.
- **Android TLS note.** When packaging an Android release app that uses HTTP-backed OpenDAL services with `rustls-platform-verifier`, ensure the app keeps NSH's `websocket` feature enabled if your NSH version gates Android verifier JNI initialization behind it.
- **Ranges and read limits.** `read` / `readText` accept `{ offset, length }`. An explicit `length` returns up to that many bytes and returns fewer at EOF (empty bytes for `length: 0` or empty objects), while unbounded reads are capped at 64 MiB and reject larger objects with `ERR_FS_FILE_TOO_LARGE` while streaming; use `openReader` for larger objects. Each logical read uses one opened stream and does not reopen the path between chunks; consistency against concurrent in-place mutations depends on the backend stream (for example, memory and fs keep their opened object/file). `http` and `github` stream a full response and skip `offset` locally. `openReader` returns at most 1 MiB per `next()` (retaining a zero-copy cursor into the current backend buffer when more chunks are needed), and overlapping `next()` calls reject with a `TypeError`. A quota failure while fetching a chunk drops the stream and fails that reader rather than retaining an oversized buffer.
- **Streaming writer lifecycle.** `openWriter` keeps operations sequential. A failed or cancelled `close()` blocks further writes and closes until `abort()` succeeds; a failed or cancelled `abort()` can be retried. Dropping an unclosed writer starts a best-effort background abort when it was opened on a Tokio runtime.
- **Resource limits.** `list` is capped at 10 000 entries. Concurrent operations and in-flight bytes are accounted in the VM's `Quotas`; byte quotas stay held for `read` / `readText` results and `openReader` chunks until JavaScript takes the result.

## License

Apache-2.0, as NSH and Apache OpenDAL.
