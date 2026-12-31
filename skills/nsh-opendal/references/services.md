# Supported Services and Config Keys (OpenDAL 0.60)

All `OpenDAL.open(scheme, config)` calls forward `config` directly to `opendal::Operator::via_iter(scheme, config)`. Every value in `config` is a string (use `"true"` / `"false"` for boolean flags).

Only services whose Cargo feature is enabled in `nsh.json` or `Cargo.toml` are available. Call `OpenDAL.availableServices()` to inspect compiled services at runtime.

## Feature table

| Scheme | Cargo feature | Default | Presign | Notes |
|---|---|---|---|---|
| `memory` | `memory` | yes | no | In-memory backend for local state and tests (`copy` is `ENOTSUP`). |
| `s3` | `s3` | no | yes | AWS S3, MinIO, RustFS, Ceph RGW, Wasabi, Backblaze B2 S3, etc. |
| `r2` | `r2` | no | yes | Cloudflare R2 preset (`region` is automatically `"auto"`). |
| `oss` | `oss` | no | yes | Aliyun OSS. |
| `gcs` | `gcs` | no | yes | Google Cloud Storage. Uses `reqsign-rustcrypto` (`rsa 0.10.0`). |
| `azblob` | `azblob` | no | yes | Azure Blob Storage. Uses `reqsign-rustcrypto` (`rsa 0.10.0`). |
| `webdav` | `webdav` | no | no | WebDAV (Nextcloud, Synology, self-hosted DAV). |
| `http` | `http` | no | read only | Read-only HTTP file server. `presignRead` works only without `username` / `password` / `token`. |
| `gdrive` | `gdrive` | no | no | Google Drive. Uses `reqsign-rustcrypto` (`rsa 0.10.0`). |
| `dropbox` | `dropbox` | no | no | Dropbox. |
| `onedrive` | `onedrive` | no | no | Microsoft OneDrive. |
| `github` | `github` | no | no | GitHub repository contents. |
| `fs` | `fs` | no | no | Local filesystem (native targets only; does not compile for Web / `wasm32`). |

## Option and capability notes

Unsupported conditional, version, or recursive delete/copy/stat options reject with `ENOTSUP`; OpenDAL never silently drops them. The crate enables OpenDAL's standard simulation layer for capabilities derived from primitives (for example recursive delete on services with native list and delete), so simulated behavior only appears when the underlying service has the required operations and conditional options still follow the backend's real capabilities.

Presign response overrides are forwarded to OpenDAL's `presign_read_with`, and each signing service applies only the query parameters it implements in OpenDAL 0.60:

| Scheme | `overrideContentType` | `overrideContentDisposition` | `overrideCacheControl` |
|---|---|---|---|
| `s3`, `r2` | yes | yes | yes |
| `gcs` | yes | yes | yes |
| `oss` | no | yes | yes |
| `azblob` | no | yes¹ | no |
| `http` (unauthenticated) | no | no | no |

¹ Azblob user-delegation credentials reject `overrideContentDisposition` with `ENOTSUP` in OpenDAL 0.60 because delegation signing accepts no query options.

Conditional options exposed by this binding in the same OpenDAL 0.60 release vary by service:

| Scheme | Delete options | Copy options | Stat options |
|---|---|---|---|
| `memory` | `recursive` | none (`copy` unsupported) | none |
| `fs` | `recursive` | plain copy only (no conditions) | none |
| `s3`, `r2` | `version` (not S3 Express), `ifMatch` | `ifNotExists`, `ifMatch` | `version` (not S3 Express), `ifMatch`, `ifNoneMatch` |
| `gcs` | `version` | version conditions only (`ifNotExists`/`ifMatch`/`ifNoneMatch` reject) | `version`, `ifMatch`, `ifNoneMatch` |
| `oss` | `version` | plain copy only (no conditions) | `version`, `ifMatch`, `ifNoneMatch` |
| `azblob` | `ifMatch` | `ifNotExists`, `ifMatch`, `ifNoneMatch` | `ifMatch`, `ifNoneMatch` |

Recursive delete (`delete(path, { recursive: true })`) is native on `memory`, `fs`, `webdav`, and `gdrive`; the crate's standard OpenDAL simulation layer also derives it from native recursive list plus delete on `s3`, `r2`, `gcs`, `oss`, and `azblob`. Other schemes may expose a different subset; treat `ENOTSUP` from a requested option as the backend capability answer, and use `deleteMany(paths)` for batch deletion where the backend supports it.

Use a trailing `/` for recursive directory prefixes. Without it, prefix-based services such as `memory` also match sibling prefixes (`"a"` matches `"ab/"`). Recursive deletion is not transactional, and conditions with `recursive` are not a portable guard for descendants: when OpenDAL simulates recursion it forwards the same conditions to each matched item sequentially (so a later failure can leave earlier deletions applied); when the backend implements recursive delete natively, OpenDAL forwards the request directly to the service. For example, WebDAV advertises both `delete_with_recursive` and `delete_with_if_match`, and sends one conditional `DELETE` on the collection with the collection ETag, so a matching collection ETag does not protect modified children from deletion. On WebDAV, DELETE on a collection is always `Depth: infinity`, so non-recursive `delete("dir/")` and collection paths passed to `deleteMany` also remove the collection's members. Delete individual objects with conditions when each child must be checked. `deleteMany(paths)` accepts no per-item conditions or options and is not atomic: an error can leave earlier paths deleted or part of a backend batch applied, with no rollback.

Because `auto-simulate` is enabled, backends without native directory stat (`!hints.dir_stat`) synthesize unconditional `stat("dir/")` via a one-entry listing, and `exists("dir/")` follows that result. A non-empty prefix can therefore report as a directory and incur an extra listing request; conditional/versioned stat is not simulated and is rejected with `ENOTSUP` when the backend lacks that capability.

Cancellation via `copy`/`stat` `AbortSignal` is cooperative: dropping the pending future cannot stop already-started blocking `fs` copy work (which may finish writing the destination) or an accepted remote request/multipart copy/upload (which may complete or leave remote multipart state without abort/rollback). `StorageWriter` multipart uploads use `abort()`, and `stat` only stops waiting.

## Common service configs

### AWS S3 (`s3`)

```ts
OpenDAL.open("s3", {
  bucket: "my-bucket",
  region: "us-east-1",
  endpoint: "https://s3.us-east-1.amazonaws.com",
  access_key_id: "...",
  secret_access_key: "...",
  // Optional:
  // root: "/prefix",
  // session_token: "...",
  // skip_signature: "true", // public buckets: send unsigned requests
  // disable_config_load: "true",
  // disable_ec2_metadata: "true",
});
```

### MinIO / self-hosted S3-compatible (`s3`)

Self-hosted S3 endpoints usually require path-style addressing (`enable_virtual_host_style: "false"`, which is the default in OpenDAL S3) and an explicit `region` (for example `"us-east-1"`):

```ts
OpenDAL.open("s3", {
  bucket: "my-bucket",
  region: "us-east-1",
  endpoint: "http://127.0.0.1:9000",
  access_key_id: "minioadmin",
  secret_access_key: "minioadmin",
  enable_virtual_host_style: "false",
});
```

For virtual-host-only endpoints (such as some S3-compatible clouds), set `enable_virtual_host_style: "true"`.

### Cloudflare R2 (`r2`)

Use the `r2` preset with either `account_id` (optionally with `jurisdiction`: `"eu"`, `"fedramp"`, or `"us"`) or an explicit `endpoint` — do not set both:

```ts
OpenDAL.open("r2", {
  bucket: "my-bucket",
  account_id: "<cloudflare-account-id>",
  access_key_id: "...",
  secret_access_key: "...",
  // Optional:
  // root: "/prefix",
  // jurisdiction: "eu",
  // session_token: "...",
  // disable_config_load: "true",
});
```

Note: `r2` uses OpenDAL's `R2Config` (`deny_unknown_fields`). Do not pass S3-only keys such as `disable_ec2_metadata` or `region` to `"r2"`.

### Aliyun OSS (`oss`)

```ts
OpenDAL.open("oss", {
  bucket: "my-bucket",
  endpoint: "https://oss-cn-hangzhou.aliyuncs.com",
  access_key_id: "...",
  access_key_secret: "...", // Note: `access_key_secret`, not `secret_access_key`
  // Optional:
  // root: "/prefix",
  // security_token: "...",
  // addressing_style: "virtual", // or "path" / "cname"
  // disable_config_load: "true",
});
```

### Google Cloud Storage (`gcs`)

```ts
OpenDAL.open("gcs", {
  bucket: "my-bucket",
  // Supply one of:
  credential: "<base64-encoded-service-account-json>",
  // credential_path: "/path/to/key.json",
  // token: "<oauth-access-token>",
  // skip_signature: "true", // public buckets: send unsigned requests
  // Optional: root, endpoint, predefined_acl, disable_vm_metadata, disable_config_load
});
```

### Azure Blob Storage (`azblob`)

```ts
OpenDAL.open("azblob", {
  container: "my-container",
  endpoint: "https://<account>.blob.core.windows.net",
  account_name: "<account>",
  account_key: "...", // or `sas_token`, or `tenant_id` + `client_id` + `client_secret`
  // Optional: root, skip_signature
});
```

### WebDAV (`webdav`)

```ts
OpenDAL.open("webdav", {
  endpoint: "https://dav.example.com/remote.php/dav/files/alice",
  username: "alice",
  password: "...", // or `token` for bearer auth
  // Optional: root, disable_copy, disable_create_dir
});
```

### HTTP (`http`, read-only)

```ts
OpenDAL.open("http", {
  endpoint: "https://files.example.com",
  // Optional: root, username, password, token
});
```

### Local filesystem (`fs`)

```ts
OpenDAL.open("fs", {
  root: "/path/to/dir",
  // Optional: atomic_write_dir, direct_io
});
```

### Cloud drives & GitHub (`gdrive`, `dropbox`, `onedrive`, `github`)

- **`gdrive`**: `access_token` (or `refresh_token` + `client_id` + `client_secret`, or `credential` / `credential_path`), optional `root`, `drive_id`, `scope`.
- **`dropbox`**: `access_token` (or `refresh_token` + `client_id` + `client_secret`), optional `root`.
- **`onedrive`**: `access_token` (or `refresh_token` + `client_id` + `client_secret`), optional `root`, `enable_versioning`.
- **`github`**: `owner`, `repo`, `token`, optional `root`.
