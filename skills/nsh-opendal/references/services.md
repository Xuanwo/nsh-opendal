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
| `fs` | `fs` | no | no | Local filesystem. |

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
