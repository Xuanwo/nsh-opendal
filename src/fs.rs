//! Local filesystem authorization, construction checks, and read-only
//! enforcement for `OpenDAL.open("fs", ...)`.

use std::collections::BTreeMap;
use std::fmt;
use std::path::Path;
use std::sync::Arc;

use nsh_core::element::{JsError, System};
use opendal::raw::{
    Layer, OpCompose, OpCopy, OpCreateDir, OpList, OpPresign, OpRead, OpRename, OpRestore, OpStat,
    OpWrite, Operation, PresignOperation, RpCreateDir, RpPresign, RpRename, RpRestore, RpStat,
    Service, ServiceInfo, Servicer, oio,
};
use opendal::{Capability, Error, ErrorKind, Hints, OperationContext};

/// Validates and normalizes an `fs` configuration from JS, authorizes `root`
/// against `capabilities.fs`, and returns whether the grant is read-only.
///
/// `atomic_write_dir` is rejected outright because `opendal-service-fs` creates
/// it with `create_dir_all` during construction and JS cannot supply a path
/// that is authorized independently of `root`. For a read-only grant, `root`
/// must already exist as a directory so construction never creates it.
pub(crate) fn validate_fs_root(
    cfg: &mut BTreeMap<String, String>,
    sys: &System,
) -> Result<bool, JsError> {
    let mut normalized = BTreeMap::new();
    for (key, value) in std::mem::take(cfg) {
        let key = key.to_ascii_lowercase();
        if key == "atomic_write_dir" {
            return Err(JsError::access_denied(
                "OpenDAL.open(\"fs\"): `atomic_write_dir` is not allowed",
                "fs",
                value,
            )
            .with("syscall", "open"));
        }
        normalized.insert(key, value);
    }
    *cfg = normalized;

    let Some(raw_root) = cfg.get("root").cloned() else {
        return Err(JsError::Type(
            "OpenDAL.open(\"fs\"): `root` option is required".into(),
        ));
    };
    let Some(data_dir) = sys.data_dir.as_deref() else {
        return Err(JsError::access_denied(
            "filesystem access requires a configured app data directory",
            "fs",
            &raw_root,
        ));
    };

    let path = Path::new(&raw_root);
    let resolved = sys
        .access
        .authorize_file_with_paths(path, data_dir, &sys.paths, false)
        .map_err(|refusal| JsError::access_denied(refusal.to_string(), "fs", &raw_root))?;
    let root = checked_root(&resolved, &raw_root)?;
    let read_only = sys
        .access
        .authorize_file_with_paths(path, data_dir, &sys.paths, true)
        .is_err();

    if read_only {
        let meta = std::fs::metadata(root).map_err(|err| {
            JsError::from(err)
                .with("syscall", "open")
                .with("path", raw_root.as_str())
        })?;
        if !meta.is_dir() {
            return Err(JsError::Error(format!(
                "OpenDAL.open(\"fs\"): read-only `root` `{raw_root}` is not a directory"
            ))
            .with_code("ENOTDIR")
            .with("syscall", "open")
            .with("path", raw_root.as_str()));
        }
    }

    cfg.insert("root".into(), root.to_owned());
    Ok(read_only)
}

fn checked_root<'a>(resolved: &'a Path, raw_root: &str) -> Result<&'a str, JsError> {
    resolved.to_str().ok_or_else(|| {
        JsError::Error("OpenDAL.open(\"fs\"): resolved `root` contains non-UTF-8 components".into())
            .with_code("EINVAL")
            .with("syscall", "open")
            .with("path", raw_root)
    })
}

/// Enforces a read-only filesystem grant for JS-opened fs operators.
///
/// This layer wraps the composed OpenDAL service stack used by `Storage` and
/// callers of the layered `Operator`: it narrows advertised capabilities and
/// rejects mutating operations before they reach the inner service. It does
/// not cover `Operator::base_service()`, which is OpenDAL's unlayered backend
/// for trusted host plumbing.
#[derive(Debug)]
pub(crate) struct ReadOnlyFsLayer;

impl Layer for ReadOnlyFsLayer {
    fn apply_service(&self, inner: Servicer) -> Servicer {
        Arc::new(ReadOnlyFsService { inner })
    }
}

struct ReadOnlyFsService {
    inner: Servicer,
}

impl fmt::Debug for ReadOnlyFsService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadOnlyFsService")
            .field("inner", &self.inner)
            .finish()
    }
}

fn denied(operation: Operation, path: Option<&str>) -> Error {
    let mut err = Error::new(
        ErrorKind::PermissionDenied,
        format!("fs grant is read-only: {operation} is not granted by capabilities.fs.write"),
    )
    .with_operation(operation)
    .with_context("service", "fs");
    if let Some(path) = path {
        err = err.with_context("path", path);
    }
    err
}

impl Service for ReadOnlyFsService {
    type Reader = oio::Reader;
    type Writer = oio::Writer;
    type Lister = oio::Lister;
    type Deleter = oio::Deleter;
    type Copier = oio::Copier;
    type Composer = oio::Composer;

    fn info(&self) -> ServiceInfo {
        self.inner.info()
    }

    fn capability(&self) -> Capability {
        self.inner
            .capability()
            .without_write()
            .without_delete()
            .without_copy()
            .without_compose()
            .without_restore()
            .without_rename()
            .with_create_dir(false)
            .with_presign_write(false)
            .with_presign_delete(false)
    }

    fn hints(&self) -> Hints {
        self.inner.hints()
    }

    async fn create_dir(
        &self,
        _ctx: &OperationContext,
        path: &str,
        _args: OpCreateDir,
    ) -> opendal::Result<RpCreateDir> {
        Err(denied(Operation::CreateDir, Some(path)))
    }

    async fn stat(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpStat,
    ) -> opendal::Result<RpStat> {
        self.inner.stat(ctx, path, args).await
    }

    fn read(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpRead,
    ) -> opendal::Result<Self::Reader> {
        self.inner.read(ctx, path, args)
    }

    fn write(
        &self,
        _ctx: &OperationContext,
        path: &str,
        _args: OpWrite,
    ) -> opendal::Result<Self::Writer> {
        Err(denied(Operation::Write, Some(path)))
    }

    fn delete(&self, _ctx: &OperationContext) -> opendal::Result<Self::Deleter> {
        Err(denied(Operation::Delete, None))
    }

    fn list(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpList,
    ) -> opendal::Result<Self::Lister> {
        self.inner.list(ctx, path, args)
    }

    fn copy(
        &self,
        _ctx: &OperationContext,
        _from: &str,
        to: &str,
        _args: OpCopy,
    ) -> opendal::Result<Self::Copier> {
        Err(denied(Operation::Copy, Some(to)))
    }

    fn compose(
        &self,
        _ctx: &OperationContext,
        to: &str,
        _args: OpCompose,
    ) -> opendal::Result<Self::Composer> {
        Err(denied(Operation::Compose, Some(to)))
    }

    async fn rename(
        &self,
        _ctx: &OperationContext,
        _from: &str,
        to: &str,
        _args: OpRename,
    ) -> opendal::Result<RpRename> {
        Err(denied(Operation::Rename, Some(to)))
    }

    async fn restore(
        &self,
        _ctx: &OperationContext,
        path: &str,
        _args: OpRestore,
    ) -> opendal::Result<RpRestore> {
        Err(denied(Operation::Restore, Some(path)))
    }

    async fn presign(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpPresign,
    ) -> opendal::Result<RpPresign> {
        match args.operation() {
            PresignOperation::Write(_) | PresignOperation::Delete(_) => {
                Err(denied(Operation::Presign, Some(path)))
            }
            _ => self.inner.presign(ctx, path, args).await,
        }
    }
}

#[cfg(all(test, feature = "memory"))]
mod tests {
    use std::time::Duration;

    use opendal::Operator;
    use opendal::raw::OpDelete;
    use opendal::services::Memory;

    use super::*;

    #[tokio::test]
    async fn read_only_layer_rejects_every_mutating_service_operation() {
        let op = Operator::new(Memory::default()).unwrap();
        let srv = ReadOnlyFsLayer.apply_service(op.service().clone());
        let cap = srv.capability();
        assert!(!cap.write());
        assert!(!cap.delete());
        assert!(!cap.copy());
        assert!(!cap.compose());
        assert!(!cap.rename());
        assert!(!cap.restore());
        assert!(!cap.create_dir());
        assert!(!cap.presign_write());
        assert!(!cap.presign_delete());
        assert!(cap.read());

        let ctx = OperationContext::default();
        let write = srv.write(&ctx, "file", OpWrite::new()).err().unwrap();
        assert_eq!(write.kind(), ErrorKind::PermissionDenied);
        assert_eq!(
            srv.create_dir(&ctx, "dir/", OpCreateDir::new())
                .await
                .err()
                .unwrap()
                .kind(),
            ErrorKind::PermissionDenied
        );
        assert_eq!(
            srv.delete(&ctx).err().unwrap().kind(),
            ErrorKind::PermissionDenied
        );
        assert_eq!(
            srv.copy(&ctx, "from", "to", OpCopy::new())
                .err()
                .unwrap()
                .kind(),
            ErrorKind::PermissionDenied
        );
        assert_eq!(
            srv.compose(&ctx, "to", OpCompose::new())
                .err()
                .unwrap()
                .kind(),
            ErrorKind::PermissionDenied
        );
        assert_eq!(
            srv.rename(&ctx, "from", "to", OpRename::new())
                .await
                .err()
                .unwrap()
                .kind(),
            ErrorKind::PermissionDenied
        );
        assert_eq!(
            srv.restore(&ctx, "file", OpRestore::new())
                .await
                .err()
                .unwrap()
                .kind(),
            ErrorKind::PermissionDenied
        );
        for operation in [
            OpPresign::new(OpWrite::new(), Duration::from_secs(60)),
            OpPresign::new(OpDelete::new(), Duration::from_secs(60)),
        ] {
            assert_eq!(
                srv.presign(&ctx, "file", operation)
                    .await
                    .err()
                    .unwrap()
                    .kind(),
                ErrorKind::PermissionDenied
            );
        }
    }
}

#[cfg(all(test, unix))]
mod root_tests {
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;
    use std::path::{Path, PathBuf};

    use super::checked_root;

    #[test]
    fn checked_root_rejects_non_utf8_paths() {
        let path = PathBuf::from(OsString::from_vec(b"/tmp/host-\xff".to_vec()));
        let err = checked_root(&path, "${dataDir}").unwrap_err();
        assert_eq!(err.code(), Some("EINVAL"));
        assert_eq!(
            checked_root(Path::new("/tmp/host"), "${dataDir}").unwrap(),
            "/tmp/host"
        );
    }
}
