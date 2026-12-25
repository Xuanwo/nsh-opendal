//! Service layers preserving cloud backend identity and capabilities without
//! reopening host credential discovery.

use std::fmt;
use std::sync::Arc;

use opendal::OperationContext;
#[cfg(feature = "azblob")]
use opendal::raw::PresignOperation;
use opendal::raw::{
    Layer, OpCompose, OpCopy, OpCreateDir, OpList, OpPresign, OpRead, OpRename, OpRestore, OpStat,
    OpWrite, RpCreateDir, RpPresign, RpRename, RpRestore, RpStat, Service, ServiceInfo, Servicer,
    oio,
};
use opendal::{Capability, Hints, Result};

#[cfg(feature = "azblob")]
use super::azure::UserDelegationEngine;

#[derive(Clone, Debug)]
pub(super) enum CloudServiceMode {
    #[cfg(feature = "r2")]
    R2,
    #[cfg(feature = "azblob")]
    AzblobUserDelegation(Arc<UserDelegationEngine>),
}

#[derive(Clone)]
pub(super) struct CloudServiceLayer {
    mode: CloudServiceMode,
}

impl fmt::Debug for CloudServiceLayer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CloudServiceLayer")
            .field("mode", &self.mode)
            .finish()
    }
}

impl CloudServiceLayer {
    #[cfg(feature = "r2")]
    pub(super) fn r2() -> Self {
        Self {
            mode: CloudServiceMode::R2,
        }
    }

    #[cfg(feature = "azblob")]
    pub(super) fn azblob_user_delegation(engine: UserDelegationEngine) -> Self {
        Self {
            mode: CloudServiceMode::AzblobUserDelegation(Arc::new(engine)),
        }
    }
}

impl Layer for CloudServiceLayer {
    fn apply_service(&self, srv: Servicer) -> Servicer {
        Arc::new(CloudService {
            inner: srv,
            mode: self.mode.clone(),
        })
    }
}

struct CloudService {
    inner: Servicer,
    mode: CloudServiceMode,
}

impl fmt::Debug for CloudService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CloudService")
            .field("mode", &self.mode)
            .finish_non_exhaustive()
    }
}

impl Service for CloudService {
    type Reader = oio::Reader;
    type Writer = oio::Writer;
    type Lister = oio::Lister;
    type Deleter = oio::Deleter;
    type Copier = oio::Copier;
    type Composer = oio::Composer;

    fn info(&self) -> ServiceInfo {
        let info = self.inner.info();
        match &self.mode {
            #[cfg(feature = "r2")]
            CloudServiceMode::R2 => ServiceInfo::new("r2", info.root(), info.name()),
            #[cfg(feature = "azblob")]
            CloudServiceMode::AzblobUserDelegation(_) => info,
        }
    }

    fn capability(&self) -> Capability {
        match &self.mode {
            #[cfg(feature = "r2")]
            CloudServiceMode::R2 => self.inner.capability().with_write_with_checksum(false),
            #[cfg(feature = "azblob")]
            CloudServiceMode::AzblobUserDelegation(_) => {
                self.inner.capability().with_presign_read(true)
            }
        }
    }

    fn hints(&self) -> Hints {
        self.inner.hints()
    }

    async fn create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpCreateDir,
    ) -> Result<RpCreateDir> {
        self.inner.create_dir(ctx, path, args).await
    }

    async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
        self.inner.stat(ctx, path, args).await
    }

    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        self.inner.read(ctx, path, args)
    }

    fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        self.inner.write(ctx, path, args)
    }

    fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
        self.inner.delete(ctx)
    }

    fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        self.inner.list(ctx, path, args)
    }

    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> Result<Self::Copier> {
        self.inner.copy(ctx, from, to, args)
    }

    fn compose(&self, ctx: &OperationContext, to: &str, args: OpCompose) -> Result<Self::Composer> {
        self.inner.compose(ctx, to, args)
    }

    async fn rename(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpRename,
    ) -> Result<RpRename> {
        self.inner.rename(ctx, from, to, args).await
    }

    async fn restore(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpRestore,
    ) -> Result<RpRestore> {
        self.inner.restore(ctx, path, args).await
    }

    async fn presign(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpPresign,
    ) -> Result<RpPresign> {
        #[cfg(feature = "azblob")]
        if let CloudServiceMode::AzblobUserDelegation(engine) = &self.mode
            && let PresignOperation::Read(range, read) = args.operation()
        {
            let expire = args.expire();
            return engine.presign_read(ctx, path, range, read, expire).await;
        }
        let _ = ctx;
        self.inner.presign(ctx, path, args).await
    }
}
