//! Unified cloud and object storage for Native Shell (NSH) apps, powered by
//! [Apache OpenDAL](https://opendal.apache.org) (an nshm).
//!
//! `nsh-opendal` is a thin Apache OpenDAL binding for NSH 0.12 (targeting
//! OpenDAL 0.60) exposed to both TSX and Rust apps through NSH's
//! `#[native_module]` and `#[class]` machinery:
//!
//! - **From TSX**: `import { OpenDAL } from "nsh-opendal"` to open any
//!   enabled storage service (`memory`, `s3`, `r2`, `oss`, `gcs`, `azblob`,
//!   `webdav`, `http`, `gdrive`, `dropbox`, `onedrive`, `github`, `fs`) via
//!   `OpenDAL.open(scheme, config)`, or open a host-registered storage by name
//!   via `OpenDAL.named(name)` so cloud credentials and custom OpenDAL layers
//!   stay in Rust.
//! - **From Rust**: reuse the re-exported [`opendal`] crate directly, wrap any
//!   [`opendal::Operator`] with [`Storage::from_operator`], register named
//!   operators globally with [`register_named`] or per-engine with
//!   [`NamedOperators`], or enable the `updater` feature to serve private NSH
//!   OTA and extension updates via [`updater::UpdaterRouter`].
//!
//! `OpenDAL.open` delegates directly to [`opendal::Operator::via_iter`] and
//! HTTP-backed features use OpenDAL's built-in `reqwest` HTTP transport, with
//! no hidden quotas or binding-level policy layers.

mod error;
mod service;
mod signal;
mod storage;
#[cfg(all(feature = "updater", not(target_arch = "wasm32")))]
pub mod updater;

use nsh_core::prelude::*;

pub use opendal;
pub use service::{
    NamedOperators, available_services, is_service_available, named_operator, register_named,
    unregister_named,
};
pub use storage::{
    CopyOptions, DeleteOptions, Entry, ListOptions, OpenDAL, PresignReadOptions, PresignedRequest,
    ReadOptions, Stat, StatOptions, Storage, StorageCapabilities, StorageLister, StorageReader,
    StorageWriter, WriteOptions,
};

/// Registers `nsh-opendal`'s module and classes for TSX apps.
#[native_module("nsh-opendal")]
fn native(registry: &mut Registry) {
    registry
        .module::<OpenDAL>()
        .class::<Storage>()
        .class::<StorageLister>()
        .class::<StorageReader>()
        .class::<StorageWriter>();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_ts_export_is_documented() {
        assert_eq!(registry().undocumented(), Vec::<String>::new());
    }

    #[test]
    fn available_services_matches_compiled_features() {
        let services = available_services();
        assert_eq!(
            services.iter().any(|s| s == "memory"),
            cfg!(feature = "memory")
        );
        assert_eq!(services.iter().any(|s| s == "s3"), cfg!(feature = "s3"));
        assert_eq!(
            services.iter().any(|s| s == "webdav"),
            cfg!(feature = "webdav")
        );
    }
}
