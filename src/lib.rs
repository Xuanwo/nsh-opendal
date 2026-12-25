//! Unified cloud and object storage for Native Shell (NSH) apps, powered by
//! [Apache OpenDAL](https://opendal.apache.org) (an nshm).
//!
//! `nsh-opendal` exposes Apache OpenDAL to both TSX and Rust Native Shell apps
//! through NSH's `#[native_module]` and `#[class]` machinery:
//!
//! - **From TSX**: `import { OpenDAL, Storage } from "nsh-opendal"` to open
//!   any enabled storage service (`memory`, `s3`, `r2`, `oss`, `gcs`,
//!   `azblob`, `webdav`, `http`, `gdrive`, `dropbox`, `onedrive`, `github`,
//!   `fs`), or open a host-registered storage by name via `OpenDAL.named(...)`
//!   so cloud credentials never enter JavaScript.
//! - **From Rust**: construct any [`opendal::Operator`], wrap it with
//!   [`Storage::from_operator`], register named operators with
//!   [`register_named`] or per-engine [`NamedOperators`], or enable the
//!   `updater` feature to serve private NSH OTA and extension updates from
//!   OpenDAL via [`updater::UpdaterRouter`].
//!
//! All outbound HTTP requests issued by `OpenDAL.open(...)` or
//! `OpenDAL.named(...)` go through a per-VM HTTP transport that enforces NSH's
//! `capabilities.network` grants on every request and redirect hop. Named
//! operators use the built-in per-VM NSH HTTP client by default; registrations
//! that explicitly opt into `NamedTransport::HostSingleHop` preserve a trusted
//! host-configured single-hop transport and wrap it with those per-VM checks.

#[cfg(any(
    feature = "s3",
    feature = "r2",
    feature = "oss",
    feature = "gcs",
    feature = "azblob",
    feature = "gdrive"
))]
mod cloud;
mod error;
mod fs;
mod service;
mod storage;
#[cfg(feature = "http-client")]
pub mod transport;
#[cfg(feature = "updater")]
pub mod updater;

use nsh_core::prelude::*;

pub use opendal;
pub use service::{
    NamedOperators, NamedTransport, available_services, is_service_available, named_operator,
    register_named, register_named_with, unregister_named,
};
pub use storage::{
    DEFAULT_MAX_LIST_ENTRIES, DEFAULT_MAX_READ_BYTES, Entry, Holding, ListOptions, OpenDAL,
    PresignedRequest, ReadOptions, Stat, Storage, StorageCapabilities, StorageReader,
    StorageWriter, WriteOptions,
};

/// Registers `nsh-opendal`'s module and classes for TSX apps.
#[native_module("nsh-opendal")]
fn native(registry: &mut Registry) {
    registry
        .module::<OpenDAL>()
        .class::<Storage>()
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
