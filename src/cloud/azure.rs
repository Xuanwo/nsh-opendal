//! Azure Blob service-principal user-delegation presigning for JS-opened
//! client-secret operators.
//!
//! OpenDAL 0.60's Azblob backend only enables its native user-delegation
//! `presign_read` path when the builder itself owns the default credential
//! chain. JS opens use an explicit isolated provider chain instead, so this
//! layer implements the same capability using reqsign's public typed grant and
//! granter APIs with the current VM `OperationContext` transport.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use http::header::{
    HeaderName, HeaderValue, IF_MATCH, IF_MODIFIED_SINCE, IF_NONE_MATCH, IF_UNMODIFIED_SINCE, RANGE,
};
use opendal::raw::{
    HttpTransportCache, OpRead, Operation, PresignedRequest, RpPresign, ServiceOperation,
    build_absolute_path, new_request_build_error, new_request_sign_error, percent_encode_path,
    reqsign_context,
};
use opendal::reqsign_core::{
    Context, Granter, NoopCommandExecute, NoopEnv, NoopFileRead, SignRequest,
};
use opendal::services::AzblobConfig;
use opendal::services::reqsign_azure_storage::{
    ClientSecretCredentialProvider, Credential, RequestSigner, UserDelegationSasGrant,
    UserDelegationSasGranter, UserDelegationSasPermissions,
};
use opendal::{Buffer, BytesRange, Error, ErrorKind, OperationContext, Result};

use super::IsolatedProvider;

pub(super) struct ClientSecretSettings {
    pub(super) tenant_id: String,
    pub(super) client_id: String,
    pub(super) client_secret: String,
    pub(super) authority_host: String,
}

pub(super) struct UserDelegationEngine {
    account: String,
    container: String,
    root: String,
    endpoint: String,
    client_secret: ClientSecretSettings,
    sse_headers: Vec<(HeaderName, HeaderValue)>,
    sign_ctx: Context,
    request_signer: Arc<RequestSigner>,
    granters: HttpTransportCache<(Granter<Credential>, UserDelegationSasGranter)>,
}

impl fmt::Debug for UserDelegationEngine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AzblobUserDelegationEngine")
            .finish_non_exhaustive()
    }
}

impl UserDelegationEngine {
    pub(super) fn new(
        account: String,
        container: String,
        root: String,
        endpoint: String,
        client_secret: ClientSecretSettings,
        sse_headers: Vec<(HeaderName, HeaderValue)>,
    ) -> Self {
        let sign_ctx = reqsign_context()
            .with_env(NoopEnv)
            .with_file_read(NoopFileRead)
            .with_command_execute(NoopCommandExecute);
        let request_signer = Arc::new(RequestSigner::new().with_service_sas_permissions("racwd"));
        Self {
            account,
            container,
            root,
            endpoint,
            client_secret,
            sse_headers,
            sign_ctx,
            request_signer,
            granters: HttpTransportCache::new(),
        }
    }

    fn build_get_blob_request(
        &self,
        path: &str,
        range: &BytesRange,
        read: &OpRead,
    ) -> Result<http::Request<Buffer>> {
        let mut url = format!(
            "{}/{}/{}",
            self.endpoint,
            self.container,
            percent_encode_path(&build_absolute_path(&self.root, path))
        );
        if let Some(override_content_disposition) = read.override_content_disposition() {
            url.push_str(&format!(
                "?rscd={}",
                percent_encode_path(override_content_disposition)
            ));
        }

        let mut req = http::Request::get(&url);
        for (name, value) in &self.sse_headers {
            req = req.header(name.clone(), value.clone());
        }
        if !range.is_full() {
            req = req.header(RANGE, range.to_header());
        }
        if let Some(if_none_match) = read.if_none_match() {
            req = req.header(IF_NONE_MATCH, if_none_match);
        }
        if let Some(if_match) = read.if_match() {
            req = req.header(IF_MATCH, if_match);
        }
        if let Some(if_modified_since) = read.if_modified_since() {
            req = req.header(IF_MODIFIED_SINCE, if_modified_since.format_http_date());
        }
        if let Some(if_unmodified_since) = read.if_unmodified_since() {
            req = req.header(IF_UNMODIFIED_SINCE, if_unmodified_since.format_http_date());
        }
        req.extension(Operation::Read)
            .extension(ServiceOperation("GetBlob"))
            .body(Buffer::new())
            .map_err(new_request_build_error)
    }

    pub(super) async fn presign_read(
        &self,
        ctx: &OperationContext,
        path: &str,
        range: &BytesRange,
        read: &OpRead,
        expire: Duration,
    ) -> Result<RpPresign> {
        let req = self.build_get_blob_request(path, range, read)?;
        // User-delegation signing does not support response query overrides.
        if req.uri().query().is_some() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "azblob user delegation presign does not support read query options",
            ));
        }

        let grant = UserDelegationSasGrant::for_blob(
            &self.container,
            build_absolute_path(&self.root, path),
            UserDelegationSasPermissions::READ,
        );
        let (granter, operation) = self
            .granters
            .get_or_init(ctx.http_transport(), |transport| {
                let operation = UserDelegationSasGranter::new(&self.account, grant.clone())
                    .with_trusted_endpoint(&self.endpoint);
                let provider = IsolatedProvider(
                    ClientSecretCredentialProvider::new()
                        .with_tenant_id(self.client_secret.tenant_id.clone())
                        .with_client_id(self.client_secret.client_id.clone())
                        .with_client_secret(self.client_secret.client_secret.clone())
                        .with_authority_host(self.client_secret.authority_host.clone()),
                );
                let granter = Granter::new(
                    self.sign_ctx.clone().with_http_send(transport),
                    provider,
                    operation.clone(),
                );
                (granter, operation)
            });
        let credential = granter
            .with_credential_granter(operation.with_grant(grant))
            .grant(Some(expire))
            .await
            .map_err(|err| new_request_sign_error(err.into()))?;

        let (mut parts, _body) = req.into_parts();
        self.request_signer
            .sign_request(&self.sign_ctx, &mut parts, Some(&credential), None)
            .await
            .map_err(|err| new_request_sign_error(err.into()))?;
        Ok(RpPresign::new(PresignedRequest::new(
            parts.method,
            parts.uri,
            parts.headers,
        )))
    }
}

pub(super) fn build_sse_headers(config: &AzblobConfig) -> Vec<(HeaderName, HeaderValue)> {
    let mut headers = Vec::new();
    for (name, value) in [
        ("x-ms-encryption-key", config.encryption_key.as_deref()),
        (
            "x-ms-encryption-key-sha256",
            config.encryption_key_sha256.as_deref(),
        ),
        (
            "x-ms-encryption-algorithm",
            config.encryption_algorithm.as_deref(),
        ),
    ] {
        if let Some(value) = value
            && let Ok(mut header_value) = HeaderValue::from_str(value)
        {
            header_value.set_sensitive(true);
            let header_name = HeaderName::from_static(name);
            headers.push((header_name, header_value));
        }
    }
    headers
}

/// Returns the storage account when the upstream Azblob builder would enable
/// user-delegation presigning for these explicit client-secret settings.
pub(super) fn eligible_account(
    config: &AzblobConfig,
    account: Option<&str>,
    account_key: Option<&str>,
    has_sas_token: bool,
    has_explicit_client_secret: bool,
) -> Option<String> {
    if !has_explicit_client_secret
        || config.skip_signature
        || has_sas_token
        || account_key.is_some()
    {
        return None;
    }
    let account = account?;
    let endpoint = config.endpoint.as_deref()?.trim_end_matches('/');
    let uri: http::Uri = endpoint.parse().ok()?;
    let authority = uri.authority()?;
    if uri.scheme_str() != Some("https")
        || uri.path() != "/"
        || uri.query().is_some()
        || endpoint.strip_prefix("https://") != Some(authority.as_str())
        || authority.as_str().contains('@')
        || authority.host().split('.').next() != Some(account)
    {
        return None;
    }
    Some(account.to_owned())
}
