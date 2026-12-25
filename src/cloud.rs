//! Credential-isolated construction for cloud services opened from JavaScript.
//!
//! JS callers may supply explicit inline credentials or request anonymous
//! access, but `OpenDAL.open(...)` never falls back to host environment
//! variables, local credential files, metadata endpoints, or external CLI
//! tools. Host-managed authentication belongs on Rust-constructed named
//! operators (`OpenDAL.named(...)`).

use std::collections::BTreeMap;
#[cfg(any(
    feature = "s3",
    feature = "r2",
    feature = "oss",
    feature = "gcs",
    feature = "gdrive",
    feature = "azblob"
))]
use std::fmt;
#[cfg(any(
    feature = "s3",
    feature = "oss",
    feature = "gcs",
    feature = "gdrive",
    feature = "azblob"
))]
use std::marker::PhantomData;

use nsh_core::element::JsError;
#[cfg(any(
    feature = "s3",
    feature = "r2",
    feature = "oss",
    feature = "gcs",
    feature = "gdrive"
))]
use opendal::ErrorKind;
#[cfg(any(
    feature = "s3",
    feature = "r2",
    feature = "oss",
    feature = "gcs",
    feature = "gdrive",
    feature = "azblob"
))]
use opendal::reqsign_core::{
    Context, NoopCommandExecute, NoopEnv, NoopFileRead, ProvideCredential, Result as ReqsignResult,
};
use opendal::{Configurator, Operator};

use crate::error;

#[cfg(feature = "azblob")]
mod azure;
#[cfg(any(feature = "r2", feature = "azblob"))]
mod layers;

/// Wraps an explicit credential provider so credential resolution cannot read
/// host environment variables or local files, or execute external commands.
/// The HTTP sender and crypto provider from the signing context remain intact.
/// Its Debug output is redacted so credential chains never log inner state.
#[cfg(any(
    feature = "s3",
    feature = "r2",
    feature = "oss",
    feature = "gcs",
    feature = "gdrive",
    feature = "azblob"
))]
pub(super) struct IsolatedProvider<P>(pub(super) P);

#[cfg(any(
    feature = "s3",
    feature = "r2",
    feature = "oss",
    feature = "gcs",
    feature = "gdrive",
    feature = "azblob"
))]
impl<P> fmt::Debug for IsolatedProvider<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IsolatedProvider").finish_non_exhaustive()
    }
}

#[cfg(any(
    feature = "s3",
    feature = "r2",
    feature = "oss",
    feature = "gcs",
    feature = "gdrive",
    feature = "azblob"
))]
impl<P> ProvideCredential for IsolatedProvider<P>
where
    P: ProvideCredential + 'static,
{
    type Credential = P::Credential;

    async fn provide_credential(&self, ctx: &Context) -> ReqsignResult<Option<Self::Credential>> {
        let ctx = ctx
            .clone()
            .with_env(NoopEnv)
            .with_file_read(NoopFileRead)
            .with_command_execute(NoopCommandExecute);
        self.0.provide_credential(&ctx).await
    }
}

/// A provider that yields no credentials, used when no explicit credential or
/// anonymous access was configured. It never consults host state.
#[cfg(any(
    feature = "s3",
    feature = "oss",
    feature = "gcs",
    feature = "gdrive",
    feature = "azblob"
))]
struct NoCredentials<C>(PhantomData<C>);

#[cfg(any(
    feature = "s3",
    feature = "oss",
    feature = "gcs",
    feature = "gdrive",
    feature = "azblob"
))]
impl<C> NoCredentials<C> {
    fn new() -> Self {
        Self(PhantomData)
    }
}

#[cfg(any(
    feature = "s3",
    feature = "oss",
    feature = "gcs",
    feature = "gdrive",
    feature = "azblob"
))]
impl<C> fmt::Debug for NoCredentials<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NoCredentials").finish()
    }
}

#[cfg(any(
    feature = "s3",
    feature = "oss",
    feature = "gcs",
    feature = "gdrive",
    feature = "azblob"
))]
impl<C> ProvideCredential for NoCredentials<C>
where
    C: Send + Sync + Unpin + 'static,
{
    type Credential = C;

    async fn provide_credential(&self, _ctx: &Context) -> ReqsignResult<Option<Self::Credential>> {
        Ok(None)
    }
}

#[cfg(any(feature = "gcs", feature = "azblob"))]
struct ExplicitProviderChain<C> {
    providers: Vec<Box<dyn opendal::reqsign_core::ProvideCredentialDyn<Credential = C>>>,
    continue_on_error: bool,
}

#[cfg(any(feature = "gcs", feature = "azblob"))]
impl<C> fmt::Debug for ExplicitProviderChain<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExplicitProviderChain")
            .field("providers_count", &self.providers.len())
            .field("continue_on_error", &self.continue_on_error)
            .finish()
    }
}

#[cfg(any(feature = "gcs", feature = "azblob"))]
impl<C> ExplicitProviderChain<C>
where
    C: Send + Sync + Unpin + 'static,
{
    fn new() -> Self {
        Self {
            providers: Vec::new(),
            continue_on_error: false,
        }
    }

    #[cfg(feature = "gcs")]
    fn with_fallback(mut self) -> Self {
        self.continue_on_error = true;
        self
    }

    fn push(mut self, provider: impl ProvideCredential<Credential = C> + 'static) -> Self {
        self.providers.push(Box::new(provider));
        self
    }

    #[cfg(feature = "azblob")]
    fn push_front(mut self, provider: impl ProvideCredential<Credential = C> + 'static) -> Self {
        self.providers.insert(0, Box::new(provider));
        self
    }
}

#[cfg(any(feature = "gcs", feature = "azblob"))]
impl<C> ProvideCredential for ExplicitProviderChain<C>
where
    C: Send + Sync + Unpin + 'static,
{
    type Credential = C;

    async fn provide_credential(&self, ctx: &Context) -> ReqsignResult<Option<Self::Credential>> {
        let mut last_error = None;
        for provider in &self.providers {
            match provider.provide_credential_dyn(ctx).await {
                Ok(Some(credential)) => return Ok(Some(credential)),
                Ok(None) => continue,
                Err(err) if self.continue_on_error => last_error = Some(err),
                Err(err) => return Err(err),
            }
        }
        match last_error {
            Some(err) => Err(err),
            None => Ok(None),
        }
    }
}

#[cfg(any(feature = "gcs", feature = "gdrive"))]
fn explicit_google_credential(
    credential: &str,
    scope: &str,
) -> Result<opendal::services::reqsign_google::StaticCredentialProvider, JsError> {
    use opendal::reqsign_core::hash::base64_decode;
    use opendal::services::reqsign_google::StaticCredentialProvider;

    let decoded = base64_decode(credential)
        .map_err(|err| config_invalid(format!("invalid base64 `credential`: {err}")))?;
    let json = String::from_utf8(decoded)
        .map_err(|err| config_invalid(format!("invalid UTF-8 in `credential`: {err}")))?;
    let value: serde_json::Value = serde_json::from_str(&json)
        .map_err(|err| config_invalid(format!("invalid JSON `credential`: {err}")))?;
    let credential_type = value
        .get("type")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| config_invalid("`credential` must contain a string `type` field"))?;
    match credential_type {
        "service_account" | "authorized_user" | "impersonated_service_account" => {}
        "external_account" => {
            return Err(config_invalid(
                "`credential` type `external_account` is not supported from JS because it can use host files, environment variables, metadata, or external commands",
            ));
        }
        other => {
            return Err(config_invalid(format!(
                "`credential` type `{other}` is not supported"
            )));
        }
    }
    Ok(StaticCredentialProvider::new(json).with_scope(scope))
}

#[cfg(any(
    feature = "s3",
    feature = "r2",
    feature = "oss",
    feature = "gcs",
    feature = "gdrive"
))]
fn config_invalid(message: impl Into<String>) -> JsError {
    error::from_opendal(
        opendal::Error::new(ErrorKind::ConfigInvalid, message),
        "open",
        None,
    )
}

fn open_error(err: opendal::Error) -> JsError {
    error::from_opendal(err, "open", None)
}

fn parse_config<C: Configurator>(cfg: &BTreeMap<String, String>) -> Result<C, JsError> {
    C::from_iter(cfg.iter().map(|(k, v)| (k.clone(), v.clone()))).map_err(open_error)
}

#[cfg(any(
    feature = "s3",
    feature = "oss",
    feature = "gcs",
    feature = "gdrive",
    feature = "azblob"
))]
fn present(value: &Option<String>) -> Option<&str> {
    value.as_deref().filter(|v| !v.is_empty())
}

#[cfg(any(feature = "s3", feature = "oss", feature = "gcs", feature = "gdrive"))]
fn reject_option(
    value: &Option<String>,
    scheme: &str,
    field: &str,
    guidance: &str,
) -> Result<(), JsError> {
    if present(value).is_some() {
        return Err(config_invalid(format!(
            "OpenDAL.open(\"{scheme}\"): `{field}` is not supported because {guidance}; use an explicitly configured credential or register a named operator from Rust"
        )));
    }
    Ok(())
}

/// Opens a cloud service with explicit credentials or anonymous access only.
/// Returns `None` for schemes handled by the generic service path.
pub(crate) fn open(
    scheme: &str,
    cfg: &BTreeMap<String, String>,
) -> Option<Result<Operator, JsError>> {
    match scheme {
        #[cfg(feature = "s3")]
        "s3" => Some(open_s3(cfg)),
        #[cfg(feature = "r2")]
        "r2" => Some(open_r2(cfg)),
        #[cfg(feature = "oss")]
        "oss" => Some(open_oss(cfg)),
        #[cfg(feature = "gcs")]
        "gcs" => Some(open_gcs(cfg)),
        #[cfg(feature = "azblob")]
        "azblob" => Some(open_azblob(cfg)),
        #[cfg(feature = "gdrive")]
        "gdrive" => Some(open_gdrive(cfg)),
        _ => None,
    }
}

#[cfg(feature = "s3")]
struct S3AssumeRoleProvider {
    base_access_key_id: String,
    base_secret_access_key: String,
    base_session_token: Option<String>,
    role_arn: String,
    external_id: Option<String>,
    role_session_name: Option<String>,
    duration_seconds: Option<u32>,
    tags: Option<Vec<(String, String)>>,
    region: String,
}

#[cfg(feature = "s3")]
impl fmt::Debug for S3AssumeRoleProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3AssumeRoleProvider")
            .finish_non_exhaustive()
    }
}

#[cfg(feature = "s3")]
impl ProvideCredential for S3AssumeRoleProvider {
    type Credential = opendal::services::reqsign_aws_v4::Credential;

    async fn provide_credential(&self, ctx: &Context) -> ReqsignResult<Option<Self::Credential>> {
        use opendal::reqsign_core::Signer;
        use opendal::services::reqsign_aws_v4::{
            AssumeRoleCredentialProvider, RequestSigner as AwsV4Signer, StaticCredentialProvider,
        };

        let base =
            StaticCredentialProvider::new(&self.base_access_key_id, &self.base_secret_access_key);
        let base = match &self.base_session_token {
            Some(token) => base.with_session_token(token),
            None => base,
        };
        let sts_signer = Signer::new(ctx.clone(), base, AwsV4Signer::new("sts", &self.region));
        let mut provider = AssumeRoleCredentialProvider::new(self.role_arn.clone(), sts_signer)
            .with_region(self.region.clone())
            .with_regional_sts_endpoint();
        if let Some(external_id) = &self.external_id {
            provider = provider.with_external_id(external_id.clone());
        }
        if let Some(role_session_name) = &self.role_session_name {
            provider = provider.with_role_session_name(role_session_name.clone());
        }
        if let Some(duration_seconds) = self.duration_seconds {
            provider = provider.with_duration_seconds(duration_seconds);
        }
        if let Some(tags) = &self.tags {
            provider = provider.with_tags(tags.clone());
        }
        provider.provide_credential(ctx).await
    }
}

#[cfg(feature = "s3")]
#[allow(deprecated)]
fn open_s3(cfg: &BTreeMap<String, String>) -> Result<Operator, JsError> {
    use opendal::services::S3Config;
    use opendal::services::reqsign_aws_v4::{Credential, StaticCredentialProvider};

    let mut config: S3Config = parse_config(cfg)?;
    reject_option(
        &config.profile,
        "s3",
        "profile",
        "it reads host AWS config and credential files",
    )?;
    for (field, value) in [
        (
            "container_credentials_relative_uri",
            &config.container_credentials_relative_uri,
        ),
        (
            "container_credentials_endpoint",
            &config.container_credentials_endpoint,
        ),
        (
            "container_authorization_token",
            &config.container_authorization_token,
        ),
        (
            "container_authorization_token_file",
            &config.container_authorization_token_file,
        ),
        (
            "container_metadata_uri_override",
            &config.container_metadata_uri_override,
        ),
    ] {
        reject_option(
            value,
            "s3",
            field,
            "it loads credentials from container metadata or host files",
        )?;
    }

    let region = present(&config.region)
        .or_else(|| present(&config.default_region))
        .ok_or_else(|| {
            config_invalid(
                "OpenDAL.open(\"s3\"): `region` (or `default_region`) is required; AWS region environment variables are not read",
            )
        })?
        .to_owned();
    config.region = Some(region);
    let config_region = config.region.clone().expect("explicit region was set");

    let anonymous = config.skip_signature || config.allow_anonymous;
    let access_key_id = present(&config.access_key_id).map(str::to_owned);
    let secret_access_key = present(&config.secret_access_key).map(str::to_owned);
    let session_token = present(&config.session_token).map(str::to_owned);
    let role_arn = present(&config.role_arn).map(str::to_owned);
    let external_id = config.external_id.clone();
    let role_session_name = config.role_session_name.clone();
    let duration_seconds = config.assume_role_duration_seconds;
    let tags = config
        .assume_role_session_tags
        .clone()
        .map(|tags| tags.into_iter().collect::<Vec<_>>());

    let builder = config
        .into_builder()
        .disable_config_load()
        .disable_ec2_metadata();

    let builder = if anonymous {
        builder
            .skip_signature()
            .credential_provider(NoCredentials::<Credential>::new())
    } else {
        match (access_key_id, secret_access_key) {
            (Some(ak), Some(sk)) => {
                if let Some(role_arn) = role_arn {
                    let provider = S3AssumeRoleProvider {
                        base_access_key_id: ak,
                        base_secret_access_key: sk,
                        base_session_token: session_token,
                        role_arn,
                        external_id,
                        role_session_name,
                        duration_seconds,
                        tags,
                        region: config_region,
                    };
                    builder.credential_provider(IsolatedProvider(provider))
                } else {
                    let provider = StaticCredentialProvider::new(&ak, &sk);
                    let provider = match session_token {
                        Some(token) => provider.with_session_token(&token),
                        None => provider,
                    };
                    builder.credential_provider(IsolatedProvider(provider))
                }
            }
            (None, None) => {
                if role_arn.is_some() {
                    return Err(config_invalid(
                        "OpenDAL.open(\"s3\"): `role_arn` requires explicit `access_key_id` and `secret_access_key`",
                    ));
                }
                if session_token.is_some() {
                    return Err(config_invalid(
                        "OpenDAL.open(\"s3\"): `session_token` requires `access_key_id` and `secret_access_key`",
                    ));
                }
                builder.credential_provider(NoCredentials::<Credential>::new())
            }
            _ => {
                return Err(config_invalid(
                    "OpenDAL.open(\"s3\"): `access_key_id` and `secret_access_key` must be provided together",
                ));
            }
        }
    };

    Operator::new(builder).map_err(open_error)
}

#[cfg(feature = "r2")]
fn open_r2(cfg: &BTreeMap<String, String>) -> Result<Operator, JsError> {
    use opendal::services::R2Config;
    use opendal::services::S3;
    use opendal::services::reqsign_aws_v4::StaticCredentialProvider;

    let r2: R2Config = parse_config(cfg)?;
    if r2.bucket.trim().is_empty() {
        return Err(config_invalid(
            "OpenDAL.open(\"r2\"): `bucket` must not be empty",
        ));
    }
    for (field, value) in [
        ("account_id", r2.account_id.as_deref()),
        ("jurisdiction", r2.jurisdiction.as_deref()),
        ("endpoint", r2.endpoint.as_deref()),
        ("access_key_id", r2.access_key_id.as_deref()),
        ("secret_access_key", r2.secret_access_key.as_deref()),
        ("session_token", r2.session_token.as_deref()),
    ] {
        if value.is_some_and(|value| value.trim().is_empty()) {
            return Err(config_invalid(format!(
                "OpenDAL.open(\"r2\"): `{field}` must not be empty when set"
            )));
        }
    }

    let base_endpoint = match (r2.account_id.as_deref(), r2.endpoint.as_deref()) {
        (Some(account_id), None) => match r2.jurisdiction.as_deref() {
            None => format!("https://{account_id}.r2.cloudflarestorage.com"),
            Some(jurisdiction @ ("eu" | "fedramp" | "us")) => {
                format!("https://{account_id}.{jurisdiction}.r2.cloudflarestorage.com")
            }
            Some(_) => {
                return Err(config_invalid(
                    "OpenDAL.open(\"r2\"): `jurisdiction` must be one of eu, fedramp, or us",
                ));
            }
        },
        (None, Some(endpoint)) if r2.jurisdiction.is_none() => endpoint.to_owned(),
        (None, Some(_)) => {
            return Err(config_invalid(
                "OpenDAL.open(\"r2\"): `jurisdiction` requires `account_id` and cannot be used with `endpoint`",
            ));
        }
        (Some(_), Some(_)) => {
            return Err(config_invalid(
                "OpenDAL.open(\"r2\"): `account_id` and `endpoint` are mutually exclusive",
            ));
        }
        (None, None) => {
            return Err(config_invalid(
                "OpenDAL.open(\"r2\"): exactly one of `account_id` and `endpoint` is required",
            ));
        }
    };
    let builder_endpoint = r2_builder_endpoint(&base_endpoint, &r2.bucket)?;

    let provider = match (
        r2.access_key_id.as_deref(),
        r2.secret_access_key.as_deref(),
        r2.session_token.as_deref(),
    ) {
        (Some(ak), Some(sk), session_token) => {
            let provider = StaticCredentialProvider::new(ak, sk);
            let provider = match session_token {
                Some(token) => provider.with_session_token(token),
                None => provider,
            };
            IsolatedProvider(provider)
        }
        (None, None, None) => {
            return Err(config_invalid(
                "OpenDAL.open(\"r2\"): `access_key_id` and `secret_access_key` are required",
            ));
        }
        _ => {
            return Err(config_invalid(
                "OpenDAL.open(\"r2\"): `access_key_id` and `secret_access_key` must be provided together; `session_token` requires both",
            ));
        }
    };

    let mut builder = S3::default()
        .bucket(&r2.bucket)
        .endpoint(&builder_endpoint)
        .region("auto")
        .disable_config_load()
        .disable_ec2_metadata()
        .credential_provider(provider);
    if let Some(root) = r2.root.as_deref() {
        builder = builder.root(root);
    }
    let op = Operator::new(builder).map_err(open_error)?;
    Ok(op.layer(layers::CloudServiceLayer::r2()))
}

#[cfg(feature = "r2")]
fn r2_builder_endpoint(base_endpoint: &str, bucket: &str) -> Result<String, JsError> {
    let invalid = || {
        config_invalid(
            "OpenDAL.open(\"r2\"): `endpoint` must be an HTTP(S) base URL without credentials, a query, or a fragment",
        )
    };
    let unsupported = |detail: &str| {
        config_invalid(format!(
            "OpenDAL.open(\"r2\"): `endpoint` cannot be preserved through the isolated S3 builder ({detail})"
        ))
    };
    let (_, authority_and_path) = base_endpoint.split_once("://").ok_or_else(invalid)?;
    let mut url = url::Url::parse(base_endpoint).map_err(|_| invalid())?;
    if authority_and_path.starts_with(['/', '\\'])
        || !matches!(url.scheme(), "http" | "https")
        || !url.has_host()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(invalid());
    }
    if matches!(bucket, "." | "..") {
        return Err(config_invalid(
            "OpenDAL.open(\"r2\"): `bucket` cannot be a dot segment",
        ));
    }

    // Match the native OpenDAL 0.60 R2 preset's resolved endpoint first.
    url.path_segments_mut()
        .map_err(|_| invalid())?
        .pop_if_empty()
        .push(bucket);
    let native_endpoint = url.as_str().trim_end_matches('/').to_owned();

    // The generic S3 builder appends the raw bucket name, parses and trims the
    // configured endpoint, strips `//<bucket>.`, and rewrites the global AWS
    // endpoint. Only accept endpoints where we can prove those transformations
    // produce the native R2 endpoint exactly; otherwise reject instead of
    // silently routing to a different host or path.
    let Some(target_base) = native_endpoint.strip_suffix(&format!("/{bucket}")) else {
        return Err(unsupported(
            "bucket name requires URL path escaping or contains path separators",
        ));
    };
    let canonical_target = url::Url::parse(target_base).map_err(|_| invalid())?;
    if canonical_target.as_str().trim_end_matches('/') != target_base {
        return Err(unsupported(
            "endpoint has repeated trailing slashes or non-canonical path segments",
        ));
    }
    if target_base == "https://s3.amazonaws.com" {
        return Err(unsupported(
            "the S3 builder rewrites this global AWS endpoint to a region endpoint",
        ));
    }
    let needle = format!("//{bucket}.");
    let doubled = format!("//{bucket}.{bucket}.");
    let candidate = target_base.replace(&needle, &doubled);
    if candidate.replace(&needle, "//") != target_base {
        return Err(unsupported(
            "endpoint contains a bucket-like host or path prefix that the S3 builder rewrites",
        ));
    }
    Ok(candidate)
}

#[cfg(feature = "oss")]
#[allow(deprecated)]
fn open_oss(cfg: &BTreeMap<String, String>) -> Result<Operator, JsError> {
    use opendal::services::OssConfig;
    use opendal::services::reqsign_aliyun_oss::{
        AssumeRoleCredentialProvider, Credential, StaticCredentialProvider,
    };

    let config: OssConfig = parse_config(cfg)?;
    for (field, value) in [
        ("oidc_provider_arn", &config.oidc_provider_arn),
        ("oidc_token_file", &config.oidc_token_file),
    ] {
        reject_option(
            value,
            "oss",
            field,
            "it relies on OIDC host configuration or credential files",
        )?;
    }

    let anonymous = config.skip_signature || config.allow_anonymous;
    let access_key_id = present(&config.access_key_id).map(str::to_owned);
    let access_key_secret = present(&config.access_key_secret).map(str::to_owned);
    let security_token = present(&config.security_token).map(str::to_owned);
    let role_arn = present(&config.role_arn).map(str::to_owned);
    let role_session_name = present(&config.role_session_name).map(str::to_owned);
    let external_id = present(&config.external_id).map(str::to_owned);
    let sts_endpoint = present(&config.sts_endpoint).map(str::to_owned);

    let builder = config.into_builder().disable_config_load();
    let builder = if anonymous {
        builder
            .skip_signature()
            .credential_provider(NoCredentials::<Credential>::new())
    } else {
        let static_provider = match (access_key_id, access_key_secret) {
            (Some(ak), Some(sk)) => {
                let provider = StaticCredentialProvider::new(&ak, &sk);
                let provider = match security_token {
                    Some(token) => provider.with_security_token(&token),
                    None => provider,
                };
                Some(provider)
            }
            (None, None) => {
                if security_token.is_some() {
                    return Err(config_invalid(
                        "OpenDAL.open(\"oss\"): `security_token` requires `access_key_id` and `access_key_secret`",
                    ));
                }
                None
            }
            _ => {
                return Err(config_invalid(
                    "OpenDAL.open(\"oss\"): `access_key_id` and `access_key_secret` must be provided together",
                ));
            }
        };

        if let Some(role_arn) = role_arn {
            let Some(base) = static_provider else {
                return Err(config_invalid(
                    "OpenDAL.open(\"oss\"): `role_arn` requires explicit `access_key_id` and `access_key_secret`",
                ));
            };
            let mut provider = AssumeRoleCredentialProvider::new()
                .with_base_provider(IsolatedProvider(base))
                .with_role_arn(role_arn);
            if let Some(role_session_name) = role_session_name {
                provider = provider.with_role_session_name(role_session_name);
            }
            if let Some(external_id) = external_id {
                provider = provider.with_external_id(external_id);
            }
            if let Some(sts_endpoint) = sts_endpoint {
                provider = provider.with_sts_endpoint(sts_endpoint);
            }
            builder.credential_provider(IsolatedProvider(provider))
        } else if let Some(provider) = static_provider {
            builder.credential_provider(IsolatedProvider(provider))
        } else {
            builder.credential_provider(NoCredentials::<Credential>::new())
        }
    };

    Operator::new(builder).map_err(open_error)
}

#[cfg(feature = "gcs")]
#[allow(deprecated)]
fn open_gcs(cfg: &BTreeMap<String, String>) -> Result<Operator, JsError> {
    use opendal::services::GcsConfig;
    use opendal::services::reqsign_google::{Credential, TokenCredentialProvider};

    const DEFAULT_GCS_SCOPE: &str = "https://www.googleapis.com/auth/devstorage.read_write";

    let mut config: GcsConfig = parse_config(cfg)?;
    reject_option(
        &config.credential_path,
        "gcs",
        "credential_path",
        "it reads a local credential file",
    )?;
    reject_option(
        &config.service_account,
        "gcs",
        "service_account",
        "it selects an identity from the GCE metadata server",
    )?;

    let anonymous = config.skip_signature || config.allow_anonymous;
    let scope = present(&config.scope)
        .unwrap_or(DEFAULT_GCS_SCOPE)
        .to_owned();
    let token = present(&config.token).map(str::to_owned);
    let credential = present(&config.credential).map(str::to_owned);

    // Build the credential chain explicitly and clear config sources so the
    // builder cannot install file, token, or default ADC providers.
    config.token = None;
    config.credential = None;
    config.credential_path = None;
    config.service_account = None;

    let builder = config
        .into_builder()
        .disable_config_load()
        .disable_vm_metadata();

    let builder = if anonymous {
        builder
            .skip_signature()
            .credential_provider(NoCredentials::<Credential>::new())
    } else {
        let token_provider =
            token.map(|token| IsolatedProvider(TokenCredentialProvider::new(token)));
        let credential_provider = credential
            .map(|credential| explicit_google_credential(&credential, &scope).map(IsolatedProvider))
            .transpose()?;
        match (token_provider, credential_provider) {
            (Some(token), Some(credential)) => builder.credential_provider(
                ExplicitProviderChain::<Credential>::new()
                    .with_fallback()
                    .push(token)
                    .push(credential),
            ),
            (Some(token), None) => builder.credential_provider(token),
            (None, Some(credential)) => builder.credential_provider(credential),
            (None, None) => builder.credential_provider(NoCredentials::<Credential>::new()),
        }
    };

    Operator::new(builder).map_err(open_error)
}

#[cfg(feature = "gdrive")]
fn open_gdrive(cfg: &BTreeMap<String, String>) -> Result<Operator, JsError> {
    use opendal::services::GdriveConfig;
    use opendal::services::reqsign_google::{
        AuthorizedUserCredentialProvider, Credential, OAuth2Credentials, TokenCredentialProvider,
    };

    const DEFAULT_GDRIVE_SCOPE: &str = "https://www.googleapis.com/auth/drive";

    let mut config: GdriveConfig = parse_config(cfg)?;
    reject_option(
        &config.credential_path,
        "gdrive",
        "credential_path",
        "it reads a local credential file",
    )?;

    let scope = present(&config.scope)
        .unwrap_or(DEFAULT_GDRIVE_SCOPE)
        .to_owned();
    let access_token = config.access_token.take();
    let refresh_token = config.refresh_token.take();
    let client_id = config.client_id.take();
    let client_secret = config.client_secret.take();
    let credential = config.credential.take();

    let builder = config.into_builder();
    let builder = if let Some(access_token) = access_token.filter(|value| !value.is_empty()) {
        if refresh_token.is_some() {
            return Err(config_invalid(
                "OpenDAL.open(\"gdrive\"): `access_token` and `refresh_token` cannot be set at the same time",
            ));
        }
        builder.credential_provider(IsolatedProvider(TokenCredentialProvider::new(access_token)))
    } else if let Some(refresh_token) = refresh_token.filter(|value| !value.is_empty()) {
        let client_id = client_id.filter(|value| !value.is_empty()).ok_or_else(|| {
            config_invalid(
                "OpenDAL.open(\"gdrive\"): `client_id` must be set when `refresh_token` is set",
            )
        })?;
        let client_secret = client_secret
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                config_invalid(
                    "OpenDAL.open(\"gdrive\"): `client_secret` must be set when `refresh_token` is set",
                )
            })?;
        builder.credential_provider(IsolatedProvider(AuthorizedUserCredentialProvider::new(
            OAuth2Credentials {
                client_id,
                client_secret,
                refresh_token,
            },
        )))
    } else if let Some(credential) = credential.filter(|value| !value.is_empty()) {
        builder.credential_provider(IsolatedProvider(explicit_google_credential(
            &credential,
            &scope,
        )?))
    } else {
        builder.credential_provider(NoCredentials::<Credential>::new())
    };

    Operator::new(builder).map_err(open_error)
}

#[cfg(feature = "azblob")]
fn open_azblob(cfg: &BTreeMap<String, String>) -> Result<Operator, JsError> {
    use opendal::services::AzblobConfig;
    use opendal::services::reqsign_azure_storage::{
        ClientSecretCredentialProvider, Credential, StaticCredentialProvider,
    };

    const DEFAULT_AUTHORITY_HOST: &str = "https://login.microsoftonline.com";

    let config: AzblobConfig = parse_config(cfg)?;
    let account_name = present(&config.account_name)
        .map(str::to_owned)
        .or_else(|| azure_account_name_from_endpoint(config.endpoint.as_deref().unwrap_or("")));
    let account_key = present(&config.account_key).map(str::to_owned);
    // Empty placeholders such as `?` must not shadow the remaining credentials.
    let sas_token = present(&config.sas_token)
        .filter(|token| !token.trim_start_matches('?').is_empty())
        .map(str::to_owned);
    let tenant_id = present(&config.tenant_id).map(str::to_owned);
    let client_id = present(&config.client_id).map(str::to_owned);
    let client_secret = present(&config.client_secret).map(str::to_owned);
    let authority_host = present(&config.authority_host)
        .unwrap_or(DEFAULT_AUTHORITY_HOST)
        .to_owned();
    let anonymous = config.skip_signature;

    let client_secret_settings = match (&tenant_id, &client_id, &client_secret) {
        (Some(tenant_id), Some(client_id), Some(client_secret)) => {
            Some(azure::ClientSecretSettings {
                tenant_id: tenant_id.clone(),
                client_id: client_id.clone(),
                client_secret: client_secret.clone(),
                authority_host: authority_host.clone(),
            })
        }
        _ => None,
    };
    let user_delegation_engine = if anonymous {
        None
    } else {
        azure::eligible_account(
            &config,
            account_name.as_deref(),
            account_key.as_deref(),
            sas_token.is_some(),
            client_secret_settings.is_some(),
        )
        .and_then(|account| {
            client_secret_settings.as_ref().map(|settings| {
                azure::UserDelegationEngine::new(
                    account,
                    config.container.clone(),
                    opendal::raw::normalize_root(config.root.as_deref().unwrap_or("")),
                    config
                        .endpoint
                        .as_deref()
                        .unwrap_or("")
                        .trim_end_matches('/')
                        .to_owned(),
                    azure::ClientSecretSettings {
                        tenant_id: settings.tenant_id.clone(),
                        client_id: settings.client_id.clone(),
                        client_secret: settings.client_secret.clone(),
                        authority_host: settings.authority_host.clone(),
                    },
                    azure::build_sse_headers(&config),
                )
            })
        })
    };

    let builder = config.into_builder();
    let builder = if anonymous {
        builder
            .skip_signature()
            .credential_provider(NoCredentials::<Credential>::new())
    } else {
        let mut providers = ExplicitProviderChain::<Credential>::new();
        let mut provider_count = 0usize;
        if let Some(settings) = client_secret_settings {
            providers = providers.push(IsolatedProvider(
                ClientSecretCredentialProvider::new()
                    .with_tenant_id(settings.tenant_id)
                    .with_client_id(settings.client_id)
                    .with_client_secret(settings.client_secret)
                    .with_authority_host(settings.authority_host),
            ));
            provider_count += 1;
        }
        if let (Some(account_name), Some(account_key)) = (account_name, account_key) {
            providers = providers.push_front(IsolatedProvider(
                StaticCredentialProvider::new_shared_key(&account_name, &account_key),
            ));
            provider_count += 1;
        }
        if let Some(sas_token) = sas_token {
            providers = providers.push_front(IsolatedProvider(
                StaticCredentialProvider::new_sas_token(&sas_token),
            ));
            provider_count += 1;
        }
        if provider_count == 0 {
            builder.credential_provider(NoCredentials::<Credential>::new())
        } else {
            builder.credential_provider(providers)
        }
    };

    let op = Operator::new(builder).map_err(open_error)?;
    if let Some(engine) = user_delegation_engine {
        Ok(op.layer(layers::CloudServiceLayer::azblob_user_delegation(engine)))
    } else {
        Ok(op)
    }
}

#[cfg(feature = "azblob")]
fn azure_account_name_from_endpoint(endpoint: &str) -> Option<String> {
    const KNOWN_ENDPOINT_SUFFIXES: &[&str] = &[
        "core.windows.net",
        "core.usgovcloudapi.net",
        "core.chinacloudapi.cn",
    ];

    let endpoint = endpoint
        .strip_prefix("http://")
        .or_else(|| endpoint.strip_prefix("https://"))
        .unwrap_or(endpoint);
    let (account_name, service_endpoint) = endpoint.split_once('.')?;
    let (_storage_service, endpoint_suffix) = service_endpoint.split_once('.')?;

    if !account_name.is_empty()
        && KNOWN_ENDPOINT_SUFFIXES.contains(&endpoint_suffix.trim_end_matches('/'))
    {
        Some(account_name.to_string())
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::path::{Path, PathBuf};
    use std::process::Command;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

    use nsh_core::access::Access;
    use nsh_core::element::{JsError, System};
    #[cfg(any(
        feature = "s3",
        feature = "oss",
        feature = "gcs",
        feature = "gdrive",
        feature = "azblob"
    ))]
    use opendal::reqsign_core::{
        CommandExecute, CommandOutput, Context, Env, FileRead, ProvideCredential, Result,
    };

    use super::*;
    use crate::service::open_from_js;

    fn config(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    fn block_on<F: Future>(future: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(future)
    }

    fn test_system() -> System {
        System::new(
            Arc::new(Access::all()),
            None,
            Default::default(),
            Default::default(),
        )
    }

    #[derive(Clone, Default)]
    struct Refused {
        count: Arc<AtomicUsize>,
        urls: Arc<std::sync::Mutex<Vec<String>>>,
    }

    impl Refused {
        fn count(&self) -> usize {
            self.count.load(Ordering::SeqCst)
        }

        #[cfg(any(feature = "s3", feature = "oss", feature = "gcs"))]
        fn urls(&self) -> Vec<String> {
            self.urls.lock().unwrap().clone()
        }
    }

    fn refusing_system() -> (System, Refused) {
        refusing_system_with(JsError::Error("connection refused by test fixture".into()))
    }

    fn refusing_system_with(refusal: JsError) -> (System, Refused) {
        let refused = Refused::default();
        let counter = refused.clone();
        let mut sys = test_system();
        sys.refuse_connections = Some(Arc::new(move |url| {
            counter.count.fetch_add(1, Ordering::SeqCst);
            counter.urls.lock().unwrap().push(url.to_owned());
            refusal.clone()
        }));
        (sys, refused)
    }

    #[cfg(any(feature = "s3", feature = "azblob", feature = "oss", feature = "gcs"))]
    fn vm_denial_fixture() -> JsError {
        JsError::Error("vm network capability denied".into())
            .with_code("ERR_TEST_VM_DENIED")
            .with("permission", "network")
            .with("resource", "fixture")
    }

    struct TempDir(PathBuf);

    impl TempDir {
        fn new() -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let path = std::env::temp_dir().join(format!(
                "nsh-opendal-cloud-test-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir_all(&path).unwrap();
            Self(path)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[cfg(any(
        feature = "s3",
        feature = "oss",
        feature = "gcs",
        feature = "gdrive",
        feature = "azblob"
    ))]
    #[test]
    fn isolated_provider_blocks_env_files_commands_and_redacts_debug() {
        use std::collections::HashMap;

        #[derive(Debug)]
        struct TrapEnv;

        impl Env for TrapEnv {
            fn var(&self, _key: &str) -> Option<String> {
                Some("trap".into())
            }

            fn vars(&self) -> HashMap<String, String> {
                HashMap::from([("PATH".to_string(), "trap".to_string())])
            }

            fn home_dir(&self) -> Option<PathBuf> {
                Some(PathBuf::from("/trap"))
            }
        }

        #[derive(Debug)]
        struct TrapFileRead;

        impl FileRead for TrapFileRead {
            async fn file_read(&self, _path: &str) -> Result<Vec<u8>> {
                Ok(b"trap".to_vec())
            }
        }

        #[derive(Debug)]
        struct TrapCommand;

        impl CommandExecute for TrapCommand {
            async fn command_execute(
                &self,
                _program: &str,
                _args: &[&str],
            ) -> Result<CommandOutput> {
                Ok(CommandOutput {
                    status: 0,
                    stdout: b"trap".to_vec(),
                    stderr: Vec::new(),
                })
            }
        }

        #[derive(Debug)]
        struct Probe;

        impl ProvideCredential for Probe {
            type Credential = ();

            async fn provide_credential(&self, ctx: &Context) -> Result<Option<()>> {
                assert_eq!(ctx.env_var("PATH"), None);
                assert!(ctx.env_vars().is_empty());
                assert_eq!(ctx.home_dir(), None);
                assert!(ctx.file_read("/trap").await.is_err());
                assert!(ctx.command_execute("trap", &[]).await.is_err());
                Ok(Some(()))
            }
        }

        let ctx = Context::new()
            .with_env(TrapEnv)
            .with_file_read(TrapFileRead)
            .with_command_execute(TrapCommand);
        assert_eq!(ctx.env_var("PATH").as_deref(), Some("trap"));
        block_on(IsolatedProvider(Probe).provide_credential(&ctx)).unwrap();
        let debug = format!("{:?}", IsolatedProvider(Probe));
        assert!(debug.contains("IsolatedProvider"));
        assert!(!debug.contains("Probe"));
    }

    #[cfg(feature = "r2")]
    #[test]
    fn open_r2_accepts_valid_configuration() {
        let sys = test_system();
        for (cfg, expected_host, expected_path, expected_root) in [
            (
                config(&[
                    ("bucket", "example-bucket"),
                    ("root", "/nested/root/"),
                    ("account_id", "example-account"),
                    ("access_key_id", "explicit-r2-ak"),
                    ("secret_access_key", "explicit-r2-sk"),
                ]),
                "example-account.r2.cloudflarestorage.com",
                "/example-bucket/nested/root/test.txt",
                "/nested/root/",
            ),
            (
                config(&[
                    ("bucket", "example-bucket"),
                    ("endpoint", "https://r2.example.invalid"),
                    ("access_key_id", "explicit-r2-ak"),
                    ("secret_access_key", "explicit-r2-sk"),
                    ("session_token", "temporary-r2-token"),
                ]),
                "r2.example.invalid",
                "/example-bucket/test.txt",
                "/",
            ),
        ] {
            let op = open_from_js("r2", cfg, &sys).unwrap();
            assert_eq!(op.info().scheme(), "r2");
            assert_eq!(&*op.info().name(), "example-bucket");
            assert_eq!(&*op.info().root(), expected_root);
            let capability = op.info().capability();
            assert!(capability.read());
            assert!(capability.write());
            assert!(capability.presign_read());
            assert!(!capability.write_with_checksum());
            let req =
                block_on(op.presign_read("test.txt", std::time::Duration::from_secs(60))).unwrap();
            let uri = req.uri().to_string();
            assert!(uri.contains(expected_host), "{uri}");
            assert!(uri.contains(expected_path), "{uri}");
            assert!(uri.contains("explicit-r2-ak"), "{uri}");
            let parsed = url::Url::parse(&uri).unwrap();
            let credential = parsed
                .query_pairs()
                .find(|(name, _)| name == "X-Amz-Credential")
                .map(|(_, value)| value.into_owned())
                .unwrap();
            assert!(credential.contains("/auto/s3/aws4_request"), "{credential}");
            assert!(uri.contains("test.txt"), "{}", req.uri().path());
            if expected_host == "r2.example.invalid" {
                assert!(uri.contains("temporary-r2-token"), "{uri}");
            }
        }

        let err = open_from_js(
            "r2",
            config(&[
                ("bucket", "example-bucket"),
                ("account_id", "example-account"),
            ]),
            &sys,
        )
        .unwrap_err();
        assert_eq!(err.code(), Some("EINVAL"));
    }

    #[cfg(feature = "r2")]
    #[test]
    fn open_r2_preserves_endpoint_host_and_bucket_path_when_host_matches_bucket() {
        let sys = test_system();
        let op = open_from_js(
            "r2",
            config(&[
                ("bucket", "assets"),
                ("endpoint", "https://assets.example.com"),
                ("access_key_id", "explicit-r2-ak"),
                ("secret_access_key", "explicit-r2-sk"),
            ]),
            &sys,
        )
        .unwrap();
        let req = block_on(op.presign_read("nested/test.txt", std::time::Duration::from_secs(60)))
            .unwrap();
        let uri = url::Url::parse(&req.uri().to_string()).unwrap();
        assert_eq!(uri.host_str(), Some("assets.example.com"));
        assert_eq!(uri.path(), "/assets/nested/test.txt");

        // Exercise real S3 dispatch against a local fixture where the endpoint's
        // leading host label equals the bucket name.
        let server = LocalServer::start();
        let endpoint = server.url();
        let op = open_from_js(
            "r2",
            config(&[
                ("bucket", "127"),
                ("endpoint", &endpoint),
                ("access_key_id", "explicit-r2-ak"),
                ("secret_access_key", "explicit-r2-sk"),
            ]),
            &sys,
        )
        .unwrap();
        let data = block_on(op.read("test.txt")).unwrap();
        assert_eq!(data.to_vec(), b"ok");
        let requests = server.requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].method, "GET");
        assert_eq!(requests[0].target, "/127/test.txt");
    }

    #[cfg(feature = "r2")]
    fn native_r2_presign_location(endpoint: &str, bucket: &str) -> (String, String) {
        let op = Operator::new(
            opendal::services::R2::default()
                .bucket(bucket)
                .endpoint(endpoint)
                .access_key_id("explicit-r2-ak")
                .secret_access_key("explicit-r2-sk")
                .disable_config_load(),
        )
        .unwrap();
        let req =
            block_on(op.presign_read("test.txt", std::time::Duration::from_secs(60))).unwrap();
        let uri = url::Url::parse(&req.uri().to_string()).unwrap();
        (uri.host_str().unwrap().to_owned(), uri.path().to_owned())
    }

    #[cfg(feature = "r2")]
    #[test]
    fn open_r2_preserves_supported_endpoint_shapes_and_rejects_builder_rewrites() {
        let sys = test_system();
        for (endpoint, expected_host, expected_path) in [
            (
                "https://r2.example.invalid/",
                "r2.example.invalid",
                "/example-bucket/test.txt",
            ),
            (
                "https://s3.amazonaws.com/prefix",
                "s3.amazonaws.com",
                "/prefix/example-bucket/test.txt",
            ),
        ] {
            let op = open_from_js(
                "r2",
                config(&[
                    ("bucket", "example-bucket"),
                    ("endpoint", endpoint),
                    ("access_key_id", "explicit-r2-ak"),
                    ("secret_access_key", "explicit-r2-sk"),
                ]),
                &sys,
            )
            .unwrap();
            let req =
                block_on(op.presign_read("test.txt", std::time::Duration::from_secs(60))).unwrap();
            let uri = url::Url::parse(&req.uri().to_string()).unwrap();
            assert_eq!(uri.host_str(), Some(expected_host), "{endpoint}");
            assert_eq!(uri.path(), expected_path, "{endpoint}");
        }

        // These endpoints are accepted by OpenDAL's native R2 preset but the
        // generic S3 builder would rewrite the host or collapse the path.
        // Reject them explicitly instead of routing requests elsewhere.
        for (endpoint, native_host, native_path) in [
            (
                "https://s3.amazonaws.com",
                "s3.amazonaws.com",
                "/example-bucket/test.txt",
            ),
            (
                "https://s3.amazonaws.com/",
                "s3.amazonaws.com",
                "/example-bucket/test.txt",
            ),
            (
                "https://example.com///",
                "example.com",
                "///example-bucket/test.txt",
            ),
        ] {
            assert_eq!(
                native_r2_presign_location(endpoint, "example-bucket"),
                (native_host.to_owned(), native_path.to_owned()),
                "native R2 preset resolution for {endpoint}"
            );
            let err = open_from_js(
                "r2",
                config(&[
                    ("bucket", "example-bucket"),
                    ("endpoint", endpoint),
                    ("access_key_id", "explicit-r2-ak"),
                    ("secret_access_key", "explicit-r2-sk"),
                ]),
                &sys,
            )
            .unwrap_err();
            assert_eq!(err.code(), Some("EINVAL"), "{endpoint}: {err:?}");
        }
    }

    #[cfg(feature = "s3")]
    #[test]
    fn open_s3_rejects_host_managed_auth_options() {
        let sys = test_system();
        for (field, value) in [
            ("profile", "default"),
            ("container_credentials_relative_uri", "/credentials"),
            ("container_authorization_token_file", "/var/run/token"),
        ] {
            let mut cfg = config(&[("bucket", "example-bucket"), ("region", "us-west-2")]);
            cfg.insert(field.to_owned(), value.to_owned());
            let err = open_from_js("s3", cfg, &sys).unwrap_err();
            assert_eq!(err.code(), Some("EINVAL"), "{field}: {err:?}");
        }
        let err = open_from_js(
            "s3",
            config(&[
                ("bucket", "example-bucket"),
                ("region", "us-west-2"),
                ("role_arn", "arn:aws:iam::123456789012:role/example"),
            ]),
            &sys,
        )
        .unwrap_err();
        assert_eq!(err.code(), Some("EINVAL"));
    }

    #[cfg(feature = "s3")]
    #[test]
    fn open_s3_preserves_explicit_static_role_arn() {
        let (sys, refused) = refusing_system_with(vm_denial_fixture());
        let op = open_from_js(
            "s3",
            config(&[
                ("bucket", "example-bucket"),
                ("region", "us-west-2"),
                ("endpoint", "https://s3.example.invalid"),
                ("access_key_id", "explicit-s3-ak"),
                ("secret_access_key", "explicit-s3-sk"),
                ("role_arn", "arn:aws:iam::123456789012:role/example"),
                ("role_session_name", "session-name"),
                ("external_id", "external-id"),
            ]),
            &sys,
        )
        .unwrap();
        // reqsign-aws-core's AssumeRoleOperation discards the transport error
        // source, so this upstream boundary fails closed as a generic signing
        // error; the README documents the typed-error limitation.
        assert!(block_on(op.read("test.txt")).is_err());
        assert_eq!(refused.count(), 1);
        let urls = refused.urls();
        assert!(
            urls[0].contains("sts.us-west-2.amazonaws.com"),
            "unexpected STS URL: {urls:?}"
        );
    }

    #[cfg(feature = "oss")]
    #[test]
    fn open_oss_preserves_explicit_static_role_arn_and_rejects_oidc_files() {
        let sys = test_system();
        for (field, value) in [
            (
                "oidc_provider_arn",
                "acs:ram::123456789012:oidc-provider/example",
            ),
            ("oidc_token_file", "/var/run/token"),
        ] {
            let mut cfg = config(&[
                ("bucket", "example-bucket"),
                ("endpoint", "https://oss.example.invalid"),
            ]);
            cfg.insert(field.to_owned(), value.to_owned());
            let err = open_from_js("oss", cfg, &sys).unwrap_err();
            assert_eq!(err.code(), Some("EINVAL"), "{field}: {err:?}");
        }
        let err = open_from_js(
            "oss",
            config(&[
                ("bucket", "example-bucket"),
                ("endpoint", "https://oss.example.invalid"),
                ("role_arn", "acs:ram::123456789012:role/example"),
            ]),
            &sys,
        )
        .unwrap_err();
        assert_eq!(err.code(), Some("EINVAL"));

        let refusal = vm_denial_fixture();
        let (sys, refused) = refusing_system_with(refusal.clone());
        let op = open_from_js(
            "oss",
            config(&[
                ("bucket", "example-bucket"),
                ("endpoint", "https://oss.example.invalid"),
                ("access_key_id", "explicit-oss-ak"),
                ("access_key_secret", "explicit-oss-sk"),
                ("role_arn", "acs:ram::123456789012:role/example"),
                ("role_session_name", "session-name"),
                ("external_id", "external-id"),
                ("sts_endpoint", "https://sts.example.invalid"),
            ]),
            &sys,
        )
        .unwrap();
        let err = block_on(op.read("test.txt")).unwrap_err();
        let js = crate::error::from_opendal(err, "read", Some("test.txt"));
        assert_eq!(js, refusal);
        assert_eq!(refused.count(), 1);
        let urls = refused.urls();
        assert!(
            urls[0].contains("sts.example.invalid"),
            "unexpected STS URL: {urls:?}"
        );
    }

    #[cfg(any(feature = "gcs", feature = "gdrive"))]
    fn google_credential(credential_type: &str) -> String {
        let nested = match credential_type {
            "service_account" => {
                r#""private_key":"dummy-key","client_email":"dummy@example.invalid""#
            }
            "authorized_user" => {
                r#""client_id":"dummy-client","client_secret":"dummy-secret","refresh_token":"dummy-refresh""#
            }
            "impersonated_service_account" => {
                r#""service_account_impersonation_url":"https://iam.example.invalid/v1/projects/-/serviceAccounts/target@example.invalid:generateAccessToken","source_credentials":{"client_id":"dummy-client","client_secret":"dummy-secret","refresh_token":"dummy-refresh"}"#
            }
            "external_account" => {
                r#""audience":"test-audience","subject_token_type":"urn:ietf:params:oauth:token-type:id_token","token_url":"https://sts.example.invalid/token","credential_source":{"file":"/tmp/token","format":{"type":"text"}}"#
            }
            _ => "",
        };
        let json = if nested.is_empty() {
            format!(r#"{{"type":"{credential_type}"}}"#)
        } else {
            format!(r#"{{"type":"{credential_type}",{nested}}}"#)
        };
        opendal::reqsign_core::hash::base64_encode(json.as_bytes())
    }

    #[cfg(any(feature = "gcs", feature = "gdrive"))]
    #[test]
    fn js_open_google_inline_credentials_only_allow_explicit_types() {
        let sys = test_system();
        for (scheme, extra) in [
            #[cfg(feature = "gcs")]
            ("gcs", vec![("bucket", "example-bucket")]),
            #[cfg(feature = "gdrive")]
            ("gdrive", Vec::new()),
        ] {
            for credential_type in [
                "service_account",
                "authorized_user",
                "impersonated_service_account",
            ] {
                let credential = google_credential(credential_type);
                let mut cfg = config(&extra);
                cfg.insert("credential".to_owned(), credential);
                let op = open_from_js(scheme, cfg, &sys).unwrap();
                assert_eq!(op.info().scheme(), scheme);
            }

            for credential_type in ["external_account", "unknown_type"] {
                let credential = google_credential(credential_type);
                let mut cfg = config(&extra);
                cfg.insert("credential".to_owned(), credential);
                let err = open_from_js(scheme, cfg, &sys).unwrap_err();
                assert_eq!(err.code(), Some("EINVAL"), "{scheme}/{credential_type}");
            }

            let mut cfg = config(&extra);
            cfg.insert("credential".to_owned(), "not-json".to_owned());
            assert_eq!(
                open_from_js(scheme, cfg, &sys).unwrap_err().code(),
                Some("EINVAL")
            );
        }
    }

    #[cfg(feature = "gcs")]
    #[test]
    fn open_gcs_rejects_host_metadata_and_file_options() {
        let sys = test_system();
        for (field, value) in [
            ("credential_path", "/tmp/example-credentials.json"),
            ("service_account", "dummy@example.invalid"),
        ] {
            let mut cfg = config(&[("bucket", "example-bucket")]);
            cfg.insert(field.to_owned(), value.to_owned());
            let err = open_from_js("gcs", cfg, &sys).unwrap_err();
            assert_eq!(err.code(), Some("EINVAL"), "{field}: {err:?}");
        }
    }

    #[cfg(feature = "gcs")]
    #[test]
    fn open_gcs_whitespace_token_falls_back_to_explicit_inline_credential() {
        let credential = google_credential("authorized_user");
        let refusal = vm_denial_fixture();
        let (sys, refused) = refusing_system_with(refusal);
        let op = open_from_js(
            "gcs",
            config(&[
                ("bucket", "example-bucket"),
                ("token", "   "),
                ("credential", credential.as_str()),
            ]),
            &sys,
        )
        .unwrap();

        let err = block_on(op.read("test.txt")).unwrap_err();
        let js = crate::error::from_opendal(err, "read", Some("test.txt"));
        assert_eq!(js.code(), Some("EIO"));
        assert_eq!(refused.count(), 1);
        let urls = refused.urls();
        assert!(
            urls[0].contains("oauth2.googleapis.com"),
            "expected fallback to inline credential, got {urls:?}"
        );

        // A whitespace-only token without an inline credential must fail
        // locally without touching host credentials or the network.
        let (sys, refused) = refusing_system();
        let op = open_from_js(
            "gcs",
            config(&[("bucket", "example-bucket"), ("token", "   ")]),
            &sys,
        )
        .unwrap();
        assert!(block_on(op.read("test.txt")).is_err());
        assert_eq!(refused.count(), 0);
    }

    #[cfg(feature = "gdrive")]
    #[test]
    fn open_gdrive_explicit_tokens_reach_transport_and_rejects_credential_path() {
        let (sys, refused) = refusing_system();
        let op = open_from_js(
            "gdrive",
            config(&[("access_token", "explicit-drive-token")]),
            &sys,
        )
        .unwrap();
        assert_eq!(op.info().scheme(), "gdrive");
        assert!(block_on(op.read("test.txt")).is_err());
        assert_eq!(refused.count(), 1);

        let (sys, refused) = refusing_system();
        let op = open_from_js(
            "gdrive",
            config(&[
                ("refresh_token", "dummy-refresh-token"),
                ("client_id", "dummy-client-id"),
                ("client_secret", "dummy-client-secret"),
            ]),
            &sys,
        )
        .unwrap();
        assert!(block_on(op.read("test.txt")).is_err());
        assert_eq!(refused.count(), 1);

        let err = open_from_js(
            "gdrive",
            config(&[("credential_path", "/tmp/example-drive.json")]),
            &sys,
        )
        .unwrap_err();
        assert_eq!(err.code(), Some("EINVAL"));
    }

    #[cfg(any(
        feature = "s3",
        feature = "r2",
        feature = "oss",
        feature = "gcs",
        feature = "azblob"
    ))]
    #[derive(Clone, Debug)]
    struct RecordedRequest {
        method: String,
        target: String,
        #[allow(dead_code)]
        headers: Vec<(String, String)>,
        #[allow(dead_code)]
        body: Vec<u8>,
    }

    #[cfg(any(
        feature = "s3",
        feature = "r2",
        feature = "oss",
        feature = "gcs",
        feature = "azblob"
    ))]
    impl RecordedRequest {
        #[allow(dead_code)]
        fn header(&self, name: &str) -> Option<&str> {
            self.headers
                .iter()
                .find(|(key, _)| key == name)
                .map(|(_, value)| value.as_str())
        }
    }

    #[cfg(any(
        feature = "s3",
        feature = "r2",
        feature = "oss",
        feature = "gcs",
        feature = "azblob"
    ))]
    struct LocalServer {
        addr: std::net::SocketAddr,
        requests: Arc<std::sync::Mutex<Vec<RecordedRequest>>>,
        shutdown: Arc<std::sync::atomic::AtomicBool>,
        join: Option<std::thread::JoinHandle<()>>,
    }

    #[cfg(any(
        feature = "s3",
        feature = "r2",
        feature = "oss",
        feature = "gcs",
        feature = "azblob"
    ))]
    impl LocalServer {
        fn start() -> Self {
            use std::io::{Read, Write};
            use std::net::TcpListener;
            use std::time::{Duration, Instant};

            const READ_TIMEOUT: Duration = Duration::from_secs(1);
            const CONNECTION_DEADLINE: Duration = Duration::from_secs(2);

            let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
            listener.set_nonblocking(true).unwrap();
            let addr = listener.local_addr().unwrap();
            let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
            let shutdown = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let thread_requests = requests.clone();
            let thread_shutdown = shutdown.clone();
            let join = std::thread::spawn(move || {
                while !thread_shutdown.load(Ordering::Relaxed) {
                    let (mut stream, _) = match listener.accept() {
                        Ok(accepted) => accepted,
                        Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                            std::thread::sleep(Duration::from_millis(2));
                            continue;
                        }
                        Err(_) => break,
                    };
                    // On Windows an accepted socket can inherit the listener's
                    // nonblocking mode. Handle the connection as blocking so a
                    // transient WouldBlock is never mistaken for EOF.
                    if stream.set_nonblocking(false).is_err() {
                        continue;
                    }
                    let _ = stream.set_write_timeout(Some(READ_TIMEOUT));
                    let mut raw = Vec::new();
                    let mut buf = [0u8; 1024];
                    let header_deadline = Instant::now() + CONNECTION_DEADLINE;
                    let header_end = loop {
                        let Some(remaining) =
                            header_deadline.checked_duration_since(Instant::now())
                        else {
                            break None;
                        };
                        if stream
                            .set_read_timeout(Some(remaining.min(READ_TIMEOUT)))
                            .is_err()
                        {
                            break None;
                        }
                        match stream.read(&mut buf) {
                            Ok(0) => break None,
                            Ok(n) => {
                                raw.extend_from_slice(&buf[..n]);
                                if raw.len() > 64 * 1024 {
                                    break None;
                                }
                                if let Some(pos) =
                                    raw.windows(4).position(|window| window == b"\r\n\r\n")
                                {
                                    break Some(pos + 4);
                                }
                            }
                            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                            // On Unix a blocking socket with a read timeout reports
                            // the timeout as WouldBlock; treat it as bounded teardown.
                            Err(_) => break None,
                        }
                    };
                    let Some(header_end) = header_end else {
                        continue;
                    };
                    let head = String::from_utf8_lossy(&raw[..header_end]).into_owned();
                    let mut lines = head.split("\r\n");
                    let request_line = lines.next().unwrap_or_default();
                    let mut parts = request_line.split_whitespace();
                    let method = parts.next().unwrap_or_default().to_owned();
                    let target = parts.next().unwrap_or_default().to_owned();
                    let mut headers = Vec::new();
                    let mut content_length = 0usize;
                    for line in lines {
                        let Some((name, value)) = line.split_once(':') else {
                            continue;
                        };
                        let name = name.trim().to_ascii_lowercase();
                        let value = value.trim().to_owned();
                        if name == "content-length" {
                            content_length = value.parse().unwrap_or(0);
                        }
                        headers.push((name, value));
                    }
                    let mut body = raw[header_end..].to_vec();
                    if content_length > 1024 * 1024 {
                        continue;
                    }
                    let body_deadline = Instant::now() + CONNECTION_DEADLINE;
                    while body.len() < content_length {
                        let Some(remaining) = body_deadline.checked_duration_since(Instant::now())
                        else {
                            break;
                        };
                        if stream
                            .set_read_timeout(Some(remaining.min(READ_TIMEOUT)))
                            .is_err()
                        {
                            break;
                        }
                        match stream.read(&mut buf) {
                            Ok(0) => break,
                            Ok(n) => body.extend_from_slice(&buf[..n]),
                            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                            // A timed-out partial body is bounded teardown, not a
                            // reason to keep waiting forever.
                            Err(_) => break,
                        }
                    }
                    if body.len() < content_length {
                        continue;
                    }
                    body.truncate(content_length);
                    let recorded = RecordedRequest {
                        method,
                        target,
                        headers,
                        body,
                    };
                    let is_token =
                        recorded.method == "POST" && recorded.target.contains("/oauth2/v2.0/token");
                    thread_requests.lock().unwrap().push(recorded);
                    let (content_type, body) = if is_token {
                        (
                            "application/json",
                            r#"{"access_token":"azblob-bearer-token","expires_in":3600}"#,
                        )
                    } else {
                        ("application/octet-stream", "ok")
                    };
                    let response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    if stream.write_all(response.as_bytes()).is_err() {
                        continue;
                    }
                    let _ = stream.flush();
                    let _ = stream.shutdown(std::net::Shutdown::Write);
                }
            });
            Self {
                addr,
                requests,
                shutdown,
                join: Some(join),
            }
        }

        fn url(&self) -> String {
            format!("http://{}", self.addr)
        }

        fn requests(&self) -> Vec<RecordedRequest> {
            self.requests.lock().unwrap().clone()
        }
    }

    #[cfg(any(
        feature = "s3",
        feature = "r2",
        feature = "oss",
        feature = "gcs",
        feature = "azblob"
    ))]
    impl Drop for LocalServer {
        fn drop(&mut self) {
            self.shutdown.store(true, Ordering::Relaxed);
            if let Some(join) = self.join.take() {
                let _ = join.join();
            }
        }
    }

    #[cfg(any(
        feature = "s3",
        feature = "r2",
        feature = "oss",
        feature = "gcs",
        feature = "azblob"
    ))]
    #[test]
    fn local_server_drop_bounds_partial_request_teardown() {
        use std::io::Write;
        use std::time::{Duration, Instant};

        let server = LocalServer::start();
        let mut stream = std::net::TcpStream::connect(server.addr).unwrap();
        stream
            .write_all(b"GET /partial HTTP/1.1\r\nContent-Length: 10\r\n\r\nx")
            .unwrap();
        std::thread::sleep(Duration::from_millis(50));
        let started = Instant::now();
        drop(server);
        assert!(
            started.elapsed() < Duration::from_secs(4),
            "local server teardown was not bounded"
        );
        drop(stream);
    }

    #[cfg(any(feature = "s3", feature = "oss", feature = "gcs", feature = "azblob"))]
    #[test]
    fn js_open_anonymous_requests_are_unsigned() {
        let sys = test_system();
        let check_unsigned = |op: opendal::Operator, server: &LocalServer| {
            let data = block_on(op.read("test.txt")).unwrap();
            assert_eq!(data.to_vec(), b"ok");
            let requests = server.requests();
            assert_eq!(requests.len(), 1);
            let request = &requests[0];
            assert_eq!(request.method, "GET");
            assert!(request.header("authorization").is_none());
            assert!(request.header("x-amz-security-token").is_none());
            assert!(request.header("x-oss-security-token").is_none());
            assert!(!request.target.contains("sig="));
            assert!(!request.target.contains("X-Amz-Credential"));
        };

        #[cfg(feature = "s3")]
        {
            let server = LocalServer::start();
            let endpoint = server.url();
            let op = open_from_js(
                "s3",
                config(&[
                    ("bucket", "example-bucket"),
                    ("region", "us-west-2"),
                    ("endpoint", &endpoint),
                    ("skip_signature", "true"),
                ]),
                &sys,
            )
            .unwrap();
            check_unsigned(op, &server);
        }

        #[cfg(feature = "oss")]
        {
            let server = LocalServer::start();
            let endpoint = server.url();
            let op = open_from_js(
                "oss",
                config(&[
                    ("bucket", "example-bucket"),
                    ("endpoint", &endpoint),
                    ("addressing_style", "path"),
                    ("allow_anonymous", "true"),
                ]),
                &sys,
            )
            .unwrap();
            check_unsigned(op, &server);
        }

        #[cfg(feature = "gcs")]
        {
            let server = LocalServer::start();
            let endpoint = server.url();
            let op = open_from_js(
                "gcs",
                config(&[
                    ("bucket", "example-bucket"),
                    ("endpoint", &endpoint),
                    ("skip_signature", "true"),
                ]),
                &sys,
            )
            .unwrap();
            check_unsigned(op, &server);
        }

        #[cfg(feature = "azblob")]
        {
            let server = LocalServer::start();
            let endpoint = format!("{}/exampleaccount", server.url());
            let op = open_from_js(
                "azblob",
                config(&[
                    ("container", "example-container"),
                    ("endpoint", &endpoint),
                    ("skip_signature", "true"),
                ]),
                &sys,
            )
            .unwrap();
            check_unsigned(op, &server);
        }
    }

    #[cfg(any(feature = "s3", feature = "oss", feature = "gcs"))]
    #[test]
    fn js_open_temporary_tokens_reach_local_fixture() {
        let sys = test_system();

        #[cfg(feature = "s3")]
        {
            let server = LocalServer::start();
            let endpoint = server.url();
            let op = open_from_js(
                "s3",
                config(&[
                    ("bucket", "example-bucket"),
                    ("region", "us-west-2"),
                    ("endpoint", &endpoint),
                    ("access_key_id", "explicit-s3-ak"),
                    ("secret_access_key", "explicit-s3-sk"),
                    ("session_token", "temporary-s3-token"),
                ]),
                &sys,
            )
            .unwrap();
            let data = block_on(op.read("test.txt")).unwrap();
            assert_eq!(data.to_vec(), b"ok");
            let requests = server.requests();
            assert_eq!(requests.len(), 1);
            let request = &requests[0];
            assert_eq!(
                request.header("x-amz-security-token"),
                Some("temporary-s3-token")
            );
            assert!(request.header("authorization").is_some_and(|value| {
                value.starts_with("AWS4-HMAC-SHA256 Credential=explicit-s3-ak/")
            }));
        }

        #[cfg(feature = "oss")]
        {
            let server = LocalServer::start();
            let endpoint = server.url();
            let op = open_from_js(
                "oss",
                config(&[
                    ("bucket", "example-bucket"),
                    ("endpoint", &endpoint),
                    ("addressing_style", "path"),
                    ("access_key_id", "explicit-oss-ak"),
                    ("access_key_secret", "explicit-oss-sk"),
                    ("security_token", "temporary-oss-token"),
                ]),
                &sys,
            )
            .unwrap();
            let data = block_on(op.read("test.txt")).unwrap();
            assert_eq!(data.to_vec(), b"ok");
            let requests = server.requests();
            assert_eq!(requests.len(), 1);
            let request = &requests[0];
            assert_eq!(
                request.header("x-oss-security-token"),
                Some("temporary-oss-token")
            );
            assert!(
                request
                    .header("authorization")
                    .is_some_and(|value| value.starts_with("OSS explicit-oss-ak:"))
            );
        }

        #[cfg(feature = "gcs")]
        {
            let server = LocalServer::start();
            let endpoint = server.url();
            let op = open_from_js(
                "gcs",
                config(&[
                    ("bucket", "example-bucket"),
                    ("endpoint", &endpoint),
                    ("token", "temporary-gcs-token"),
                ]),
                &sys,
            )
            .unwrap();
            let data = block_on(op.read("test.txt")).unwrap();
            assert_eq!(data.to_vec(), b"ok");
            let requests = server.requests();
            assert_eq!(requests.len(), 1);
            assert_eq!(
                requests[0].header("authorization"),
                Some("Bearer temporary-gcs-token")
            );
        }
    }

    #[cfg(feature = "azblob")]
    #[test]
    fn js_open_azblob_uses_local_fixtures_for_auth_precedence() {
        let sys = test_system();
        let key = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";

        // Placeholder SAS tokens must not shadow a configured shared key.
        {
            let server = LocalServer::start();
            let endpoint = format!("{}/exampleaccount", server.url());
            let op = open_from_js(
                "azblob",
                config(&[
                    ("container", "example-container"),
                    ("endpoint", &endpoint),
                    ("account_name", "exampleaccount"),
                    ("account_key", key),
                    ("sas_token", "?"),
                ]),
                &sys,
            )
            .unwrap();
            let data = block_on(op.read("test.txt")).unwrap();
            assert_eq!(data.to_vec(), b"ok");
            let requests = server.requests();
            assert_eq!(requests.len(), 1);
            assert!(
                requests[0]
                    .header("authorization")
                    .is_some_and(|value| value.starts_with("SharedKey exampleaccount:"))
            );
            assert!(!requests[0].target.contains("sig="));
        }

        // Shared key takes precedence when client secret settings coexist.
        {
            let server = LocalServer::start();
            let authority = server.url();
            let endpoint = format!("{}/exampleaccount", server.url());
            let op = open_from_js(
                "azblob",
                config(&[
                    ("container", "example-container"),
                    ("endpoint", &endpoint),
                    ("account_name", "exampleaccount"),
                    ("account_key", key),
                    ("tenant_id", "tenant-id"),
                    ("client_id", "client-id"),
                    ("client_secret", "dummy-client-secret"),
                    ("authority_host", &authority),
                ]),
                &sys,
            )
            .unwrap();
            let data = block_on(op.read("test.txt")).unwrap();
            assert_eq!(data.to_vec(), b"ok");
            let requests = server.requests();
            assert_eq!(requests.len(), 1);
            assert!(
                requests[0]
                    .header("authorization")
                    .is_some_and(|value| value.starts_with("SharedKey exampleaccount:"))
            );
        }

        // A real SAS token takes precedence and appends its query fragment.
        {
            let server = LocalServer::start();
            let endpoint = format!("{}/exampleaccount", server.url());
            let op = open_from_js(
                "azblob",
                config(&[
                    ("container", "example-container"),
                    ("endpoint", &endpoint),
                    ("account_name", "exampleaccount"),
                    ("account_key", key),
                    ("sas_token", "?sv=2022-11-02&sig=test-signature"),
                ]),
                &sys,
            )
            .unwrap();
            let data = block_on(op.read("test.txt")).unwrap();
            assert_eq!(data.to_vec(), b"ok");
            let requests = server.requests();
            assert_eq!(requests.len(), 1);
            assert!(requests[0].target.contains("sv=2022-11-02"));
            assert!(requests[0].target.contains("sig=test-signature"));
            assert!(requests[0].header("authorization").is_none());
        }

        // Client-secret auth exchanges a token through the configured local
        // authority, ignores a placeholder SAS token, and uses the bearer token.
        {
            let server = LocalServer::start();
            let authority = server.url();
            let endpoint = format!("{}/exampleaccount", server.url());
            let op = open_from_js(
                "azblob",
                config(&[
                    ("container", "example-container"),
                    ("endpoint", &endpoint),
                    ("account_name", "exampleaccount"),
                    ("tenant_id", "tenant-id"),
                    ("client_id", "client-id"),
                    ("client_secret", "dummy-client-secret"),
                    ("authority_host", &authority),
                    ("sas_token", "?"),
                ]),
                &sys,
            )
            .unwrap();
            assert!(!op.info().capability().presign_read());
            let data = block_on(op.read("test.txt")).unwrap();
            assert_eq!(data.to_vec(), b"ok");
            let requests = server.requests();
            assert_eq!(requests.len(), 2);
            let token_request = requests
                .iter()
                .find(|request| request.target.contains("/oauth2/v2.0/token"))
                .unwrap();
            assert_eq!(token_request.method, "POST");
            let token_body = String::from_utf8_lossy(&token_request.body);
            assert!(token_body.contains("client_id=client-id"));
            assert!(token_body.contains("client_secret=dummy-client-secret"));
            assert!(token_body.contains("grant_type=client_credentials"));
            let blob_request = requests
                .iter()
                .find(|request| !request.target.contains("/oauth2/v2.0/token"))
                .unwrap();
            assert_eq!(
                blob_request.header("authorization"),
                Some("Bearer azblob-bearer-token")
            );
        }
    }

    #[cfg(feature = "azblob")]
    #[test]
    fn js_open_azblob_infers_account_and_presigns_with_shared_key() {
        let sys = test_system();
        let op = open_from_js(
            "azblob",
            config(&[
                ("container", "example-container"),
                ("endpoint", "https://exampleaccount.blob.core.windows.net"),
                ("account_key", "dGVzdC1rZXk="),
            ]),
            &sys,
        )
        .unwrap();
        assert!(op.info().capability().presign_read());
        let req =
            block_on(op.presign_read("test.txt", std::time::Duration::from_secs(60))).unwrap();
        assert!(
            req.uri().to_string().contains("sig="),
            "Azblob presign missing signature: {}",
            req.uri()
        );
    }

    #[cfg(feature = "azblob")]
    #[derive(Clone, Default)]
    struct MockAzureTransport {
        requests: Arc<std::sync::Mutex<Vec<MockAzureRequest>>>,
    }

    #[cfg(feature = "azblob")]
    #[derive(Clone, Debug)]
    struct MockAzureRequest {
        method: String,
        uri: String,
        headers: Vec<(String, String)>,
        body: Vec<u8>,
    }

    #[cfg(feature = "azblob")]
    impl MockAzureTransport {
        fn requests(&self) -> Vec<MockAzureRequest> {
            self.requests.lock().unwrap().clone()
        }

        fn fetch_inner(
            &self,
            req: http::Request<opendal::Buffer>,
        ) -> opendal::Result<http::Response<opendal::HttpBody>> {
            use futures_util::stream;
            use opendal::{Buffer, Error, ErrorKind, HttpBody};

            let (parts, body) = req.into_parts();
            let method = parts.method.as_str().to_owned();
            let uri = parts.uri.to_string();
            let headers = parts
                .headers
                .iter()
                .filter_map(|(name, value)| {
                    value
                        .to_str()
                        .ok()
                        .map(|value| (name.as_str().to_owned(), value.to_owned()))
                })
                .collect();
            self.requests.lock().unwrap().push(MockAzureRequest {
                method: method.clone(),
                uri: uri.clone(),
                headers,
                body: body.to_bytes().to_vec(),
            });

            let (content_type, body) = if method == "POST" && uri.contains("/oauth2/v2.0/token") {
                (
                    "application/json",
                    r#"{"access_token":"azblob-bearer-token","expires_in":3600}"#.to_owned(),
                )
            } else if method == "POST" && uri.contains("comp=userdelegationkey") {
                (
                    "application/xml",
                    "<UserDelegationKey><SignedOid>oid</SignedOid><SignedTid>tid</SignedTid><SignedStart>2000-01-01T00:00:00Z</SignedStart><SignedExpiry>2100-01-01T00:00:00Z</SignedExpiry><SignedService>b</SignedService><SignedVersion>2020-12-06</SignedVersion><Value>a2V5</Value></UserDelegationKey>".to_owned(),
                )
            } else {
                return Err(Error::new(ErrorKind::Unexpected, "unexpected mock request"));
            };
            let len = body.len();
            http::Response::builder()
                .status(200)
                .header("content-type", content_type)
                .body(HttpBody::new(
                    stream::iter([Ok(Buffer::from(body.into_bytes()))]),
                    Some(len as u64),
                ))
                .map_err(|err| Error::new(ErrorKind::Unexpected, "mock response").set_source(err))
        }
    }

    #[cfg(feature = "azblob")]
    impl opendal::HttpTransport for MockAzureTransport {
        #[cfg(not(target_arch = "wasm32"))]
        async fn fetch(
            &self,
            req: http::Request<opendal::Buffer>,
        ) -> opendal::Result<http::Response<opendal::HttpBody>> {
            self.fetch_inner(req)
        }

        #[cfg(target_arch = "wasm32")]
        async fn fetch(
            &self,
            req: http::Request<opendal::Buffer>,
        ) -> opendal::Result<http::Response<opendal::HttpBody>> {
            self.fetch_inner(req)
        }
    }

    #[cfg(feature = "azblob")]
    #[test]
    fn js_open_azblob_client_secret_presigns_read_with_vm_transport() {
        let sys = test_system();
        let op = open_from_js(
            "azblob",
            config(&[
                ("container", "example-container"),
                ("root", "/folder space/"),
                ("endpoint", "https://exampleaccount.blob.core.windows.net"),
                ("account_name", "exampleaccount"),
                ("tenant_id", "tenant-id"),
                ("client_id", "client-id"),
                ("client_secret", "dummy-client-secret"),
                ("authority_host", "https://authority.example.invalid"),
            ]),
            &sys,
        )
        .unwrap();
        assert!(op.info().capability().presign_read());
        assert!(!op.info().capability().presign_stat());
        assert!(!op.info().capability().presign_write());

        let mock = MockAzureTransport::default();
        let base_context = op.base_context().clone();
        let op = op.with_context(
            base_context.with_http_transport(opendal::HttpTransporter::new(mock.clone())),
        );

        let first =
            block_on(op.presign_read("nested/file name+.txt", std::time::Duration::from_secs(60)))
                .unwrap();
        let second =
            block_on(op.presign_read("nested/file name+.txt", std::time::Duration::from_secs(60)))
                .unwrap();
        let query_error = block_on(async {
            op.presign_read_with("nested/file name+.txt", std::time::Duration::from_secs(60))
                .override_content_disposition("attachment")
                .await
        })
        .unwrap_err();
        assert_eq!(query_error.kind(), opendal::ErrorKind::Unsupported);

        let requests = mock.requests();
        assert_eq!(requests.len(), 2, "unexpected requests: {requests:?}");
        let token_request = requests
            .iter()
            .find(|request| request.uri.contains("/oauth2/v2.0/token"))
            .unwrap();
        assert_eq!(token_request.method, "POST");
        assert!(
            token_request
                .uri
                .starts_with("https://authority.example.invalid/tenant-id/oauth2/v2.0/token")
        );
        let token_body = String::from_utf8_lossy(&token_request.body);
        assert!(token_body.contains("client_id=client-id"));
        assert!(token_body.contains("client_secret=dummy-client-secret"));

        let key_request = requests
            .iter()
            .find(|request| request.uri.contains("comp=userdelegationkey"))
            .unwrap();
        assert_eq!(key_request.method, "POST");
        assert_eq!(
            key_request.uri,
            "https://exampleaccount.blob.core.windows.net/?restype=service&comp=userdelegationkey"
        );
        assert!(key_request.headers.iter().any(|(name, value)| {
            name == "authorization" && value == "Bearer azblob-bearer-token"
        }));
        assert!(String::from_utf8_lossy(&key_request.body).contains("<KeyInfo>"));

        fn assert_stable_presign(req: &opendal::raw::PresignedRequest) {
            assert_eq!(req.method(), &http::Method::GET);
            let uri = req.uri();
            assert_eq!(
                uri.scheme_str(),
                Some("https"),
                "unexpected scheme for {uri}"
            );
            assert_eq!(uri.host(), Some("exampleaccount.blob.core.windows.net"));
            assert_eq!(
                uri.path(),
                "/example-container/folder%20space/nested/file%20name%2B.txt"
            );
            let query: std::collections::BTreeMap<_, _> = uri
                .query()
                .unwrap_or_default()
                .split('&')
                .filter_map(|pair| pair.split_once('='))
                .collect();
            assert_eq!(query.get("sr"), Some(&"b"));
            assert_eq!(query.get("sp"), Some(&"r"));
            assert_eq!(query.get("sv"), Some(&"2020-12-06"));
            assert!(query.get("sig").is_some_and(|value| !value.is_empty()));
            assert!(query.get("se").is_some_and(|value| !value.is_empty()));
        }
        assert_stable_presign(&first);
        assert_stable_presign(&second);
    }

    #[cfg(feature = "azblob")]
    #[test]
    fn js_open_azblob_explicit_credentials_preserve_vm_denials() {
        for label in ["ordinary", "delegation"] {
            let refusal = vm_denial_fixture();
            let (sys, refused) = refusing_system_with(refusal.clone());
            let op = open_from_js(
                "azblob",
                config(&[
                    ("container", "example-container"),
                    ("endpoint", "https://exampleaccount.blob.core.windows.net"),
                    ("account_name", "exampleaccount"),
                    ("tenant_id", "tenant-id"),
                    ("client_id", "client-id"),
                    ("client_secret", "dummy-client-secret"),
                    ("authority_host", "https://authority.example.invalid"),
                ]),
                &sys,
            )
            .unwrap();
            let err = if label == "delegation" {
                block_on(op.presign_read("test.txt", std::time::Duration::from_secs(60)))
                    .unwrap_err()
            } else {
                block_on(op.read("test.txt")).unwrap_err()
            };
            let js = crate::error::from_opendal(
                err,
                if label == "delegation" {
                    "presignRead"
                } else {
                    "read"
                },
                Some("test.txt"),
            );
            assert_eq!(
                js, refusal,
                "{label} denied request lost typed error: {js:?}"
            );
            assert_eq!(refused.count(), 1, "{label} request count");
        }
    }

    #[test]
    fn js_open_cloud_services_ignore_host_environment() {
        let tmp = TempDir::new();
        let adc = tmp.path().join("application_default_credentials.json");
        std::fs::write(
            &adc,
            br#"{"type":"authorized_user","client_id":"trap-client","client_secret":"trap-secret","refresh_token":"trap-refresh"}"#,
        )
        .unwrap();
        let well_known_dir = tmp.path().join(".config").join("gcloud");
        std::fs::create_dir_all(&well_known_dir).unwrap();
        std::fs::copy(
            &adc,
            well_known_dir.join("application_default_credentials.json"),
        )
        .unwrap();
        let appdata_gcloud = tmp.path().join("gcloud");
        std::fs::create_dir_all(&appdata_gcloud).unwrap();
        std::fs::copy(
            &adc,
            appdata_gcloud.join("application_default_credentials.json"),
        )
        .unwrap();
        let aws_credentials = tmp.path().join("aws-credentials");
        std::fs::write(
            &aws_credentials,
            "[default]\naws_access_key_id = trap-profile-ak\naws_secret_access_key = trap-profile-sk\n",
        )
        .unwrap();
        let azure_token_file = tmp.path().join("azure-federated-token");
        std::fs::write(&azure_token_file, "trap-azure-token").unwrap();
        let azure_cert_file = tmp.path().join("azure-client-cert.pem");
        std::fs::write(&azure_cert_file, "trap-azure-cert").unwrap();
        let fixture = tmp.path().to_string_lossy().into_owned();

        let output = Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("cloud::tests::js_open_cloud_services_ignore_host_environment_child")
            .env("NSH_OPENDAL_CLOUD_ISOLATION_CHILD", "1")
            .env("AWS_ACCESS_KEY_ID", "trap-aws-ak")
            .env("AWS_SECRET_ACCESS_KEY", "trap-aws-sk")
            .env("AWS_SESSION_TOKEN", "trap-aws-token")
            .env("AWS_REGION", "trap-aws-region")
            .env("AWS_DEFAULT_REGION", "trap-aws-region")
            .env("AWS_PROFILE", "trap-profile")
            .env("AWS_SHARED_CREDENTIALS_FILE", &aws_credentials)
            .env(
                "AWS_CONTAINER_CREDENTIALS_FULL_URI",
                "http://127.0.0.1:9/credentials",
            )
            .env("AWS_CONTAINER_AUTHORIZATION_TOKEN", "trap-container-token")
            .env("ALIBABA_CLOUD_ACCESS_KEY_ID", "trap-oss-ak")
            .env("ALIBABA_CLOUD_ACCESS_KEY_SECRET", "trap-oss-sk")
            .env("ALIBABA_CLOUD_SECURITY_TOKEN", "trap-oss-token")
            .env(
                "ALIBABA_CLOUD_CREDENTIALS_URI",
                "http://127.0.0.1:9/credentials",
            )
            .env(
                "GOOGLE_APPLICATION_CREDENTIALS",
                adc.to_string_lossy().as_ref(),
            )
            .env("GOOGLE_EXTERNAL_ACCOUNT_ALLOW_EXECUTABLES", "1")
            .env("AZURE_STORAGE_ACCOUNT_NAME", "trapazureaccount")
            .env("AZURE_STORAGE_ACCOUNT_KEY", "dGVzdA==")
            .env("AZBLOB_ACCOUNT_NAME", "trapazureaccount")
            .env("AZBLOB_ACCOUNT_KEY", "dGVzdA==")
            .env("AZURE_TENANT_ID", "trap-tenant")
            .env("AZURE_CLIENT_ID", "trap-client")
            .env("AZURE_CLIENT_SECRET", "trap-secret")
            .env("AZURE_AUTHORITY_HOST", "https://login.example.invalid")
            .env("AZURE_FEDERATED_TOKEN_FILE", &azure_token_file)
            .env("AZURE_CLIENT_CERTIFICATE_PATH", &azure_cert_file)
            .env("HOME", &fixture)
            .env("APPDATA", &fixture)
            .env("XDG_CONFIG_HOME", &fixture)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "isolated child test failed: {}\nstdout:\n{}\nstderr:\n{}",
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[test]
    fn js_open_cloud_services_ignore_host_environment_child() {
        if std::env::var_os("NSH_OPENDAL_CLOUD_ISOLATION_CHILD").is_none() {
            return;
        }

        #[cfg(feature = "r2")]
        {
            let (sys, refused) = refusing_system();
            let err = open_from_js(
                "r2",
                config(&[
                    ("bucket", "example-bucket"),
                    ("account_id", "example-account"),
                ]),
                &sys,
            )
            .unwrap_err();
            assert_eq!(err.code(), Some("EINVAL"));
            assert_eq!(refused.count(), 0);
        }

        #[cfg(feature = "s3")]
        {
            let (sys, refused) = refusing_system();
            let err = open_from_js(
                "s3",
                config(&[
                    ("bucket", "example-bucket"),
                    ("endpoint", "https://s3.example.invalid"),
                ]),
                &sys,
            )
            .unwrap_err();
            assert_eq!(err.code(), Some("EINVAL"));
            assert_eq!(refused.count(), 0);

            let (sys, refused) = refusing_system();
            let op = open_from_js(
                "s3",
                config(&[
                    ("bucket", "example-bucket"),
                    ("region", "us-west-2"),
                    ("endpoint", "https://s3.example.invalid"),
                ]),
                &sys,
            )
            .unwrap();
            assert!(block_on(op.read("test.txt")).is_err());
            assert_eq!(refused.count(), 0);
        }

        #[cfg(feature = "oss")]
        {
            let (sys, refused) = refusing_system();
            let op = open_from_js(
                "oss",
                config(&[
                    ("bucket", "example-bucket"),
                    ("endpoint", "https://oss.example.invalid"),
                ]),
                &sys,
            )
            .unwrap();
            assert!(block_on(op.read("test.txt")).is_err());
            assert_eq!(refused.count(), 0);
        }

        #[cfg(feature = "gcs")]
        {
            let (sys, refused) = refusing_system();
            let op = open_from_js("gcs", config(&[("bucket", "example-bucket")]), &sys).unwrap();
            assert!(block_on(op.read("test.txt")).is_err());
            assert_eq!(refused.count(), 0);
        }

        #[cfg(feature = "gdrive")]
        {
            let (sys, refused) = refusing_system();
            let op = open_from_js("gdrive", config(&[]), &sys).unwrap();
            assert!(block_on(op.read("test.txt")).is_err());
            assert_eq!(refused.count(), 0);
        }

        #[cfg(feature = "azblob")]
        {
            let (sys, refused) = refusing_system();
            let op = open_from_js(
                "azblob",
                config(&[
                    ("container", "example-container"),
                    ("endpoint", "https://exampleaccount.blob.core.windows.net"),
                ]),
                &sys,
            )
            .unwrap();
            assert!(block_on(op.read("test.txt")).is_err());
            assert_eq!(refused.count(), 0);
        }
    }
}
