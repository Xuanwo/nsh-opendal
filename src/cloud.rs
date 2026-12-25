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
#[cfg(any(feature = "s3", feature = "oss", feature = "gcs", feature = "gdrive"))]
use opendal::ErrorKind;
#[cfg(any(
    feature = "s3",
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

/// Wraps an explicit credential provider so credential resolution cannot read
/// host environment variables or local files, or execute external commands.
/// The HTTP sender and crypto provider from the signing context remain intact.
/// Its Debug output is redacted so credential chains never log inner state.
#[cfg(any(
    feature = "s3",
    feature = "oss",
    feature = "gcs",
    feature = "gdrive",
    feature = "azblob"
))]
struct IsolatedProvider<P>(P);

#[cfg(any(
    feature = "s3",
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

#[cfg(any(feature = "s3", feature = "oss", feature = "gcs", feature = "gdrive"))]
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
    reject_option(
        &config.role_arn,
        "s3",
        "role_arn",
        "AssumeRole needs host-managed credentials",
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

    let anonymous = config.skip_signature || config.allow_anonymous;
    let access_key_id = present(&config.access_key_id).map(str::to_owned);
    let secret_access_key = present(&config.secret_access_key).map(str::to_owned);
    let session_token = present(&config.session_token).map(str::to_owned);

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
                let provider = StaticCredentialProvider::new(&ak, &sk);
                let provider = match session_token {
                    Some(token) => provider.with_session_token(&token),
                    None => provider,
                };
                builder.credential_provider(IsolatedProvider(provider))
            }
            (None, None) => {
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

    let config: R2Config = parse_config(cfg)?;
    // R2 presets use their own S3-compatible credential chain. Enabling
    // disable_config_load leaves only explicit static credentials, and the
    // preset already disables EC2 metadata internally.
    let builder = config.into_builder().disable_config_load();
    Operator::new(builder).map_err(open_error)
}

#[cfg(feature = "oss")]
#[allow(deprecated)]
fn open_oss(cfg: &BTreeMap<String, String>) -> Result<Operator, JsError> {
    use opendal::services::OssConfig;
    use opendal::services::reqsign_aliyun_oss::{Credential, StaticCredentialProvider};

    let config: OssConfig = parse_config(cfg)?;
    for (field, value) in [
        ("role_arn", &config.role_arn),
        ("role_session_name", &config.role_session_name),
        ("oidc_provider_arn", &config.oidc_provider_arn),
        ("oidc_token_file", &config.oidc_token_file),
        ("sts_endpoint", &config.sts_endpoint),
        ("external_id", &config.external_id),
    ] {
        reject_option(
            value,
            "oss",
            field,
            "it relies on STS/OIDC host configuration or credential files",
        )?;
    }

    let anonymous = config.skip_signature || config.allow_anonymous;
    let access_key_id = present(&config.access_key_id).map(str::to_owned);
    let access_key_secret = present(&config.access_key_secret).map(str::to_owned);
    let security_token = present(&config.security_token).map(str::to_owned);

    let builder = config.into_builder().disable_config_load();
    let builder = if anonymous {
        builder
            .skip_signature()
            .credential_provider(NoCredentials::<Credential>::new())
    } else {
        match (access_key_id, access_key_secret) {
            (Some(ak), Some(sk)) => {
                let provider = StaticCredentialProvider::new(&ak, &sk);
                let provider = match security_token {
                    Some(token) => provider.with_security_token(&token),
                    None => provider,
                };
                builder.credential_provider(IsolatedProvider(provider))
            }
            (None, None) => {
                if security_token.is_some() {
                    return Err(config_invalid(
                        "OpenDAL.open(\"oss\"): `security_token` requires `access_key_id` and `access_key_secret`",
                    ));
                }
                builder.credential_provider(NoCredentials::<Credential>::new())
            }
            _ => {
                return Err(config_invalid(
                    "OpenDAL.open(\"oss\"): `access_key_id` and `access_key_secret` must be provided together",
                ));
            }
        }
    };

    Operator::new(builder).map_err(open_error)
}

#[cfg(feature = "gcs")]
#[allow(deprecated)]
fn open_gcs(cfg: &BTreeMap<String, String>) -> Result<Operator, JsError> {
    use opendal::reqsign_core::ProvideCredentialChain;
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
                ProvideCredentialChain::<Credential>::new()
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
    use opendal::reqsign_core::ProvideCredentialChain;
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

    let builder = config.into_builder();
    let builder = if anonymous {
        builder
            .skip_signature()
            .credential_provider(NoCredentials::<Credential>::new())
    } else {
        // OpenDAL 0.60 only enables user-delegation read presigning for
        // client-secret credentials when its builder owns the default chain.
        // Passing an isolated explicit provider keeps host fallbacks out but
        // disables that capability; Rust named operators retain it.
        let mut providers = ProvideCredentialChain::<Credential>::new();
        let mut provider_count = 0usize;
        if let (Some(tenant_id), Some(client_id), Some(client_secret)) =
            (tenant_id, client_id, client_secret)
        {
            providers = providers.push(IsolatedProvider(
                ClientSecretCredentialProvider::new()
                    .with_tenant_id(tenant_id)
                    .with_client_id(client_id)
                    .with_client_secret(client_secret)
                    .with_authority_host(authority_host),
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

    Operator::new(builder).map_err(open_error)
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
    struct Refused(Arc<AtomicUsize>);

    impl Refused {
        fn count(&self) -> usize {
            self.0.load(Ordering::SeqCst)
        }
    }

    fn refusing_system() -> (System, Refused) {
        let refused = Refused::default();
        let counter = refused.clone();
        let mut sys = test_system();
        sys.refuse_connections = Some(Arc::new(move |_url| {
            counter.0.fetch_add(1, Ordering::SeqCst);
            JsError::Error("connection refused by test fixture".into())
        }));
        (sys, refused)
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
        for cfg in [
            config(&[
                ("bucket", "example-bucket"),
                ("account_id", "example-account"),
                ("access_key_id", "explicit-r2-ak"),
                ("secret_access_key", "explicit-r2-sk"),
            ]),
            config(&[
                ("bucket", "example-bucket"),
                (
                    "endpoint",
                    "https://example-account.r2.cloudflarestorage.com",
                ),
                ("access_key_id", "explicit-r2-ak"),
                ("secret_access_key", "explicit-r2-sk"),
            ]),
        ] {
            let op = open_from_js("r2", cfg, &sys).unwrap();
            assert_eq!(op.info().scheme(), "r2");
            let req =
                block_on(op.presign_read("test.txt", std::time::Duration::from_secs(60))).unwrap();
            assert!(
                req.uri().to_string().contains("explicit-r2-ak"),
                "R2 presign did not use explicit credentials: {}",
                req.uri()
            );
        }
    }

    #[cfg(feature = "s3")]
    #[test]
    fn open_s3_rejects_host_managed_auth_options() {
        let sys = test_system();
        for (field, value) in [
            ("profile", "default"),
            ("role_arn", "arn:aws:iam::123456789012:role/example"),
            ("container_credentials_relative_uri", "/credentials"),
            ("container_authorization_token_file", "/var/run/token"),
        ] {
            let mut cfg = config(&[("bucket", "example-bucket"), ("region", "us-west-2")]);
            cfg.insert(field.to_owned(), value.to_owned());
            let err = open_from_js("s3", cfg, &sys).unwrap_err();
            assert_eq!(err.code(), Some("EINVAL"), "{field}: {err:?}");
        }
    }

    #[cfg(feature = "oss")]
    #[test]
    fn open_oss_rejects_assume_role_options() {
        let sys = test_system();
        for (field, value) in [
            ("role_arn", "acs:ram::123456789012:role/example"),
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

    #[cfg(any(feature = "s3", feature = "oss", feature = "gcs", feature = "azblob"))]
    #[derive(Clone, Debug)]
    struct RecordedRequest {
        method: String,
        target: String,
        headers: Vec<(String, String)>,
        #[allow(dead_code)]
        body: Vec<u8>,
    }

    #[cfg(any(feature = "s3", feature = "oss", feature = "gcs", feature = "azblob"))]
    impl RecordedRequest {
        fn header(&self, name: &str) -> Option<&str> {
            self.headers
                .iter()
                .find(|(key, _)| key == name)
                .map(|(_, value)| value.as_str())
        }
    }

    #[cfg(any(feature = "s3", feature = "oss", feature = "gcs", feature = "azblob"))]
    struct LocalServer {
        addr: std::net::SocketAddr,
        requests: Arc<std::sync::Mutex<Vec<RecordedRequest>>>,
        shutdown: Arc<std::sync::atomic::AtomicBool>,
        join: Option<std::thread::JoinHandle<()>>,
    }

    #[cfg(any(feature = "s3", feature = "oss", feature = "gcs", feature = "azblob"))]
    impl LocalServer {
        fn start() -> Self {
            use std::io::{Read, Write};
            use std::net::TcpListener;
            use std::time::Duration;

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
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                    let mut raw = Vec::new();
                    let mut buf = [0u8; 1024];
                    let header_end = loop {
                        match stream.read(&mut buf) {
                            Ok(0) => break None,
                            Ok(n) => {
                                raw.extend_from_slice(&buf[..n]);
                                if let Some(pos) =
                                    raw.windows(4).position(|window| window == b"\r\n\r\n")
                                {
                                    break Some(pos + 4);
                                }
                            }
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
                    while body.len() < content_length {
                        match stream.read(&mut buf) {
                            Ok(0) | Err(_) => break,
                            Ok(n) => body.extend_from_slice(&buf[..n]),
                        }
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
                    let _ = stream.write_all(response.as_bytes());
                    let _ = stream.flush();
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

    #[cfg(any(feature = "s3", feature = "oss", feature = "gcs", feature = "azblob"))]
    impl Drop for LocalServer {
        fn drop(&mut self) {
            self.shutdown.store(true, Ordering::Relaxed);
            if let Some(join) = self.join.take() {
                let _ = join.join();
            }
        }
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
    #[test]
    fn rust_named_azblob_client_secret_keeps_user_delegation_presign() {
        let trusted = opendal::Operator::via_iter(
            "azblob",
            config(&[
                ("container", "example-container"),
                ("endpoint", "https://exampleaccount.blob.core.windows.net"),
                ("account_name", "exampleaccount"),
                ("tenant_id", "tenant-id"),
                ("client_id", "client-id"),
                ("client_secret", "dummy-client-secret"),
            ]),
        )
        .unwrap();
        assert!(trusted.info().capability().presign_read());
        crate::register_named("trusted-azblob", trusted);
        let named = crate::service::named_operator("trusted-azblob").unwrap();
        let (sys, refused) = refusing_system();
        let named = crate::service::attach_vm_transport(named, &sys).unwrap();
        let err = block_on(named.presign_read("test.txt", std::time::Duration::from_secs(60)))
            .unwrap_err();
        assert_ne!(err.kind(), opendal::ErrorKind::Unsupported);
        assert!(refused.count() > 0);
        crate::unregister_named("trusted-azblob");

        let (sys, refused) = refusing_system();
        let js_opened = open_from_js(
            "azblob",
            config(&[
                ("container", "example-container"),
                ("endpoint", "https://exampleaccount.blob.core.windows.net"),
                ("account_name", "exampleaccount"),
                ("tenant_id", "tenant-id"),
                ("client_id", "client-id"),
                ("client_secret", "dummy-client-secret"),
            ]),
            &sys,
        )
        .unwrap();
        assert!(!js_opened.info().capability().presign_read());
        let err = block_on(js_opened.presign_read("test.txt", std::time::Duration::from_secs(60)))
            .unwrap_err();
        assert_eq!(err.kind(), opendal::ErrorKind::Unsupported);
        assert_eq!(refused.count(), 0);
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
