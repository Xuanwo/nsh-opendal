//! Credential-isolated construction for cloud services opened from JavaScript.
//!
//! JS callers may supply explicit inline credentials or request anonymous
//! access, but `OpenDAL.open(...)` never falls back to host environment
//! variables, local credential files, metadata endpoints, or external CLI
//! tools. Host-managed authentication belongs on Rust-constructed named
//! operators (`OpenDAL.named(...)`).

use std::collections::BTreeMap;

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
#[cfg(any(
    feature = "s3",
    feature = "oss",
    feature = "gcs",
    feature = "gdrive",
    feature = "azblob"
))]
#[derive(Debug)]
struct IsolatedProvider<P>(P);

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
    use opendal::reqsign_core::ProvideCredentialChain;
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
            .credential_provider(IsolatedProvider(ProvideCredentialChain::<Credential>::new()))
    } else {
        let chain = match (access_key_id, secret_access_key) {
            (Some(ak), Some(sk)) => {
                let provider = StaticCredentialProvider::new(&ak, &sk);
                let provider = match session_token {
                    Some(token) => provider.with_session_token(&token),
                    None => provider,
                };
                ProvideCredentialChain::new().push(provider)
            }
            (None, None) => {
                if session_token.is_some() {
                    return Err(config_invalid(
                        "OpenDAL.open(\"s3\"): `session_token` requires `access_key_id` and `secret_access_key`",
                    ));
                }
                ProvideCredentialChain::<Credential>::new()
            }
            _ => {
                return Err(config_invalid(
                    "OpenDAL.open(\"s3\"): `access_key_id` and `secret_access_key` must be provided together",
                ));
            }
        };
        builder.credential_provider(IsolatedProvider(chain))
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
    use opendal::reqsign_core::ProvideCredentialChain;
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
            .credential_provider(IsolatedProvider(ProvideCredentialChain::<Credential>::new()))
    } else {
        let chain = match (access_key_id, access_key_secret) {
            (Some(ak), Some(sk)) => {
                let provider = StaticCredentialProvider::new(&ak, &sk);
                let provider = match security_token {
                    Some(token) => provider.with_security_token(&token),
                    None => provider,
                };
                ProvideCredentialChain::new().push(provider)
            }
            (None, None) => {
                if security_token.is_some() {
                    return Err(config_invalid(
                        "OpenDAL.open(\"oss\"): `security_token` requires `access_key_id` and `access_key_secret`",
                    ));
                }
                ProvideCredentialChain::<Credential>::new()
            }
            _ => {
                return Err(config_invalid(
                    "OpenDAL.open(\"oss\"): `access_key_id` and `access_key_secret` must be provided together",
                ));
            }
        };
        builder.credential_provider(IsolatedProvider(chain))
    };

    Operator::new(builder).map_err(open_error)
}

#[cfg(feature = "gcs")]
#[allow(deprecated)]
fn open_gcs(cfg: &BTreeMap<String, String>) -> Result<Operator, JsError> {
    use opendal::reqsign_core::ProvideCredentialChain;
    use opendal::services::GcsConfig;
    use opendal::services::reqsign_google::{
        Credential, StaticCredentialProvider, TokenCredentialProvider,
    };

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
            .credential_provider(IsolatedProvider(ProvideCredentialChain::<Credential>::new()))
    } else {
        let mut chain = ProvideCredentialChain::<Credential>::new();
        if let Some(credential) = credential {
            let provider = StaticCredentialProvider::from_base64(credential).map_err(|err| {
                config_invalid(format!(
                    "OpenDAL.open(\"gcs\"): invalid base64 `credential`: {err}"
                ))
            })?;
            chain = chain.push(provider.with_scope(&scope));
        }
        if let Some(token) = token {
            chain = chain.push_front(TokenCredentialProvider::new(token));
        }
        builder.credential_provider(IsolatedProvider(chain))
    };

    Operator::new(builder).map_err(open_error)
}

#[cfg(feature = "gdrive")]
fn open_gdrive(cfg: &BTreeMap<String, String>) -> Result<Operator, JsError> {
    use opendal::reqsign_core::ProvideCredentialChain;
    use opendal::services::GdriveConfig;
    use opendal::services::reqsign_google::{
        AuthorizedUserCredentialProvider, Credential, OAuth2Credentials, StaticCredentialProvider,
        TokenCredentialProvider,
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

    let chain = if let Some(access_token) = access_token.filter(|value| !value.is_empty()) {
        if refresh_token.is_some() {
            return Err(config_invalid(
                "OpenDAL.open(\"gdrive\"): `access_token` and `refresh_token` cannot be set at the same time",
            ));
        }
        ProvideCredentialChain::new().push(TokenCredentialProvider::new(access_token))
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
        ProvideCredentialChain::new().push(AuthorizedUserCredentialProvider::new(
            OAuth2Credentials {
                client_id,
                client_secret,
                refresh_token,
            },
        ))
    } else if let Some(credential) = credential.filter(|value| !value.is_empty()) {
        let provider = StaticCredentialProvider::from_base64(credential).map_err(|err| {
            config_invalid(format!(
                "OpenDAL.open(\"gdrive\"): invalid base64 `credential`: {err}"
            ))
        })?;
        ProvideCredentialChain::new().push(provider.with_scope(&scope))
    } else {
        ProvideCredentialChain::<Credential>::new()
    };

    let builder = config
        .into_builder()
        .credential_provider(IsolatedProvider(chain));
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
    let sas_token = present(&config.sas_token).map(str::to_owned);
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
            .credential_provider(IsolatedProvider(ProvideCredentialChain::<Credential>::new()))
    } else {
        let mut chain = ProvideCredentialChain::<Credential>::new();
        if let (Some(tenant_id), Some(client_id), Some(client_secret)) =
            (tenant_id, client_id, client_secret)
        {
            chain = chain.push(
                ClientSecretCredentialProvider::new()
                    .with_tenant_id(tenant_id)
                    .with_client_id(client_id)
                    .with_client_secret(client_secret)
                    .with_authority_host(authority_host),
            );
        }
        if let (Some(account_name), Some(account_key)) = (account_name, account_key) {
            chain = chain.push_front(StaticCredentialProvider::new_shared_key(
                &account_name,
                &account_key,
            ));
        }
        if let Some(sas_token) = sas_token {
            chain = chain.push_front(StaticCredentialProvider::new_sas_token(&sas_token));
        }
        builder.credential_provider(IsolatedProvider(chain))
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
    #[cfg(any(
        feature = "s3",
        feature = "oss",
        feature = "gcs",
        feature = "gdrive",
        feature = "azblob"
    ))]
    use std::collections::HashMap;
    #[cfg(any(
        feature = "s3",
        feature = "oss",
        feature = "gcs",
        feature = "gdrive",
        feature = "azblob"
    ))]
    use std::ffi::OsString;
    use std::future::Future;
    #[cfg(any(
        feature = "s3",
        feature = "oss",
        feature = "gcs",
        feature = "gdrive",
        feature = "azblob"
    ))]
    use std::path::Path;
    #[cfg(any(
        feature = "s3",
        feature = "oss",
        feature = "gcs",
        feature = "gdrive",
        feature = "azblob"
    ))]
    use std::path::PathBuf;
    use std::sync::Arc;
    #[cfg(any(
        feature = "s3",
        feature = "oss",
        feature = "gcs",
        feature = "gdrive",
        feature = "azblob"
    ))]
    use std::sync::Mutex;
    #[cfg(any(
        feature = "s3",
        feature = "oss",
        feature = "gcs",
        feature = "gdrive",
        feature = "azblob"
    ))]
    use std::sync::atomic::{AtomicU64, Ordering};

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

    #[cfg(any(
        feature = "s3",
        feature = "oss",
        feature = "gcs",
        feature = "gdrive",
        feature = "azblob"
    ))]
    static ENV_LOCK: Mutex<()> = Mutex::new(());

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

    fn test_system(refuse_connections: bool) -> System {
        let mut sys = System::new(
            Arc::new(Access::all()),
            None,
            Default::default(),
            Default::default(),
        );
        if refuse_connections {
            sys.refuse_connections = Some(Arc::new(|url| {
                JsError::Error(format!("TEST_REFUSED {url}"))
            }));
        }
        sys
    }

    #[cfg(any(
        feature = "s3",
        feature = "oss",
        feature = "gcs",
        feature = "gdrive",
        feature = "azblob"
    ))]
    struct TempDir(PathBuf);

    #[cfg(any(
        feature = "s3",
        feature = "oss",
        feature = "gcs",
        feature = "gdrive",
        feature = "azblob"
    ))]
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

    #[cfg(any(
        feature = "s3",
        feature = "oss",
        feature = "gcs",
        feature = "gdrive",
        feature = "azblob"
    ))]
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
    struct EnvGuard {
        saved: Vec<(String, Option<OsString>)>,
    }

    #[cfg(any(
        feature = "s3",
        feature = "oss",
        feature = "gcs",
        feature = "gdrive",
        feature = "azblob"
    ))]
    impl EnvGuard {
        fn set(vars: &[(&str, String)]) -> Self {
            let mut saved = Vec::with_capacity(vars.len());
            for (name, value) in vars {
                saved.push(((*name).to_owned(), std::env::var_os(name)));
                // SAFETY: all tests that inspect these variables run serially
                // under ENV_LOCK, and this guard restores them on drop.
                unsafe { std::env::set_var(name, value) };
            }
            Self { saved }
        }
    }

    #[cfg(any(
        feature = "s3",
        feature = "oss",
        feature = "gcs",
        feature = "gdrive",
        feature = "azblob"
    ))]
    impl Drop for EnvGuard {
        fn drop(&mut self) {
            for (name, old) in self.saved.drain(..) {
                // SAFETY: matches EnvGuard::set.
                unsafe {
                    match old {
                        Some(value) => std::env::set_var(&name, value),
                        None => std::env::remove_var(&name),
                    }
                }
            }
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
    fn isolated_provider_blocks_env_files_and_commands() {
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
    }

    #[cfg(feature = "r2")]
    #[test]
    fn open_r2_accepts_valid_configuration() {
        let sys = test_system(false);
        for cfg in [
            config(&[
                ("bucket", "example-bucket"),
                ("account_id", "example-account"),
                ("access_key_id", "explicit-r2-ak"),
                ("secret_access_key", "explicit-r2-sk"),
            ]),
            config(&[
                ("bucket", "example-bucket"),
                ("endpoint", "https://account.r2.cloudflarestorage.com"),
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
        let sys = test_system(false);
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
    fn open_oss_uses_explicit_credentials_and_rejects_assume_role() {
        let sys = test_system(false);
        let op = open_from_js(
            "oss",
            config(&[
                ("bucket", "example-bucket"),
                ("endpoint", "https://oss.example.invalid"),
                ("access_key_id", "explicit-oss-ak"),
                ("access_key_secret", "explicit-oss-sk"),
            ]),
            &sys,
        )
        .unwrap();
        assert_eq!(op.info().scheme(), "oss");
        let req =
            block_on(op.presign_read("test.txt", std::time::Duration::from_secs(60))).unwrap();
        assert!(
            req.uri().to_string().contains("explicit-oss-ak"),
            "OSS presign did not use explicit credentials: {}",
            req.uri()
        );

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
    }

    #[cfg(feature = "azblob")]
    #[test]
    fn open_azblob_infers_account_from_endpoint_for_shared_key() {
        let sys = test_system(false);
        let op = open_from_js(
            "azblob",
            config(&[
                ("container", "example-container"),
                ("endpoint", "https://exampleaccount.blob.core.windows.net"),
                (
                    "account_key",
                    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==",
                ),
            ]),
            &sys,
        )
        .unwrap();
        assert_eq!(op.info().scheme(), "azblob");
        let req =
            block_on(op.presign_read("test.txt", std::time::Duration::from_secs(60))).unwrap();
        assert!(
            req.uri().to_string().contains("sig="),
            "Azblob presign missing signature: {}",
            req.uri()
        );
    }

    #[cfg(feature = "gcs")]
    #[test]
    fn open_gcs_uses_explicit_credentials_and_blocks_credential_files() {
        let sys = test_system(true);
        let op = open_from_js(
            "gcs",
            config(&[
                ("bucket", "example-bucket"),
                ("token", "explicit-gcs-token"),
            ]),
            &sys,
        )
        .unwrap();
        assert_eq!(op.info().scheme(), "gcs");
        let err = block_on(op.stat("test.txt")).unwrap_err();
        assert!(
            err.to_string().contains("TEST_REFUSED"),
            "explicit GCS token did not reach transport: {err}"
        );

        let err = open_from_js(
            "gcs",
            config(&[
                ("bucket", "example-bucket"),
                ("credential_path", "/tmp/example-credentials.json"),
            ]),
            &sys,
        )
        .unwrap_err();
        assert_eq!(err.code(), Some("EINVAL"));

        let tmp = TempDir::new();
        let token_file = tmp.path().join("subject-token.txt");
        std::fs::write(&token_file, "dummy-subject-token").unwrap();
        let escaped = token_file.to_string_lossy().replace('\\', "\\\\");
        let external_account = format!(
            r#"{{"type":"external_account","audience":"test-audience","subject_token_type":"urn:ietf:params:oauth:token-type:id_token","token_url":"https://sts.example.invalid/token","credential_source":{{"file":"{escaped}","format":{{"type":"text"}}}}}}"#
        );
        let credential = opendal::reqsign_core::hash::base64_encode(external_account.as_bytes());
        let op = open_from_js(
            "gcs",
            config(&[
                ("bucket", "example-bucket"),
                ("credential", credential.as_str()),
            ]),
            &sys,
        )
        .unwrap();
        let err = block_on(op.stat("test.txt")).unwrap_err();
        assert!(
            !err.to_string().contains("TEST_REFUSED"),
            "GCS external account read host file or reached network: {err}"
        );
    }

    #[cfg(feature = "gdrive")]
    #[test]
    fn open_gdrive_uses_explicit_tokens_and_rejects_credential_path() {
        let sys = test_system(true);
        let op = open_from_js(
            "gdrive",
            config(&[("access_token", "explicit-drive-token")]),
            &sys,
        )
        .unwrap();
        assert_eq!(op.info().scheme(), "gdrive");
        let err = block_on(op.stat("test.txt")).unwrap_err();
        assert!(
            err.to_string().contains("TEST_REFUSED"),
            "explicit GDrive token did not reach transport: {err}"
        );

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
        feature = "oss",
        feature = "gcs",
        feature = "gdrive",
        feature = "azblob"
    ))]
    #[test]
    fn js_open_cloud_services_ignore_host_credentials_and_metadata() {
        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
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

        let fixture = tmp.path().to_string_lossy().into_owned();
        let _env = EnvGuard::set(&[
            ("AWS_ACCESS_KEY_ID", "trap-aws-ak".into()),
            ("AWS_SECRET_ACCESS_KEY", "trap-aws-sk".into()),
            ("AWS_SESSION_TOKEN", "trap-aws-token".into()),
            ("AWS_REGION", "trap-aws-region".into()),
            ("AWS_DEFAULT_REGION", "trap-aws-region".into()),
            ("AWS_PROFILE", "trap-profile".into()),
            (
                "AWS_SHARED_CREDENTIALS_FILE",
                aws_credentials.to_string_lossy().into_owned(),
            ),
            (
                "AWS_CONTAINER_CREDENTIALS_FULL_URI",
                "http://127.0.0.1:9/credentials".into(),
            ),
            (
                "AWS_CONTAINER_AUTHORIZATION_TOKEN",
                "trap-container-token".into(),
            ),
            ("ALIBABA_CLOUD_ACCESS_KEY_ID", "trap-oss-ak".into()),
            ("ALIBABA_CLOUD_ACCESS_KEY_SECRET", "trap-oss-sk".into()),
            ("ALIBABA_CLOUD_SECURITY_TOKEN", "trap-oss-token".into()),
            (
                "ALIBABA_CLOUD_CREDENTIALS_URI",
                "http://127.0.0.1:9/credentials".into(),
            ),
            (
                "GOOGLE_APPLICATION_CREDENTIALS",
                adc.to_string_lossy().into_owned(),
            ),
            ("GOOGLE_EXTERNAL_ACCOUNT_ALLOW_EXECUTABLES", "1".into()),
            ("AZURE_STORAGE_ACCOUNT_NAME", "trapazureaccount".into()),
            ("AZURE_STORAGE_ACCOUNT_KEY", "dGVzdA==".into()),
            ("AZBLOB_ACCOUNT_NAME", "trapazureaccount".into()),
            ("AZBLOB_ACCOUNT_KEY", "dGVzdA==".into()),
            ("AZURE_TENANT_ID", "trap-tenant".into()),
            ("AZURE_CLIENT_ID", "trap-client".into()),
            ("AZURE_CLIENT_SECRET", "trap-secret".into()),
            (
                "AZURE_AUTHORITY_HOST",
                "https://login.example.invalid".into(),
            ),
            ("HOME", fixture.clone()),
            ("APPDATA", fixture.clone()),
            ("XDG_CONFIG_HOME", fixture),
        ]);
        let sys = test_system(true);

        #[cfg(feature = "s3")]
        {
            let err = open_from_js(
                "s3",
                config(&[
                    ("bucket", "example-bucket"),
                    ("endpoint", "https://s3.example.invalid"),
                ]),
                &sys,
            )
            .unwrap_err();
            assert_eq!(
                err.code(),
                Some("EINVAL"),
                "S3 read host region environment: {}",
                err.message()
            );

            let op = open_from_js(
                "s3",
                config(&[
                    ("bucket", "example-bucket"),
                    ("region", "us-east-1"),
                    ("endpoint", "https://s3.example.invalid"),
                ]),
                &sys,
            )
            .unwrap();
            let err = block_on(op.stat("test.txt")).unwrap_err();
            assert!(
                !err.to_string().contains("TEST_REFUSED"),
                "S3 used host credentials or metadata: {err}"
            );

            let op = open_from_js(
                "s3",
                config(&[
                    ("bucket", "example-bucket"),
                    ("region", "us-east-1"),
                    ("endpoint", "https://s3.example.invalid"),
                    ("access_key_id", "explicit-s3-ak"),
                    ("secret_access_key", "explicit-s3-sk"),
                ]),
                &sys,
            )
            .unwrap();
            let err = block_on(op.stat("test.txt")).unwrap_err();
            assert!(
                err.to_string().contains("TEST_REFUSED"),
                "explicit S3 credentials did not reach transport: {err}"
            );
        }

        #[cfg(feature = "oss")]
        {
            let op = open_from_js(
                "oss",
                config(&[
                    ("bucket", "example-bucket"),
                    ("endpoint", "https://oss.example.invalid"),
                ]),
                &sys,
            )
            .unwrap();
            let err = block_on(op.stat("test.txt")).unwrap_err();
            assert!(
                !err.to_string().contains("TEST_REFUSED"),
                "OSS used host credentials or metadata: {err}"
            );

            let op = open_from_js(
                "oss",
                config(&[
                    ("bucket", "example-bucket"),
                    ("endpoint", "https://oss.example.invalid"),
                    ("access_key_id", "explicit-oss-ak"),
                    ("access_key_secret", "explicit-oss-sk"),
                ]),
                &sys,
            )
            .unwrap();
            let err = block_on(op.stat("test.txt")).unwrap_err();
            assert!(
                err.to_string().contains("TEST_REFUSED"),
                "explicit OSS credentials did not reach transport: {err}"
            );
        }

        #[cfg(feature = "gcs")]
        {
            let op = open_from_js("gcs", config(&[("bucket", "example-bucket")]), &sys).unwrap();
            let err = block_on(op.stat("test.txt")).unwrap_err();
            assert!(
                !err.to_string().contains("TEST_REFUSED"),
                "GCS used host ADC or metadata: {err}"
            );
        }

        #[cfg(feature = "gdrive")]
        {
            let op = open_from_js("gdrive", config(&[]), &sys).unwrap();
            let err = block_on(op.stat("test.txt")).unwrap_err();
            assert!(
                !err.to_string().contains("TEST_REFUSED"),
                "GDrive used host ADC or metadata: {err}"
            );
        }

        #[cfg(feature = "azblob")]
        {
            let op = open_from_js(
                "azblob",
                config(&[
                    ("container", "example-container"),
                    ("endpoint", "https://exampleaccount.blob.core.windows.net"),
                ]),
                &sys,
            )
            .unwrap();
            let err = block_on(op.stat("test.txt")).unwrap_err();
            assert!(
                !err.to_string().contains("TEST_REFUSED"),
                "Azblob used host credentials or metadata: {err}"
            );

            let key = "dGVzdC1rZXk=";
            let op = open_from_js(
                "azblob",
                config(&[
                    ("container", "example-container"),
                    ("endpoint", "https://exampleaccount.blob.core.windows.net"),
                    ("account_name", "exampleaccount"),
                    ("account_key", key),
                ]),
                &sys,
            )
            .unwrap();
            let err = block_on(op.stat("test.txt")).unwrap_err();
            assert!(
                err.to_string().contains("TEST_REFUSED"),
                "explicit Azblob credentials did not reach transport: {err}"
            );
        }
    }
}
