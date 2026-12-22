//! The Armada connection of a rivers installation, read from the environment.
//! The home chart's `armada:` block renders these variables onto the rivers
//! operator, code location pods and run pods; step pods never get them.

use anyhow::{Context, bail};
use k8s_openapi::api::core::v1::{
    EnvVar, EnvVarSource, SecretKeySelector, SecretVolumeSource, Volume, VolumeMount,
};

pub const ENV_URL: &str = "RIVERS_ARMADA_URL";
pub const ENV_TLS: &str = "RIVERS_ARMADA_TLS";
pub const ENV_CA_FILE: &str = "RIVERS_ARMADA_CA_FILE";
/// The Secret that holds the CA bundle [`ENV_CA_FILE`] points into. With it
/// set, pods get the Secret mounted at that file's directory.
pub const ENV_CA_SECRET_NAME: &str = "RIVERS_ARMADA_CA_SECRET_NAME";
pub const ENV_LOOKOUT_URL: &str = "RIVERS_ARMADA_LOOKOUT_URL";
/// SurrealDB address as seen from worker clusters; replaces the home
/// cluster's address on step pods.
pub const ENV_WORKER_SURREAL_ENDPOINT: &str = "RIVERS_ARMADA_WORKER_SURREAL_ENDPOINT";
/// Address of the rivers UI as users reach it, for links from a job in
/// Armada's UI back to its run.
pub const ENV_RIVERS_URL: &str = "RIVERS_ARMADA_RIVERS_URL";
pub const ENV_AUTH_TYPE: &str = "RIVERS_ARMADA_AUTH_TYPE";
/// The Secret, and the key in it, that hold the one secret of the auth type
/// (the password, the token or the client secret). With these set, pods get
/// the secret by reference instead of as a value in their spec.
pub const ENV_AUTH_SECRET_NAME: &str = "RIVERS_ARMADA_AUTH_SECRET_NAME";
pub const ENV_AUTH_SECRET_KEY: &str = "RIVERS_ARMADA_AUTH_SECRET_KEY";
pub const ENV_USERNAME: &str = "RIVERS_ARMADA_USERNAME";
pub const ENV_PASSWORD: &str = "RIVERS_ARMADA_PASSWORD";
pub const ENV_TOKEN: &str = "RIVERS_ARMADA_TOKEN";
pub const ENV_OIDC_TOKEN_URL: &str = "RIVERS_ARMADA_OIDC_TOKEN_URL";
pub const ENV_OIDC_CLIENT_ID: &str = "RIVERS_ARMADA_OIDC_CLIENT_ID";
pub const ENV_OIDC_CLIENT_SECRET: &str = "RIVERS_ARMADA_OIDC_CLIENT_SECRET";
pub const ENV_OIDC_SCOPES: &str = "RIVERS_ARMADA_OIDC_SCOPES";

/// Every variable of the connection, so a pod builder can copy them from one
/// pod to the next or leave them all out.
pub const CONNECTION_ENV: [&str; 17] = [
    ENV_URL,
    ENV_TLS,
    ENV_CA_FILE,
    ENV_CA_SECRET_NAME,
    ENV_LOOKOUT_URL,
    ENV_WORKER_SURREAL_ENDPOINT,
    ENV_RIVERS_URL,
    ENV_AUTH_TYPE,
    ENV_AUTH_SECRET_NAME,
    ENV_AUTH_SECRET_KEY,
    ENV_USERNAME,
    ENV_PASSWORD,
    ENV_TOKEN,
    ENV_OIDC_TOKEN_URL,
    ENV_OIDC_CLIENT_ID,
    ENV_OIDC_CLIENT_SECRET,
    ENV_OIDC_SCOPES,
];

/// The variables that carry a secret, one per auth type.
const SECRET_ENV: [&str; 3] = [ENV_PASSWORD, ENV_TOKEN, ENV_OIDC_CLIENT_SECRET];

/// The connection as env for a pod this process creates (a code location pod
/// or a run pod), from this process's own environment. Empty when the
/// installation has no Armada.
///
/// The secret of the auth type goes by `secretKeyRef` when the installation
/// names its Secret, so it never lands in a pod spec; the two coordinates
/// travel along.
pub fn connection_pod_env(get: &dyn Fn(&str) -> Option<String>) -> Vec<EnvVar> {
    let get = |name: &str| get(name).filter(|v| !v.is_empty());
    if get(ENV_URL).is_none() {
        return Vec::new();
    }
    let secret_ref = get(ENV_AUTH_SECRET_NAME).zip(get(ENV_AUTH_SECRET_KEY));
    CONNECTION_ENV
        .iter()
        .filter_map(|&name| {
            let value = get(name)?;
            Some(match &secret_ref {
                Some((secret, key)) if SECRET_ENV.contains(&name) => EnvVar {
                    name: name.to_string(),
                    value_from: Some(EnvVarSource {
                        secret_key_ref: Some(SecretKeySelector {
                            name: secret.clone(),
                            key: key.clone(),
                            optional: None,
                        }),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                _ => EnvVar {
                    name: name.to_string(),
                    value: Some(value),
                    ..Default::default()
                },
            })
        })
        .collect()
}

const CA_VOLUME: &str = "rivers-armada-ca";

/// The CA bundle's Secret as a volume and its mount, for a pod that gets
/// [`connection_pod_env`]. `None` when the installation mounts no CA.
pub fn ca_volume_and_mount(get: &dyn Fn(&str) -> Option<String>) -> Option<(Volume, VolumeMount)> {
    let get = |name: &str| get(name).filter(|v| !v.is_empty());
    get(ENV_URL)?;
    let secret = get(ENV_CA_SECRET_NAME)?;
    let file = get(ENV_CA_FILE)?;
    let dir = std::path::Path::new(&file).parent()?.to_str()?.to_string();
    Some((
        Volume {
            name: CA_VOLUME.to_string(),
            secret: Some(SecretVolumeSource {
                secret_name: Some(secret),
                ..Default::default()
            }),
            ..Default::default()
        },
        VolumeMount {
            name: CA_VOLUME.to_string(),
            mount_path: dir,
            read_only: Some(true),
            ..Default::default()
        },
    ))
}

/// `volumes` plus the CA volume of this process's Armada connection.
pub fn with_ca_volume(volumes: Option<Vec<Volume>>) -> Option<Vec<Volume>> {
    match ca_volume_and_mount(&|name| std::env::var(name).ok()) {
        Some((volume, _)) => {
            let mut volumes = volumes.unwrap_or_default();
            volumes.push(volume);
            Some(volumes)
        }
        None => volumes,
    }
}

/// `mounts` plus the mount of the CA volume.
pub fn with_ca_mount(mounts: Option<Vec<VolumeMount>>) -> Option<Vec<VolumeMount>> {
    match ca_volume_and_mount(&|name| std::env::var(name).ok()) {
        Some((_, mount)) => {
            let mut mounts = mounts.unwrap_or_default();
            mounts.push(mount);
            Some(mounts)
        }
        None => mounts,
    }
}

/// Where Kubernetes mounts a pod's service account token and cluster CA.
const SERVICE_ACCOUNT_DIR: &str = "/var/run/secrets/kubernetes.io/serviceaccount";

#[derive(Clone, PartialEq, Eq)]
pub enum Auth {
    /// No credentials. For a local Armada only.
    None,
    Basic {
        username: String,
        password: String,
    },
    /// A fixed bearer token.
    Bearer {
        token: String,
    },
    /// OAuth2 client-credentials grant against `token_url`.
    Oidc {
        token_url: String,
        client_id: String,
        client_secret: String,
        scopes: Vec<String>,
    },
    /// The pod's own service account token, which Armada has the issuing
    /// cluster review.
    Kubernetes {
        token_file: String,
        ca_file: String,
    },
}

impl std::fmt::Debug for Auth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Auth::None => "Auth::None",
            Auth::Basic { .. } => "Auth::Basic",
            Auth::Bearer { .. } => "Auth::Bearer",
            Auth::Oidc { .. } => "Auth::Oidc",
            Auth::Kubernetes { .. } => "Auth::Kubernetes",
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArmadaConfig {
    /// `host:port` of the Armada server's gRPC API.
    pub url: String,
    pub tls: bool,
    /// PEM bundle that signs the server's certificate; system roots when unset.
    pub ca_file: Option<String>,
    /// Base address of Armada's UI, for links to a job.
    pub lookout_url: Option<String>,
    pub worker_surreal_endpoint: Option<String>,
    /// Base address of the rivers UI, for links from Armada to a run.
    pub rivers_url: Option<String>,
    pub auth: Auth,
}

impl ArmadaConfig {
    /// The connection of this process, or `None` when the installation has no
    /// Armada configured.
    pub fn from_env() -> anyhow::Result<Option<Self>> {
        Self::from_lookup(&|name| std::env::var(name).ok())
    }

    pub fn from_lookup(get: &dyn Fn(&str) -> Option<String>) -> anyhow::Result<Option<Self>> {
        let get = |name: &str| get(name).filter(|v| !v.is_empty());
        let Some(url) = get(ENV_URL) else {
            return Ok(None);
        };
        let required = |name: &str, auth_type: &str| {
            get(name)
                .with_context(|| format!("{name} is required for Armada auth type '{auth_type}'"))
        };
        let auth_type = get(ENV_AUTH_TYPE).unwrap_or_else(|| "none".to_string());
        let auth = match auth_type.as_str() {
            "none" => Auth::None,
            "basic" => Auth::Basic {
                username: required(ENV_USERNAME, "basic")?,
                password: required(ENV_PASSWORD, "basic")?,
            },
            "bearer" => Auth::Bearer {
                token: required(ENV_TOKEN, "bearer")?,
            },
            "oidc" => Auth::Oidc {
                token_url: required(ENV_OIDC_TOKEN_URL, "oidc")?,
                client_id: required(ENV_OIDC_CLIENT_ID, "oidc")?,
                client_secret: required(ENV_OIDC_CLIENT_SECRET, "oidc")?,
                scopes: get(ENV_OIDC_SCOPES)
                    .map(|s| s.split_whitespace().map(str::to_string).collect())
                    .unwrap_or_default(),
            },
            "kubernetes" => Auth::Kubernetes {
                token_file: format!("{SERVICE_ACCOUNT_DIR}/token"),
                ca_file: format!("{SERVICE_ACCOUNT_DIR}/ca.crt"),
            },
            other => bail!(
                "unknown {ENV_AUTH_TYPE} '{other}'; expected none, basic, bearer, oidc or kubernetes"
            ),
        };
        let tls = match get(ENV_TLS).as_deref() {
            None => true,
            Some("true" | "1") => true,
            Some("false" | "0") => false,
            Some(other) => bail!("{ENV_TLS} must be true or false, got '{other}'"),
        };
        Ok(Some(Self {
            url,
            tls,
            ca_file: get(ENV_CA_FILE),
            lookout_url: get(ENV_LOOKOUT_URL),
            worker_surreal_endpoint: get(ENV_WORKER_SURREAL_ENDPOINT),
            rivers_url: get(ENV_RIVERS_URL),
            auth,
        }))
    }

    /// The endpoint with the scheme the Armada client expects.
    pub fn endpoint(&self) -> String {
        if self.url.contains("://") {
            self.url.clone()
        } else if self.tls {
            format!("https://{}", self.url)
        } else {
            format!("http://{}", self.url)
        }
    }

    /// Address of a job in Armada's UI, when the installation says where the
    /// UI is. The path is Lookout's own `/jobs/:jobId` route.
    pub fn job_url(&self, job_id: &str) -> Option<String> {
        self.lookout_url
            .as_deref()
            .map(|base| format!("{}/jobs/{job_id}", base.trim_end_matches('/')))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    fn config(vars: &[(&str, &str)]) -> anyhow::Result<Option<ArmadaConfig>> {
        let vars: HashMap<String, String> = vars
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        ArmadaConfig::from_lookup(&|name| vars.get(name).cloned())
    }

    #[test]
    fn no_url_means_no_armada() {
        assert_eq!(config(&[]).unwrap(), None);
        assert_eq!(config(&[(ENV_URL, "")]).unwrap(), None);
    }

    #[test]
    fn defaults_to_tls_and_no_credentials() {
        let cfg = config(&[(ENV_URL, "armada.example.com:443")])
            .unwrap()
            .unwrap();
        assert!(cfg.tls);
        assert_eq!(cfg.auth, Auth::None);
        assert_eq!(cfg.endpoint(), "https://armada.example.com:443");
        assert_eq!(cfg.job_url("01abc"), None);
    }

    #[test]
    fn plaintext_endpoint_and_lookout_link() {
        let cfg = config(&[
            (ENV_URL, "localhost:50051"),
            (ENV_TLS, "false"),
            (ENV_LOOKOUT_URL, "https://lookout.example.com/"),
        ])
        .unwrap()
        .unwrap();
        assert_eq!(cfg.endpoint(), "http://localhost:50051");
        assert_eq!(
            cfg.job_url("01abc").as_deref(),
            Some("https://lookout.example.com/jobs/01abc")
        );
    }

    #[test]
    fn auth_types_need_their_settings() {
        let err = config(&[(ENV_URL, "a:1"), (ENV_AUTH_TYPE, "basic")]).unwrap_err();
        assert!(err.to_string().contains(ENV_USERNAME), "{err}");
        let err = config(&[(ENV_URL, "a:1"), (ENV_AUTH_TYPE, "oidc")]).unwrap_err();
        assert!(err.to_string().contains(ENV_OIDC_TOKEN_URL), "{err}");
        let err = config(&[(ENV_URL, "a:1"), (ENV_AUTH_TYPE, "kerberos")]).unwrap_err();
        assert!(err.to_string().contains("kerberos"), "{err}");
    }

    fn pod_env(vars: &[(&str, &str)]) -> Vec<EnvVar> {
        let vars: HashMap<String, String> = vars
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        connection_pod_env(&|name| vars.get(name).cloned())
    }

    #[test]
    fn the_ca_secret_is_mounted_where_the_ca_file_points() {
        let vars: HashMap<String, String> = [
            (ENV_URL, "a:1"),
            (ENV_CA_FILE, "/etc/rivers/armada-ca/ca.crt"),
            (ENV_CA_SECRET_NAME, "armada-ca"),
        ]
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        let (volume, mount) = ca_volume_and_mount(&|name| vars.get(name).cloned()).unwrap();
        assert_eq!(
            volume.secret.unwrap().secret_name.as_deref(),
            Some("armada-ca")
        );
        assert_eq!(mount.name, volume.name);
        assert_eq!(mount.mount_path, "/etc/rivers/armada-ca");
        assert_eq!(mount.read_only, Some(true));

        // A CA file with no Secret is the image's own file: nothing to mount.
        let no_secret = |name: &str| {
            (name != ENV_CA_SECRET_NAME)
                .then(|| vars.get(name).cloned())
                .flatten()
        };
        assert!(ca_volume_and_mount(&no_secret).is_none());
    }

    #[test]
    fn pods_get_no_connection_without_an_armada() {
        assert!(pod_env(&[(ENV_AUTH_TYPE, "bearer"), (ENV_TOKEN, "t")]).is_empty());
    }

    #[test]
    fn pods_get_the_secret_by_reference_when_its_secret_is_named() {
        let env = pod_env(&[
            (ENV_URL, "a:1"),
            (ENV_AUTH_TYPE, "bearer"),
            (ENV_TOKEN, "t0ken"),
            (ENV_AUTH_SECRET_NAME, "armada-auth"),
            (ENV_AUTH_SECRET_KEY, "token"),
        ]);
        let token = env.iter().find(|e| e.name == ENV_TOKEN).unwrap();
        assert_eq!(token.value, None);
        let selector = token
            .value_from
            .as_ref()
            .and_then(|s| s.secret_key_ref.as_ref())
            .unwrap();
        assert_eq!(
            (selector.name.as_str(), selector.key.as_str()),
            ("armada-auth", "token")
        );
        assert!(
            !format!("{env:?}").contains("t0ken"),
            "the token stays out of the pod spec"
        );
        let names: Vec<&str> = env.iter().map(|e| e.name.as_str()).collect();
        assert_eq!(
            names,
            [
                ENV_URL,
                ENV_AUTH_TYPE,
                ENV_AUTH_SECRET_NAME,
                ENV_AUTH_SECRET_KEY,
                ENV_TOKEN
            ]
        );
    }

    #[test]
    fn pods_get_a_secret_as_a_value_only_without_a_named_secret() {
        let env = pod_env(&[
            (ENV_URL, "a:1"),
            (ENV_AUTH_TYPE, "bearer"),
            (ENV_TOKEN, "t0ken"),
        ]);
        let token = env.iter().find(|e| e.name == ENV_TOKEN).unwrap();
        assert_eq!(token.value.as_deref(), Some("t0ken"));
    }

    #[test]
    fn oidc_scopes_are_space_separated() {
        let cfg = config(&[
            (ENV_URL, "a:1"),
            (ENV_AUTH_TYPE, "oidc"),
            (ENV_OIDC_TOKEN_URL, "https://idp/token"),
            (ENV_OIDC_CLIENT_ID, "rivers"),
            (ENV_OIDC_CLIENT_SECRET, "s3cret"),
            (ENV_OIDC_SCOPES, "armada  openid"),
        ])
        .unwrap()
        .unwrap();
        let Auth::Oidc { scopes, .. } = &cfg.auth else {
            panic!("expected oidc, got {:?}", cfg.auth);
        };
        assert_eq!(scopes, &["armada", "openid"]);
        assert!(
            !format!("{cfg:?}").contains("s3cret"),
            "secrets stay out of Debug"
        );
    }

    #[test]
    fn kubernetes_auth_reads_the_mounted_service_account() {
        let cfg = config(&[(ENV_URL, "a:1"), (ENV_AUTH_TYPE, "kubernetes")])
            .unwrap()
            .unwrap();
        assert_eq!(
            cfg.auth,
            Auth::Kubernetes {
                token_file: "/var/run/secrets/kubernetes.io/serviceaccount/token".into(),
                ca_file: "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt".into(),
            }
        );
    }
}
