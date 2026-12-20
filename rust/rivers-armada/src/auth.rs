//! Token providers for the authentication types the Armada server accepts.
//! Each returns the full `authorization` header value; an empty value sends
//! no header.

use std::time::{Duration, Instant};

use armada_client::{BasicAuthProvider, Error, StaticTokenProvider, TokenProvider};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use futures::future::BoxFuture;
use serde::Deserialize;
use tokio::sync::Mutex;

use crate::config::Auth;

pub type BoxedTokenProvider = Box<dyn TokenProvider + Send + Sync>;

pub fn token_provider(auth: &Auth) -> BoxedTokenProvider {
    match auth {
        Auth::None => Box::new(StaticTokenProvider::new("")),
        Auth::Basic { username, password } => Box::new(BasicAuthProvider::new(username, password)),
        Auth::Bearer { token } => Box::new(StaticTokenProvider::new(token.clone())),
        Auth::Oidc {
            token_url,
            client_id,
            client_secret,
            scopes,
        } => Box::new(OidcClientCredentials {
            token_url: token_url.clone(),
            client_id: client_id.clone(),
            client_secret: client_secret.clone(),
            scopes: scopes.clone(),
            http: reqwest::Client::new(),
            cached: Mutex::new(None),
        }),
        Auth::Kubernetes {
            token_file,
            ca_file,
        } => Box::new(KubernetesServiceAccount {
            token_file: token_file.clone(),
            ca_file: ca_file.clone(),
        }),
    }
}

/// The pod's service account token and cluster CA in the `KubernetesAuth`
/// header Armada's server parses (`internal/common/auth/kubernetes.go`):
/// unpadded URL-safe base64 of `{"token": ..., "ca": <base64 of the CA>}`.
/// Read on every call, because Kubernetes rotates the mounted token.
struct KubernetesServiceAccount {
    token_file: String,
    ca_file: String,
}

pub(crate) fn kubernetes_auth_header(token: &str, ca: &[u8]) -> String {
    let body = serde_json::json!({
        "token": token.trim(),
        "ca": URL_SAFE_NO_PAD.encode(ca),
    });
    format!(
        "KubernetesAuth {}",
        URL_SAFE_NO_PAD.encode(body.to_string())
    )
}

impl TokenProvider for KubernetesServiceAccount {
    fn token(&self) -> BoxFuture<'_, Result<String, Error>> {
        Box::pin(async move {
            let read = |path: &str| {
                std::fs::read(path).map_err(|e| {
                    Error::auth(format!(
                        "could not read the service account file {path}: {e}"
                    ))
                })
            };
            let token = String::from_utf8(read(&self.token_file)?)
                .map_err(|_| Error::auth("the service account token is not UTF-8"))?;
            Ok(kubernetes_auth_header(&token, &read(&self.ca_file)?))
        })
    }
}

/// OAuth2 client-credentials grant. The token is kept until shortly before it
/// expires.
struct OidcClientCredentials {
    token_url: String,
    client_id: String,
    client_secret: String,
    scopes: Vec<String>,
    http: reqwest::Client,
    cached: Mutex<Option<(String, Instant)>>,
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    #[serde(default)]
    expires_in: Option<u64>,
}

/// How long before its expiry a token stops being reused.
const EXPIRY_MARGIN: Duration = Duration::from_secs(30);
/// Lifetime assumed for a token whose response names none.
const DEFAULT_LIFETIME: Duration = Duration::from_secs(300);

impl OidcClientCredentials {
    async fn fetch(&self) -> Result<(String, Instant), Error> {
        let body = {
            let mut form = url::form_urlencoded::Serializer::new(String::new());
            form.append_pair("grant_type", "client_credentials")
                .append_pair("client_id", &self.client_id)
                .append_pair("client_secret", &self.client_secret);
            if !self.scopes.is_empty() {
                form.append_pair("scope", &self.scopes.join(" "));
            }
            form.finish()
        };
        let response = self
            .http
            .post(&self.token_url)
            .header("content-type", "application/x-www-form-urlencoded")
            .body(body)
            .send()
            .await
            .map_err(|e| Error::auth(format!("token request to {} failed: {e}", self.token_url)))?;
        let status = response.status();
        if !status.is_success() {
            return Err(Error::auth(format!(
                "token request to {} was refused with status {status}",
                self.token_url
            )));
        }
        let token: TokenResponse = response
            .json()
            .await
            .map_err(|e| Error::auth(format!("unreadable token response: {e}")))?;
        let lifetime = token
            .expires_in
            .map(Duration::from_secs)
            .unwrap_or(DEFAULT_LIFETIME);
        Ok((
            format!("Bearer {}", token.access_token),
            Instant::now() + lifetime.saturating_sub(EXPIRY_MARGIN),
        ))
    }
}

impl TokenProvider for OidcClientCredentials {
    fn token(&self) -> BoxFuture<'_, Result<String, Error>> {
        Box::pin(async move {
            let mut cached = self.cached.lock().await;
            if let Some((header, good_until)) = cached.as_ref()
                && Instant::now() < *good_until
            {
                return Ok(header.clone());
            }
            let fresh = self.fetch().await?;
            *cached = Some(fresh.clone());
            Ok(fresh.0)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kubernetes_header_is_what_armada_parses() {
        let header = kubernetes_auth_header("tok.en\n", b"-----BEGIN CERTIFICATE-----");
        let encoded = header.strip_prefix("KubernetesAuth ").unwrap();
        let body: serde_json::Value =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(encoded).unwrap()).unwrap();
        assert_eq!(body["token"], "tok.en");
        let ca = URL_SAFE_NO_PAD
            .decode(body["ca"].as_str().unwrap())
            .unwrap();
        assert_eq!(ca, b"-----BEGIN CERTIFICATE-----");
    }

    #[tokio::test]
    async fn no_auth_sends_no_header() {
        assert_eq!(token_provider(&Auth::None).token().await.unwrap(), "");
    }

    #[tokio::test]
    async fn bearer_and_basic_headers() {
        let bearer = token_provider(&Auth::Bearer {
            token: "abc".into(),
        });
        assert_eq!(bearer.token().await.unwrap(), "Bearer abc");
        let basic = token_provider(&Auth::Basic {
            username: "u".into(),
            password: "p".into(),
        });
        assert_eq!(basic.token().await.unwrap(), "Basic dTpw");
    }
}
