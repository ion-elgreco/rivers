//! Connecting to the Armada server of this installation.

use std::sync::Arc;

use anyhow::Context;
use armada_client::{ArmadaClient, TokenProvider};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};

use crate::auth::{BoxedTokenProvider, token_provider};
use crate::config::ArmadaConfig;
use crate::wire::{EventStreamMessage, JobSetRequest};

/// The Armada connection of a process: Armada's own client for submitting and
/// cancelling, and the event stream of a job set.
#[derive(Clone)]
pub struct Armada {
    pub client: ArmadaClient,
    channel: Channel,
    tokens: Arc<BoxedTokenProvider>,
    pub config: ArmadaConfig,
}

fn tls_config(config: &ArmadaConfig) -> anyhow::Result<Option<ClientTlsConfig>> {
    if !config.tls {
        return Ok(None);
    }
    Ok(Some(match &config.ca_file {
        Some(ca_file) => {
            let pem = std::fs::read(ca_file)
                .with_context(|| format!("could not read the Armada CA bundle {ca_file}"))?;
            ClientTlsConfig::new().ca_certificate(Certificate::from_pem(pem))
        }
        None => ClientTlsConfig::new().with_native_roots(),
    }))
}

pub async fn connect(config: &ArmadaConfig) -> anyhow::Result<Armada> {
    let endpoint = config.endpoint();
    let tls = tls_config(config)?;
    let client = match &tls {
        None => ArmadaClient::connect(endpoint.clone(), token_provider(&config.auth)).await,
        Some(tls) => {
            ArmadaClient::connect_tls_with_config(
                endpoint.clone(),
                tls.clone(),
                token_provider(&config.auth),
            )
            .await
        }
    }
    .with_context(|| format!("could not connect to Armada at {endpoint}"))?;

    let mut channel = Endpoint::from_shared(endpoint.clone())
        .with_context(|| format!("invalid Armada address {endpoint}"))?;
    if let Some(tls) = tls {
        channel = channel.tls_config(tls)?;
    }
    Ok(Armada {
        client,
        channel: channel.connect_lazy(),
        tokens: Arc::new(token_provider(&config.auth)),
        config: config.clone(),
    })
}

impl Armada {
    /// Every event of a job set after `from_message_id` (from the start when
    /// `None`), staying open for new ones. A job set that does not exist yet
    /// is not an error, so the stream can be opened before the first submit.
    pub async fn watch(
        &self,
        queue: &str,
        job_set_id: &str,
        from_message_id: Option<String>,
    ) -> anyhow::Result<BoxStream<'static, anyhow::Result<EventStreamMessage>>> {
        let mut request = tonic::Request::new(JobSetRequest {
            id: job_set_id.to_string(),
            queue: queue.to_string(),
            from_message_id: from_message_id.unwrap_or_default(),
            watch: true,
            error_if_missing: false,
        });
        let token = self
            .tokens
            .token()
            .await
            .context("could not obtain Armada credentials")?;
        if !token.is_empty() {
            request.metadata_mut().insert(
                "authorization",
                token
                    .parse()
                    .context("Armada credentials are not a valid header")?,
            );
        }
        let mut grpc = tonic::client::Grpc::new(self.channel.clone());
        grpc.ready()
            .await
            .context("the Armada connection is not ready")?;
        let stream = grpc
            .server_streaming(
                request,
                http::uri::PathAndQuery::from_static("/api.Event/GetJobSetEvents"),
                tonic_prost::ProstCodec::<JobSetRequest, EventStreamMessage>::default(),
            )
            .await
            .context("could not open the Armada event stream")?
            .into_inner();
        Ok(stream.map_err(anyhow::Error::from).boxed())
    }
}
