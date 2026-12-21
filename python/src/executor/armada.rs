//! Armada executor: each step attempt is an Armada job, scheduled onto
//! whichever worker cluster has capacity. The run pod stays where it is and
//! runs the same retry ladder as on Kubernetes ([`super::step_ladder`]); this
//! module supplies what an attempt is on Armada — a submitted job, and the
//! events of the run's job set that say how it ended.

use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use k8s_openapi::api::core::v1::{EnvVar, EnvVarSource, ResourceFieldSelector};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use pyo3::prelude::*;
use rivers_armada::client::Armada;
use rivers_armada::config::ArmadaConfig;
use rivers_armada::events::JobUpdate;
use rivers_armada::job::{FAIL_FAST_ANNOTATION, StepJob, armada_priority, priority_is_clamped};
use rivers_armada::router::{Router, pump_events};
use rivers_core::execution::compute::Compute;
use rivers_core::execution::retry::{
    ENV_STEP_FAILURE_HOOKS, FailureReason, STEP_FAILURE_HOOKS_ORCHESTRATOR,
};
use rivers_core::storage::any::AnyStorage;
use rivers_core::storage::{
    EventRecord, EventType, ScopedStorageHandle, StorageBackend, queued_meta,
};
use rivers_k8s::env::StoragePodConfig;
use rivers_k8s::executor::{K8sStepExecutorConfig, StepJobOverrides};
use tokio::sync::{OnceCell, mpsc};

use crate::errors::{ConfigurationError, ExecutionError};
use crate::runtime::rt;

use super::dispatch::pool_claim::{ClaimCancelled, PoolGuard};
use super::dispatch::{BatchContext, ExecutorBackend, StepInstance};
use super::event_writer::WriterMsg;
use super::step_ladder::{
    AttemptBackend, AttemptOutcome, POLL_INTERVAL, RemoteStep, record_ladder_ends,
    recorded_outcome, run_steps_to_completion,
};

/// Text of the chart's `rivers.toml`, for a pod that cannot mount the file.
const ENV_CONFIG_INLINE: &str = "RIVERS_CONFIG_INLINE";

/// The step container's memory limit in bytes, filled in by the node
/// (downward API). Set when Armada owns the retries: its retry policy can
/// grow the memory of a job without the pod spec changing.
pub(crate) const ENV_STEP_MEMORY_LIMIT: &str = "RIVERS_STEP_MEMORY_LIMIT_BYTES";

/// How long a job Armada reports as succeeded may take to show its
/// `StepSuccess` in storage before the attempt counts as lost.
const SUCCESS_GRACE: Duration = Duration::from_secs(30);
/// How long a failed job's own `StepFailure` may take to show in storage
/// before the reason is taken from Armada's event instead.
const FAILURE_GRACE: Duration = Duration::from_secs(8);
/// Times one attempt is resubmitted after Armada preempted it, before the
/// preemption counts as the attempt's failure. Preemption is Armada taking
/// capacity back, not the step failing, so it does not use the retry policy's
/// budget.
const PREEMPTION_RESUBMITS: u32 = 3;

/// Who retries a failed step.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetryMode {
    /// Armada re-runs what its queue policy covers; rivers runs the step's
    /// `RetryPolicy` over every attempt that ends for good.
    Hybrid,
    /// Rivers only: jobs are submitted fail-fast.
    Rivers,
    /// Armada only: the step's `RetryPolicy` is ignored.
    Armada,
}

impl RetryMode {
    pub(crate) fn parse(value: &str) -> PyResult<Self> {
        match value {
            "hybrid" => Ok(Self::Hybrid),
            "rivers" => Ok(Self::Rivers),
            "armada" => Ok(Self::Armada),
            other => Err(ConfigurationError::new_err(format!(
                "unknown retries mode '{other}' for Executor.armada(); \
                 expected 'hybrid', 'rivers' or 'armada'"
            ))),
        }
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Hybrid => "hybrid",
            Self::Rivers => "rivers",
            Self::Armada => "armada",
        }
    }
}

pub(crate) struct ArmadaBackend {
    pub queue: String,
    pub worker_image: Option<String>,
    pub namespace: String,
    pub service_account: String,
    pub worker_cpu: String,
    pub worker_memory: String,
    pub priority_class: Option<String>,
    pub priority_base: i64,
    pub retries: RetryMode,
    /// Armada floating resource of each pool that Armada counts.
    pub pool_resources: HashMap<String, String>,
}

/// Process-scoped Armada connection: one per run pod, not per level batch.
async fn shared_armada() -> anyhow::Result<Armada> {
    static ARMADA: OnceCell<Armada> = OnceCell::const_new();
    ARMADA
        .get_or_try_init(|| async {
            let config = ArmadaConfig::from_env()?.ok_or_else(|| {
                anyhow::anyhow!(
                    "the Armada executor needs an Armada connection: set {} (the home \
                     chart's `armada.url`)",
                    rivers_armada::config::ENV_URL
                )
            })?;
            rivers_armada::client::connect(&config).await
        })
        .await
        .cloned()
}

/// `CodeLocation.spec.env`, when this process runs as a run pod. Outside
/// Kubernetes (local development against an Armada) there is none.
async fn code_location_env() -> anyhow::Result<Vec<EnvVar>> {
    if rivers_k8s::env::detect_code_location_name().is_none() {
        return Ok(Vec::new());
    }
    let client = super::kubernetes::shared_kube_client().await?;
    super::kubernetes::fetch_code_location_env(&client).await
}

fn value_env(name: &str, value: impl Into<String>) -> EnvVar {
    EnvVar {
        name: name.to_string(),
        value: Some(value.into()),
        ..Default::default()
    }
}

/// Where step pods in a worker cluster find storage. With the URL in a
/// Secret, each cluster's copy of the Secret carries its own address. A
/// SurrealDB server's address is a plain value, and the home cluster's is
/// usually an in-cluster name, so the installation has to say what it is from
/// a worker cluster.
fn worker_storage_config(armada: &ArmadaConfig) -> anyhow::Result<StoragePodConfig> {
    match StoragePodConfig::from_env()? {
        StoragePodConfig::Surreal(mut surreal) => {
            surreal.endpoint = armada.worker_surreal_endpoint.clone().ok_or_else(|| {
                anyhow::anyhow!(
                    "the Armada executor with SurrealDB server storage needs the SurrealDB \
                     address as worker clusters reach it: set {} (the home chart's \
                     `armada.workerSurrealEndpoint`)",
                    rivers_armada::config::ENV_WORKER_SURREAL_ENDPOINT
                )
            })?;
            Ok(StoragePodConfig::Surreal(surreal))
        }
        url_secret => Ok(url_secret),
    }
}

/// The run's page in the rivers UI, when the installation says where the UI is.
fn run_url(armada: &ArmadaConfig, run_id: &str) -> Option<String> {
    let base = armada.rivers_url.as_deref()?;
    Some(format!(
        "{}/locations/{}/{}/runs/{run_id}",
        base.trim_end_matches('/'),
        rivers_k8s::env::current_code_location_namespace(),
        rivers_k8s::env::current_code_location_name(),
    ))
}

impl ArmadaBackend {
    /// Everything a batch needs before its first submission. Fails the whole
    /// batch on a setup the executor cannot run with.
    fn prepare(&self, run_id: &str, storage: &AnyStorage) -> anyhow::Result<ArmadaAttempts> {
        anyhow::ensure!(
            rivers_k8s::env::detect_git_workspace().is_none(),
            "the Armada executor cannot run a git-sourced code location: the checkout lives \
             on a volume that does not exist in worker clusters. Bake the code into the \
             image and pass it as worker_image"
        );
        let worker_image = self.worker_image.clone().ok_or_else(|| {
            anyhow::anyhow!(
                "the Armada executor requires a worker image: set RIVERS_CODE_LOCATION_IMAGE \
                 or pass worker_image to Executor.armada()"
            )
        })?;
        rt().block_on(async {
            let armada = shared_armada().await?;
            let mut extra_env = code_location_env().await?;
            // The chart's rivers.toml is a ConfigMap in the home cluster; a
            // worker cluster has no copy, so the text travels in the spec.
            if let Some(path) = std::env::var(rivers_k8s::env::ENV_CONFIG)
                .ok()
                .filter(|p| !p.is_empty())
            {
                let text = std::fs::read_to_string(&path)
                    .map_err(|e| anyhow::anyhow!("could not read {path}: {e}"))?;
                extra_env.push(value_env(ENV_CONFIG_INLINE, text));
            }
            extra_env.push(value_env(
                super::armada_pools::ENV_STEP_POOLS,
                super::armada_pools::STEP_POOLS_ORCHESTRATOR,
            ));
            if self.retries == RetryMode::Armada {
                extra_env.push(value_env(
                    ENV_STEP_FAILURE_HOOKS,
                    STEP_FAILURE_HOOKS_ORCHESTRATOR,
                ));
            }
            let rivers_priority = storage
                .get_run(run_id)
                .await
                .ok()
                .flatten()
                .map(|run| crate::repository::priority_from_tags(&run.tags))
                .unwrap_or(0) as i64;
            if priority_is_clamped(self.priority_base, rivers_priority) {
                tracing::warn!(
                    target: "rivers::armada",
                    rivers_priority,
                    priority_base = self.priority_base,
                    "rivers/priority is above the executor's priority_base; the run gets \
                     Armada's highest priority and cannot be ordered above a run at the base"
                );
            }
            let config = K8sStepExecutorConfig {
                workspace: None,
                worker_image,
                namespace: self.namespace.clone(),
                service_account: self.service_account.clone(),
                worker_cpu: self.worker_cpu.clone(),
                worker_memory: self.worker_memory.clone(),
                module: std::env::var("RIVERS_MODULE").unwrap_or_default(),
                storage_pod_cfg: worker_storage_config(&armada.config)?,
                otel_pod_cfg: rivers_k8s::env::OtelPodConfig::from_env(),
                // Not mounted: see RIVERS_CONFIG_INLINE above.
                config_file_cfg: rivers_k8s::env::ConfigFilePodConfig::default(),
                run_id: run_id.to_string(),
                run_cr_name: String::new(),
                run_cr_uid: String::new(),
                code_location_id: rivers_k8s::env::current_code_location_id(),
                extra_env,
            };
            Ok(ArmadaAttempts {
                external_job_uri: run_url(&armada.config, run_id),
                armada,
                queue: self.queue.clone(),
                priority: armada_priority(self.priority_base, rivers_priority),
                priority_class: self.priority_class.clone(),
                retries: self.retries,
                pool_resources: self.pool_resources.clone(),
                claims: None,
                storage: None,
                avoid: Mutex::default(),
                router: Arc::new(Router::default()),
                config,
            })
        })
    }
}

/// Runs each step attempt as an Armada job in the run's job set. The job's
/// `client_id` is the attempt's name, so resubmitting it after an
/// orchestrator restart returns the job that already exists.
struct ArmadaAttempts {
    armada: Armada,
    queue: String,
    priority: f64,
    priority_class: Option<String>,
    retries: RetryMode,
    pool_resources: HashMap<String, String>,
    /// What a pool claim needs: the scoped storage handle and the run's
    /// event channel.
    claims: Option<(
        ScopedStorageHandle<AnyStorage>,
        mpsc::UnboundedSender<WriterMsg>,
    )>,
    external_job_uri: Option<String>,
    storage: Option<Arc<AnyStorage>>,
    /// Per step instance, the nodes an attempt died on without a report.
    avoid: Mutex<HashMap<String, BTreeSet<String>>>,
    router: Arc<Router>,
    config: K8sStepExecutorConfig,
}

/// How a submitted job ended, before the ladder's view of it.
enum JobEnd {
    Outcome(AttemptOutcome),
    Preempted,
}

impl ArmadaAttempts {
    fn storage(&self) -> &AnyStorage {
        self.storage.as_ref().expect("storage set before use")
    }

    fn run_id(&self) -> &str {
        &self.config.run_id
    }

    async fn submit(
        &self,
        step: &RemoteStep,
        client_id: String,
        attempt: u32,
        compute: &Compute,
    ) -> anyhow::Result<String> {
        let overrides = StepJobOverrides {
            attempt,
            compute: Some(compute),
            retry_policy: step.policy.as_ref(),
        };
        let (label_name, step_keys, mapping_key) = match &step.mapping_key {
            Some(key) => (
                step.step_name.as_str(),
                vec![step.step_name.clone()],
                Some(key.as_str()),
            ),
            None => (step.instance_name.as_str(), step.event_names.clone(), None),
        };
        let mut pod = rivers_k8s::executor::build_step_pod_spec(
            &self.config,
            &step_keys,
            mapping_key,
            &overrides,
        );
        pod.priority_class_name = self.priority_class.clone();
        if self.retries == RetryMode::Armada
            && let Some(container) = pod.containers.first_mut()
        {
            container.env.get_or_insert_with(Vec::new).push(EnvVar {
                name: ENV_STEP_MEMORY_LIMIT.to_string(),
                value_from: Some(EnvVarSource {
                    resource_field_ref: Some(ResourceFieldSelector {
                        resource: "limits.memory".to_string(),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            });
        }
        // A pool that Armada counts is a resource the job requests: Armada
        // keeps the job queued until that many units are free.
        if let Some(container) = pod.containers.first_mut() {
            let resources = container.resources.get_or_insert_with(Default::default);
            for (pool, slots) in step.pools.iter() {
                if let Some(resource) = self.pool_resources.get(pool) {
                    let quantity = Quantity(slots.to_string());
                    resources
                        .requests
                        .get_or_insert_with(Default::default)
                        .insert(resource.clone(), quantity.clone());
                    resources
                        .limits
                        .get_or_insert_with(Default::default)
                        .insert(resource.clone(), quantity);
                }
            }
        }
        let mut annotations = HashMap::new();
        if self.retries == RetryMode::Rivers {
            annotations.insert(FAIL_FAST_ANNOTATION.to_string(), "true".to_string());
        }
        let item = StepJob {
            client_id,
            namespace: self.config.namespace.clone(),
            priority: self.priority,
            labels: rivers_k8s::executor::step_labels(self.run_id(), label_name, mapping_key)
                .into_iter()
                .collect(),
            annotations,
            external_job_uri: self.external_job_uri.clone(),
            pod_spec: {
                let mut spec = rivers_armada::pod::to_armada_pod_spec(&pod)?;
                rivers_armada::pod::avoid_nodes(
                    &mut spec,
                    &self.avoided_nodes(&step.instance_name),
                );
                spec
            },
        }
        .into_item()?;
        let response = self
            .armada
            .client
            .submit(rivers_armada::armada_client::JobSubmitRequest {
                queue: self.queue.clone(),
                job_set_id: self.run_id().to_string(),
                job_request_items: vec![item],
            })
            .await?;
        let job = response
            .job_response_items
            .into_iter()
            .next()
            .ok_or_else(|| anyhow::anyhow!("Armada returned no job for the submission"))?;
        anyhow::ensure!(
            job.error.is_empty(),
            "Armada rejected the job: {}",
            job.error
        );
        Ok(job.job_id)
    }

    /// Record that the attempt waits in Armada, with where to find it there.
    async fn record_queued(&self, step: &RemoteStep, job_id: &str) {
        let mut metadata = vec![
            (queued_meta::ARMADA_JOB_ID.to_string(), job_id.to_string()),
            (queued_meta::ARMADA_QUEUE.to_string(), self.queue.clone()),
        ];
        if let Some(url) = self.armada.config.job_url(job_id) {
            metadata.push((queued_meta::ARMADA_URL.to_string(), url));
        }
        for name in &step.event_names {
            let _ = self
                .storage()
                .store_event(&EventRecord {
                    code_location_id: self.config.code_location_id.clone(),
                    event_type: EventType::StepQueued,
                    asset_key: Some(name.clone()),
                    run_id: self.run_id().to_string(),
                    partition_key: None,
                    timestamp: rivers_core::util::now_ts(),
                    metadata: metadata.clone(),
                    input_data_versions: vec![],
                })
                .await;
        }
    }

    /// The outcome the pod recorded, waiting up to `grace` for it to land.
    async fn recorded_within(
        &self,
        poll_key: &str,
        baseline_failures: usize,
        grace: Duration,
    ) -> Option<AttemptOutcome> {
        let deadline = tokio::time::Instant::now() + grace;
        loop {
            if let Ok(Some(outcome)) =
                recorded_outcome(self.storage(), self.run_id(), poll_key, baseline_failures).await
            {
                return Some(outcome);
            }
            if tokio::time::Instant::now() >= deadline {
                return None;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    /// Armada decides when the attempt is over — only a terminal job state
    /// ends it — and rivers storage says why.
    async fn wait(
        &self,
        step: &RemoteStep,
        job_id: &str,
        baseline_failures: usize,
        cancelled: &AtomicBool,
    ) -> (JobEnd, Option<String>) {
        let poll_key = step.instance_name.as_str();
        let mut updates = self.router.subscribe(job_id);
        // The node of the job's latest try, and how many tries Armada made.
        let mut ran_on: Option<String> = None;
        let mut armada_tries: u32 = 1;
        let end = loop {
            let update = tokio::select! {
                update = updates.recv() => update,
                _ = tokio::time::sleep(POLL_INTERVAL) => {
                    if cancelled.load(Ordering::Relaxed) {
                        self.cancel(job_id).await;
                        break JobEnd::Outcome(AttemptOutcome::Cancelled);
                    }
                    continue;
                }
            };
            let unreported = |reason| {
                JobEnd::Outcome(AttemptOutcome::Failed {
                    reason,
                    exc_types: vec![],
                    recorded: false,
                })
            };
            match update {
                // The pump lives as long as the batch; a closed channel means
                // the batch is being torn down.
                None => break unreported(FailureReason::Infrastructure),
                Some(JobUpdate::Queued) => {}
                Some(JobUpdate::Running { cluster, node }) => {
                    tracing::info!(
                        target: "rivers::armada",
                        step = %poll_key,
                        job = %job_id,
                        %cluster,
                        %node,
                        "step job running"
                    );
                    ran_on = Some(node).filter(|n| !n.is_empty());
                }
                Some(JobUpdate::RetriedByArmada { reason }) => {
                    tracing::info!(
                        target: "rivers::armada",
                        step = %poll_key,
                        job = %job_id,
                        reason = reason.as_str(),
                        "Armada is retrying the step job"
                    );
                    // With Armada owning the retries they are the step's
                    // attempts, so the timeline shows them like rivers' own.
                    // In hybrid mode they stay inside one rivers attempt.
                    if self.retries == RetryMode::Armada {
                        self.record_armada_retry(step, armada_tries, reason).await;
                    }
                    armada_tries += 1;
                }
                Some(JobUpdate::Succeeded) => {
                    break match self
                        .recorded_within(poll_key, baseline_failures, SUCCESS_GRACE)
                        .await
                    {
                        Some(outcome) => JobEnd::Outcome(outcome),
                        None => {
                            tracing::warn!(
                                target: "rivers::armada",
                                step = %poll_key,
                                job = %job_id,
                                "step job succeeded in Armada but recorded no outcome"
                            );
                            unreported(FailureReason::Infrastructure)
                        }
                    };
                }
                Some(JobUpdate::Failed { reason, message }) => {
                    break match self
                        .recorded_within(poll_key, baseline_failures, FAILURE_GRACE)
                        .await
                    {
                        Some(outcome) => JobEnd::Outcome(outcome),
                        None => {
                            tracing::warn!(
                                target: "rivers::armada",
                                step = %poll_key,
                                job = %job_id,
                                reason = reason.as_str(),
                                %message,
                                "step job failed without a terminal event; classified from Armada"
                            );
                            unreported(reason)
                        }
                    };
                }
                Some(JobUpdate::Preempted) => break JobEnd::Preempted,
                Some(JobUpdate::Cancelled) => break JobEnd::Outcome(AttemptOutcome::Cancelled),
            }
        };
        self.router.unsubscribe(job_id);
        (end, ran_on)
    }

    async fn record_armada_retry(&self, step: &RemoteStep, attempt: u32, reason: FailureReason) {
        for name in &step.event_names {
            let record = super::ops::step_retry_record(
                &self.config.code_location_id,
                self.run_id(),
                name,
                attempt,
                reason,
                Duration::ZERO,
                None,
                rivers_core::util::now_ts(),
            );
            let _ = self.storage().store_event(&record).await;
        }
    }

    /// Nodes this step should not run on again, as a snapshot.
    fn avoided_nodes(&self, instance_name: &str) -> Vec<String> {
        self.avoid
            .lock()
            .expect("avoid lock")
            .get(instance_name)
            .map(|nodes| nodes.iter().cloned().collect())
            .unwrap_or_default()
    }

    /// Claim the step's pools that rivers counts, before its job exists. The
    /// slot is held while the job waits in Armada's queue and while it runs.
    /// `Err` is how the attempt ends when the claim fails.
    async fn claim_pools(&self, step: &RemoteStep) -> Result<Option<PoolGuard>, AttemptOutcome> {
        let pools: Vec<(String, u32)> = step
            .pools
            .iter()
            .filter(|(pool, _)| !self.pool_resources.contains_key(pool))
            .cloned()
            .collect();
        if pools.is_empty() {
            return Ok(None);
        }
        let (storage, events) = self.claims.as_ref().expect("claims set before use");
        match PoolGuard::acquire(
            storage,
            &pools,
            step.asset_scope.as_deref(),
            self.run_id(),
            &step.instance_name,
            events.clone(),
        )
        .await
        {
            Ok(guard) => Ok(Some(guard)),
            Err(e) if e.is::<ClaimCancelled>() => Err(AttemptOutcome::Cancelled),
            Err(e) => {
                tracing::error!(
                    target: "rivers::armada",
                    step = %step.instance_name,
                    error = %format!("{e:#}"),
                    "failed to claim pool slots"
                );
                Err(AttemptOutcome::NotStarted)
            }
        }
    }

    async fn cancel(&self, job_id: &str) {
        let request = rivers_armada::armada_client::api::JobCancelRequest {
            queue: self.queue.clone(),
            job_set_id: self.run_id().to_string(),
            job_ids: vec![job_id.to_string()],
            reason: "rivers run cancelled".to_string(),
            ..Default::default()
        };
        if let Err(e) = self.armada.client.cancel_jobs(request).await {
            tracing::warn!(
                target: "rivers::armada",
                job = %job_id,
                error = %e,
                "failed to cancel the step job in Armada"
            );
        }
    }
}

impl AttemptBackend for ArmadaAttempts {
    const LABEL: &'static str = "Armada";

    fn base_compute(&self) -> Compute {
        Compute {
            cpu: Some(self.config.worker_cpu.clone()),
            memory: Some(self.config.worker_memory.clone()),
            gpu: None,
        }
    }

    async fn run_attempt(
        &self,
        step: &RemoteStep,
        attempt: u32,
        compute: &Compute,
        baseline_failures: usize,
        cancelled: &AtomicBool,
    ) -> AttemptOutcome {
        let name = rivers_k8s::executor::step_attempt_name(
            self.run_id(),
            match &step.mapping_key {
                Some(_) => &step.step_name,
                None => &step.instance_name,
            },
            step.mapping_key.as_deref(),
            attempt,
        );
        let mut preemptions = 0;
        loop {
            let client_id = match preemptions {
                0 => name.clone(),
                n => format!("{name}-p{n}"),
            };
            // Claimed per job, so a preempted job frees its slots while its
            // replacement waits for them again.
            let guard = match self.claim_pools(step).await {
                Ok(guard) => guard,
                Err(outcome) => return outcome,
            };
            let job_id = match self.submit(step, client_id, attempt, compute).await {
                Ok(job_id) => job_id,
                Err(e) => {
                    tracing::error!(
                        target: "rivers::armada",
                        step = %step.instance_name,
                        error = %format!("{e:#}"),
                        "failed to submit step job"
                    );
                    if let Some(guard) = guard {
                        guard.release().await;
                    }
                    return AttemptOutcome::NotStarted;
                }
            };
            self.record_queued(step, &job_id).await;
            let (end, ran_on) = self.wait(step, &job_id, baseline_failures, cancelled).await;
            if let Some(guard) = guard {
                guard.release().await;
            }
            // An attempt that died on a node without reporting anything may
            // have died of the node: the next one goes elsewhere.
            if let (
                JobEnd::Outcome(AttemptOutcome::Failed {
                    reason: FailureReason::Infrastructure,
                    recorded: false,
                    ..
                }),
                Some(node),
            ) = (&end, ran_on)
            {
                self.avoid
                    .lock()
                    .expect("avoid lock")
                    .entry(step.instance_name.clone())
                    .or_default()
                    .insert(node);
            }
            match end {
                JobEnd::Outcome(AttemptOutcome::Failed {
                    reason, exc_types, ..
                }) if self.retries == RetryMode::Armada => {
                    // The pod left its failure hooks to the orchestrator.
                    return AttemptOutcome::Failed {
                        reason,
                        exc_types,
                        recorded: false,
                    };
                }
                JobEnd::Outcome(outcome) => return outcome,
                JobEnd::Preempted
                    if self.retries != RetryMode::Armada && preemptions < PREEMPTION_RESUBMITS =>
                {
                    preemptions += 1;
                    tracing::info!(
                        target: "rivers::armada",
                        step = %step.instance_name,
                        job = %job_id,
                        resubmission = preemptions,
                        "step job was preempted; resubmitting"
                    );
                }
                JobEnd::Preempted => {
                    return AttemptOutcome::Failed {
                        reason: FailureReason::Infrastructure,
                        exc_types: vec![],
                        recorded: false,
                    };
                }
            }
        }
    }

    fn unreported_failure_error(&self, instance_name: &str, reason: FailureReason) -> String {
        match self.retries {
            RetryMode::Armada => format!(
                "Armada step job for '{instance_name}' failed ({})",
                reason.as_str()
            ),
            _ => format!(
                "Armada step pod for '{instance_name}' died before reporting a failure ({})",
                reason.as_str()
            ),
        }
    }
}

impl ExecutorBackend for ArmadaBackend {
    fn run_instances(
        &self,
        py: Python,
        ctx: &mut BatchContext,
        instances: Vec<StepInstance>,
        _max_concurrency: Option<usize>,
        failures: &mut Vec<(String, PyErr)>,
    ) {
        let storage = Arc::clone(ctx.sink.storage.backend());
        let run_id = ctx.scope.run_id.to_string();
        let mut backend = match py.detach(|| self.prepare(&run_id, &storage)) {
            Ok(backend) => backend,
            Err(e) => {
                let err = ExecutionError::new_err(format!("{e:#}"));
                for inst in &instances {
                    ctx.record_failure_no_hooks(&inst.instance_name, err.clone_ref(py), failures);
                }
                return;
            }
        };
        backend.storage = Some(Arc::clone(&storage));
        backend.claims = Some((ctx.sink.storage.clone(), ctx.event_sender()));

        let mut steps = RemoteStep::for_instances(ctx, &instances);
        if self.retries == RetryMode::Armada {
            for step in &mut steps {
                step.policy = None;
            }
        }
        let step_names: HashMap<String, String> = steps
            .iter()
            .map(|s| (s.instance_name.clone(), s.step_name.clone()))
            .collect();
        let code_location_id = backend.config.code_location_id.clone();
        let backend = Arc::new(backend);

        let ends = py.detach(|| {
            rt().block_on(async {
                let pump = tokio::spawn(pump_events(
                    backend.armada.clone(),
                    backend.queue.clone(),
                    run_id.clone(),
                    Arc::clone(&backend.router),
                ));
                // No cap on concurrent attempts: a submitted job waits in
                // Armada's queue, not as a pending pod.
                let ends = run_steps_to_completion(
                    Arc::clone(&backend),
                    storage,
                    run_id.clone(),
                    code_location_id,
                    None,
                    steps,
                )
                .await;
                pump.abort();
                ends
            })
        });

        record_ladder_ends(py, ctx, backend.as_ref(), &step_names, &ends, failures);
    }
}
