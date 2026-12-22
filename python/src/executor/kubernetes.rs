use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::Context;
use k8s_openapi::api::batch::v1::Job;
use k8s_openapi::api::core::v1::{EnvVar, Pod};
use pyo3::prelude::*;
use rivers_core::execution::compute::Compute;
use rivers_core::execution::retry::FailureReason;
use rivers_core::storage::StorageBackend;
use rivers_k8s::crd::code_location::CodeLocation;
use rivers_k8s::executor::StepJobOverrides;
use tokio::sync::OnceCell;

use crate::errors::ExecutionError;
use crate::runtime::rt;

use super::dispatch::{BatchContext, ExecutorBackend, StepInstance};
use super::step_ladder::{
    AttemptBackend, AttemptOutcome, POLL_INTERVAL, RemoteStep, record_ladder_ends,
    recorded_outcome, run_steps_to_completion,
};

pub(crate) struct KubernetesBackend {
    pub worker_image: Option<String>,
    pub max_concurrent_steps: Option<usize>,
    pub namespace: String,
    pub service_account: String,
    pub worker_cpu: String,
    pub worker_memory: String,
    pub module: String,
    pub otel_pod_cfg: rivers_k8s::env::OtelPodConfig,
    pub config_file_cfg: rivers_k8s::env::ConfigFilePodConfig,
    pub run_cr_name: String,
    pub run_cr_uid: String,
    /// Resolved once via [`rivers_k8s::env::current_code_location_id`]
    /// (panics in cloud mode if the operator-injected env is missing).
    pub code_location_id: String,
}

/// Process-scoped kube client. `kube_client::Client` is internally `Arc`-y, so
/// every batch holds a cheap clone of the same underlying connection pool —
/// one `try_default()` per run pod, not per level batch.
pub(super) async fn shared_kube_client() -> anyhow::Result<kube_client::Client> {
    static CLIENT: OnceCell<kube_client::Client> = OnceCell::const_new();
    CLIENT
        .get_or_try_init(|| async {
            kube_client::Client::try_default()
                .await
                .map_err(|e| anyhow::anyhow!("failed to construct in-cluster kube client: {e}"))
        })
        .await
        .cloned()
}

/// `CodeLocation.spec.env`, fetched once per process: the run pod handles a
/// single CodeLocation throughout its lifetime. Forwarded verbatim to step
/// pods so `valueFrom.secretKeyRef` / `configMapKeyRef` / `fieldRef`
/// semantics survive the orchestrator → step-pod hop.
pub(super) async fn fetch_code_location_env(
    client: &kube_client::Client,
) -> anyhow::Result<Vec<EnvVar>> {
    static CACHE: OnceCell<Vec<EnvVar>> = OnceCell::const_new();
    CACHE
        .get_or_try_init(|| async {
            let name = rivers_k8s::env::detect_code_location_name().context(
                "RIVERS_CODE_LOCATION_NAME is required for KubernetesBackend; \
                 the operator stamps it on the run pod from the owning CodeLocation CR",
            )?;
            let namespace = rivers_k8s::env::detect_namespace();
            let api: kube_client::Api<CodeLocation> =
                kube_client::Api::namespaced(client.clone(), &namespace);
            let code_location = api.get(&name).await.map_err(|e| {
                anyhow::anyhow!(
                    "failed to fetch CodeLocation '{name}' in namespace '{namespace}': {e}"
                )
            })?;
            anyhow::Ok(code_location.spec.env)
        })
        .await
        .cloned()
}

impl KubernetesBackend {
    pub fn new(
        worker_image: Option<String>,
        max_concurrent_steps: Option<usize>,
        namespace: String,
        service_account: String,
        worker_cpu: String,
        worker_memory: String,
    ) -> Self {
        let module = std::env::var("RIVERS_MODULE").unwrap_or_default();
        let otel_pod_cfg = rivers_k8s::env::OtelPodConfig::from_env();
        let config_file_cfg = rivers_k8s::env::ConfigFilePodConfig::from_env();
        let run_cr_name = std::env::var("RIVERS_RUN_CR_NAME").unwrap_or_default();
        let run_cr_uid = std::env::var("RIVERS_RUN_CR_UID").unwrap_or_default();
        let code_location_id = rivers_k8s::env::current_code_location_id();

        Self {
            worker_image,
            max_concurrent_steps,
            namespace,
            service_account,
            worker_cpu,
            worker_memory,
            module,
            otel_pod_cfg,
            config_file_cfg,
            run_cr_name,
            run_cr_uid,
            code_location_id,
        }
    }

    /// The step-pod config, with the kube client that creates the step Jobs.
    fn build_config(
        &self,
        run_id: &str,
    ) -> PyResult<(
        kube_client::Client,
        rivers_k8s::executor::K8sStepExecutorConfig,
    )> {
        let worker_image = self.worker_image.clone().ok_or_else(|| {
            crate::errors::ConfigurationError::new_err(
                "Kubernetes executor requires a worker image. Set RIVERS_CODE_LOCATION_IMAGE \
                 env var or pass worker_image to Executor.kubernetes()",
            )
        })?;
        // Read from the run pod's own env (set by the operator), so step pods
        // get the same `secretKeyRef` without the password passing through
        // this process.
        let storage_pod_cfg = rivers_k8s::env::StoragePodConfig::from_env()
            .map_err(|e| crate::errors::ConfigurationError::new_err(format!("{e:#}")))?;
        let (client, extra_env) = rt()
            .block_on(async {
                let client = shared_kube_client().await?;
                let extra_env = fetch_code_location_env(&client).await?;
                anyhow::Ok((client, extra_env))
            })
            .map_err(|e| ExecutionError::new_err(format!("{e}")))?;

        let config = rivers_k8s::executor::K8sStepExecutorConfig {
            workspace: None,
            worker_image,
            namespace: self.namespace.clone(),
            service_account: self.service_account.clone(),
            worker_cpu: self.worker_cpu.clone(),
            worker_memory: self.worker_memory.clone(),
            module: self.module.clone(),
            storage_pod_cfg,
            otel_pod_cfg: self.otel_pod_cfg.clone(),
            config_file_cfg: self.config_file_cfg.clone(),
            run_id: run_id.to_string(),
            run_cr_name: self.run_cr_name.clone(),
            run_cr_uid: self.run_cr_uid.clone(),
            code_location_id: self.code_location_id.clone(),
            extra_env,
        }
        .with_detected_workspace();
        Ok((client, config))
    }
}

async fn create_or_adopt_k8s_job(
    client: &kube_client::Client,
    namespace: &str,
    job: &Job,
) -> anyhow::Result<()> {
    let jobs_api: kube_client::Api<Job> = kube_client::Api::namespaced(client.clone(), namespace);
    let job_name = job.metadata.name.as_deref().unwrap_or("<unnamed>");
    match jobs_api
        .create(&kube_client::api::PostParams::default(), job)
        .await
    {
        Ok(_) => {
            tracing::info!(
                target: "rivers::k8s",
                job = %job_name,
                namespace = %namespace,
                "created step Job"
            );
        }
        Err(kube_client::Error::Api(ref e)) if e.code == 409 => {
            tracing::info!(
                target: "rivers::k8s",
                job = %job_name,
                "step Job already exists — adopting (resume)"
            );
        }
        Err(e) => {
            return Err(e).with_context(|| format!("failed to create step Job {job_name}"));
        }
    }
    Ok(())
}

/// Terminal reason for a failed step pod. An OOM-killed pod dies before the
/// `execute-step` CLI can write any event, so the pod's container status is
/// the only signal — see [`rivers_k8s::classify::classify_termination`].
async fn classify_failed_pod(
    client: &kube_client::Client,
    namespace: &str,
    job_name: &str,
) -> FailureReason {
    let pods: kube_client::Api<Pod> = kube_client::Api::namespaced(client.clone(), namespace);
    let lp = kube_client::api::ListParams::default().labels(&format!("job-name={job_name}"));
    match pods.list(&lp).await {
        Ok(list) => {
            for pod in &list.items {
                let statuses = pod
                    .status
                    .iter()
                    .flat_map(|s| s.container_statuses.iter().flatten());
                for cs in statuses {
                    let terminated = cs
                        .state
                        .as_ref()
                        .and_then(|s| s.terminated.as_ref())
                        .or_else(|| cs.last_state.as_ref().and_then(|s| s.terminated.as_ref()));
                    if let Some(t) = terminated
                        && let Some(reason) = rivers_k8s::classify::classify_termination(
                            t.reason.as_deref(),
                            t.exit_code,
                        )
                    {
                        return reason;
                    }
                }
            }
            FailureReason::Infrastructure
        }
        Err(e) => {
            tracing::warn!(
                target: "rivers::k8s",
                job = %job_name,
                error = %e,
                "failed to list pods for failure classification"
            );
            FailureReason::Infrastructure
        }
    }
}

/// Wait for the current attempt of a step to reach a terminal state.
///
/// Primary signal: the step pod's own events ([`recorded_outcome`]). Fallback:
/// the Job's status — when the Job reports failed and no new event lands within a grace
/// window, classify from the pod instead of hanging forever.
async fn poll_step_attempt(
    client: &kube_client::Client,
    namespace: &str,
    storage: &rivers_core::storage::any::AnyStorage,
    run_id: &str,
    poll_key: &str,
    job_name: &str,
    baseline_failures: usize,
    cancelled: &AtomicBool,
) -> AttemptOutcome {
    // Job status is a fallback signal, checked every other cycle (4s) — two
    // failed observations ≈ 8s grace for a terminal event to land first.
    const EVENT_GRACE_CYCLES: u32 = 2;
    let jobs_api: kube_client::Api<Job> = kube_client::Api::namespaced(client.clone(), namespace);
    let mut job_failed_cycles: u32 = 0;
    let mut cycle: u64 = 0;
    loop {
        cycle += 1;
        match recorded_outcome(storage, run_id, poll_key, baseline_failures).await {
            Ok(Some(outcome)) => return outcome,
            Ok(None) => {}
            Err(e) => {
                tracing::warn!(
                    target: "rivers::k8s",
                    step = %poll_key,
                    error = %e,
                    "failed to poll step events"
                );
            }
        }
        // Flag first (cheap, watcher-maintained); a direct storage read every
        // 30th cycle (~60s) backstops the run's single watcher task.
        if cancelled.load(Ordering::Relaxed)
            || (cycle.is_multiple_of(30) && storage.is_cancelled(run_id).await.unwrap_or(false))
        {
            tracing::info!(
                target: "rivers::k8s",
                step = %poll_key,
                "run cancellation detected, aborting step poll"
            );
            return AttemptOutcome::Cancelled;
        }
        if cycle.is_multiple_of(2) {
            match jobs_api.get_opt(job_name).await {
                Ok(Some(job)) => {
                    let failed = job
                        .status
                        .as_ref()
                        .and_then(|s| s.failed)
                        .unwrap_or_default()
                        > 0;
                    if failed {
                        job_failed_cycles += 1;
                        if job_failed_cycles >= EVENT_GRACE_CYCLES {
                            let reason = classify_failed_pod(client, namespace, job_name).await;
                            tracing::warn!(
                                target: "rivers::k8s",
                                step = %poll_key,
                                job = %job_name,
                                reason = reason.as_str(),
                                "step Job failed without a terminal event; classified from pod status"
                            );
                            return AttemptOutcome::Failed {
                                reason,
                                exc_types: vec![],
                                recorded: false,
                            };
                        }
                    }
                }
                Ok(None) => {}
                Err(e) => {
                    tracing::warn!(
                        target: "rivers::k8s",
                        job = %job_name,
                        error = %e,
                        "failed to poll step Job status"
                    );
                }
            }
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

/// Runs each step attempt as a Kubernetes Job. A finished Job can't re-run,
/// so attempt N gets a `-rN` name; a Job that already exists is adopted, which
/// is how a restarted orchestrator picks up the attempt in flight.
struct K8sAttempts {
    client: kube_client::Client,
    namespace: String,
    storage: Arc<rivers_core::storage::any::AnyStorage>,
    run_id: String,
    config: rivers_k8s::executor::K8sStepExecutorConfig,
}

impl AttemptBackend for K8sAttempts {
    const LABEL: &'static str = "K8s";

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
        let overrides = StepJobOverrides {
            attempt,
            compute: Some(compute),
            retry_policy: step.policy.as_ref(),
        };
        let job = match &step.mapping_key {
            Some(key) => rivers_k8s::executor::build_mapped_step_job_with(
                &self.config,
                &step.step_name,
                key,
                &overrides,
            ),
            None => rivers_k8s::executor::build_step_job_with(
                &self.config,
                &step.instance_name,
                &step.event_names,
                &overrides,
            ),
        };
        let job_name = job.metadata.name.clone().unwrap_or_default();
        if let Err(e) = create_or_adopt_k8s_job(&self.client, &self.namespace, &job).await {
            tracing::error!(
                target: "rivers::k8s",
                step = %step.instance_name,
                error = %e,
                "failed to create step Job"
            );
            return AttemptOutcome::NotStarted;
        }
        poll_step_attempt(
            &self.client,
            &self.namespace,
            &self.storage,
            &self.run_id,
            &step.instance_name,
            &job_name,
            baseline_failures,
            cancelled,
        )
        .await
    }
}

impl ExecutorBackend for KubernetesBackend {
    fn run_instances(
        &self,
        py: Python,
        ctx: &mut BatchContext,
        instances: Vec<StepInstance>,
        _max_concurrency: Option<usize>,
        failures: &mut Vec<(String, PyErr)>,
    ) {
        // Step pods reject an InMemoryIOHandler where a value would cross
        // into or out of them (`OutOfProcess::Kubernetes`).
        let (client, config) = match py.detach(|| self.build_config(ctx.scope.run_id)) {
            Ok(c) => c,
            Err(e) => {
                for inst in &instances {
                    ctx.record_failure_no_hooks(&inst.instance_name, e.clone_ref(py), failures);
                }
                return;
            }
        };

        let steps = RemoteStep::for_instances(ctx, &instances);
        let step_names: HashMap<String, String> = steps
            .iter()
            .map(|s| (s.instance_name.clone(), s.step_name.clone()))
            .collect();
        let max_concurrent = self.max_concurrent_steps;
        let storage = Arc::clone(ctx.sink.storage.backend());
        let run_id = ctx.scope.run_id.to_string();
        let code_location_id = self.code_location_id.clone();
        let backend = Arc::new(K8sAttempts {
            client,
            namespace: self.namespace.clone(),
            storage: Arc::clone(&storage),
            run_id: run_id.clone(),
            config,
        });

        let ends = py.detach(|| {
            rt().block_on(run_steps_to_completion(
                Arc::clone(&backend),
                storage,
                run_id,
                code_location_id,
                max_concurrent,
                steps,
            ))
        });

        record_ladder_ends(py, ctx, backend.as_ref(), &step_names, &ends, failures);
    }
}
