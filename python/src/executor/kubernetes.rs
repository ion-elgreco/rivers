use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::Context;
use k8s_openapi::api::batch::v1::Job;
use k8s_openapi::api::core::v1::{EnvVar, Pod};
use pyo3::prelude::*;
use rivers_core::execution::compute::Compute;
use rivers_core::execution::retry::{
    FailureReason, RetryPolicy, compute_delay, meta as retry_meta, should_retry,
};
use rivers_core::storage::{EventType, StorageBackend};
use rivers_k8s::crd::code_location::CodeLocation;
use rivers_k8s::executor::StepJobOverrides;
use tokio::sync::{OnceCell, Semaphore};
use tokio::task::JoinSet;

use crate::errors::ExecutionError;
use crate::runtime::rt;

use super::dispatch::failure::rng01;
use super::dispatch::{BatchContext, ExecutorBackend, StepInstance};

const POLL_INTERVAL: Duration = Duration::from_secs(2);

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
async fn shared_kube_client() -> anyhow::Result<kube_client::Client> {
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
async fn fetch_code_location_env(client: &kube_client::Client) -> anyhow::Result<Vec<EnvVar>> {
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

/// Fire the failure hooks of a step whose last attempt died before it could
/// (OOM kill, eviction): the pod runs its own hooks on every other final
/// failure, so without this such a step fails silently. The hook sees no
/// `config` — that instance only ever existed in the pod.
fn run_failure_hooks_for_dead_pod(
    py: Python,
    ctx: &BatchContext,
    step_name: Option<&String>,
    instance_name: &str,
    reason: FailureReason,
) {
    // Asset hooks carry materialize semantics; action runs don't fire them.
    if !ctx.scope.plan.is_materialize() {
        return;
    }
    let Some(node) = step_name
        .and_then(|name| ctx.repo.node_map.get(name))
        .filter(|node| node.has_failure_hooks())
    else {
        return;
    };
    super::ops::run_failure_hooks(
        py,
        node,
        instance_name,
        ctx.scope.run_id,
        &format!(
            "K8s step pod for '{instance_name}' died before reporting a failure ({})",
            reason.as_str()
        ),
        node.metadata().cloned(),
        None,
    );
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

/// Slice-sleep a backoff delay, cutting it short when the run-level
/// cancellation flag (maintained by one watcher per run) flips.
async fn sleep_unless_cancelled(cancelled: &AtomicBool, delay: Duration) -> bool {
    const SLICE: Duration = Duration::from_secs(1);
    let deadline = tokio::time::Instant::now() + delay;
    loop {
        if cancelled.load(Ordering::Relaxed) {
            return true;
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return false;
        }
        tokio::time::sleep(remaining.min(SLICE)).await;
    }
}

enum StepPollOutcome {
    Success,
    Failed {
        reason: FailureReason,
        /// MRO class names from the recorded StepFailure event; empty when
        /// the pod died without writing one (e.g. OOM kill).
        exc_types: Vec<String>,
        /// The pod recorded this failure itself. False when it died first and
        /// the reason comes from pod status — then it ran no failure hooks.
        recorded: bool,
    },
    Cancelled,
}

/// How one step instance's retry ladder ended.
struct StepLadderEnd {
    instance_name: String,
    success: bool,
    /// Reason of a final failure whose pod died before recording it (OOM
    /// kill, eviction). The pod fires the failure hooks of every other final
    /// failure; for this one the run pod has to.
    died_unrecorded: Option<FailureReason>,
}

impl StepLadderEnd {
    fn succeeded(instance_name: String) -> Self {
        Self {
            instance_name,
            success: true,
            died_unrecorded: None,
        }
    }

    /// Failed with nothing left for the run pod to do: the pod reported the
    /// failure (and ran its hooks), the run was cancelled, or the step never
    /// started.
    fn failed(instance_name: String) -> Self {
        Self {
            instance_name,
            success: false,
            died_unrecorded: None,
        }
    }

    /// The ladder gave up on a failure classified as `reason`.
    fn gave_up(instance_name: String, reason: FailureReason, recorded: bool) -> Self {
        Self {
            instance_name,
            success: false,
            died_unrecorded: (!recorded && reason != FailureReason::Cancelled).then_some(reason),
        }
    }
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
/// Primary signal: the step pod's own events — any `StepSuccess` settles the
/// ladder (a step succeeds at most once), and a `StepFailure` beyond
/// `baseline_failures` (the count when this attempt started) is this attempt's
/// failure. Counting new-since-baseline rather than indexing by attempt number
/// matters because an OOM-killed pod writes *no* event. Fallback: the Job's
/// status — when the Job reports failed and no new event lands within a grace
/// window, classify from the pod instead of hanging forever.
async fn poll_step_attempt(
    client: &kube_client::Client,
    namespace: &str,
    storage: &Arc<rivers_core::storage::any::AnyStorage>,
    run_id: &str,
    poll_key: &str,
    job_name: &str,
    baseline_failures: usize,
    cancelled: &AtomicBool,
) -> StepPollOutcome {
    // Job status is a fallback signal, checked every other cycle (4s) — two
    // failed observations ≈ 8s grace for a terminal event to land first.
    const EVENT_GRACE_CYCLES: u32 = 2;
    let jobs_api: kube_client::Api<Job> = kube_client::Api::namespaced(client.clone(), namespace);
    let mut job_failed_cycles: u32 = 0;
    let mut cycle: u64 = 0;
    loop {
        cycle += 1;
        match storage.get_step_terminal_events(run_id, poll_key).await {
            Ok(events) => {
                if events
                    .iter()
                    .any(|ev| matches!(ev.event_type, EventType::StepSuccess))
                {
                    return StepPollOutcome::Success;
                }
                // Step-level failures only — per-partition failure marks
                // (partition_key set) can land mid-attempt on a step that
                // still succeeds.
                let failures: Vec<_> = events
                    .iter()
                    .filter(|ev| {
                        matches!(ev.event_type, EventType::StepFailure)
                            && ev.partition_key.is_none()
                    })
                    .collect();
                if failures.len() > baseline_failures {
                    // The pod records a reason when it can; absent = ordinary
                    // user error.
                    let last = failures.last();
                    let reason = last
                        .and_then(|ev| retry_meta::value(&ev.metadata, retry_meta::REASON))
                        .and_then(FailureReason::parse)
                        .unwrap_or(FailureReason::Error);
                    let exc_types = last
                        .and_then(|ev| retry_meta::value(&ev.metadata, retry_meta::EXC_TYPE))
                        .map(retry_meta::decode_exc_types)
                        .unwrap_or_default();
                    return StepPollOutcome::Failed {
                        reason,
                        exc_types,
                        recorded: true,
                    };
                }
            }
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
            return StepPollOutcome::Cancelled;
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
                            return StepPollOutcome::Failed {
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

struct StepJobSpec {
    instance_name: String,
    step_name: String,
    /// Every event/output name the step covers — multi-asset steps carry one
    /// per output. The pod materializes all of them; retry events fan to each.
    event_names: Vec<String>,
    mapping_key: Option<String>,
    policy: Option<RetryPolicy>,
    /// Per-asset compute; axes left unset fall back to the executor's
    /// worker_cpu / worker_memory.
    compute: Option<Compute>,
}

/// Run one step instance to completion, re-creating its Job per retry attempt
/// (a finished K8s Job can't re-run, so attempt N gets a `-rN` name). On an
/// escalating reason the next attempt's pod gets grown resources. An
/// orchestrator restart resumes the ladder from the recorded `StepRetry`
/// events: their reasons replay the escalation chain and set the next attempt
/// number, so only the attempt actually in flight at the crash is re-polled
/// (409-adopting its Job).
async fn run_step_with_retries(
    client: kube_client::Client,
    namespace: String,
    storage: Arc<rivers_core::storage::any::AnyStorage>,
    run_id: String,
    code_location_id: String,
    config: Arc<rivers_k8s::executor::K8sStepExecutorConfig>,
    semaphore: Option<Arc<Semaphore>>,
    cancelled: Arc<AtomicBool>,
    spec: StepJobSpec,
) -> StepLadderEnd {
    let executor_base = Compute {
        cpu: Some(config.worker_cpu.clone()),
        memory: Some(config.worker_memory.clone()),
        gpu: None,
    };
    let mut compute = spec
        .compute
        .as_ref()
        .map(|c| c.or_default(&executor_base))
        .unwrap_or(executor_base);
    let initial_events = storage
        .get_events_for_step(&run_id, &spec.instance_name)
        .await
        .unwrap_or_default();
    let recorded = retry_meta::recorded_ladder(
        initial_events
            .iter()
            .filter(|e| matches!(e.event_type, EventType::StepRetry))
            .map(|e| e.metadata.as_slice()),
    );
    // Resume the ladder's compute from what it last recorded; only re-derive
    // from the (possibly since-changed) base when no record parses.
    match retry_meta::recorded_next_compute(
        initial_events
            .iter()
            .filter(|e| matches!(e.event_type, EventType::StepRetry))
            .map(|e| e.metadata.as_slice()),
    ) {
        Some(recorded_compute) => compute = recorded_compute,
        None => {
            for (_, reason) in &recorded {
                if let Some(esc) = spec.policy.as_ref().and_then(|p| p.escalate.as_ref()) {
                    compute = rivers_k8s::compute::escalate_compute(compute, esc, *reason);
                }
            }
        }
    }
    let mut attempt: u32 = recorded.len() as u32 + 1;
    let mut cached_events = Some(initial_events);
    loop {
        // One concurrency permit per attempt — released for the backoff sleep
        // so a waiting step can't starve its siblings.
        let permit = match &semaphore {
            Some(sem) => Some(
                sem.clone()
                    .acquire_owned()
                    .await
                    .expect("semaphore not closed"),
            ),
            None => None,
        };
        // Failure events recorded before this attempt started; only a failure
        // beyond this count belongs to this attempt (an OOM-killed attempt
        // records none at all — the Job-status fallback covers it). Capped at
        // attempt-1 so a failure this attempt already recorded before an
        // orchestrator restart resolves the re-poll instantly.
        let events = match cached_events.take() {
            Some(evs) => evs,
            None => storage
                .get_step_terminal_events(&run_id, &spec.instance_name)
                .await
                .unwrap_or_default(),
        };
        let baseline_failures = events
            .iter()
            .filter(|e| matches!(e.event_type, EventType::StepFailure) && e.partition_key.is_none())
            .count()
            .min((attempt - 1) as usize);
        let overrides = StepJobOverrides {
            attempt,
            compute: Some(&compute),
            retry_policy: spec.policy.as_ref(),
        };
        let job = match &spec.mapping_key {
            Some(key) => rivers_k8s::executor::build_mapped_step_job_with(
                &config,
                &spec.step_name,
                key,
                &overrides,
            ),
            None => rivers_k8s::executor::build_step_job_with(
                &config,
                &spec.instance_name,
                &spec.event_names,
                &overrides,
            ),
        };
        let job_name = job.metadata.name.clone().unwrap_or_default();
        if let Err(e) = create_or_adopt_k8s_job(&client, &namespace, &job).await {
            tracing::error!(
                target: "rivers::k8s",
                step = %spec.instance_name,
                error = %e,
                "failed to create step Job"
            );
            return StepLadderEnd::failed(spec.instance_name);
        }
        let outcome = poll_step_attempt(
            &client,
            &namespace,
            &storage,
            &run_id,
            &spec.instance_name,
            &job_name,
            baseline_failures,
            &cancelled,
        )
        .await;
        drop(permit);
        let (reason, exc_types, recorded) = match outcome {
            StepPollOutcome::Success => return StepLadderEnd::succeeded(spec.instance_name),
            StepPollOutcome::Cancelled => return StepLadderEnd::failed(spec.instance_name),
            StepPollOutcome::Failed {
                reason,
                exc_types,
                recorded,
            } => (reason, exc_types, recorded),
        };
        let Some(policy) = &spec.policy else {
            return StepLadderEnd::gave_up(spec.instance_name, reason, recorded);
        };
        if !should_retry(policy, reason, &exc_types, attempt) {
            return StepLadderEnd::gave_up(spec.instance_name, reason, recorded);
        }
        if let Some(esc) = &policy.escalate {
            compute = rivers_k8s::compute::escalate_compute(compute, esc, reason);
        }
        let delay = compute_delay(policy, attempt, rng01());
        for name in &spec.event_names {
            let _ = storage
                .store_event(&super::ops::step_retry_record(
                    &code_location_id,
                    &run_id,
                    name,
                    attempt,
                    reason,
                    delay,
                    Some(&compute),
                    rivers_core::util::now_ts(),
                ))
                .await;
        }
        tracing::info!(
            target: "rivers::k8s",
            step = %spec.instance_name,
            attempt,
            reason = reason.as_str(),
            delay_ms = delay.as_millis() as u64,
            "step failed, retrying"
        );
        if sleep_unless_cancelled(&cancelled, delay).await {
            return StepLadderEnd::failed(spec.instance_name);
        }
        attempt += 1;
    }
}

/// Run every step instance to completion, one monitor task each. Each retry
/// attempt holds one concurrency permit; backoff sleeps release it.
async fn run_jobs_to_completion(
    client: kube_client::Client,
    namespace: String,
    storage: Arc<rivers_core::storage::any::AnyStorage>,
    run_id: String,
    code_location_id: String,
    config: Arc<rivers_k8s::executor::K8sStepExecutorConfig>,
    max_concurrent: Option<usize>,
    specs: Vec<StepJobSpec>,
) -> Vec<StepLadderEnd> {
    let semaphore = max_concurrent.map(|n| Arc::new(Semaphore::new(n)));
    let mut join_set = JoinSet::new();

    // One cancellation watcher per run — N step monitors read the flag
    // instead of each polling the same storage key.
    let cancelled = Arc::new(AtomicBool::new(false));
    let watcher = tokio::spawn({
        let storage = storage.clone();
        let run_id = run_id.clone();
        let cancelled = Arc::clone(&cancelled);
        async move {
            loop {
                if storage.is_cancelled(&run_id).await.unwrap_or(false) {
                    cancelled.store(true, Ordering::Relaxed);
                    return;
                }
                tokio::time::sleep(POLL_INTERVAL).await;
            }
        }
    });

    for spec in specs {
        let client = client.clone();
        let namespace = namespace.clone();
        let storage = storage.clone();
        let run_id = run_id.clone();
        let code_location_id = code_location_id.clone();
        let config = Arc::clone(&config);
        let semaphore = semaphore.clone();
        let cancelled = Arc::clone(&cancelled);

        join_set.spawn(async move {
            run_step_with_retries(
                client,
                namespace,
                storage,
                run_id,
                code_location_id,
                config,
                semaphore,
                cancelled,
                spec,
            )
            .await
        });
    }

    let mut results = Vec::new();
    while let Some(res) = join_set.join_next().await {
        match res {
            Ok(r) => results.push(r),
            Err(e) => {
                tracing::error!(
                    target: "rivers::k8s",
                    error = %e,
                    "step monitor task panicked"
                );
            }
        }
    }
    watcher.abort();
    results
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

        let specs: Vec<StepJobSpec> = instances
            .iter()
            .map(|inst| {
                let step = &ctx.scope.plan.steps[inst.idx];
                StepJobSpec {
                    instance_name: inst.instance_name.clone(),
                    step_name: step.name.clone(),
                    event_names: inst.event_names.clone(),
                    mapping_key: inst.mapping_key.clone(),
                    policy: ctx.retry_policy_for(step).cloned(),
                    compute: ctx.compute_for(step).cloned(),
                }
            })
            .collect();

        let step_names: HashMap<String, String> = specs
            .iter()
            .map(|s| (s.instance_name.clone(), s.step_name.clone()))
            .collect();
        let namespace = self.namespace.clone();
        let max_concurrent = self.max_concurrent_steps;
        let storage = Arc::clone(ctx.sink.storage.backend());
        let run_id = ctx.scope.run_id.to_string();
        let code_location_id = self.code_location_id.clone();
        let config = Arc::new(config);

        let results: Vec<StepLadderEnd> = py.detach(move || {
            rt().block_on(run_jobs_to_completion(
                client,
                namespace,
                storage,
                run_id,
                code_location_id,
                config,
                max_concurrent,
                specs,
            ))
        });

        // Step pods emit their own StepStart/StepSuccess/StepFailure events to
        // SurrealDB. The coordinator only needs to track failures for execution
        // plan progression — no event emission needed here.
        for end in &results {
            if end.success {
                continue;
            }
            let instance_name = &end.instance_name;
            if let Some(reason) = end.died_unrecorded {
                run_failure_hooks_for_dead_pod(
                    py,
                    ctx,
                    step_names.get(instance_name),
                    instance_name,
                    reason,
                );
            }
            ctx.state.mark_failed(instance_name.clone());
            failures.push((
                instance_name.clone(),
                ExecutionError::new_err(format!("K8s step pod failed for '{instance_name}'")),
            ));
        }
    }
}
