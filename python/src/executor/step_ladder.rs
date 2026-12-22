//! The retry ladder of an executor that runs every step attempt as a pod of
//! its own, outside the orchestrator: one monitor task per step instance,
//! which starts an attempt, waits for its outcome and decides whether another
//! follows.
//!
//! What an attempt is — how it is started and how its end is observed — is the
//! backend's business ([`AttemptBackend`]). The ladder owns everything that is
//! the same wherever the pod runs: resuming from recorded `StepRetry` events,
//! compute escalation, backoff, concurrency permits, cancellation, and the
//! failure hooks of a pod that died before it could run them.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use pyo3::prelude::*;
use rivers_core::execution::compute::Compute;
use rivers_core::execution::retry::{
    FailureReason, RetryPolicy, compute_delay, meta as retry_meta, should_retry,
};
use rivers_core::storage::any::AnyStorage;
use rivers_core::storage::{EventType, StorageBackend};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use crate::errors::ExecutionError;

use super::dispatch::failure::rng01;
use super::dispatch::{BatchContext, StepInstance};

pub(super) const POLL_INTERVAL: Duration = Duration::from_secs(2);

/// One step instance to run to completion.
pub(super) struct RemoteStep {
    pub instance_name: String,
    pub step_name: String,
    /// Every event/output name the step covers — multi-asset steps carry one
    /// per output. The pod materializes all of them; retry events fan to each.
    pub event_names: Vec<String>,
    pub mapping_key: Option<String>,
    pub policy: Option<RetryPolicy>,
    /// Per-asset compute; axes left unset fall back to the backend's
    /// [`AttemptBackend::base_compute`].
    pub compute: Option<Compute>,
    /// The pools the step claims, for a backend whose pods leave the claim
    /// to the orchestrator.
    pub pools: Arc<[(String, u32)]>,
    pub asset_scope: Option<Arc<rivers_core::storage::AssetScope>>,
}

impl RemoteStep {
    pub(super) fn for_instances(ctx: &BatchContext, instances: &[StepInstance]) -> Vec<Self> {
        instances
            .iter()
            .map(|inst| {
                let step = &ctx.scope.plan.steps[inst.idx];
                Self {
                    instance_name: inst.instance_name.clone(),
                    step_name: step.name.clone(),
                    event_names: inst.event_names.clone(),
                    mapping_key: inst.mapping_key.clone(),
                    policy: ctx.retry_policy_for(step).cloned(),
                    compute: ctx.compute_for(step).cloned(),
                    pools: Arc::clone(&inst.pools),
                    asset_scope: inst.asset_scope.clone(),
                }
            })
            .collect()
    }
}

/// How one attempt of a step ended.
pub(super) enum AttemptOutcome {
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
    /// The attempt could not be started; the backend has logged why.
    NotStarted,
}

/// How one step instance's retry ladder ended.
pub(super) struct LadderEnd {
    pub instance_name: String,
    pub success: bool,
    /// Reason of a final failure whose pod died before recording it (OOM
    /// kill, eviction). The pod fires the failure hooks of every other final
    /// failure; for this one the orchestrator has to.
    pub died_unrecorded: Option<FailureReason>,
}

impl LadderEnd {
    fn succeeded(instance_name: String) -> Self {
        Self {
            instance_name,
            success: true,
            died_unrecorded: None,
        }
    }

    /// Failed with nothing left for the orchestrator to do: the pod reported
    /// the failure (and ran its hooks), the run was cancelled, or the step
    /// never started.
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

/// Where step attempts run.
pub(super) trait AttemptBackend: Send + Sync + 'static {
    /// Names the backend in messages a user reads ("K8s").
    const LABEL: &'static str;

    /// Compute of a step that sets none of its own.
    fn base_compute(&self) -> Compute;

    /// Start attempt number `attempt` of `step` with `compute` — adopting it
    /// when an earlier orchestrator already started it — and wait for it to
    /// end. `baseline_failures` is the number of step-level `StepFailure`
    /// events that belong to earlier attempts (see [`recorded_outcome`]).
    fn run_attempt(
        &self,
        step: &RemoteStep,
        attempt: u32,
        compute: &Compute,
        baseline_failures: usize,
        cancelled: &AtomicBool,
    ) -> impl Future<Output = AttemptOutcome> + Send;

    /// What a failure hook is told when the orchestrator fires it for a final
    /// failure the pod did not report itself.
    fn unreported_failure_error(&self, instance_name: &str, reason: FailureReason) -> String {
        format!(
            "{} step pod for '{instance_name}' died before reporting a failure ({})",
            Self::LABEL,
            reason.as_str()
        )
    }
}

/// The outcome the step pod itself recorded for the attempt in flight, if it
/// has recorded one. Any `StepSuccess` settles the ladder (a step succeeds at
/// most once), and a `StepFailure` beyond `baseline_failures` (the count when
/// this attempt started) is this attempt's failure. Counting
/// new-since-baseline rather than indexing by attempt number matters because
/// a pod that is killed writes *no* event.
pub(super) async fn recorded_outcome(
    storage: &AnyStorage,
    run_id: &str,
    poll_key: &str,
    baseline_failures: usize,
) -> anyhow::Result<Option<AttemptOutcome>> {
    let events = storage.get_step_terminal_events(run_id, poll_key).await?;
    if events
        .iter()
        .any(|ev| matches!(ev.event_type, EventType::StepSuccess))
    {
        return Ok(Some(AttemptOutcome::Success));
    }
    // Step-level failures only — per-partition failure marks (partition_key
    // set) can land mid-attempt on a step that still succeeds.
    let failures: Vec<_> = events
        .iter()
        .filter(|ev| matches!(ev.event_type, EventType::StepFailure) && ev.partition_key.is_none())
        .collect();
    if failures.len() <= baseline_failures {
        return Ok(None);
    }
    // The pod records a reason when it can; absent = ordinary user error.
    let last = failures.last();
    let reason = last
        .and_then(|ev| retry_meta::value(&ev.metadata, retry_meta::REASON))
        .and_then(FailureReason::parse)
        .unwrap_or(FailureReason::Error);
    let exc_types = last
        .and_then(|ev| retry_meta::value(&ev.metadata, retry_meta::EXC_TYPE))
        .map(retry_meta::decode_exc_types)
        .unwrap_or_default();
    Ok(Some(AttemptOutcome::Failed {
        reason,
        exc_types,
        recorded: true,
    }))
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

/// Run one step instance to completion, one pod per attempt. On an escalating
/// reason the next attempt's pod gets grown resources. An orchestrator restart
/// resumes the ladder from the recorded `StepRetry` events: their reasons
/// replay the escalation chain and set the next attempt number, so only the
/// attempt actually in flight at the crash is waited for again.
async fn run_ladder<B: AttemptBackend>(
    backend: Arc<B>,
    storage: Arc<AnyStorage>,
    run_id: String,
    code_location_id: String,
    semaphore: Option<Arc<Semaphore>>,
    cancelled: Arc<AtomicBool>,
    step: RemoteStep,
) -> LadderEnd {
    let base = backend.base_compute();
    let mut compute = step
        .compute
        .as_ref()
        .map(|c| c.or_default(&base))
        .unwrap_or(base);
    let initial_events = storage
        .get_events_for_step(&run_id, &step.instance_name)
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
                if let Some(esc) = step.policy.as_ref().and_then(|p| p.escalate.as_ref()) {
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
        // beyond this count belongs to this attempt (a killed attempt records
        // none at all — the backend's own signal covers it). Capped at
        // attempt-1 so a failure this attempt already recorded before an
        // orchestrator restart resolves the wait instantly.
        let events = match cached_events.take() {
            Some(evs) => evs,
            None => storage
                .get_step_terminal_events(&run_id, &step.instance_name)
                .await
                .unwrap_or_default(),
        };
        let baseline_failures = events
            .iter()
            .filter(|e| matches!(e.event_type, EventType::StepFailure) && e.partition_key.is_none())
            .count()
            .min((attempt - 1) as usize);
        let outcome = backend
            .run_attempt(&step, attempt, &compute, baseline_failures, &cancelled)
            .await;
        drop(permit);
        let (reason, exc_types, recorded) = match outcome {
            AttemptOutcome::Success => return LadderEnd::succeeded(step.instance_name),
            AttemptOutcome::Cancelled | AttemptOutcome::NotStarted => {
                return LadderEnd::failed(step.instance_name);
            }
            AttemptOutcome::Failed {
                reason,
                exc_types,
                recorded,
            } => (reason, exc_types, recorded),
        };
        let Some(policy) = &step.policy else {
            return LadderEnd::gave_up(step.instance_name, reason, recorded);
        };
        if !should_retry(policy, reason, &exc_types, attempt) {
            return LadderEnd::gave_up(step.instance_name, reason, recorded);
        }
        if let Some(esc) = &policy.escalate {
            compute = rivers_k8s::compute::escalate_compute(compute, esc, reason);
        }
        let delay = compute_delay(policy, attempt, rng01());
        for name in &step.event_names {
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
            target: "rivers::executor",
            backend = B::LABEL,
            step = %step.instance_name,
            attempt,
            reason = reason.as_str(),
            delay_ms = delay.as_millis() as u64,
            "step failed, retrying"
        );
        if sleep_unless_cancelled(&cancelled, delay).await {
            return LadderEnd::failed(step.instance_name);
        }
        attempt += 1;
    }
}

/// Run every step instance to completion, one monitor task each. Each retry
/// attempt holds one concurrency permit; backoff sleeps release it.
pub(super) async fn run_steps_to_completion<B: AttemptBackend>(
    backend: Arc<B>,
    storage: Arc<AnyStorage>,
    run_id: String,
    code_location_id: String,
    max_concurrent: Option<usize>,
    steps: Vec<RemoteStep>,
) -> Vec<LadderEnd> {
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

    for step in steps {
        join_set.spawn(run_ladder(
            Arc::clone(&backend),
            storage.clone(),
            run_id.clone(),
            code_location_id.clone(),
            semaphore.clone(),
            Arc::clone(&cancelled),
            step,
        ));
    }

    let mut results = Vec::new();
    while let Some(res) = join_set.join_next().await {
        match res {
            Ok(r) => results.push(r),
            Err(e) => {
                tracing::error!(
                    target: "rivers::executor",
                    backend = B::LABEL,
                    error = %e,
                    "step monitor task panicked"
                );
            }
        }
    }
    watcher.abort();
    results
}

/// Fire the failure hooks of a step whose last attempt died before it could
/// (OOM kill, eviction): the pod runs its own hooks on every other final
/// failure, so without this such a step fails silently. The hook sees no
/// `config` — that instance only ever existed in the pod.
fn run_failure_hooks_for_dead_pod(
    py: Python,
    ctx: &BatchContext,
    error: &str,
    step_name: Option<&String>,
    instance_name: &str,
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
        error,
        node.metadata().cloned(),
        None,
    );
}

/// Carry the ladders' results into the batch. Step pods emit their own
/// StepStart/StepSuccess/StepFailure events to storage, so the orchestrator
/// only tracks failures for execution plan progression — and fires the
/// failure hooks no pod was left to fire.
pub(super) fn record_ladder_ends<B: AttemptBackend>(
    py: Python,
    ctx: &mut BatchContext,
    backend: &B,
    step_names: &HashMap<String, String>,
    ends: &[LadderEnd],
    failures: &mut Vec<(String, PyErr)>,
) {
    let label = B::LABEL;
    for end in ends {
        if end.success {
            continue;
        }
        let instance_name = &end.instance_name;
        if let Some(reason) = end.died_unrecorded {
            run_failure_hooks_for_dead_pod(
                py,
                ctx,
                &backend.unreported_failure_error(instance_name, reason),
                step_names.get(instance_name),
                instance_name,
            );
        }
        ctx.state.mark_failed(instance_name.clone());
        failures.push((
            instance_name.clone(),
            ExecutionError::new_err(format!("{label} step pod failed for '{instance_name}'")),
        ));
    }
}
