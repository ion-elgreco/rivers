//! Declarative retry policy: pure types and decision functions.
//!
//! Executor-agnostic and side-effect free — the retry loops live in the
//! executors and call [`should_retry`] / [`compute_delay`] here. `rng01` is an
//! injected uniform sample so the backoff math stays deterministic and
//! testable. Applying OOM escalation to concrete quantities lives in the
//! `rivers-k8s` adapter.

use std::time::Duration;

use serde::{Deserialize, Serialize};

/// Why a step failed. Attached to `StepFailure` events and drives retry
/// eligibility. Classification is per-executor (a Python exception type
/// in-process; a pod termination reason on Kubernetes).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureReason {
    /// Ordinary exception raised by user code.
    Error,
    /// Killed for exceeding a memory bound (OOMKilled / exit 137 / MemoryError).
    OutOfMemory,
    /// Exceeded a wall-clock deadline.
    Timeout,
    /// Environmental: pod vanished, worker died, node drained — no user fault.
    Infrastructure,
    /// Cancellation requested; never retried.
    Cancelled,
}

impl FailureReason {
    /// Snake-case name, matching the serde representation.
    pub fn as_str(&self) -> &'static str {
        match self {
            FailureReason::Error => "error",
            FailureReason::OutOfMemory => "out_of_memory",
            FailureReason::Timeout => "timeout",
            FailureReason::Infrastructure => "infrastructure",
            FailureReason::Cancelled => "cancelled",
        }
    }

    /// Inverse of [`Self::as_str`], for reading event metadata back.
    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "error" => FailureReason::Error,
            "out_of_memory" => FailureReason::OutOfMemory,
            "timeout" => FailureReason::Timeout,
            "infrastructure" => FailureReason::Infrastructure,
            "cancelled" => FailureReason::Cancelled,
            _ => return None,
        })
    }
}

/// The wait schedule between attempts. Built via the [`Backoff::constant`],
/// [`Backoff::linear`], [`Backoff::exponential`], [`Backoff::fixed`]
/// constructors. `jitter` is a relative fraction (0..=1) of the computed wait;
/// `max_delay` caps any single wait.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Backoff {
    pub shape: BackoffShape,
    pub jitter: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_delay: Option<Duration>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum BackoffShape {
    Constant { delay: Duration },
    Linear { step: Duration, initial: Duration },
    Exponential { initial: Duration, factor: f64 },
    Fixed { schedule: Vec<Duration> },
}

impl Backoff {
    pub fn constant(delay: Duration, jitter: f64, max_delay: Option<Duration>) -> Self {
        Self {
            shape: BackoffShape::Constant { delay },
            jitter,
            max_delay,
        }
    }

    pub fn linear(
        step: Duration,
        initial: Duration,
        jitter: f64,
        max_delay: Option<Duration>,
    ) -> Self {
        Self {
            shape: BackoffShape::Linear { step, initial },
            jitter,
            max_delay,
        }
    }

    pub fn exponential(
        initial: Duration,
        factor: f64,
        jitter: f64,
        max_delay: Option<Duration>,
    ) -> Self {
        Self {
            shape: BackoffShape::Exponential { initial, factor },
            jitter,
            max_delay,
        }
    }

    pub fn fixed(schedule: Vec<Duration>, jitter: f64) -> Self {
        Self {
            shape: BackoffShape::Fixed { schedule },
            jitter,
            max_delay: None,
        }
    }
}

/// Which failures a policy is willing to retry. `Match` is the explicit
/// allow-list: exception class names (matched against the raised exception's
/// MRO, name-based so the policy is serializable) and/or failure reasons.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RetryOn {
    #[default]
    All,
    Transient,
    Match {
        exceptions: Vec<String>,
        reasons: Vec<FailureReason>,
    },
}

/// Grow a step's compute on retries triggered by resource exhaustion. Only
/// meaningful on executors that provision compute per step (Kubernetes).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ComputeEscalation {
    pub factor: f64,
    pub max_memory: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_factor: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_cpu: Option<String>,
    pub on: Vec<FailureReason>,
}

/// A declarative retry policy attached to a step (asset) or job.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RetryPolicy {
    pub max_retries: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backoff: Option<Backoff>,
    #[serde(default)]
    pub retry_on: RetryOn,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub escalate: Option<ComputeEscalation>,
}

/// How a policy is attached before resolution — inline, or a name into the
/// repository `retries` registry. Each repository resolves a `Named` ref at
/// `resolve()` into its own nodes, which only ever hold a concrete policy; the
/// definition keeps the name. Mirrors the IO-handler `Instance`/`ResourceRef` split.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum RetryRef {
    Inline(RetryPolicy),
    Named(String),
}

impl RetryRef {
    /// The concrete policy if already inline; `None` for an unresolved name.
    pub fn as_inline(&self) -> Option<&RetryPolicy> {
        match self {
            RetryRef::Inline(p) => Some(p),
            RetryRef::Named(_) => None,
        }
    }
}

/// Metadata keys carried on `StepFailure` / `StepRetry` event records.
/// Shared by the emitter (executor) and readers (resume reconstruction, UI).
pub mod meta {
    /// 1-indexed attempt number of the attempt that failed.
    pub const ATTEMPT: &str = "rivers/attempt";
    /// [`super::FailureReason`] (snake_case) that classified the failure.
    pub const REASON: &str = "rivers/failure_reason";
    /// JSON array of the raised exception's fully-qualified MRO class names,
    /// derived-first. Encode/decode via [`encode_exc_types`] / [`decode_exc_types`].
    pub const EXC_TYPE: &str = "rivers/exc_type";
    /// Delay in milliseconds before the next attempt (on a `StepRetry`).
    pub const NEXT_DELAY_MS: &str = "rivers/next_delay_ms";
    /// JSON-encoded next-attempt `Compute` when a `StepRetry` escalated resources.
    pub const NEXT_COMPUTE: &str = "rivers/next_compute";

    /// Encode MRO class names for the [`EXC_TYPE`] metadata value.
    pub fn encode_exc_types(exc_types: &[String]) -> String {
        serde_json::to_string(exc_types).unwrap_or_else(|_| "[]".to_string())
    }

    /// Inverse of [`encode_exc_types`]; empty on malformed input.
    pub fn decode_exc_types(value: &str) -> Vec<String> {
        serde_json::from_str(value).unwrap_or_default()
    }

    /// Value recorded under `key` in an event's metadata, if present.
    pub fn value<'a>(meta: &'a [(String, String)], key: &str) -> Option<&'a str> {
        meta.iter().find(|(k, _)| k == key).map(|(_, v)| v.as_str())
    }

    /// The [`NEXT_COMPUTE`] recorded on the highest-attempt `StepRetry`,
    /// parsed back — a restarted orchestrator resumes escalation from exactly
    /// what the ladder last requested instead of re-deriving it from the
    /// (possibly since-changed) base.
    pub fn recorded_next_compute<'a>(
        step_retry_metas: impl Iterator<Item = &'a [(String, String)]>,
    ) -> Option<crate::execution::compute::Compute> {
        step_retry_metas
            .filter_map(|meta| {
                let attempt = value(meta, ATTEMPT).and_then(|v| v.parse::<u32>().ok())?;
                let compute =
                    value(meta, NEXT_COMPUTE).and_then(|v| serde_json::from_str(v).ok())?;
                Some((attempt, compute))
            })
            .max_by_key(|(attempt, _)| *attempt)
            .map(|(_, compute)| compute)
    }

    /// Parse `(attempt, reason)` pairs from recorded `StepRetry` event
    /// metadata, sorted by attempt. Entries without a parsable [`ATTEMPT`]
    /// are dropped; a missing/unparsable [`REASON`] defaults to
    /// [`super::FailureReason::Error`].
    pub fn recorded_ladder<'a>(
        step_retry_metas: impl Iterator<Item = &'a [(String, String)]>,
    ) -> Vec<(u32, super::FailureReason)> {
        let mut ladder: Vec<(u32, super::FailureReason)> = step_retry_metas
            .filter_map(|meta| {
                let attempt = value(meta, ATTEMPT).and_then(|v| v.parse::<u32>().ok())?;
                let reason = value(meta, REASON)
                    .and_then(super::FailureReason::parse)
                    .unwrap_or(super::FailureReason::Error);
                Some((attempt, reason))
            })
            .collect();
        ladder.sort_by_key(|(attempt, _)| *attempt);
        ladder
    }
}

/// Does `policy.retry_on` admit a failure classified as `reason` whose raised
/// exception has MRO class names `exc_types` (empty when there is no exception,
/// e.g. an OOM pod-kill)? Does *not* apply the budget or the `Cancelled` guard —
/// that is [`should_retry`].
pub fn matches_retry_on(policy: &RetryPolicy, reason: FailureReason, exc_types: &[String]) -> bool {
    match &policy.retry_on {
        RetryOn::All => true,
        RetryOn::Transient => matches!(
            reason,
            FailureReason::OutOfMemory | FailureReason::Timeout | FailureReason::Infrastructure
        ),
        RetryOn::Match {
            exceptions,
            reasons,
        } => reasons.contains(&reason) || exc_types.iter().any(|t| exceptions.contains(t)),
    }
}

/// Should the attempt numbered `attempt` (1-indexed, the one that just failed)
/// be followed by another? Budget-aware; folds in [`matches_retry_on`] and the
/// escalate-implies-retry rule. `Cancelled` is never retriable.
pub fn should_retry(
    policy: &RetryPolicy,
    reason: FailureReason,
    exc_types: &[String],
    attempt: u32,
) -> bool {
    if reason == FailureReason::Cancelled || attempt > policy.max_retries {
        return false;
    }
    matches_retry_on(policy, reason, exc_types)
        || policy
            .escalate
            .as_ref()
            .is_some_and(|e| e.on.contains(&reason))
}

/// Env var a step pod reads its 1-indexed attempt number from.
pub const ENV_STEP_ATTEMPT: &str = "RIVERS_STEP_ATTEMPT";
/// Env var a step pod reads the JSON [`RetryPolicy`] of its ladder from.
/// Unset when the step has no policy.
pub const ENV_STEP_RETRY_POLICY: &str = "RIVERS_STEP_RETRY_POLICY";

/// Env var that, set to [`STEP_FAILURE_HOOKS_ORCHESTRATOR`], tells a step pod
/// to leave failure hooks to its orchestrator. For a pod that an external
/// scheduler may run again without the orchestrator deciding it: the pod
/// cannot know whether its failure is the last.
pub const ENV_STEP_FAILURE_HOOKS: &str = "RIVERS_STEP_FAILURE_HOOKS";
pub const STEP_FAILURE_HOOKS_ORCHESTRATOR: &str = "orchestrator";

/// A step pod's place on the retry ladder its orchestrator runs. The
/// orchestrator owns the ladder (it re-creates the pod per attempt), so the pod
/// itself never retries — but it has to know whether a failure is the last one,
/// because failure hooks fire once per step, not once per attempt.
#[derive(Debug, Clone, PartialEq)]
pub struct StepLadder {
    pub attempt: u32,
    pub policy: Option<RetryPolicy>,
    /// The orchestrator fires this step's failure hooks, whatever the attempt.
    pub hooks_by_orchestrator: bool,
}

impl StepLadder {
    /// From the raw values of [`ENV_STEP_ATTEMPT`] and
    /// [`ENV_STEP_RETRY_POLICY`]. An unreadable policy counts as none: the
    /// failure is then treated as final, so its hooks fire rather than vanish.
    pub fn from_values(attempt: Option<&str>, policy: Option<&str>) -> Self {
        Self {
            attempt: attempt.and_then(|a| a.parse().ok()).unwrap_or(1),
            policy: policy
                .filter(|p| !p.is_empty())
                .and_then(|p| serde_json::from_str(p).ok()),
            hooks_by_orchestrator: false,
        }
    }

    pub fn from_env() -> Self {
        let mut ladder = Self::from_values(
            std::env::var(ENV_STEP_ATTEMPT).ok().as_deref(),
            std::env::var(ENV_STEP_RETRY_POLICY).ok().as_deref(),
        );
        ladder.hooks_by_orchestrator = std::env::var(ENV_STEP_FAILURE_HOOKS)
            .is_ok_and(|v| v == STEP_FAILURE_HOOKS_ORCHESTRATOR);
        ladder
    }

    /// Should this pod hold its failure hooks back for a failure classified
    /// as `reason`? True when another attempt follows, and when the
    /// orchestrator fires the hooks itself.
    pub fn defers_failure_hooks(&self, reason: FailureReason, exc_types: &[String]) -> bool {
        self.hooks_by_orchestrator || self.will_retry(reason, exc_types)
    }

    /// Will the orchestrator follow this failed attempt with another? The same
    /// [`should_retry`] call, on the same inputs, as the orchestrator makes.
    pub fn will_retry(&self, reason: FailureReason, exc_types: &[String]) -> bool {
        self.policy
            .as_ref()
            .is_some_and(|p| should_retry(p, reason, exc_types, self.attempt))
    }
}

/// The wall-clock delay before the next attempt, per the policy's [`Backoff`]
/// (shape → cap at `max_delay` → relative `jitter`). `Duration::ZERO` when no
/// backoff is set. `rng01` is a uniform sample in [0, 1); it is clamped.
pub fn compute_delay(policy: &RetryPolicy, attempt: u32, rng01: f64) -> Duration {
    let Some(backoff) = &policy.backoff else {
        return Duration::ZERO;
    };
    let n = attempt.max(1);
    // Work in f64 seconds throughout so a runaway exponential can't overflow
    // `Duration` before the cap is applied.
    let base_secs = match &backoff.shape {
        BackoffShape::Constant { delay } => delay.as_secs_f64(),
        BackoffShape::Linear { step, initial } => {
            initial.as_secs_f64() + step.as_secs_f64() * n as f64
        }
        BackoffShape::Exponential { initial, factor } => {
            initial.as_secs_f64() * factor.powi((n - 1) as i32)
        }
        BackoffShape::Fixed { schedule } => {
            if schedule.is_empty() {
                0.0
            } else {
                schedule[((n - 1) as usize).min(schedule.len() - 1)].as_secs_f64()
            }
        }
    };
    let capped = match backoff.max_delay {
        Some(m) => base_secs.min(m.as_secs_f64()),
        None => base_secs,
    };
    let j = backoff.jitter.clamp(0.0, 1.0);
    let r = rng01.clamp(0.0, 1.0);
    let wait = capped * ((1.0 - j) + 2.0 * j * r);
    if wait.is_finite() && wait > 0.0 {
        // Clamp to a sane ceiling (~317 years) so `from_secs_f64` can't panic.
        Duration::from_secs_f64(wait.min(1e10))
    } else {
        Duration::ZERO
    }
}

// NOTE: applying the escalation (parse → scale → clamp → render k8s quantities)
// lives in the `rivers-k8s` adapter (`rivers_k8s::compute::escalate_compute`),
// where `kube_quantity` / `k8s-openapi` already are — this core crate stays
// executor- and k8s-free. `ComputeEscalation` above is the neutral policy.

#[cfg(test)]
mod tests {
    use super::*;

    fn secs(s: f64) -> Duration {
        Duration::from_secs_f64(s)
    }

    fn policy(backoff: Option<Backoff>) -> RetryPolicy {
        RetryPolicy {
            max_retries: 3,
            backoff,
            retry_on: RetryOn::All,
            escalate: None,
        }
    }

    // ── compute_delay ───────────────────────────────────────────────────────

    #[test]
    fn constant_backoff_is_flat() {
        let p = policy(Some(Backoff::constant(secs(10.0), 0.0, None)));
        for attempt in 1..=5 {
            assert_eq!(compute_delay(&p, attempt, 0.5), secs(10.0));
        }
    }

    #[test]
    fn linear_backoff_grows_by_step() {
        // initial=0 => step * n : 5, 10, 15
        let p = policy(Some(Backoff::linear(secs(5.0), secs(0.0), 0.0, None)));
        assert_eq!(compute_delay(&p, 1, 0.5), secs(5.0));
        assert_eq!(compute_delay(&p, 2, 0.5), secs(10.0));
        assert_eq!(compute_delay(&p, 3, 0.5), secs(15.0));
    }

    #[test]
    fn linear_backoff_offsets_by_initial() {
        // initial=60, step=30 => 90, 120, 150
        let p = policy(Some(Backoff::linear(secs(30.0), secs(60.0), 0.0, None)));
        assert_eq!(compute_delay(&p, 1, 0.5), secs(90.0));
        assert_eq!(compute_delay(&p, 2, 0.5), secs(120.0));
    }

    #[test]
    fn exponential_backoff_doubles() {
        // initial=1, factor=2 => 1, 2, 4, 8
        let p = policy(Some(Backoff::exponential(secs(1.0), 2.0, 0.0, None)));
        assert_eq!(compute_delay(&p, 1, 0.5), secs(1.0));
        assert_eq!(compute_delay(&p, 2, 0.5), secs(2.0));
        assert_eq!(compute_delay(&p, 3, 0.5), secs(4.0));
        assert_eq!(compute_delay(&p, 4, 0.5), secs(8.0));
    }

    #[test]
    fn max_delay_caps_exponential() {
        let p = policy(Some(Backoff::exponential(
            secs(1.0),
            2.0,
            0.0,
            Some(secs(5.0)),
        )));
        assert_eq!(compute_delay(&p, 1, 0.5), secs(1.0));
        assert_eq!(compute_delay(&p, 4, 0.5), secs(5.0)); // 8 capped to 5
        assert_eq!(compute_delay(&p, 10, 0.5), secs(5.0));
    }

    #[test]
    fn fixed_schedule_clamps_past_end() {
        let p = policy(Some(Backoff::fixed(
            vec![secs(10.0), secs(60.0), secs(300.0)],
            0.0,
        )));
        assert_eq!(compute_delay(&p, 1, 0.5), secs(10.0));
        assert_eq!(compute_delay(&p, 3, 0.5), secs(300.0));
        assert_eq!(compute_delay(&p, 9, 0.5), secs(300.0)); // clamped to last
    }

    #[test]
    fn jitter_spans_the_expected_band() {
        // constant 10s, ±50% jitter: rng 0.0 -> 5s, 0.5 -> 10s, 1.0 -> 15s.
        let p = policy(Some(Backoff::constant(secs(10.0), 0.5, None)));
        assert_eq!(compute_delay(&p, 1, 0.0), secs(5.0));
        assert_eq!(compute_delay(&p, 1, 0.5), secs(10.0));
        assert_eq!(compute_delay(&p, 1, 1.0), secs(15.0));
    }

    #[test]
    fn no_backoff_means_zero_wait() {
        let p = policy(None);
        assert_eq!(compute_delay(&p, 1, 0.5), Duration::ZERO);
        assert_eq!(compute_delay(&p, 9, 1.0), Duration::ZERO);
    }

    // ── should_retry / matches_retry_on ─────────────────────────────────────

    #[test]
    fn retries_within_budget_then_stops() {
        let p = policy(None); // max_retries = 3
        assert!(should_retry(&p, FailureReason::Error, &[], 1));
        assert!(should_retry(&p, FailureReason::Error, &[], 3));
        assert!(!should_retry(&p, FailureReason::Error, &[], 4)); // budget spent
    }

    #[test]
    fn step_ladder_retries_until_the_budget_is_spent() {
        let json = serde_json::to_string(&policy(None)).unwrap();
        let at = |attempt: &str| StepLadder::from_values(Some(attempt), Some(&json));
        let budget = policy(None).max_retries;

        assert!(at("1").will_retry(FailureReason::Error, &[]));
        assert!(
            at(&budget.to_string()).will_retry(FailureReason::Error, &[]),
            "the last retry is still to come"
        );
        assert!(
            !at(&(budget + 1).to_string()).will_retry(FailureReason::Error, &[]),
            "the attempt after the last retry is final"
        );
        assert!(!at("1").will_retry(FailureReason::Cancelled, &[]));
    }

    #[test]
    fn step_ladder_applies_the_retry_on_filter() {
        let mut p = policy(None);
        p.retry_on = RetryOn::Match {
            exceptions: vec!["builtins.ConnectionError".to_string()],
            reasons: vec![],
        };
        let ladder = StepLadder {
            attempt: 1,
            policy: Some(p),
            hooks_by_orchestrator: false,
        };

        assert!(ladder.will_retry(
            FailureReason::Error,
            &["builtins.ConnectionError".to_string()]
        ));
        assert!(!ladder.will_retry(FailureReason::Error, &["builtins.ValueError".to_string()]));
    }

    #[test]
    fn step_ladder_defers_hooks_to_an_orchestrator_that_fires_them() {
        let mut ladder = StepLadder::from_values(Some("1"), None);
        assert!(!ladder.defers_failure_hooks(FailureReason::Error, &[]));
        ladder.hooks_by_orchestrator = true;
        assert!(ladder.defers_failure_hooks(FailureReason::Error, &[]));
        assert!(!ladder.will_retry(FailureReason::Error, &[]));
    }

    #[test]
    fn step_ladder_without_a_readable_policy_never_retries() {
        for policy in [None, Some(""), Some("not json")] {
            let ladder = StepLadder::from_values(Some("1"), policy);
            assert_eq!(ladder.policy, None, "policy value {policy:?}");
            assert!(!ladder.will_retry(FailureReason::Error, &[]));
        }
        assert_eq!(StepLadder::from_values(None, None).attempt, 1);
        assert_eq!(StepLadder::from_values(Some("x"), None).attempt, 1);
    }

    #[test]
    fn cancelled_is_never_retried() {
        let p = policy(None);
        assert!(!should_retry(&p, FailureReason::Cancelled, &[], 1));
    }

    #[test]
    fn transient_excludes_deterministic_errors() {
        let mut p = policy(None);
        p.retry_on = RetryOn::Transient;
        assert!(!should_retry(&p, FailureReason::Error, &[], 1));
        assert!(should_retry(&p, FailureReason::OutOfMemory, &[], 1));
        assert!(should_retry(&p, FailureReason::Timeout, &[], 1));
        assert!(should_retry(&p, FailureReason::Infrastructure, &[], 1));
    }

    #[test]
    fn match_allowlist_by_exception_name_and_reason() {
        let mut p = policy(None);
        p.retry_on = RetryOn::Match {
            exceptions: vec!["builtins.ConnectionError".into()],
            reasons: vec![FailureReason::OutOfMemory],
        };
        // exception name present in the MRO names
        assert!(should_retry(
            &p,
            FailureReason::Error,
            &[
                "builtins.ConnectionResetError".into(),
                "builtins.ConnectionError".into()
            ],
            1
        ));
        // unlisted exception, no matching reason
        assert!(!should_retry(
            &p,
            FailureReason::Error,
            &["builtins.ValueError".into()],
            1
        ));
        // reason axis matches even with no exception object
        assert!(should_retry(&p, FailureReason::OutOfMemory, &[], 1));
    }

    #[test]
    fn escalate_implies_retry_on_its_reasons() {
        // retry_on lists only ConnectionError, but escalate covers OOM.
        let mut p = policy(None);
        p.retry_on = RetryOn::Match {
            exceptions: vec!["builtins.ConnectionError".into()],
            reasons: vec![],
        };
        p.escalate = Some(ComputeEscalation {
            factor: 2.0,
            max_memory: "64Gi".into(),
            cpu_factor: None,
            max_cpu: None,
            on: vec![FailureReason::OutOfMemory],
        });
        assert!(should_retry(&p, FailureReason::OutOfMemory, &[], 1));
        // ...but a plain error still isn't retried
        assert!(!should_retry(&p, FailureReason::Error, &[], 1));
    }

    // Applying escalation to concrete quantities is tested in `rivers-k8s`
    // (`compute::escalate_compute`); here we only build the neutral policy.
    fn oom_escalation() -> ComputeEscalation {
        ComputeEscalation {
            factor: 2.0,
            max_memory: "64Gi".into(),
            cpu_factor: None,
            max_cpu: None,
            on: vec![FailureReason::OutOfMemory],
        }
    }

    #[test]
    fn recorded_ladder_sorts_and_defaults() {
        let metas: Vec<Vec<(String, String)>> = vec![
            // out of order, reason present
            vec![
                (meta::ATTEMPT.to_string(), "2".to_string()),
                (meta::REASON.to_string(), "out_of_memory".to_string()),
            ],
            // missing reason -> Error
            vec![(meta::ATTEMPT.to_string(), "1".to_string())],
            // unparsable attempt -> dropped
            vec![(meta::ATTEMPT.to_string(), "nope".to_string())],
        ];
        let ladder = meta::recorded_ladder(metas.iter().map(|m| m.as_slice()));
        assert_eq!(
            ladder,
            vec![(1, FailureReason::Error), (2, FailureReason::OutOfMemory),]
        );
    }

    #[test]
    fn recorded_next_compute_takes_highest_attempt() {
        let metas: Vec<Vec<(String, String)>> = vec![
            vec![
                (meta::ATTEMPT.to_string(), "1".to_string()),
                (
                    meta::NEXT_COMPUTE.to_string(),
                    r#"{"memory":"512Mi"}"#.to_string(),
                ),
            ],
            vec![
                (meta::ATTEMPT.to_string(), "2".to_string()),
                (
                    meta::NEXT_COMPUTE.to_string(),
                    r#"{"memory":"1Gi"}"#.to_string(),
                ),
            ],
            // malformed json is skipped
            vec![
                (meta::ATTEMPT.to_string(), "3".to_string()),
                (meta::NEXT_COMPUTE.to_string(), "not json".to_string()),
            ],
        ];
        let compute = meta::recorded_next_compute(metas.iter().map(|m| m.as_slice())).unwrap();
        assert_eq!(compute.memory.as_deref(), Some("1Gi"));

        assert!(meta::recorded_next_compute(std::iter::empty()).is_none());
    }

    #[test]
    fn exc_types_meta_round_trip() {
        let names = vec![
            "builtins.ConnectionResetError".to_string(),
            "builtins.ConnectionError".to_string(),
        ];
        assert_eq!(
            meta::decode_exc_types(&meta::encode_exc_types(&names)),
            names
        );
        assert_eq!(meta::encode_exc_types(&[]), "[]");
        assert!(meta::decode_exc_types("").is_empty());
        assert!(meta::decode_exc_types("not json").is_empty());
    }

    // ── serde ───────────────────────────────────────────────────────────────

    #[test]
    fn policy_serde_round_trip() {
        let p = RetryPolicy {
            max_retries: 3,
            backoff: Some(Backoff::exponential(secs(1.0), 2.0, 0.25, Some(secs(60.0)))),
            retry_on: RetryOn::Transient,
            escalate: Some(oom_escalation()),
        };
        let json = serde_json::to_string(&p).unwrap();
        let back: RetryPolicy = serde_json::from_str(&json).unwrap();
        assert_eq!(back, p);
    }

    #[test]
    fn failure_reason_serializes_snake_case() {
        assert_eq!(
            serde_json::to_string(&FailureReason::OutOfMemory).unwrap(),
            r#""out_of_memory""#
        );
    }
}
