//! The Armada job one attempt of a step is submitted as.

use std::collections::HashMap;

use anyhow::ensure;
use armada_client::JobRequestItemBuilder;
use armada_client::api::JobSubmitRequestItem;
use armada_client::k8s::io::api::core::v1::PodSpec;

use crate::pod::{MAX_POD_SPEC_BYTES, encoded_size};

/// Annotation that makes Armada fail a job on its first failed run instead of
/// leasing it again.
pub const FAIL_FAST_ANNOTATION: &str = "armadaproject.io/failFast";

/// Armada's `client_id` limit.
const MAX_CLIENT_ID_LEN: usize = 100;

/// Armada job priority for a run. Rivers runs higher `rivers/priority` first,
/// Armada runs lower job priority first, and Armada turns a negative priority
/// into 0 — so priorities are mirrored around `base`, which leaves room on
/// both sides of the default.
pub fn armada_priority(base: i64, rivers_priority: i64) -> f64 {
    base.saturating_sub(rivers_priority).max(0) as f64
}

/// True when `rivers_priority` is so high that it collapses onto Armada's
/// highest priority and can no longer be told apart from a run at `base`.
pub fn priority_is_clamped(base: i64, rivers_priority: i64) -> bool {
    rivers_priority > base
}

pub struct StepJob {
    /// Idempotency key: the attempt's name. Resubmitting it returns the job
    /// that already exists instead of creating a second one.
    pub client_id: String,
    pub namespace: String,
    pub priority: f64,
    pub labels: HashMap<String, String>,
    pub annotations: HashMap<String, String>,
    /// Address of the run in the rivers UI, for Armada's UI to link back.
    pub external_job_uri: Option<String>,
    pub pod_spec: PodSpec,
}

impl StepJob {
    pub fn into_item(self) -> anyhow::Result<JobSubmitRequestItem> {
        ensure!(
            self.client_id.len() <= MAX_CLIENT_ID_LEN,
            "step job id '{}' is longer than Armada's {MAX_CLIENT_ID_LEN} characters",
            self.client_id
        );
        let size = encoded_size(&self.pod_spec);
        ensure!(
            size <= MAX_POD_SPEC_BYTES,
            "the step pod spec is {size} bytes, over Armada's default limit of \
             {MAX_POD_SPEC_BYTES}; shorten the code location's environment or the \
             inline rivers config"
        );
        let mut builder = JobRequestItemBuilder::new()
            .client_id(self.client_id)
            .namespace(self.namespace)
            .priority(self.priority)
            .labels(self.labels)
            .annotations(self.annotations);
        if let Some(uri) = self.external_job_uri {
            builder = builder.external_job_uri(uri);
        }
        Ok(builder.pod_spec(self.pod_spec).build())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn priority_mirrors_around_the_base() {
        assert_eq!(armada_priority(1000, 0), 1000.0);
        assert_eq!(armada_priority(1000, 10), 990.0, "urgent runs first");
        assert_eq!(armada_priority(1000, -10), 1010.0, "backfill runs last");
    }

    #[test]
    fn priority_never_goes_negative() {
        assert_eq!(armada_priority(1000, 5000), 0.0);
        assert!(priority_is_clamped(1000, 5000));
        assert!(!priority_is_clamped(1000, 1000));
        assert_eq!(armada_priority(i64::MIN, i64::MAX), 0.0);
    }

    fn job(client_id: &str) -> StepJob {
        StepJob {
            client_id: client_id.to_string(),
            namespace: "rivers".into(),
            priority: 1000.0,
            labels: HashMap::from([("rivers.io/run-id".to_string(), "r1".to_string())]),
            annotations: HashMap::new(),
            external_job_uri: Some("https://rivers.example.com/runs/r1".into()),
            pod_spec: PodSpec::default(),
        }
    }

    #[test]
    fn item_carries_the_job_fields() {
        let item = job("rivers-step-r1-abcd1234-r2").into_item().unwrap();
        assert_eq!(item.client_id, "rivers-step-r1-abcd1234-r2");
        assert_eq!(item.namespace, "rivers");
        assert_eq!(item.priority, 1000.0);
        assert_eq!(item.labels["rivers.io/run-id"], "r1");
        assert_eq!(item.external_job_uri, "https://rivers.example.com/runs/r1");
        assert_eq!(item.pod_specs.len(), 1);
    }

    #[test]
    fn refuses_an_overlong_id() {
        assert!(job(&"x".repeat(101)).into_item().is_err());
    }
}
