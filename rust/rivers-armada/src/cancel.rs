//! Cancelling everything a run has in Armada.

use std::collections::BTreeSet;

use armada_client::api::JobSetCancelRequest;
use rivers_core::storage::{EventType, queued_meta};

use crate::client::Armada;

/// The queues a run submitted jobs to, from the type and metadata of each of
/// its events: its `StepQueued` events name them.
pub fn queues_of_run<'a>(
    events: impl IntoIterator<Item = (&'a EventType, &'a [(String, String)])>,
) -> BTreeSet<String> {
    events
        .into_iter()
        .filter(|(event_type, _)| matches!(event_type, EventType::StepQueued))
        .flat_map(|(_, metadata)| metadata)
        .filter(|(key, _)| key == queued_meta::ARMADA_QUEUE)
        .map(|(_, queue)| queue.clone())
        .collect()
}

/// Cancel the run's job set in each of `queues`: every job in it that has not
/// finished. A job set that does not exist is not an error for Armada.
pub async fn cancel_run(
    armada: &Armada,
    run_id: &str,
    queues: &BTreeSet<String>,
    reason: &str,
) -> anyhow::Result<()> {
    for queue in queues {
        armada
            .client
            .cancel_job_set(JobSetCancelRequest {
                queue: queue.clone(),
                job_set_id: run_id.to_string(),
                filter: None,
                reason: reason.to_string(),
            })
            .await
            .map_err(|e| anyhow::anyhow!("cancelling job set {run_id} in queue {queue}: {e}"))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(
        event_type: EventType,
        metadata: &[(&str, &str)],
    ) -> (EventType, Vec<(String, String)>) {
        (
            event_type,
            metadata
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        )
    }

    fn queues(events: &[(EventType, Vec<(String, String)>)]) -> Vec<String> {
        queues_of_run(events.iter().map(|(t, m)| (t, m.as_slice())))
            .into_iter()
            .collect()
    }

    #[test]
    fn queues_come_from_queued_events_only_and_once_each() {
        let events = [
            event(
                EventType::StepQueued,
                &[
                    (queued_meta::ARMADA_QUEUE, "team-a"),
                    (queued_meta::ARMADA_JOB_ID, "j1"),
                ],
            ),
            event(
                EventType::StepQueued,
                &[(queued_meta::ARMADA_QUEUE, "team-a")],
            ),
            event(EventType::StepQueued, &[(queued_meta::ARMADA_QUEUE, "gpu")]),
            event(
                EventType::StepStart,
                &[(queued_meta::ARMADA_QUEUE, "ignored")],
            ),
        ];
        assert_eq!(queues(&events), ["gpu", "team-a"]);
    }

    #[test]
    fn a_run_that_never_used_armada_has_no_queues() {
        assert!(queues(&[event(EventType::StepStart, &[])]).is_empty());
    }
}
