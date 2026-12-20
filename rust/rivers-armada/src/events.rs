//! What an event of a run's job set means for a step attempt.

use rivers_core::execution::retry::FailureReason;

use crate::wire::{Cause, EventMessage, Events, JobFailedEvent};

/// The part of an Armada job event a step attempt reacts to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobUpdate {
    /// Accepted and waiting for capacity.
    Queued,
    Running {
        cluster: String,
        node: String,
    },
    Succeeded,
    /// A run of the job failed and Armada is running the job again; the
    /// attempt is not over.
    RetriedByArmada {
        reason: FailureReason,
    },
    /// The job failed for good.
    Failed {
        reason: FailureReason,
        message: String,
    },
    /// Armada took the job's capacity for other work. Terminal.
    Preempted,
    Cancelled,
}

impl JobUpdate {
    /// No further event follows for the job.
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            JobUpdate::Succeeded
                | JobUpdate::Failed { .. }
                | JobUpdate::Preempted
                | JobUpdate::Cancelled
        )
    }
}

/// The job an event belongs to and what it means, or `None` for an event
/// [`crate::wire`] leaves out (leases, utilisation, reprioritisation).
pub fn job_update(message: &EventMessage) -> Option<(&str, JobUpdate)> {
    Some(match message.events.as_ref()? {
        Events::Queued(e) => (e.job_id.as_str(), JobUpdate::Queued),
        Events::Running(e) => (
            e.job_id.as_str(),
            JobUpdate::Running {
                cluster: e.cluster_id.clone(),
                node: e.node_name.clone(),
            },
        ),
        Events::Succeeded(e) => (e.job_id.as_str(), JobUpdate::Succeeded),
        Events::Failed(e) => {
            let reason = failure_reason(e);
            let update = if e.retryable {
                JobUpdate::RetriedByArmada { reason }
            } else {
                JobUpdate::Failed {
                    reason,
                    message: e.reason.clone(),
                }
            };
            (e.job_id.as_str(), update)
        }
        Events::Preempted(e) => (e.job_id.as_str(), JobUpdate::Preempted),
        Events::Cancelled(e) => (e.job_id.as_str(), JobUpdate::Cancelled),
    })
}

/// Why a job run failed, for a pod that recorded no failure of its own. The
/// event's cause decides when it names one; otherwise the containers'
/// termination states go through the same classification as a Kubernetes
/// step pod's.
pub fn failure_reason(event: &JobFailedEvent) -> FailureReason {
    let by_cause = |cause: i32| match Cause::try_from(cause) {
        Ok(Cause::Oom) => Some(FailureReason::OutOfMemory),
        Ok(Cause::DeadlineExceeded) => Some(FailureReason::Timeout),
        Ok(Cause::Evicted | Cause::Rejected) => Some(FailureReason::Infrastructure),
        Ok(Cause::Error) | Err(_) => None,
    };
    by_cause(event.cause)
        .or_else(|| {
            event.container_statuses.iter().find_map(|c| {
                by_cause(c.cause).or_else(|| {
                    rivers_k8s::classify::classify_termination(
                        Some(c.reason.as_str()).filter(|r| !r.is_empty()),
                        c.exit_code,
                    )
                })
            })
        })
        .unwrap_or(FailureReason::Infrastructure)
}

#[cfg(test)]
mod tests {
    use prost::Message as _;

    use super::*;
    use crate::wire::{ContainerStatus, EventStreamMessage, JobEvent, JobRunningEvent};

    fn job(id: &str) -> JobEvent {
        JobEvent {
            job_id: id.to_string(),
        }
    }

    fn message(events: Events) -> EventMessage {
        EventMessage {
            events: Some(events),
        }
    }

    fn failed(cause: Cause, retryable: bool) -> JobFailedEvent {
        JobFailedEvent {
            job_id: "j1".into(),
            cause: cause as i32,
            retryable,
            reason: "pod failed".into(),
            ..Default::default()
        }
    }

    #[test]
    fn lifecycle_events_map_to_updates() {
        let queued = message(Events::Queued(job("j1")));
        assert_eq!(job_update(&queued), Some(("j1", JobUpdate::Queued)));

        let running = message(Events::Running(JobRunningEvent {
            job_id: "j1".into(),
            cluster_id: "cluster-a".into(),
            node_name: "node-7".into(),
            ..Default::default()
        }));
        assert_eq!(
            job_update(&running),
            Some((
                "j1",
                JobUpdate::Running {
                    cluster: "cluster-a".into(),
                    node: "node-7".into()
                }
            ))
        );

        for (events, expected) in [
            (Events::Succeeded(job("j1")), JobUpdate::Succeeded),
            (Events::Preempted(job("j1")), JobUpdate::Preempted),
            (Events::Cancelled(job("j1")), JobUpdate::Cancelled),
        ] {
            let update = job_update(&message(events)).unwrap().1;
            assert!(update.is_terminal());
            assert_eq!(update, expected);
        }
    }

    #[test]
    fn a_retryable_failure_is_not_the_end_of_the_attempt() {
        let update = job_update(&message(Events::Failed(failed(Cause::Oom, true))))
            .unwrap()
            .1;
        assert_eq!(
            update,
            JobUpdate::RetriedByArmada {
                reason: FailureReason::OutOfMemory
            }
        );
        assert!(!update.is_terminal());

        let update = job_update(&message(Events::Failed(failed(Cause::Oom, false))))
            .unwrap()
            .1;
        assert!(update.is_terminal());
    }

    #[test]
    fn failure_cause_decides_the_reason() {
        assert_eq!(
            failure_reason(&failed(Cause::Oom, false)),
            FailureReason::OutOfMemory
        );
        assert_eq!(
            failure_reason(&failed(Cause::DeadlineExceeded, false)),
            FailureReason::Timeout
        );
        assert_eq!(
            failure_reason(&failed(Cause::Evicted, false)),
            FailureReason::Infrastructure
        );
    }

    #[test]
    fn a_plain_error_is_classified_from_its_container() {
        let mut event = failed(Cause::Error, false);
        event.container_statuses = vec![ContainerStatus {
            name: "step".into(),
            exit_code: 137,
            reason: "OOMKilled".into(),
            ..Default::default()
        }];
        assert_eq!(failure_reason(&event), FailureReason::OutOfMemory);

        assert_eq!(
            failure_reason(&failed(Cause::Error, false)),
            FailureReason::Infrastructure,
            "nothing to go on"
        );
    }

    /// The wire messages are hand-declared, so decode bytes produced by
    /// Armada's own definitions (the published client's) to prove they line up
    /// — including an event kind `wire` leaves out.
    #[test]
    fn decodes_what_armada_sends() {
        use armada_client::api as armada;
        use armada_client::api::event_message::Events as ArmadaEvents;

        let encode = |events: ArmadaEvents| {
            armada::EventStreamMessage {
                id: "42-0".into(),
                message: Some(armada::EventMessage {
                    events: Some(events),
                }),
            }
            .encode_to_vec()
        };

        let running = encode(ArmadaEvents::Running(armada::JobRunningEvent {
            job_id: "j1".into(),
            cluster_id: "cluster-a".into(),
            node_name: "node-7".into(),
            pod_name: "armada-j1-0".into(),
            ..Default::default()
        }));
        let decoded = EventStreamMessage::decode(running.as_slice()).unwrap();
        assert_eq!(decoded.id, "42-0");
        assert_eq!(
            job_update(decoded.message.as_ref().unwrap()),
            Some((
                "j1",
                JobUpdate::Running {
                    cluster: "cluster-a".into(),
                    node: "node-7".into()
                }
            ))
        );

        let failed = encode(ArmadaEvents::Failed(armada::JobFailedEvent {
            job_id: "j1".into(),
            reason: "OOMKilled".into(),
            cause: armada::Cause::Oom as i32,
            container_statuses: vec![armada::ContainerStatus {
                name: "step".into(),
                exit_code: 137,
                reason: "OOMKilled".into(),
                ..Default::default()
            }],
            ..Default::default()
        }));
        let decoded = EventStreamMessage::decode(failed.as_slice()).unwrap();
        assert_eq!(
            job_update(decoded.message.as_ref().unwrap()),
            Some((
                "j1",
                JobUpdate::Failed {
                    reason: FailureReason::OutOfMemory,
                    message: "OOMKilled".into()
                }
            ))
        );

        let utilisation = encode(ArmadaEvents::Utilisation(
            armada::JobUtilisationEvent::default(),
        ));
        let decoded = EventStreamMessage::decode(utilisation.as_slice()).unwrap();
        assert_eq!(decoded.message.unwrap().events, None);
    }

    /// `retryable` is field 18 of `JobFailedEvent`; the published client's
    /// type does not have it yet, so its bytes are written by hand.
    #[test]
    fn decodes_the_retryable_flag() {
        let mut failed = Vec::new();
        prost::encoding::string::encode(1, &"j1".to_string(), &mut failed);
        prost::encoding::bool::encode(18, &true, &mut failed);
        let mut event = Vec::new();
        prost::encoding::encode_key(9, prost::encoding::WireType::LengthDelimited, &mut event);
        prost::encoding::encode_varint(failed.len() as u64, &mut event);
        event.extend(failed);

        let decoded = EventMessage::decode(event.as_slice()).unwrap();
        assert!(matches!(
            job_update(&decoded),
            Some(("j1", JobUpdate::RetriedByArmada { .. }))
        ));
    }

    #[test]
    fn other_events_are_ignored() {
        assert_eq!(job_update(&EventMessage { events: None }), None);
    }
}
