//! The messages of Armada's `Event.GetJobSetEvents` stream, limited to the
//! events and fields a step attempt reacts to.
//!
//! Declared here instead of taken from `armada-client` because its last
//! release predates `JobFailedEvent.retryable` (Armada v0.22.5), which tells a
//! failure Armada retries from a final one. Field numbers are those of
//! `pkg/api/event.proto`; events and fields left out are skipped on decode.

#[derive(Clone, PartialEq, prost::Message)]
pub struct JobSetRequest {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(bool, tag = "2")]
    pub watch: bool,
    #[prost(string, tag = "3")]
    pub from_message_id: String,
    #[prost(string, tag = "4")]
    pub queue: String,
    #[prost(bool, tag = "5")]
    pub error_if_missing: bool,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct EventStreamMessage {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(message, optional, tag = "2")]
    pub message: Option<EventMessage>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct EventMessage {
    #[prost(oneof = "Events", tags = "2, 7, 9, 10, 13, 21")]
    pub events: Option<Events>,
}

#[derive(Clone, PartialEq, prost::Oneof)]
pub enum Events {
    #[prost(message, tag = "2")]
    Queued(JobEvent),
    #[prost(message, tag = "7")]
    Running(JobRunningEvent),
    #[prost(message, tag = "9")]
    Failed(JobFailedEvent),
    #[prost(message, tag = "10")]
    Succeeded(JobEvent),
    #[prost(message, tag = "13")]
    Cancelled(JobEvent),
    #[prost(message, tag = "21")]
    Preempted(JobEvent),
}

/// The fields every job event starts with; all that is read of the events
/// that carry nothing else of interest.
#[derive(Clone, PartialEq, prost::Message)]
pub struct JobEvent {
    #[prost(string, tag = "1")]
    pub job_id: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct JobRunningEvent {
    #[prost(string, tag = "1")]
    pub job_id: String,
    #[prost(string, tag = "5")]
    pub cluster_id: String,
    #[prost(string, tag = "7")]
    pub node_name: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct JobFailedEvent {
    #[prost(string, tag = "1")]
    pub job_id: String,
    #[prost(string, tag = "6")]
    pub reason: String,
    #[prost(message, repeated, tag = "11")]
    pub container_statuses: Vec<ContainerStatus>,
    #[prost(enumeration = "Cause", tag = "12")]
    pub cause: i32,
    /// Armada is running the job again; a later event settles it.
    #[prost(bool, tag = "18")]
    pub retryable: bool,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ContainerStatus {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(int32, tag = "2")]
    pub exit_code: i32,
    #[prost(string, tag = "4")]
    pub reason: String,
    #[prost(enumeration = "Cause", tag = "5")]
    pub cause: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum Cause {
    Error = 0,
    Evicted = 1,
    Oom = 2,
    DeadlineExceeded = 3,
    Rejected = 4,
}
