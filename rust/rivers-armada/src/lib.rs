//! Armada adapter: everything rivers needs to run step pods as
//! [Armada](https://armadaproject.io) jobs, kept free of Python and of the
//! executor's control flow so the run pod and the rivers operator share it.
//!
//! - [`config`]: the connection, read from `RIVERS_ARMADA_*`.
//! - [`auth`]: how a caller proves who it is to the Armada server.
//! - [`client`]: connecting with both of the above.
//! - [`pod`]: the step pod, converted to Armada's Kubernetes types.
//! - [`job`]: the job a step attempt is submitted as.
//! - [`wire`] and [`events`]: a job set's event stream, and what an event
//!   means for a step attempt.

pub mod auth;
pub mod client;
pub mod config;
pub mod events;
pub mod job;
pub mod pod;
pub mod wire;

pub use armada_client::ArmadaClient;
