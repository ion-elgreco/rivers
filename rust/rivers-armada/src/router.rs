//! One event stream per run, shared by every step attempt waiting on a job.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::StreamExt;
use tokio::sync::mpsc;

use crate::client::Armada;
use crate::events::{JobUpdate, job_update};

const REOPEN_DELAY: Duration = Duration::from_secs(2);

/// Hands each event of the run's job set to the attempt waiting on that job.
/// The stream is replayed from its start, so an event can arrive before its
/// attempt subscribes (a job adopted after a restart): those wait in `early`.
#[derive(Default)]
pub struct Router {
    state: Mutex<RouterState>,
}

#[derive(Default)]
struct RouterState {
    subscribers: HashMap<String, mpsc::UnboundedSender<JobUpdate>>,
    early: HashMap<String, Vec<JobUpdate>>,
}

impl Router {
    pub fn subscribe(&self, job_id: &str) -> mpsc::UnboundedReceiver<JobUpdate> {
        let (tx, rx) = mpsc::unbounded_channel();
        let mut state = self.state.lock().expect("router lock");
        for update in state.early.remove(job_id).unwrap_or_default() {
            let _ = tx.send(update);
        }
        state.subscribers.insert(job_id.to_string(), tx);
        rx
    }

    pub fn unsubscribe(&self, job_id: &str) {
        self.state
            .lock()
            .expect("router lock")
            .subscribers
            .remove(job_id);
    }

    pub fn dispatch(&self, job_id: &str, update: JobUpdate) {
        let mut state = self.state.lock().expect("router lock");
        match state.subscribers.get(job_id) {
            Some(tx) => {
                let _ = tx.send(update);
            }
            None => state
                .early
                .entry(job_id.to_string())
                .or_default()
                .push(update),
        }
    }
}

/// Feed the router from the job set's event stream until aborted, reopening
/// the stream after the last message seen whenever it ends or breaks (a
/// dropped connection, or expired credentials).
pub async fn pump_events(armada: Armada, queue: String, run_id: String, router: Arc<Router>) {
    let mut last_id: Option<String> = None;
    loop {
        match armada.watch(&queue, &run_id, last_id.clone()).await {
            Ok(mut stream) => {
                while let Some(message) = stream.next().await {
                    match message {
                        Ok(message) => {
                            if let Some((job_id, update)) =
                                message.message.as_ref().and_then(job_update)
                            {
                                router.dispatch(job_id, update);
                            }
                            last_id = Some(message.id);
                        }
                        Err(e) => {
                            tracing::warn!(
                                target: "rivers::armada",
                                run_id = %run_id,
                                error = %e,
                                "Armada event stream broke; reopening"
                            );
                            break;
                        }
                    }
                }
            }
            Err(e) => {
                tracing::warn!(
                    target: "rivers::armada",
                    run_id = %run_id,
                    error = %format!("{e:#}"),
                    "could not open the Armada event stream; retrying"
                );
            }
        }
        tokio::time::sleep(REOPEN_DELAY).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn events_before_a_subscription_are_kept_for_it() {
        let router = Router::default();
        router.dispatch("j1", JobUpdate::Queued);
        router.dispatch("j1", JobUpdate::Succeeded);
        router.dispatch("other", JobUpdate::Preempted);

        let mut rx = router.subscribe("j1");
        assert_eq!(rx.try_recv().ok(), Some(JobUpdate::Queued));
        assert_eq!(rx.try_recv().ok(), Some(JobUpdate::Succeeded));
        assert!(rx.try_recv().is_err());

        router.dispatch("j1", JobUpdate::Cancelled);
        assert_eq!(rx.try_recv().ok(), Some(JobUpdate::Cancelled));
    }

    #[test]
    fn events_after_unsubscribing_do_not_reach_the_old_receiver() {
        let router = Router::default();
        let mut rx = router.subscribe("j1");
        router.unsubscribe("j1");
        router.dispatch("j1", JobUpdate::Succeeded);
        assert!(rx.try_recv().is_err());
    }
}
