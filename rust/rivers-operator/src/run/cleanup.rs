use std::sync::Arc;

use k8s_openapi::api::batch::v1::Job;
use kube_client::Api;
use kube_client::api::{DeleteParams, ListParams};

use rivers_armada::client::Armada;
use rivers_core::storage::StorageBackend;
use tokio::sync::OnceCell;

use super::reconcile::{Context, Error};

/// Background-delete every step-worker Job created on behalf of `run_id`.
/// Soft-fails on API errors (logged) so a transient failure doesn't block a
/// Run's transition out of Cancelling / TimedOut — the next reconcile pass
/// will retry.
pub async fn cleanup_step_jobs(ctx: &Context, run_id: &str) -> Result<(), Error> {
    let jobs_api: Api<Job> = Api::namespaced(ctx.client.clone(), &ctx.namespace);
    let label_selector = format!("rivers.io/run-id={run_id},rivers.io/component=step-worker");
    let lp = ListParams::default().labels(&label_selector);

    match jobs_api
        .delete_collection(&DeleteParams::background(), &lp)
        .await
    {
        Ok(either) => {
            let count = either.left().map(|list| list.items.len()).unwrap_or(0);
            if count > 0 {
                tracing::info!(run_id = %run_id, count, "deleted step jobs");
            }
        }
        Err(e) => {
            tracing::warn!(run_id = %run_id, error = %e, "failed to delete step jobs");
        }
    }

    cancel_armada_jobs(ctx, run_id).await;

    Ok(())
}

/// The installation's Armada, when it has one. A failed connection is not
/// kept, so the next cleanup tries again.
async fn armada() -> Option<Arc<Armada>> {
    static ARMADA: OnceCell<Arc<Armada>> = OnceCell::const_new();
    let config = match rivers_armada::config::ArmadaConfig::from_env() {
        Ok(config) => config?,
        Err(e) => {
            tracing::warn!(error = %format!("{e:#}"), "unusable Armada settings");
            return None;
        }
    };
    ARMADA
        .get_or_try_init(|| async { rivers_armada::client::connect(&config).await.map(Arc::new) })
        .await
        .inspect_err(|e| tracing::warn!(error = %format!("{e:#}"), "could not connect to Armada"))
        .ok()
        .cloned()
}

/// Cancel what the run still has in Armada: step jobs there are not objects
/// in this cluster, so deleting Jobs does not reach them. The run's
/// `StepQueued` events say which queues it used. Soft-fails like the Job
/// deletion above; a job that slips through stops itself when its pod starts
/// and finds the run over.
async fn cancel_armada_jobs(ctx: &Context, run_id: &str) {
    let Some(armada) = armada().await else {
        return;
    };
    let events = match ctx.storage.get_events_for_run(run_id).await {
        Ok(events) => events,
        Err(e) => {
            tracing::warn!(run_id = %run_id, error = %e, "failed to read the run's Armada queues");
            return;
        }
    };
    let queues = rivers_armada::cancel::queues_of_run(
        events
            .iter()
            .map(|e| (&e.event_type, e.metadata.as_slice())),
    );
    if queues.is_empty() {
        return;
    }
    match rivers_armada::cancel::cancel_run(&armada, run_id, &queues, "rivers run ended").await {
        Ok(()) => tracing::info!(run_id = %run_id, ?queues, "cancelled Armada job sets"),
        Err(e) => {
            tracing::warn!(run_id = %run_id, error = %format!("{e:#}"), "failed to cancel Armada job sets")
        }
    }
}
