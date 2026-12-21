//! Step lifecycle event emission, hook execution, and dv resolution helpers.
//!
//! Per-output finalization (Materialization/Observation events + hooks +
//! dv recording) lives in `dispatch/results.rs` as the unified consumer
//! body that runs around `ops::for_each_output`. This module supplies the
//! lower-level building blocks: per-event emitters, hook runners,
//! `resolve_data_version`, `extract_data_version`, etc.
use std::collections::HashMap;

use pyo3::prelude::*;
use rivers_core::storage::{
    AssetRecord, EventRecord, EventType, LogRecord, PartitionKey, ScopedStorageHandle,
};
pub(crate) use rivers_core::util::now_ts;

use crate::executor::event_writer::EventWriter;
use crate::metadata::MetadataValue;
use crate::partitions::PyPartitionKey;
use crate::repository::resolved_node::ResolvedNode;
use crate::runtime::io_rt;

use crate::context::hook::PyHookContext;
use rivers_core::storage::any::AnyStorage;

fn emit_step_event(
    writer: &EventWriter,
    run_id: &str,
    step_name: &str,
    event_type: EventType,
    metadata: Vec<(String, String)>,
    ts: i64,
    partition_key: Option<PartitionKey>,
) {
    writer.emit(EventRecord {
        code_location_id: String::new(),
        event_type,
        asset_key: Some(step_name.to_string()),
        run_id: run_id.to_string(),
        partition_key,
        timestamp: ts,
        metadata,
        input_data_versions: vec![],
    });
}

/// What a `StepStart` says about where the step runs: inside an Armada job,
/// which try of the job this is (Armada's cluster agent sets the variable).
fn step_start_metadata() -> Vec<(String, String)> {
    use rivers_core::storage::queued_meta;
    static METADATA: std::sync::OnceLock<Vec<(String, String)>> = std::sync::OnceLock::new();
    METADATA
        .get_or_init(|| {
            if !crate::executor::in_step_pod() {
                return Vec::new();
            }
            [
                (queued_meta::ARMADA_RUN_ID, "ARMADA_JOB_RUN_ID"),
                (
                    queued_meta::MEMORY_LIMIT_BYTES,
                    crate::executor::armada::ENV_STEP_MEMORY_LIMIT,
                ),
            ]
            .into_iter()
            .filter_map(|(key, var)| {
                let value = std::env::var(var).ok().filter(|v| !v.is_empty())?;
                Some((key.to_string(), value))
            })
            .collect()
        })
        .clone()
}

pub(crate) fn emit_step_start(writer: &EventWriter, run_id: &str, step_name: &str, ts: i64) {
    emit_step_event(
        writer,
        run_id,
        step_name,
        EventType::StepStart,
        step_start_metadata(),
        ts,
        None,
    );
}

/// Emit `StepStart` directly via an `EventWriter`'s sender clone. Use this
/// from spawned tasks (Tokio JoinSet, loky callback) where the orchestrator's
/// `&EventWriter` isn't available — typically right after a successful pool
/// claim, so the event reflects the actual moment execution begins.
pub(crate) fn emit_step_start_via_tx(
    tx: &tokio::sync::mpsc::UnboundedSender<crate::executor::event_writer::WriterMsg>,
    code_location_id: &str,
    run_id: &str,
    step_name: &str,
    ts: i64,
) {
    let _ = tx.send(step_start_record(code_location_id, run_id, step_name, ts).into());
}

pub(crate) fn step_start_record(
    code_location_id: &str,
    run_id: &str,
    step_name: &str,
    ts: i64,
) -> EventRecord {
    EventRecord {
        code_location_id: code_location_id.to_string(),
        event_type: EventType::StepStart,
        asset_key: Some(step_name.to_string()),
        run_id: run_id.to_string(),
        partition_key: None,
        timestamp: ts,
        metadata: step_start_metadata(),
        input_data_versions: vec![],
    }
}

pub(crate) fn emit_step_success(writer: &EventWriter, run_id: &str, step_name: &str, ts: i64) {
    emit_step_event(
        writer,
        run_id,
        step_name,
        EventType::StepSuccess,
        Vec::new(),
        ts,
        None,
    );
}

/// `classified` is `None` only for failures with no exception at hand
/// (pre-spawn batch errors, mapped-step summaries); classified failures stamp
/// reason + exception MRO so the K8s orchestrator can read them back for
/// retry decisions across the pod boundary.
pub(crate) fn emit_step_failure(
    writer: &EventWriter,
    run_id: &str,
    step_name: &str,
    error_msg: &str,
    classified: Option<&(rivers_core::execution::retry::FailureReason, Vec<String>)>,
    ts: i64,
) {
    use rivers_core::execution::retry::meta;
    let mut metadata = vec![("error".to_string(), error_msg.to_string())];
    if let Some((reason, exc_types)) = classified {
        metadata.push((meta::REASON.to_string(), reason.as_str().to_string()));
        if !exc_types.is_empty() {
            metadata.push((
                meta::EXC_TYPE.to_string(),
                meta::encode_exc_types(exc_types),
            ));
        }
    }
    emit_step_event(
        writer,
        run_id,
        step_name,
        EventType::StepFailure,
        metadata,
        ts,
        None,
    );
}

/// The one StepRetry record shape, shared by every sink (EventWriter, event
/// channel, raw store on the K8s orchestrator). The replay path reads these
/// back, so the copies must not drift. `next_compute` is set only when the
/// attempt escalated resources.
#[allow(clippy::too_many_arguments)]
pub(crate) fn step_retry_record(
    code_location_id: &str,
    run_id: &str,
    step_name: &str,
    attempt: u32,
    reason: rivers_core::execution::retry::FailureReason,
    delay: std::time::Duration,
    next_compute: Option<&rivers_core::execution::compute::Compute>,
    ts: i64,
) -> EventRecord {
    use rivers_core::execution::retry::meta;
    let mut metadata = vec![
        (meta::ATTEMPT.to_string(), attempt.to_string()),
        (meta::REASON.to_string(), reason.as_str().to_string()),
        (
            meta::NEXT_DELAY_MS.to_string(),
            delay.as_millis().to_string(),
        ),
    ];
    if let Some(compute) = next_compute
        && let Ok(json) = serde_json::to_string(compute)
    {
        metadata.push((meta::NEXT_COMPUTE.to_string(), json));
    }
    EventRecord {
        code_location_id: code_location_id.to_string(),
        event_type: EventType::StepRetry,
        asset_key: Some(step_name.to_string()),
        run_id: run_id.to_string(),
        partition_key: None,
        timestamp: ts,
        metadata,
        input_data_versions: vec![],
    }
}

pub(crate) fn emit_step_retry(
    writer: &EventWriter,
    run_id: &str,
    step_name: &str,
    attempt: u32,
    reason: rivers_core::execution::retry::FailureReason,
    delay: std::time::Duration,
    ts: i64,
) {
    writer.emit(step_retry_record(
        "", run_id, step_name, attempt, reason, delay, None, ts,
    ));
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn emit_step_retry_via_tx(
    tx: &tokio::sync::mpsc::UnboundedSender<crate::executor::event_writer::WriterMsg>,
    code_location_id: &str,
    run_id: &str,
    step_name: &str,
    attempt: u32,
    reason: rivers_core::execution::retry::FailureReason,
    delay: std::time::Duration,
    ts: i64,
) {
    let _ = tx.send(
        step_retry_record(
            code_location_id,
            run_id,
            step_name,
            attempt,
            reason,
            delay,
            None,
            ts,
        )
        .into(),
    );
}

/// The one `run_logs` row shape; `None` when all streams are empty.
fn log_output_record(
    code_location_id: &str,
    run_id: &str,
    step_name: &str,
    stdout: &str,
    stderr: &str,
    logs: &str,
    ts: i64,
) -> Option<LogRecord> {
    let non_empty = |s: &str| (!s.is_empty()).then(|| s.to_string());
    let record = LogRecord {
        code_location_id: code_location_id.to_string(),
        run_id: run_id.to_string(),
        step_key: step_name.to_string(),
        timestamp: ts,
        stdout: non_empty(stdout),
        stderr: non_empty(stderr),
        logs: non_empty(logs),
        traceback: None,
    };
    (!record.is_empty()).then_some(record)
}

/// A failed attempt's traceback row (see [`LogRecord::traceback`]).
fn traceback_record(
    code_location_id: &str,
    run_id: &str,
    step_name: &str,
    traceback: &str,
    ts: i64,
) -> LogRecord {
    LogRecord {
        code_location_id: code_location_id.to_string(),
        run_id: run_id.to_string(),
        step_key: step_name.to_string(),
        timestamp: ts,
        stdout: None,
        stderr: None,
        logs: None,
        traceback: Some(traceback.to_string()),
    }
}

pub(crate) fn emit_traceback(
    writer: &EventWriter,
    run_id: &str,
    step_name: &str,
    traceback: &str,
    ts: i64,
) {
    writer.emit_log(traceback_record("", run_id, step_name, traceback, ts));
}

pub(crate) fn emit_traceback_via_tx(
    tx: &tokio::sync::mpsc::UnboundedSender<crate::executor::event_writer::WriterMsg>,
    code_location_id: &str,
    run_id: &str,
    step_name: &str,
    traceback: &str,
    ts: i64,
) {
    let _ = tx.send(traceback_record(code_location_id, run_id, step_name, traceback, ts).into());
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn emit_log_output_via_tx(
    tx: &tokio::sync::mpsc::UnboundedSender<crate::executor::event_writer::WriterMsg>,
    code_location_id: &str,
    run_id: &str,
    step_name: &str,
    stdout: &str,
    stderr: &str,
    logs: &str,
    ts: i64,
) {
    if let Some(record) = log_output_record(
        code_location_id,
        run_id,
        step_name,
        stdout,
        stderr,
        logs,
        ts,
    ) {
        let _ = tx.send(record.into());
    }
}

pub(crate) fn emit_partition_failure(
    writer: &EventWriter,
    run_id: &str,
    step_name: &str,
    partition_key: PartitionKey,
    error: &str,
    ts: i64,
) {
    emit_step_event(
        writer,
        run_id,
        step_name,
        EventType::StepFailure,
        vec![("error".to_string(), error.to_string())],
        ts,
        Some(partition_key),
    );
}

pub(crate) fn emit_log_output(
    writer: &EventWriter,
    run_id: &str,
    step_name: &str,
    stdout: &str,
    stderr: &str,
    logs: &str,
    ts: i64,
) {
    if let Some(record) = log_output_record("", run_id, step_name, stdout, stderr, logs, ts) {
        writer.emit_log(record);
    }
}

/// Each metadata value as JSON, the form an event stores.
pub(crate) fn metadata_json(metadata: &[(String, MetadataValue)]) -> Vec<(String, String)> {
    metadata
        .iter()
        .map(|(k, v)| {
            (
                k.clone(),
                serde_json::to_string(v).unwrap_or_else(|_| format!("{:?}", v)),
            )
        })
        .collect()
}

/// `input_data_versions` carries `(dep_name, data_version)` pairs captured at
/// read time by the executor — not looked up from storage after the fact.
fn emit_event(
    writer: &EventWriter,
    run_id: &str,
    step_name: &str,
    partition_key: &Option<PyPartitionKey>,
    metadata: Vec<(String, String)>,
    event_type: EventType,
    input_data_versions: Vec<(String, String)>,
    ts: i64,
) {
    let pk = partition_key.as_ref().map(|k| k.into());
    writer.emit(EventRecord {
        code_location_id: String::new(),
        event_type,
        asset_key: Some(step_name.to_string()),
        run_id: run_id.to_string(),
        partition_key: pk,
        timestamp: ts,
        metadata,
        input_data_versions,
    });
}

/// `metadata` comes from [`metadata_json`], once for all members of a key.
pub(crate) fn emit_materialization(
    writer: &EventWriter,
    run_id: &str,
    step_name: &str,
    partition_key: &Option<PyPartitionKey>,
    metadata: Vec<(String, String)>,
    data_version: Option<String>,
    input_data_versions: Vec<(String, String)>,
    ts: i64,
) {
    emit_event(
        writer,
        run_id,
        step_name,
        partition_key,
        metadata,
        EventType::Materialization { data_version },
        input_data_versions,
        ts,
    );
}

pub(crate) fn emit_observation(
    writer: &EventWriter,
    run_id: &str,
    step_name: &str,
    partition_key: &Option<PyPartitionKey>,
    output_metadata: &[(String, MetadataValue)],
    data_version: Option<String>,
    ts: i64,
) {
    emit_event(
        writer,
        run_id,
        step_name,
        partition_key,
        metadata_json(output_metadata),
        EventType::Observation { data_version },
        vec![],
        ts,
    );
}

pub(crate) fn emit_action_completed(
    writer: &EventWriter,
    run_id: &str,
    step_name: &str,
    partition_key: &Option<PyPartitionKey>,
    action: &str,
    metadata: &[(String, MetadataValue)],
    ts: i64,
) {
    let mut entries = vec![(
        "action".to_string(),
        MetadataValue::Text {
            value: action.to_string(),
        },
    )];
    entries.extend(metadata.iter().cloned());
    emit_event(
        writer,
        run_id,
        step_name,
        partition_key,
        metadata_json(&entries),
        EventType::ActionCompleted,
        vec![],
        ts,
    );
}

pub(crate) fn emit_deletion(
    writer: &EventWriter,
    run_id: &str,
    step_name: &str,
    partition_key: &Option<PyPartitionKey>,
    action: &str,
    ts: i64,
) {
    emit_event(
        writer,
        run_id,
        step_name,
        partition_key,
        metadata_json(&[(
            "action".to_string(),
            MetadataValue::Text {
                value: action.to_string(),
            },
        )]),
        EventType::Deletion,
        vec![],
        ts,
    );
}

pub(crate) fn register_assets_from_nodes(
    storage: &ScopedStorageHandle<AnyStorage>,
    node_map: &HashMap<String, ResolvedNode>,
    py: Python,
) {
    let code_location_id = storage.code_location_id().to_string();
    let records: Vec<AssetRecord> = node_map
        .iter()
        .filter(|(_, node)| !node.is_remote())
        .map(|(name, node)| AssetRecord {
            code_location_id: code_location_id.clone(),
            asset_key: name.clone(),
            tags: node.tags().unwrap_or_default(),
            kinds: node.kinds(),
            asset_group: node.group(),
            code_version: node.code_version(),
            last_event_id: None,
            last_run_id: None,
            last_timestamp: None,
            last_data_version: None,
            last_materialization_code_version: None,
            last_input_data_versions: vec![],
            pool: node.pool(),
        })
        .collect();
    py.detach(|| {
        let _ = io_rt().block_on(storage.scoped().register_assets(records));
    });
}

/// Extract any DataVersion from output metadata, removing it from the list.
/// Returns (data_version, remaining_metadata).
pub(crate) fn extract_data_version(
    mut output_metadata: Vec<(String, MetadataValue)>,
) -> (Option<String>, Vec<(String, MetadataValue)>) {
    let mut data_version = None;
    output_metadata.retain_mut(|(_, v)| match v {
        MetadataValue::DataVersion { value } => {
            data_version = Some(std::mem::take(value));
            false
        }
        _ => true,
    });
    (data_version, output_metadata)
}

/// Look up the data versions for upstream dependencies from an in-memory map.
/// The map is maintained by the executor as each step completes, ensuring
/// we capture the versions that were actually available at read time (not
/// what storage might have after a concurrent write).
pub(crate) fn collect_input_data_versions(
    data_versions: &HashMap<String, String>,
    dependencies: &[String],
) -> Vec<(String, String)> {
    let mut versions = Vec::with_capacity(dependencies.len());
    for dep in dependencies {
        if let Some(dv) = data_versions.get(dep) {
            versions.push((dep.clone(), dv.clone()));
        }
    }
    versions
}

/// Hook errors are logged but do NOT fail the step.
fn run_hooks(
    py: Python,
    hooks: &[Py<crate::hooks::PyHook>],
    step_name: &str,
    status: &str,
    ctx: &Py<PyAny>,
) {
    for hook in hooks {
        let hook_ref = hook.borrow(py);
        if let Some(func) = hook_ref.func() {
            let func = func.clone_ref(py);
            let name = hook_ref.resolve_name().to_owned();
            drop(hook_ref);
            if let Err(e) = func.call1(py, (ctx.clone_ref(py),)) {
                tracing::warn!(
                    target: "rivers::executor",
                    hook = %name,
                    asset = %step_name,
                    error = %e,
                    "{status} hook failed"
                );
            }
        }
    }
}

pub(crate) fn run_success_hooks(
    py: Python,
    node: &ResolvedNode,
    step_name: &str,
    run_id: &str,
    output: &Py<PyAny>,
    metadata: Option<HashMap<String, String>>,
    config_instance: Option<Py<PyAny>>,
) {
    let hooks = node.success_hooks();
    if hooks.is_empty() {
        return;
    }
    let ctx = match Py::new(
        py,
        PyHookContext::new(
            step_name.to_string(),
            run_id.to_string(),
            "success".to_string(),
            Some(output.clone_ref(py)),
            None,
            metadata,
        )
        .with_config(config_instance),
    ) {
        Ok(c) => c.into_any(),
        Err(_) => return,
    };
    run_hooks(py, hooks, step_name, "success", &ctx);
}

pub(crate) fn run_failure_hooks(
    py: Python,
    node: &ResolvedNode,
    step_name: &str,
    run_id: &str,
    error_msg: &str,
    metadata: Option<HashMap<String, String>>,
    config_instance: Option<Py<PyAny>>,
) {
    let hooks = node.failure_hooks();
    if hooks.is_empty() {
        return;
    }
    let ctx = match Py::new(
        py,
        PyHookContext::new(
            step_name.to_string(),
            run_id.to_string(),
            "failure".to_string(),
            None,
            Some(error_msg.to_string()),
            metadata,
        )
        .with_config(config_instance),
    ) {
        Ok(c) => c.into_any(),
        Err(_) => return,
    };
    run_hooks(py, hooks, step_name, "failure", &ctx);
}
