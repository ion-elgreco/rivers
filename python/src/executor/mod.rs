//! Executor types and plan execution — in-process, parallel, and async backends.
//!
//! Defines the `Executor` enum (InProcess / Parallel / Kubernetes) and the
//! `execute_plan()` entry point. Delegates step dispatch to the `dispatch`
//! module and fan-out/IO/finalize to `ops`. Parallel mode uses loky process
//! pools; in-process runs sync steps on the calling thread and async steps on
//! the shared Tokio runtime with bounded concurrency.
pub mod armada;
pub mod armada_pools;
pub mod async_exec;
pub mod dispatch;
pub mod event_writer;
pub mod in_process;
pub mod kubernetes;
pub(crate) mod live_runs;
pub mod ops;
pub mod parallel;
mod remote;
pub(crate) mod run_lifecycle;
mod step_ladder;
pub(crate) mod traceback;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use pyo3::prelude::*;
use rivers_core::execution::plan::ExecutionPlan;
use rivers_core::storage::StorageBackend;

use crate::assets::io_handler_registry::IOHandlerRegistry;
use crate::config::ResourceVariant;
use crate::errors::{ConfigurationError, ExecutionError};

use crate::partitions::PyPartitionKey;
use crate::repository::resolved_node::ResolvedNode;
use crate::runtime::{io_rt, rt};

use self::event_writer::EventWriter;
use self::ops::{StorageHandle, now_ts};

/// Maps a graph asset's final task name to the graph asset name.
/// Used for dual IO write: when the final task completes, its output is also
/// written through the graph asset's IO handler.
pub(crate) struct GraphNodeMap {
    pub final_nodes: HashMap<String, String>,
}

const DEFAULT_EXECUTOR_KEY: &str = "__default__";

/// Name of the failure of a run whose events were not all stored.
const EVENTS_NOT_STORED: &str = "rivers/events";

/// Reserved metadata keys in the `rivers/` namespace.
pub(crate) mod metadata_keys {
    /// Per-asset executor override (e.g. `"in_process"`, `"parallel"`).
    pub const EXECUTOR: &str = "rivers/executor";
    /// Node-level executor override for graph asset internal tasks.
    /// Takes precedence over [`EXECUTOR`] for namespaced (graph/task) steps.
    pub const NODE_EXECUTOR: &str = "rivers/node/executor";
}

pub(crate) fn default_max_workers() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
}

/// True inside a K8s step-worker pod (`RIVERS_STEP_POD=1`, stamped by the
/// step Job builder).
pub(crate) fn in_step_pod() -> bool {
    static IN_STEP_POD: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *IN_STEP_POD.get_or_init(|| std::env::var("RIVERS_STEP_POD").is_ok_and(|v| v == "1"))
}

#[pyclass(name = "Executor", frozen, from_py_object, module = "rivers._core")]
#[derive(Clone, Debug)]
pub enum Executor {
    InProcess {},
    Parallel {
        max_workers: usize,
        max_async_concurrent: Option<usize>,
    },
    Kubernetes {
        worker_image: Option<String>,
        max_concurrent_steps: Option<usize>,
        namespace: Option<String>,
        service_account: String,
        worker_cpu: String,
        worker_memory: String,
    },
    Armada {
        queue: String,
        worker_image: Option<String>,
        namespace: Option<String>,
        service_account: String,
        worker_cpu: String,
        worker_memory: String,
        priority_class: Option<String>,
        priority_base: i64,
        /// "hybrid", "rivers" or "armada"; validated by the factory.
        retries: String,
        /// Armada floating resource of each pool that Armada counts. Filled
        /// in from the repository's `pool_limits` when it resolves.
        pool_resources: HashMap<String, String>,
    },
}

#[pymethods]
impl Executor {
    #[staticmethod]
    fn in_process() -> Self {
        Self::InProcess {}
    }

    #[staticmethod]
    #[pyo3(signature = (max_workers=None, max_async_concurrent=None))]
    fn parallel(max_workers: Option<usize>, max_async_concurrent: Option<usize>) -> Self {
        Self::Parallel {
            max_workers: max_workers.unwrap_or_else(default_max_workers),
            max_async_concurrent,
        }
    }

    #[staticmethod]
    #[pyo3(signature = (
        worker_image=None,
        *,
        max_concurrent_steps=None,
        namespace=None,
        service_account=rivers_k8s::defaults::SERVICE_ACCOUNT,
        worker_cpu=rivers_k8s::defaults::RUN_CPU,
        worker_memory=rivers_k8s::defaults::RUN_MEMORY,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn kubernetes(
        worker_image: Option<String>,
        max_concurrent_steps: Option<usize>,
        namespace: Option<String>,
        service_account: &str,
        worker_cpu: &str,
        worker_memory: &str,
    ) -> Self {
        Self::Kubernetes {
            worker_image,
            max_concurrent_steps,
            namespace,
            service_account: service_account.to_string(),
            worker_cpu: worker_cpu.to_string(),
            worker_memory: worker_memory.to_string(),
        }
    }

    #[staticmethod]
    #[pyo3(signature = (
        queue,
        *,
        worker_image=None,
        namespace=None,
        service_account=rivers_k8s::defaults::SERVICE_ACCOUNT,
        worker_cpu=rivers_k8s::defaults::RUN_CPU,
        worker_memory=rivers_k8s::defaults::RUN_MEMORY,
        priority_class=None,
        priority_base=1000,
        retries="hybrid",
    ))]
    #[allow(clippy::too_many_arguments)]
    fn armada(
        queue: &str,
        worker_image: Option<String>,
        namespace: Option<String>,
        service_account: &str,
        worker_cpu: &str,
        worker_memory: &str,
        priority_class: Option<String>,
        priority_base: i64,
        retries: &str,
    ) -> PyResult<Self> {
        if queue.is_empty() {
            return Err(ConfigurationError::new_err(
                "Executor.armada() needs the name of an Armada queue",
            ));
        }
        if priority_base < 0 {
            return Err(ConfigurationError::new_err(
                "Executor.armada() priority_base cannot be negative: Armada has no \
                 negative job priorities",
            ));
        }
        Ok(Self::Armada {
            queue: queue.to_string(),
            worker_image,
            namespace,
            service_account: service_account.to_string(),
            worker_cpu: worker_cpu.to_string(),
            worker_memory: worker_memory.to_string(),
            priority_class,
            priority_base,
            retries: armada::RetryMode::parse(retries)?.as_str().to_string(),
            pool_resources: HashMap::new(),
        })
    }

    fn __repr__(&self) -> String {
        match self {
            Self::InProcess {} => "Executor.InProcess()".to_string(),
            Self::Parallel {
                max_workers,
                max_async_concurrent,
            } => match max_async_concurrent {
                Some(n) => format!(
                    "Executor.Parallel(max_workers={max_workers}, max_async_concurrent={n})"
                ),
                None => format!("Executor.Parallel(max_workers={max_workers})"),
            },
            Self::Kubernetes {
                worker_image,
                namespace,
                ..
            } => format!(
                "Executor.Kubernetes(worker_image={}, namespace={})",
                worker_image
                    .as_deref()
                    .map_or("auto".to_string(), |v| format!("'{v}'")),
                namespace
                    .as_deref()
                    .map_or("auto".to_string(), |v| format!("'{v}'")),
            ),
            Self::Armada { queue, retries, .. } => {
                format!("Executor.Armada(queue='{queue}', retries='{retries}')")
            }
        }
    }
}

impl Executor {
    /// An Armada executor with the repository's Armada-managed pools; any
    /// other executor unchanged.
    pub(crate) fn with_armada_pools(mut self, pools: &HashMap<String, String>) -> Self {
        if let Executor::Armada { pool_resources, .. } = &mut self {
            *pool_resources = pools.clone();
        }
        self
    }

    pub(crate) fn from_metadata(value: &str) -> PyResult<Self> {
        match value {
            "in_process" => Ok(Executor::InProcess {}),
            "parallel" => Ok(Executor::Parallel {
                max_workers: default_max_workers(),
                max_async_concurrent: None,
            }),
            other => Err(ConfigurationError::new_err(format!(
                "Unknown executor in {} metadata: '{other}'. \
                 Valid values: 'in_process', 'parallel'",
                metadata_keys::EXECUTOR,
            ))),
        }
    }

    fn run_batch(
        &self,
        py: Python,
        ctx: &mut dispatch::BatchContext,
        step_indices: &[usize],
    ) -> Vec<(String, PyErr)> {
        // Action steps run in the orchestrator process regardless of executor:
        // they carry no dep inputs to ship, and their by-ref transport (action
        // fn + handler) is neither loky- nor pod-shippable yet. Decided here,
        // once — before the K8s arm's in-cluster environment detection, and
        // covering per-asset executor overrides too.
        if ctx.scope.plan.is_action() {
            return dispatch::execute_level_batch(
                &in_process::InProcessBackend,
                py,
                ctx,
                step_indices,
            );
        }
        match self {
            Executor::InProcess {} => {
                dispatch::execute_level_batch(&in_process::InProcessBackend, py, ctx, step_indices)
            }
            Executor::Parallel {
                max_workers,
                max_async_concurrent,
            } => dispatch::execute_level_batch(
                &parallel::ParallelBackend {
                    max_workers: *max_workers,
                    max_async_concurrent: *max_async_concurrent,
                },
                py,
                ctx,
                step_indices,
            ),
            Executor::Kubernetes {
                worker_image,
                max_concurrent_steps,
                namespace,
                service_account,
                worker_cpu,
                worker_memory,
            } => dispatch::execute_level_batch(
                &kubernetes::KubernetesBackend::new(
                    worker_image
                        .clone()
                        .or_else(rivers_k8s::env::detect_code_location_image),
                    *max_concurrent_steps,
                    namespace
                        .clone()
                        .unwrap_or_else(rivers_k8s::env::detect_namespace),
                    service_account.clone(),
                    worker_cpu.clone(),
                    worker_memory.clone(),
                ),
                py,
                ctx,
                step_indices,
            ),
            Executor::Armada {
                queue,
                worker_image,
                namespace,
                service_account,
                worker_cpu,
                worker_memory,
                priority_class,
                priority_base,
                retries,
                pool_resources,
            } => dispatch::execute_level_batch(
                &armada::ArmadaBackend {
                    queue: queue.clone(),
                    worker_image: worker_image
                        .clone()
                        .or_else(rivers_k8s::env::detect_code_location_image),
                    namespace: namespace
                        .clone()
                        .unwrap_or_else(rivers_k8s::env::detect_namespace),
                    service_account: service_account.clone(),
                    worker_cpu: worker_cpu.clone(),
                    worker_memory: worker_memory.clone(),
                    priority_class: priority_class.clone(),
                    priority_base: *priority_base,
                    retries: armada::RetryMode::parse(retries).unwrap_or(armada::RetryMode::Hybrid),
                    pool_resources: pool_resources.clone(),
                },
                py,
                ctx,
                step_indices,
            ),
        }
    }

    /// Execute the full plan with collecting semantics.
    /// Iterates levels, respects per-asset executor overrides, and continues past failures.
    /// Returns a list of `(step_name, error)` for all failures.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn execute_plan(
        &self,
        py: Python,
        plan: &ExecutionPlan,
        node_map: &Arc<HashMap<String, ResolvedNode>>,
        partition_key: &Option<PyPartitionKey>,
        stored_key: Option<&rivers_core::storage::PartitionKey>,
        storage: StorageHandle,
        run_id: &str,
        resources: &HashMap<String, ResourceVariant>,
        retries: &HashMap<String, rivers_core::execution::retry::RetryPolicy>,
        default_retry: Option<&rivers_core::execution::retry::RetryPolicy>,
        config_overrides: &Option<HashMap<String, Py<PyAny>>>,
        io_handler_registry: &IOHandlerRegistry,
        resume: bool,
    ) -> Vec<(String, PyErr)> {
        if !matches!(self, Executor::Kubernetes { .. } | Executor::Armada { .. }) {
            let ignored: Vec<&str> = node_map
                .iter()
                .filter(|(_, n)| n.compute().is_some())
                .map(|(name, _)| name.as_str())
                .collect();
            if !ignored.is_empty() {
                tracing::warn!(
                    assets = ?ignored,
                    "compute= is ignored by the in_process/parallel executors; \
                     it applies on Kubernetes and Armada"
                );
            }
        }

        let needs_bridge = match plan.verb() {
            // The bridge requirement follows the executed verb, not the
            // asset's materialize function.
            Some(verb) => plan.steps.iter().any(|s| {
                node_map
                    .get(&s.name)
                    .is_some_and(|n| n.action_is_async(verb))
            }),
            None => plan
                .steps
                .iter()
                .any(|s| node_map.get(&s.name).map(|n| n.is_async()).unwrap_or(false)),
        };

        let bridge = if needs_bridge {
            match async_exec::AsyncBridge::new(py) {
                Ok(b) => Some(b),
                Err(e) => {
                    tracing::error!("Failed to create AsyncBridge for async steps: {e}");
                    None
                }
            }
        } else {
            None
        };

        py.detach(|| {
            let writer = EventWriter::new(storage.clone());
            let mut data_versions: HashMap<String, String> = HashMap::new();
            let mut failed_names: HashSet<String> = HashSet::new();
            let mut cancelled_names: HashSet<String> = HashSet::new();

            let mut prior_attempts: HashMap<String, rivers_core::storage::StepAttempts> =
                HashMap::new();
            let completed_steps: HashSet<String> = if resume {
                match rt().block_on(rivers_k8s::resume::build_resume_state(
                    storage.backend().as_ref(),
                    run_id,
                )) {
                    Ok(state) => {
                        data_versions.extend(state.data_versions);
                        prior_attempts = state.step_attempts;
                        state.completed_steps
                    }
                    Err(e) => {
                        tracing::error!(run_id, error = %e, "Failed to load resume state — running from scratch");
                        HashSet::new()
                    }
                }
            } else {
                HashSet::new()
            };
            let mut graph_started: HashSet<String> = HashSet::new();
            let mut graph_written_at: HashMap<String, i64> = HashMap::new();
            let mut failures: Vec<(String, PyErr)> = Vec::new();
            // Persistent across levels: fan-out mapping keys and collect results
            let mut mapped_instance_keys: HashMap<String, Vec<String>> = HashMap::new();
            // Per-step dynamic_keys captured when the source asset runs locally in
            // this orchestrator process. Used by the fan-out path to skip stale
            // on-disk `__keys` files when the source has actually been re-run with
            // plain values in this batch.
            let mut step_dynamic_keys: HashMap<String, Vec<String>> = HashMap::new();
            let mut step_failed_partitions: HashMap<String, Vec<(PyPartitionKey, String)>> =
                HashMap::new();
            // A finished step's per-key failures lived only in memory; without
            // them ordering would hand its dependents those keys again.
            for (name, attempts) in &prior_attempts {
                if completed_steps.contains(name) && !attempts.failed_keys.is_empty() {
                    step_failed_partitions.insert(
                        name.clone(),
                        attempts
                            .failed_keys
                            .iter()
                            .map(|k| (PyPartitionKey::from(k), "failed before a restart".into()))
                            .collect(),
                    );
                }
            }

            // A step pod's run already warned in the orchestrator.
            let warn_to = (!in_step_pod()).then_some((&writer, run_id));
            prefill_external_dep_versions(plan, node_map, storage, warn_to, &mut data_versions);

            let mut graph_nodes = GraphNodeMap {
                final_nodes: HashMap::new(),
            };
            for (name, node) in node_map.iter() {
                if let Some(final_n) = node.graph_final_node() {
                    graph_nodes.final_nodes.insert(final_n, name.clone());
                }
            }

            let levels = plan.group_steps_by_level();

            for (level_idx, level) in levels.iter().enumerate() {
                if matches!(
                    io_rt().block_on(storage.backend().is_cancelled(run_id)),
                    Ok(true)
                ) {
                    let remaining: Vec<&str> = levels[level_idx..]
                        .iter()
                        .flat_map(|l| l.iter())
                        .map(|&idx| plan.steps[idx].name.as_str())
                        .filter(|n| !completed_steps.contains(*n) && !failed_names.contains(*n))
                        .collect();
                    tracing::info!(
                        run_id,
                        deferred = ?remaining,
                        "Execution cancelled, remaining steps deferred"
                    );
                    break;
                }

                // For namespaced tasks (graph/task), check the parent graph asset's
                // NODE_EXECUTOR first, then EXECUTOR, then default.
                let mut groups: HashMap<&str, Vec<usize>> = HashMap::new();
                for &step_idx in level {
                    let step = &plan.steps[step_idx];
                    let lookup_name = if step.name.contains('/') {
                        step.name.split('/').next().unwrap()
                    } else {
                        step.name.as_str()
                    };
                    let executor_key = node_map
                        .get(lookup_name)
                        .and_then(|n| n.metadata())
                        .and_then(|m| {
                            if step.name.contains('/') {
                                m.get(metadata_keys::NODE_EXECUTOR)
                                    .or_else(|| m.get(metadata_keys::EXECUTOR))
                            } else {
                                m.get(metadata_keys::EXECUTOR)
                            }
                        })
                        .map_or(DEFAULT_EXECUTOR_KEY, String::as_str);
                    groups.entry(executor_key).or_default().push(step_idx);
                }

                for (&executor_key, step_indices) in &groups {
                    let executor = if executor_key == DEFAULT_EXECUTOR_KEY {
                        self.clone()
                    } else {
                        match Executor::from_metadata(executor_key) {
                            Ok(e) => e,
                            Err(e) => {
                                // NOTE: maybe hard stop here because this is a big configuration issue
                                // Mark all steps in this group as failed
                                let msg = e.to_string();
                                for &step_idx in step_indices {
                                    let step = &plan.steps[step_idx];
                                    for name in step.event_names() {
                                        ops::emit_step_failure(
                                            &writer,
                                            run_id,
                                            name,
                                            &msg,
                                            None,
                                            now_ts(),
                                        );
                                        failures.push((
                                            name.clone(),
                                            ConfigurationError::new_err(msg.clone()),
                                        ));
                                        failed_names.insert(name.clone());
                                    }
                                }
                                continue;
                            }
                        }
                    };

                    let mut ctx = dispatch::BatchContext {
                        scope: dispatch::RunScope {
                            run_id,
                            partition_key,
                            stored_key,
                            plan,
                            completed_steps: &completed_steps,
                            resume,
                            prior_attempts: &prior_attempts,
                        },
                        state: dispatch::RunState {
                            data_versions: &mut data_versions,
                            failed_names: &mut failed_names,
                            cancelled_names: &mut cancelled_names,
                            graph_started: &mut graph_started,
                            graph_written_at: &mut graph_written_at,
                            mapped_instance_keys: &mut mapped_instance_keys,
                            step_dynamic_keys: &mut step_dynamic_keys,
                            failed_partitions: &mut step_failed_partitions,
                        },
                        sink: dispatch::EventSink {
                            writer: &writer,
                            storage,
                        },
                        repo: dispatch::Repo {
                            node_map,
                            graph_nodes: &graph_nodes,
                            io_handler_registry,
                            resources,
                            retries,
                            default_retry,
                            config_overrides,
                            bridge: bridge.as_ref(),
                        },
                    };
                    let batch_failures =
                        Python::attach(|py| executor.run_batch(py, &mut ctx, step_indices));
                    failures.extend(batch_failures);
                }
            }

            if let Some(ref b) = bridge {
                Python::attach(|py| b.shutdown(py));
            }

            // Defense-in-depth: catch leaked slots from crashed steps. Not in
            // a step pod — there the run isn't over, and the run-scoped delete
            // would take sibling pods' live claims with it.
            if !in_step_pod() {
                if let Err(e) =
                    io_rt().block_on(storage.backend().free_concurrency_slots_for_run(run_id))
                {
                    tracing::warn!(run_id = %run_id, error = %e, "failed to free run-level concurrency slots");
                }
            }

            if let Err(e) = writer.flush() {
                failures.push((
                    EVENTS_NOT_STORED.to_string(),
                    ExecutionError::new_err(format!("{e:#}")),
                ));
            }

            failures
        })
    }
}

/// Pre-populate `data_versions` with `last_data_version` from storage for graph
/// dependencies that are NOT steps in the plan (i.e. loaded via IO handler).
/// Local deps take one batch query; remote deps read their owner's scope.
fn prefill_external_dep_versions(
    plan: &ExecutionPlan,
    node_map: &HashMap<String, ResolvedNode>,
    storage: StorageHandle,
    warn_to: Option<(&EventWriter, &str)>,
    data_versions: &mut HashMap<String, String>,
) {
    let step_names: HashSet<&str> = plan
        .steps
        .iter()
        .flat_map(|s| std::iter::once(s.name.as_str()).chain(s.outputs.iter().map(|o| o.as_str())))
        .collect();
    let (remote_deps, external_deps): (Vec<&str>, Vec<&str>) = plan
        .steps
        .iter()
        .flat_map(|s| s.graph_dependencies.iter())
        .map(String::as_str)
        .filter(|dep| !step_names.contains(dep))
        .collect::<HashSet<_>>()
        .into_iter()
        .partition(|dep| node_map.get(*dep).is_some_and(ResolvedNode::is_remote));

    remote::prefill_remote_dep_versions(
        plan,
        node_map,
        &remote_deps,
        storage,
        warn_to,
        data_versions,
    );

    let external_deps: Vec<String> = external_deps.into_iter().map(str::to_string).collect();
    if !external_deps.is_empty()
        && let Ok(records) =
            io_rt().block_on(storage.scoped().get_asset_records_by_keys(&external_deps))
    {
        for rec in records {
            if let Some(dv) = rec.last_data_version {
                data_versions.insert(rec.asset_key, dv);
            }
        }
    }
}

pub fn register_executor_module(parent_module: &Bound<'_, PyModule>) -> PyResult<()> {
    register_submodule!(parent_module, "executor", [
        Executor as "Executor",
    ])
}
