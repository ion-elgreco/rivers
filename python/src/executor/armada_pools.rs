//! Pools on the Armada executor. A step pod there never claims a slot
//! itself: it would sit on a node, holding CPU and memory, while it waits.
//! A pool is counted by Armada instead (a floating resource the job
//! requests, so the job waits in Armada's queue) or by rivers in the run pod,
//! before the job is submitted.

use std::collections::{BTreeSet, HashMap};

use pyo3::prelude::*;

use crate::errors::ConfigurationError;
use crate::repository::resolved_node::ResolvedNode;

use super::{Executor, metadata_keys};

/// Env var that, set to [`STEP_POOLS_ORCHESTRATOR`], tells a step pod that
/// its pools are already accounted for.
pub(crate) const ENV_STEP_POOLS: &str = "RIVERS_STEP_POOLS";
pub(crate) const STEP_POOLS_ORCHESTRATOR: &str = "orchestrator";

/// Is this a step pod whose orchestrator counts its pools?
pub(crate) fn pools_counted_by_orchestrator() -> bool {
    static COUNTED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *COUNTED.get_or_init(|| {
        super::in_step_pod()
            && std::env::var(ENV_STEP_POOLS).is_ok_and(|v| v == STEP_POOLS_ORCHESTRATOR)
    })
}

/// Where a code location records which of its pools Armada counts (pool key
/// to floating resource, as JSON), so that tools reading storage can say so.
pub(crate) fn kv_key(code_location_id: &str) -> String {
    format!("armada_pools:{code_location_id}")
}

/// A pool whose slots Armada counts, as the floating resource `name`.
#[pyclass(
    name = "ArmadaResource",
    frozen,
    eq,
    hash,
    from_py_object,
    module = "rivers._core"
)]
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PyArmadaResource {
    #[pyo3(get)]
    pub name: String,
}

#[pymethods]
impl PyArmadaResource {
    #[new]
    fn new(name: String) -> PyResult<Self> {
        if name.is_empty() {
            return Err(ConfigurationError::new_err(
                "ArmadaResource needs the name of an Armada floating resource",
            ));
        }
        Ok(Self { name })
    }

    fn __repr__(&self) -> String {
        format!("ArmadaResource('{}')", self.name)
    }
}

/// One value of `CodeRepository(pool_limits=...)`.
#[derive(FromPyObject)]
pub(crate) enum PoolLimitArg {
    Slots(i32),
    Armada(PyArmadaResource),
}

/// `pool_limits` split by who counts: rivers (slot caps) and Armada (the
/// floating resource of each pool).
pub(crate) fn split_pool_limits(
    limits: Option<HashMap<String, PoolLimitArg>>,
) -> (Option<HashMap<String, i32>>, HashMap<String, String>) {
    let Some(limits) = limits else {
        return (None, HashMap::new());
    };
    let mut slots = HashMap::new();
    let mut armada = HashMap::new();
    for (pool, limit) in limits {
        match limit {
            PoolLimitArg::Slots(n) => {
                slots.insert(pool, n);
            }
            PoolLimitArg::Armada(resource) => {
                armada.insert(pool, resource.name);
            }
        }
    }
    (Some(slots), armada)
}

/// The executor a node asks for in its metadata, overriding the job's.
fn executor_override(node: &ResolvedNode) -> Option<&str> {
    let metadata = node.metadata()?;
    metadata
        .get(metadata_keys::EXECUTOR)
        .or_else(|| metadata.get(metadata_keys::NODE_EXECUTOR))
        .map(String::as_str)
}

/// Nothing but Armada counts an Armada-managed pool, so every step that
/// claims one has to run there. `what` names the job, or the repository
/// default, for the error.
pub(crate) fn ensure_armada_pools_run_on_armada<'a>(
    armada_pools: &HashMap<String, String>,
    node_map: &HashMap<String, ResolvedNode>,
    node_names: impl IntoIterator<Item = &'a String>,
    executor: &Executor,
    what: &str,
) -> PyResult<()> {
    if armada_pools.is_empty() {
        return Ok(());
    }
    for name in node_names {
        let Some(node) = node_map.get(name) else {
            continue;
        };
        for (pool, _) in node.pool() {
            let Some(resource) = armada_pools.get(&pool) else {
                continue;
            };
            let runs_on = match (executor_override(node), executor) {
                (Some(other), _) => format!("its metadata selects the '{other}' executor"),
                (None, Executor::Armada { .. }) => continue,
                (None, other) => format!("{what} runs it with {}", other.__repr__()),
            };
            return Err(ConfigurationError::new_err(format!(
                "'{name}' claims pool '{pool}', which Armada counts (as its floating \
                 resource '{resource}'), but {runs_on}. Only the Armada executor counts \
                 against that pool: run the step with Executor.armada(...), or give the \
                 pool a slot limit in pool_limits to have rivers count it"
            )));
        }
    }
    Ok(())
}

/// What a repository should know about running `node_names` on Armada:
/// pools that rivers counts hold their slot while the job waits in Armada's
/// queue, and `retries="armada"` ignores retry policies.
pub(crate) fn warn_about_armada_trade_offs<'a>(
    armada_pools: &HashMap<String, String>,
    node_map: &HashMap<String, ResolvedNode>,
    node_names: impl IntoIterator<Item = &'a String>,
    executor: &Executor,
    warned_pools: &mut BTreeSet<String>,
) {
    let Executor::Armada { retries, .. } = executor else {
        return;
    };
    let mut ignored_retries = Vec::new();
    for name in node_names {
        let Some(node) = node_map.get(name) else {
            continue;
        };
        if executor_override(node).is_some() {
            continue;
        }
        for (pool, _) in node.pool() {
            if !armada_pools.contains_key(&pool) && warned_pools.insert(pool.clone()) {
                tracing::warn!(
                    pool = %pool,
                    "pool is counted by rivers: on the Armada executor its slot is held \
                     while the job waits in Armada's queue, which can starve steps that \
                     could have used it. Map the pool to an rs.ArmadaResource in \
                     pool_limits to have Armada count it instead"
                );
            }
        }
        if retries == "armada" && node.retry().is_some() {
            ignored_retries.push(name.as_str());
        }
    }
    if !ignored_retries.is_empty() {
        tracing::warn!(
            steps = ?ignored_retries,
            "retry policies are ignored with Executor.armada(retries=\"armada\"): Armada's \
             queue policy decides the retries"
        );
    }
}
