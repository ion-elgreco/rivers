# Executors

## `Executor`

Base class for execution strategies. Construct via the static factories and pass to `Job(executor=...)` or `CodeRepository(default_executor=...)`.

The variants — `Executor.InProcess`, `Executor.Parallel`, `Executor.Kubernetes`, `Executor.Armada` — are exposed as nested classes for `isinstance` checks.

!!! note "Action runs ignore the executor"
    The steps of an [action](../concepts/actions.md#where-actions-run) run always execute in the run's own process (the run pod on Kubernetes), one at a time, whatever executor is set.

### `Executor.in_process()`

Runs every step serially in the calling Python process.

```python
executor = rs.Executor.in_process()
```

No parameters.

### `Executor.parallel()`

Runs sync steps concurrently in subprocesses (loky pool) and async steps concurrently as async tasks.

```python
executor = rs.Executor.parallel(max_workers=4, max_async_concurrent=8)
```

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `max_workers` | `int \| None` | `os.cpu_count()` | Worker subprocesses for sync steps. |
| `max_async_concurrent` | `int \| None` | unbounded | Cap on concurrent async tasks. |

!!! note
    `Executor.parallel()` does **not** cloudpickle your asset bodies. Functions and IO handlers are sent to workers as `(module, qualname)` refs and re-imported in the subprocess — they need to be importable on the worker's Python path, not pickle-friendly. Upstream inputs are loaded inside the worker via the IO handler (so input values never cross the boundary), outputs are written from the worker, and each `Resource` is rebuilt in the worker from its field values, secrets included, with its own `setup()` and `teardown()`. A worker step therefore fails when it returns a value for an output kept by `InMemoryIOHandler` (the default), or loads an input kept by one; a step that returns a `Materialization` needs no IO handler. Closures and locally-defined functions (`<locals>`) fall back to direct pickling — keep production assets at module scope.

### `Executor.kubernetes()`

Runs each step as its own Kubernetes worker pod. Designed for production deployments where each step needs its own image / resources.

```python
executor = rs.Executor.kubernetes(
    worker_image="my-registry/rivers:1.2.3",
    max_concurrent_steps=20,
    namespace="rivers",
    service_account="rivers-executor",
    worker_cpu="500m",
    worker_memory="512Mi",
)
```

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `worker_image` | `str \| None` | controlling-pod image | Container image for worker pods. With a [git-sourced CodeLocation](../installation/git-code-locations.md#runtime-image), build it `FROM` the runtime image. |
| `max_concurrent_steps` | `int \| None` | unbounded | Cap on concurrent step pods. |
| `namespace` | `str \| None` | current namespace | Namespace pods are launched in. |
| `service_account` | `str` | `"rivers-executor"` | Service account bound to worker pods. |
| `worker_cpu` | `str` | `"500m"` | CPU request/limit for worker pods. |
| `worker_memory` | `str` | `"512Mi"` | Memory request/limit for worker pods. |

### `Executor.armada()`

Submits each step attempt as an [Armada](https://armadaproject.io) job, which Armada schedules onto one of its worker clusters. The run pod stays in the home cluster. The Armada address and credentials are installation settings, not parameters: see [Installation → Armada](../installation/armada.md).

```python
executor = rs.Executor.armada(
    "team-data",
    worker_image="my-registry/pipelines:1.2.3",
    namespace="rivers",
    service_account="rivers-executor",
    worker_cpu="500m",
    worker_memory="512Mi",
    priority_class="rivers-default",
    priority_base=1000,
    retries="hybrid",
)
```

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `queue` | `str` | required | Armada queue every step job is submitted to. |
| `worker_image` | `str \| None` | controlling-pod image | Container image for step pods. It must contain the code: [git-sourced CodeLocations](../installation/git-code-locations.md) are not supported. |
| `namespace` | `str \| None` | current namespace | Namespace of step pods in the worker cluster. |
| `service_account` | `str` | `"rivers-executor"` | Service account of step pods. It must exist in every worker cluster. |
| `worker_cpu` | `str` | `"500m"` | CPU request/limit for step pods. [`compute=`](../concepts/compute.md) on an asset overrides it. |
| `worker_memory` | `str` | `"512Mi"` | Memory request/limit for step pods. |
| `priority_class` | `str \| None` | Armada's default | Armada priority class of step pods; decides what may preempt what. |
| `priority_base` | `int` | `1000` | Armada job priority of a run whose `rivers/priority` tag is 0. See [priority](../concepts/concurrency.md#executorarmadaqueue). |
| `retries` | `str` | `"hybrid"` | Who retries a failed step: `"hybrid"`, `"rivers"` or `"armada"`. See [Retries on Armada](../concepts/retries.md#retries-on-armada). |

There is no `max_concurrent_steps`: a submitted job waits in Armada's queue, not as a pending pod, and the queue's own limits apply.

A step pod must be self-contained. Rivers refuses to submit a step whose pod would need a volume, and Armada rejects pod specs above its size limit (65,535 bytes by default).

## Per-run executor

A launch can pick the executor for one run through the [launch document](../concepts/configuration.md#the-launch-document): `"execution": {"executor": "in_process"}`, or `"parallel"` with `max_workers` and `max_async_concurrent`. It replaces the repository's default or the job's own executor for that run; a count set without `"executor": "parallel"` is refused. An asset's `rivers/executor` metadata still wins for its step, and a Kubernetes step pod runs its one step in-process whatever the document says. A run launched this way on a Kubernetes or Armada default executes its steps in the process that runs the run, not in step pods. On an Armada default the document is refused when a step of the run claims a [pool that Armada counts](../concepts/concurrency.md#pools-on-armada).

## Per-asset executor override

Individual assets can override the default executor via the `rivers/executor` metadata key. This works in both `Job.execute()` and `CodeRepository.materialize()`:

```python
@rs.Asset(metadata={"rivers/executor": "in_process"})
def needs_in_process(context: rs.AssetExecutionContext) -> int:
    return 42

repo = rs.CodeRepository(
    assets=[needs_in_process, other_asset],
    default_executor=rs.Executor.parallel(),
)
repo.materialize()  # needs_in_process runs in-process; other_asset via loky
```

Valid values: `"in_process"`, `"parallel"`.

When overrides are present, the executor groups independent steps by level and partitions each level by executor. Steps sharing the same executor within a level still run in parallel; steps with different executors in the same level run as separate batches.

For graph-asset internal tasks, use `rivers/node/executor` metadata on the inner `Task` (it falls back to `rivers/executor`, then to the default). See the [Graph Assets guide](../guides/graph-assets.md) for the full resolution hierarchy.
