import datetime
from collections.abc import Sequence
from typing import Any, Protocol, TypeVar, Union

from rivers._core.assets import (
    Asset,
    AssetExecutionContext,
    GraphAsset,
    MultiAsset,
    SelfDependency,
    SingleAsset,
)
from rivers._core.executor import Executor
from rivers._core.partitions import (
    PartitionContext,
    PartitionKey,
    PartitionMapping,
    PartitionsDefinition,
)
from rivers._core.repo import RunResult
from rivers._core.storage import Storage
from rivers._core.tasks import BashTask, Task, TaskExecutionContext

ConfigT = TypeVar("ConfigT")

class AutomationDaemon:
    """Background daemon that ticks schedules, sensors, and automation conditions.

    Started by ``rivers dev`` / ``rivers serve`` (and tests) to drive automation
    against a :class:`Storage`. ``stop()`` is safe to call from a signal handler.
    """

    def __init__(
        self,
        repo: Any,
        storage: Storage,
        *,
        max_ticks_retained: int | None = 100,
        condition_eval_interval: str = "30s",
    ) -> None:
        """Configure the daemon.

        Args:
            repo: The :class:`CodeRepository` whose automations will be ticked.
            storage: Backend used to persist tick history and run requests.
            max_ticks_retained: Cap on per-automation tick history (``None`` = unbounded).
            condition_eval_interval: How often automation conditions are evaluated
                (humantime string, e.g. ``"30s"``).
        """
        ...

    def start(self) -> None:
        """Start the daemon's loop in the background; returns immediately.

        A daemon starts once. Another call, from any thread, emits a
        ``UserWarning`` and does nothing, also after :meth:`stop`. If start-up
        raises, a later call tries again.
        """
        ...

    def stop(self) -> None:
        """Signal the daemon to exit and wait for its loop to drain.

        Returns at once if the loop never started. A stopped daemon does not
        start again: create a new one.
        """
        ...

class ArmadaResource:
    """A concurrency pool that Armada counts, as one of its floating resources.

    Give it as a value of ``CodeRepository(pool_limits=...)``. A step that
    claims the pool then requests that many units of the resource, and Armada
    keeps its job queued until they are free. The limit is Armada's scheduler
    configuration; rivers neither knows nor enforces it. Steps that claim the
    pool must run on :meth:`Executor.armada`.
    """

    name: str
    """Name of the floating resource in Armada's scheduler configuration."""

    def __init__(self, name: str) -> None: ...

class RunQueueConfig:
    """Run-queue limits applied by the queue dequeuer."""

    max_concurrent_runs: int
    tag_concurrency_limits: list[TagConcurrencyLimit]
    dequeue_interval: str
    start_timeout: str
    def __init__(
        self,
        max_concurrent_runs: int = 10,
        tag_concurrency_limits: list[TagConcurrencyLimit] = ...,
        dequeue_interval: str = "250ms",
        start_timeout: str = "180s",
    ) -> None:
        """Build a run-queue configuration.

        Args:
            max_concurrent_runs: Maximum number of runs in-flight at once.
            tag_concurrency_limits: Per-tag concurrency caps applied on top.
            dequeue_interval: Polling interval for the queue worker (humantime).
            start_timeout: How long a dequeued run may wait for its executor
                to appear before the coordinator marks it failed (humantime).
        """
        ...

class RunBackendConfig:
    """Where runs are launched — local subprocess or Kubernetes pods."""

    @staticmethod
    def local() -> RunBackendConfig:
        """Run jobs in-process / as local subprocesses."""
        ...

    @staticmethod
    def kubernetes(
        image: str | None = None,
        *,
        namespace: str | None = None,
        service_account: str = "rivers-executor",
        run_cpu: str = "500m",
        run_memory: str = "512Mi",
        worker_cpu: str = "500m",
        worker_memory: str = "512Mi",
    ) -> RunBackendConfig:
        """Launch each run as a Kubernetes Job (and steps as worker pods).

        Args:
            image: Container image for run/worker pods (defaults to the running image).
                With a git-sourced CodeLocation it runs the code location's tree,
                so build it ``FROM`` the runtime image.
            namespace: K8s namespace; falls back to the pod's own namespace.
            service_account: Service account bound to the pods.
            run_cpu: CPU request/limit for the run pod.
            run_memory: Memory request/limit for the run pod.
            worker_cpu: CPU request/limit for step worker pods.
            worker_memory: Memory request/limit for step worker pods.
        """
        ...

    def is_kubernetes(self) -> bool:
        """``True`` when this config targets a Kubernetes run backend."""
        ...

class TagConcurrencyLimit:
    """Cap on concurrent runs that share a tag (or per-value)."""

    key: str
    limit: int
    value: str | None
    per_unique_value: bool
    def __init__(
        self,
        key: str,
        limit: int,
        value: str | None = None,
        per_unique_value: bool = False,
    ) -> None:
        """Configure a tag-based concurrency limit.

        Args:
            key: Tag key the limit applies to.
            limit: Maximum number of concurrent runs.
            value: Optional tag value; when omitted matches all values for ``key``.
            per_unique_value: When ``True`` apply ``limit`` independently per
                distinct value of ``key`` (only meaningful when ``value`` is unset).
        """
        ...

class AssetDefinitionError(Exception):
    """Raised when an ``@Asset`` definition is invalid (bad signature, conflicting flags, ...)."""

class AssetNotFoundError(Exception):
    """Raised when a referenced asset key does not exist in the repository."""

class AssetOutputValidationError(Exception):
    """Raised when an asset output fails validation (type, schema, metadata)."""

class ConfigurationError(Exception):
    """Raised when user configuration (resources, run config) cannot be resolved."""

class ExecutionError(Exception):
    """Raised when an asset/task body fails during execution."""

class GraphValidationError(Exception):
    """Raised when the asset graph fails validation (cycles, dangling deps)."""

class InvalidMetadataError(Exception):
    """Raised when a metadata value cannot be encoded as a ``MetadataValue``."""

class NodeNotFoundError(Exception):
    """Raised when a referenced node (asset/task) is missing from the graph."""

class PartitionDefinitionError(Exception):
    """Raised when a ``PartitionsDefinition`` is constructed with invalid arguments."""

class PartitionValidationError(Exception):
    """Raised when a ``PartitionKey`` is not valid for the asset's partitions def."""

class ResultDefinitionError(Exception):
    """Raised when an asset's ``Output`` / ``Observation`` is malformed."""

class ScheduleDefinitionError(Exception):
    """Raised when a ``Schedule`` is constructed with invalid arguments."""

class SensorDefinitionError(Exception):
    """Raised when a ``Sensor`` is constructed with invalid arguments."""

class StorageError(Exception):
    """Raised on storage backend failures (connection, transaction, serialization)."""

class TaskDefinitionError(Exception):
    """Raised when a ``Task`` / ``BashTask`` definition is invalid."""

class ArrowSchemaExportable(Protocol):
    """Anything implementing the Arrow C Data Interface ``__arrow_c_schema__`` method."""

    def __arrow_c_schema__(self) -> object: ...

class Schema:
    """An Arrow schema attached to an asset output for typed metadata."""

    def __init__(self, schema: ArrowSchemaExportable) -> None:
        """Wrap an Arrow-C-compatible schema source (e.g. ``pyarrow.Schema``)."""
        ...

    @property
    def names(self) -> list[str]:
        """Top-level field names in declaration order."""
        ...

    def __len__(self) -> int: ...
    def __repr__(self) -> str: ...
    def __eq__(self, other: object) -> bool: ...
    def __hash__(self) -> int: ...
    def __arrow_c_schema__(self) -> object: ...
    def to_ipc(self) -> bytes:
        """Serialize the schema as Arrow IPC bytes."""
        ...

    @staticmethod
    def from_ipc(data: bytes) -> Schema:
        """Deserialize an Arrow-IPC schema produced by :meth:`to_ipc`."""
        ...

class MappedOutput:
    """Handle to a fan-out :func:`InvokedNodeOutput.map` result.

    Pass to ``.collect()`` to wait for every mapped instance, or to
    ``.collect_stream()`` to consume them as they finish.
    """

    @property
    def node_name(self) -> str:
        """Name of the producer node whose output is being mapped."""
        ...

    @property
    def output_name(self) -> str:
        """Output identifier on the producer node."""
        ...

    def collect(self) -> "InvokedNodeOutput":
        """Wait for all mapped instances to finish; return a single aggregated output."""
        ...

    def collect_stream(self, *, ordered: bool = False) -> "InvokedNodeOutput":
        """Stream mapped instance results as they complete.

        Args:
            ordered: When ``True``, emit results in their original mapping-key order;
                otherwise emit in completion order.
        """
        ...

class InvokedNodeOutput:
    """Reference to one output of a node invocation inside a ``@Asset.from_graph``."""

    @property
    def node_name(self) -> str:
        """Name of the node whose output is referenced."""
        ...

    @property
    def output_name(self) -> str:
        """The specific output identifier on that node."""
        ...

    def map(self, task: "Task", *, max_concurrency: int | None = None) -> MappedOutput:
        """Fan ``task`` out across each value of this output.

        Args:
            task: The task to invoke once per element.
            max_concurrency: Maximum concurrent fanout instances (``None`` = unbounded).
        """
        ...

class FailureReason:
    """Why a step failed; drives retry eligibility."""

    ERROR: "FailureReason"
    """Ordinary exception raised by user code."""
    OUT_OF_MEMORY: "FailureReason"
    """Pod terminated with reason ``OOMKilled``, or ``MemoryError`` in-process."""
    TIMEOUT: "FailureReason"
    """Exceeded a wall-clock deadline."""
    INFRASTRUCTURE: "FailureReason"
    """Environmental: pod vanished, bare kill signals (exit 137/143 without
    ``OOMKilled`` — evictions, preemptions), worker-process death."""
    CANCELLED: "FailureReason"
    """Cancellation requested; never retried."""

class RetryOn:
    """Preset failure sets eligible for retry."""

    ALL: "RetryOn"
    """Any non-cancellation failure (default)."""
    TRANSIENT: "RetryOn"
    """Only ``OUT_OF_MEMORY`` / ``TIMEOUT`` / ``INFRASTRUCTURE`` — not
    deterministic user errors."""

class Backoff:
    """A retry wait schedule. Build via the static factories; every shape takes
    a relative ``jitter`` (0..1, fraction of the computed wait) and most take a
    ``max_delay`` ceiling in seconds."""

    @staticmethod
    def constant(
        delay: float, *, jitter: float = 0.0, max_delay: float | None = None
    ) -> "Backoff":
        """Wait ``delay`` seconds before every attempt."""
        ...

    @staticmethod
    def linear(
        step: float,
        *,
        initial: float = 0.0,
        jitter: float = 0.0,
        max_delay: float | None = None,
    ) -> "Backoff":
        """Wait ``initial + step * n`` seconds before attempt *n*+1."""
        ...

    @staticmethod
    def exponential(
        initial: float,
        *,
        factor: float = 2.0,
        jitter: float = 0.0,
        max_delay: float | None = None,
    ) -> "Backoff":
        """Wait ``initial * factor**(n-1)`` seconds, capped at ``max_delay``."""
        ...

    @staticmethod
    def fixed(schedule: Sequence[float], *, jitter: float = 0.0) -> "Backoff":
        """Walk an explicit per-attempt schedule (clamped to the last entry)."""
        ...

class ComputeEscalation:
    """Grow a step's compute on OOM retries, up to a required ceiling. Effective
    on executors that provision compute per step (Kubernetes)."""

    def __init__(
        self,
        *,
        max_memory: str,
        factor: float = 2.0,
        cpu_factor: float | None = None,
        max_cpu: str | None = None,
        on: Sequence[FailureReason] | None = None,
    ) -> None:
        """Configure escalation.

        Args:
            max_memory: Hard ceiling on the memory request (k8s quantity, e.g. ``"64Gi"``).
            factor: Multiplier applied to the memory request per escalating retry.
            cpu_factor: Optional multiplier for the CPU request.
            max_cpu: Ceiling on CPU; used with ``cpu_factor``.
            on: Failure reasons that escalate (default ``[FailureReason.OUT_OF_MEMORY]``).
        """
        ...

    @property
    def factor(self) -> float: ...
    @property
    def max_memory(self) -> str: ...

class RetryPolicy:
    """Declarative retry policy for a step (asset) or job."""

    def __init__(
        self,
        max_retries: int = 1,
        *,
        backoff: Backoff | None = None,
        retry_on: RetryOn | Sequence[type[BaseException] | FailureReason] | None = None,
        escalate: ComputeEscalation | None = None,
    ) -> None:
        """Configure retries.

        Args:
            max_retries: Retry budget after the initial attempt.
            backoff: Wait schedule between attempts (``None`` = retry immediately).
            retry_on: A preset, or an allow-list mixing exception types
                (subclass-aware) and :class:`FailureReason` members.
            escalate: Grow compute on resource-exhaustion retries.
        """
        ...

    @property
    def max_retries(self) -> int: ...

class Compute:
    """Per-asset compute resources (Kubernetes quantity strings); ``None`` on an
    axis inherits the executor default."""

    def __init__(
        self,
        *,
        cpu: str | None = None,
        memory: str | None = None,
        gpu: str | None = None,
    ) -> None: ...
    @property
    def cpu(self) -> str | None: ...
    @property
    def memory(self) -> str | None: ...
    @property
    def gpu(self) -> str | None: ...

class Job:
    """A named bundle of assets/tasks executed together as one run."""

    @property
    def name(self) -> str:
        """The job's registered name."""
        ...

    @property
    def action(self) -> str | None:
        """The verb this job's runs execute; ``None`` means materialize."""
        ...

    def __init__(
        self,
        name: str,
        assets: Sequence[
            Union[SingleAsset, MultiAsset, GraphAsset, Task, BashTask, type[Asset]]
        ],
        executor: "Executor | None" = None,
        allow_incomplete_deps: bool = False,
        retry: "RetryPolicy | str | None" = None,
        action: str | None = None,
    ) -> None:
        """Construct a job.

        Args:
            name: Unique job name within the repository.
            assets: Assets and tasks the job will materialize (or run the
                action against, when ``action`` is set). Must not be empty.
            action: Asset action this job runs instead of materialize
                — schedules the verb through the existing
                Schedule machinery. Every targeted asset must define it.
            executor: Override the repository default executor for this job.
            allow_incomplete_deps: Tolerate missing upstream deps (debug / partial
                graphs): a missing input dep needs an ``io_handler``, a
                lineage-only dep (:meth:`AssetDef.dep`) needs none. Production
                jobs should leave this ``False``.
            retry: Job-level retry default — a :class:`RetryPolicy` or the name of
                a policy registered in ``CodeRepository(retries=...)``. Assets with
                their own policy keep it.

        Raises:
            GraphValidationError: ``assets`` is empty, or holds an object that
                is not an asset or task.
        """
        ...

    def execute(
        self,
        partition_key: PartitionKey | None = None,
        tags: list[tuple[str, str]] | None = None,
        config: dict[str, Any] | None = None,
        raise_on_error: bool = True,
    ) -> "RunResult":
        """Run the job synchronously and return the run result.

        Args:
            partition_key: Partition to target (required for partitioned assets).
            tags: Run tags applied for queue / observability filtering;
                ``rivers/priority`` is honored for run-queue priority.
            config: The launch document (see :meth:`CodeRepository.materialize`).
            raise_on_error: Raise on first failure instead of returning a failed result.

        Raises:
            ExecutionError: The job was not obtained from
                :meth:`CodeRepository.get_job`.
        """
        ...

    def _execute_run(
        self,
        run_id: str,
        partition_key: PartitionKey | None = None,
        config: dict[str, Any] | None = None,
        resume: bool = False,
        raise_on_error: bool = True,
    ) -> "RunResult":
        """Execute a previously created run record (internal).

        Entry point for daemon dispatch and the Kubernetes run pod
        (``rivers execute --job``) — the ``Started`` run record already
        exists, so this attaches to it instead of creating a new one.
        """
        ...

class MetadataValue:
    """A typed metadata value for asset outputs.

    Construct via the static factory methods (:meth:`text`, :meth:`url`, …) and
    pattern-match on the variant subclasses (:class:`MetadataValue.Text`,
    :class:`MetadataValue.Url`, …) when consuming. A value pickles as its
    variant.
    """

    # Variant types (for isinstance checks and attribute access)
    class Text(MetadataValue):
        """A free-form string value."""

        value: str

    class Int(MetadataValue):
        """An integer value."""

        value: int

    class Float(MetadataValue):
        """A floating-point value."""

        value: float

    class Bool(MetadataValue):
        """A boolean value."""

        value: bool

    class Url(MetadataValue):
        """A URL — rendered as a clickable link in the UI."""

        value: str

    class Path(MetadataValue):
        """A filesystem path."""

        value: str

    class Json(MetadataValue):
        """JSON-encoded payload (held as the source string)."""

        value: str

    class Markdown(MetadataValue):
        """Markdown source rendered in the UI as formatted text."""

        value: str

    class Timestamp(MetadataValue):
        """A POSIX timestamp in seconds."""

        value: float

    class Null(MetadataValue):
        """Explicit null / unset metadata value."""

    class Bytes(MetadataValue):
        """A byte count rendered with binary-prefixed units."""

        value: int

    class Duration(MetadataValue):
        """A duration in seconds rendered as a human-readable interval."""

        value: float

    class Sql(MetadataValue):
        """A SQL query (optionally tagged with its dialect for syntax highlighting)."""

        query: str
        dialect: str | None

    class CodeBlock(MetadataValue):
        """A snippet of source code (optionally tagged with a language)."""

        code: str
        language: str | None

    class Image(MetadataValue):
        """An image — value is a URL or a data URI."""

        value: str

    class Percentage(MetadataValue):
        """A percentage value in ``[0, 100]``."""

        value: float

    class List(MetadataValue):
        """A list of nested metadata values."""

        values: list[MetadataValue]

    class DateRange(MetadataValue):
        """A half-open ``[start, end)`` datetime range."""

        start: datetime.datetime
        end: datetime.datetime

    class Schema(MetadataValue):
        """An Arrow schema serialized as IPC bytes."""

        ipc_bytes: bytes

    class DataVersion(MetadataValue):
        """A content-addressable data version string."""

        value: str

    # Constructors
    @staticmethod
    def text(value: str) -> MetadataValue.Text: ...
    @staticmethod
    def int(value: int) -> MetadataValue.Int: ...
    @staticmethod
    def float_(value: float) -> MetadataValue.Float: ...
    @staticmethod
    def bool_(value: bool) -> MetadataValue.Bool: ...
    @staticmethod
    def url(value: str) -> MetadataValue.Url: ...
    @staticmethod
    def path(value: str) -> MetadataValue.Path: ...
    @staticmethod
    def json(value: str) -> MetadataValue.Json: ...
    @staticmethod
    def md(value: str) -> MetadataValue.Markdown: ...
    @staticmethod
    def timestamp(value: float) -> MetadataValue.Timestamp: ...
    @staticmethod
    def null() -> MetadataValue.Null: ...
    @staticmethod
    def bytes(value: int) -> MetadataValue.Bytes: ...
    @staticmethod
    def duration(value: float) -> MetadataValue.Duration: ...
    @staticmethod
    def sql(query: str, dialect: str | None = None) -> MetadataValue.Sql: ...
    @staticmethod
    def code_block(
        code: str, language: str | None = None
    ) -> MetadataValue.CodeBlock: ...
    @staticmethod
    def image(value: str) -> MetadataValue.Image: ...
    @staticmethod
    def percentage(value: float) -> MetadataValue.Percentage: ...
    @staticmethod
    def list_(values: list[MetadataValue]) -> MetadataValue.List: ...
    @staticmethod
    def date_range(
        start: datetime.datetime, end: datetime.datetime
    ) -> MetadataValue.DateRange: ...
    @staticmethod
    def schema(value: ArrowSchemaExportable) -> MetadataValue.Schema: ...
    @staticmethod
    def data_version(value: str) -> MetadataValue.DataVersion: ...
    def raw_value(
        self,
    ) -> (
        str
        | int
        | float
        | bool
        | None
        | list[MetadataValue]
        | tuple[datetime.datetime, datetime.datetime]
        | Schema
    ): ...

class OutputContext:
    """Per-output context passed to :meth:`BaseIOHandler.handle_output`."""

    asset_name: str
    asset_metadata: dict[str, str] | None
    partition: PartitionContext | None
    type_hint: type | None
    output_metadata: dict[str, MetadataValue] | None
    def __init__(
        self,
        asset_name: str,
        asset_metadata: dict[str, str] | None = None,
        partition: PartitionContext | None = None,
        type_hint: type | None = None,
    ) -> None:
        """Build an output context (typically only done by the executor / tests)."""
        ...

    def add_output_metadata(
        self, metadata: dict[str, str | int | float | bool | None | MetadataValue]
    ) -> None:
        """Attach metadata about the persisted output (size, path, duration, …).

        The entries are stored on the materialization. On a key the asset also
        set, the handler's value is stored.
        """
        ...

    def register_data_version(self, version: str) -> None:
        """Record a content-addressable version string for this output."""
        ...

    def drain_data_version(self) -> str | None:
        """Pop and return the registered data version (one-shot, used by the executor)."""
        ...

class InputContext:
    """Per-input context passed to :meth:`BaseIOHandler.load_input`."""

    asset_name: str
    """The upstream's name. For a remote upstream, its key in the owning
    code location (:attr:`RemoteAsset.asset_key`), not the local name."""
    downstream_asset: str
    asset_metadata: dict[str, str] | None
    partition: PartitionContext | None
    type_hint: type | None
    code_location: str | None
    """The owning code location (``"namespace/name"``) of a remote upstream;
    ``None`` for an upstream in this code location."""
    def __init__(
        self,
        asset_name: str,
        downstream_asset: str,
        asset_metadata: dict[str, str] | None = None,
        partition: PartitionContext | None = None,
        type_hint: type | None = None,
        code_location: str | None = None,
    ) -> None:
        """Build an input context (typically only done by the executor / tests)."""
        ...

class IOHandler(Protocol):
    """Protocol describing the IO handler interface.

    At runtime, objects must be instances of ``rivers.BaseIOHandler``
    (which extends ``pydantic_settings.BaseSettings``).
    """

    def handle_output(self, context: OutputContext, obj: Any) -> None: ...
    def load_input(self, context: InputContext) -> Any: ...

class Output:
    """Per-asset materialization result.

    Return from an ``@Asset`` function to carry output metadata, data version,
    and tags alongside the materialized value.

    For multi-asset generator yields, set ``output_name`` to identify which output
    this value belongs to.
    """

    @property
    def value(self) -> Any: ...
    @property
    def output_name(self) -> str | None: ...
    @property
    def metadata(self) -> dict[str, Any] | None: ...
    @property
    def data_version(self) -> str | None: ...
    @property
    def tags(self) -> list[str] | None: ...
    def __init__(
        self,
        value: Any = None,
        *,
        output_name: str | None = None,
        metadata: dict[str, str | int | float | bool | None | MetadataValue]
        | None = None,
        data_version: str | None = None,
        tags: list[str] | None = None,
    ) -> None: ...

class Observation:
    """Per-asset observation result.

    Return from an external asset's observe function to carry observation
    metadata and data version.

    For multi-asset generator yields, set ``output_name`` to identify which output
    this observation belongs to.
    """

    @property
    def output_name(self) -> str | None: ...
    @property
    def metadata(self) -> dict[str, Any] | None: ...
    @property
    def data_version(self) -> str | None: ...
    def __init__(
        self,
        *,
        output_name: str | None = None,
        metadata: dict[str, str | int | float | bool | None | MetadataValue]
        | None = None,
        data_version: str | None = None,
    ) -> None: ...

class Materialization:
    """Per-asset materialization-only result.

    Return from an ``@Asset`` function when the asset has already persisted its
    own output (terminal side-effecting nodes, or assets that manage IO
    directly). The framework records a Materialization event with the
    supplied ``metadata`` and ``data_version`` but never invokes the IO
    handler — there is no value to round-trip through ``handle_output``.

    Use this **instead of** :class:`Output` when the asset writes directly to
    its destination (API push, message emit, external table write) and there
    is nothing meaningful to load back via ``load_input``.

    Downstream assets cannot ``load_input`` an output produced via
    ``Materialization`` — by design. Treat such assets as terminal in the graph.

    For multi-asset generator yields, set ``output_name`` to identify which
    output this materialization belongs to.

    Example::

        @rs.Asset
        def push_to_api(rows: list[dict]) -> rs.Materialization:
            response = requests.post(API_URL, json=rows)
            return rs.Materialization(
                metadata={"status_code": rs.MetadataValue.int(response.status_code)},
                data_version=response.headers["ETag"],
            )
    """

    @property
    def output_name(self) -> str | None: ...
    @property
    def metadata(self) -> dict[str, Any] | None: ...
    @property
    def data_version(self) -> str | None: ...
    @property
    def tags(self) -> list[str] | None: ...
    def __init__(
        self,
        *,
        output_name: str | None = None,
        metadata: dict[str, str | int | float | bool | None | MetadataValue]
        | None = None,
        data_version: str | None = None,
        tags: list[str] | None = None,
    ) -> None: ...

class DynamicOutput:
    """A value with an explicit mapping key for dynamic fan-out.

    When a producer asset returns a list of ``DynamicOutput``, the executor
    uses ``.key`` as the mapping key (instance name) instead of a numeric index.
    """

    @property
    def key(self) -> str: ...
    @property
    def value(self) -> Any: ...
    def __init__(self, key: str, value: Any) -> None: ...

class DevHost:
    """Host side of ``rivers dev``: the embedded storage server, the web UI, and
    the supervisor of the code-location child process.

    Example::

        host = DevHost(".rivers/storage/")
        storage = Storage.open(host.url)
        host.start_code_location(sys.executable, "pipeline", "repo", "127.0.0.1", 3001, False)
        host.start_ui(storage, "127.0.0.1", 3000)
        host.run()  # until Ctrl-C; the UI reloads the code location
        host.stop_code_location()
        host.stop()
    """

    def __init__(self, storage_path: str | None = None, url: str | None = None) -> None:
        """Start the host.

        Args:
            storage_path: Directory of the embedded SurrealKV store, served on a
                loopback ``ws://`` port for the UI and the code location.
            url: A storage URL to use instead; ``storage_path`` is ignored. A
                ``surrealkv://`` store is served like a path; a server
                (``ws://``, ``postgres://``, ...) is used as it is.

        Raises:
            ValueError: Neither a storage path nor a URL was given, the URL is
                not valid, or it names an in-memory store.
            RuntimeError: The embedded server did not start, or this build of
                rivers has no embedded server.
        """
        ...

    @property
    def url(self) -> str:
        """The storage URL of this session: the embedded server's
        ``ws://127.0.0.1:<port>``, or the server it was given."""
        ...

    def start_code_location(
        self,
        python: str,
        module: str,
        repo_var: str,
        host: str,
        grpc_port: int,
        no_daemon: bool,
    ) -> bool:
        """Start the first generation of the code location and wait until it serves.

        The child runs :func:`serve_dev_code_location` under ``python -c`` in
        its own session, so the terminal's Ctrl-C reaches only the host.

        Args:
            python: Interpreter to run the child with, usually ``sys.executable``.
            module: Python module path containing the ``CodeRepository``.
            repo_var: Variable name of the ``CodeRepository`` in ``module``.
            host: gRPC bind host.
            grpc_port: gRPC port; every generation binds this port in turn.
            no_daemon: Disable the automation daemon in the child.

        Returns:
            bool: ``False`` when it did not come up (the reason is printed to
            stderr).
        """
        ...

    def start_ui(
        self,
        storage: Storage,
        host: str,
        port: int,
        synthetic: str | None = None,
    ) -> None:
        """Start the web UI in this process.

        The UI lists every code location in the storage's directory. One that
        reported in within the last 30 seconds is ``Ready``; this host's own
        location is ``Pending`` until then, and the others are ``Stopped``.

        Args:
            storage: The connection the UI reads from.
            host: Bind host.
            port: Bind port; the next free one of the following 99 is used
                when it is taken.
            synthetic: Replace the graph with a synthetic DAG of this size.

        Raises:
            RuntimeError: The code location namespace or name is not valid.
        """
        ...

    def run(self) -> None:
        """Supervise the code location until a terminate signal.

        A reload request from the UI retires the running generation (it stops
        scheduling, releases the gRPC port and finishes its runs in the
        background) and starts a fresh one once the port is free. Retired
        generations are reaped as they exit. A hangup stops the host like
        Ctrl-C does.
        """
        ...

    def stop_code_location(self) -> None:
        """Stop every generation: terminate all, wait up to 30 s, kill the rest.

        A further terminate signal during the wait kills them at once.
        """
        ...

    def stop_ui(self) -> None:
        """Stop the web UI; a no-op without one."""
        ...

    def stop(self) -> None:
        """Stop the web UI, then the embedded storage server. Idempotent."""
        ...

def install_signal_handler() -> None:
    """Install Rust-side SIGTERM/SIGINT handler for graceful two-phase shutdown."""
    ...

def wait_for_exit(retire: bool = False) -> None:
    """Block until graceful shutdown completes (drain → shutdown → exit).

    With ``retire``, the first terminate signal stops scheduling, releases the
    gRPC port once the daemon loops have exited, and drains in-flight runs
    without the 30 s cap. A second signal arms the cap; a third forces exit.
    """
    ...

def code_location_ref() -> str:
    """Return this code location's ``namespace/name`` in the code location directory.

    The name is ``RIVERS_CODE_LOCATION_NAME``, else the code location id. The
    namespace is ``RIVERS_CODE_LOCATION_NAMESPACE``, else the pod's namespace
    under ``RIVERS_DEPLOYMENT=cloud``, else ``dev``.

    Raises:
        ValueError: When the namespace or the name is empty or contains
            ``/``, whitespace or a control character. The message names the
            setting to change.
    """
    ...

def serve_dev_code_location() -> None:
    """Entry of the code location that ``rivers dev`` runs in a child process.

    The dev host starts it as ``python -c "import rivers._core as c;
    c.serve_dev_code_location()"`` with the module, repository variable, bind
    host, gRPC port, storage endpoint and daemon switch in ``RIVERS_*``
    environment variables. It imports the module, resolves it against the
    host's storage, serves gRPC and runs the daemon, and retires on the first
    terminate signal.
    """
    ...

def runtime_info() -> dict[str, int]:
    """Return ``{"main_workers": N, "io_workers": M}`` for the two tokio runtimes.

    Calling this eagerly initialises both runtimes if they have not been
    built yet, which also fires their ``"tokio runtime initialised"`` info
    logs. Useful for printing worker counts at test session start.
    """
    ...

__all__ = [
    "ArmadaResource",
    "AutomationDaemon",
    "Asset",
    "AssetExecutionContext",
    "Backoff",
    "BashTask",
    "Compute",
    "ComputeEscalation",
    "DevHost",
    "FailureReason",
    "InputContext",
    "InvokedNodeOutput",
    "Job",
    "Materialization",
    "RetryOn",
    "RetryPolicy",
    "MetadataValue",
    "DynamicOutput",
    "Observation",
    "Output",
    "OutputContext",
    "Schema",
    "PartitionContext",
    "PartitionKey",
    "PartitionMapping",
    "PartitionsDefinition",
    "SelfDependency",
    "Task",
    "TaskExecutionContext",
]
