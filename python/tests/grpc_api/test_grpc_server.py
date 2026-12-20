"""Integration tests for the gRPC CodeLocation server."""

import pytest

pytest.importorskip("grpc")

import contextlib
import re

import grpc

import rivers as rs
from _polling import wait_for_asset_materialized as _wait_for_asset_materialized
from _polling import wait_for_run_terminal, wait_until
from rivers.exceptions import ExecutionError


# ── Test helpers ──

_STORE: dict = {}


class DictIOHandler(rs.BaseIOHandler):
    def handle_output(self, context: rs.OutputContext, obj):
        _STORE[context.asset_name] = obj

    def load_input(self, context: rs.InputContext):
        return _STORE.get(context.asset_name, 0)


@pytest.fixture
def grpc_channel(grpc_stubs):
    """Start gRPC server with a simple repo and return a connected channel + stubs."""
    handler = DictIOHandler()

    @rs.Asset(io_handler=handler)
    def upstream():
        return 1

    @rs.Asset(io_handler=handler)
    def downstream(upstream):
        return upstream + 1

    ext = rs.Asset.external(name="ext_feed", io_handler=handler)
    remote = rs.Asset.remote("remote_feed", code_location="other", io_handler=handler)

    repo = rs.CodeRepository(assets=[upstream, downstream, ext, remote])
    port = repo._start_grpc_server("127.0.0.1", 0)

    channel = grpc.insecure_channel(f"127.0.0.1:{port}")
    grpc.channel_ready_future(channel).result(timeout=5)

    pb2, pb2_grpc = grpc_stubs
    yield channel, pb2, pb2_grpc, repo
    channel.close()
    repo._stop_grpc_server()


@pytest.fixture
def full_grpc_channel(grpc_stubs):
    """gRPC server with jobs, schedules, sensors, and observable assets."""
    handler = DictIOHandler()

    @rs.Asset(io_handler=handler)
    def source():
        return 42

    @rs.Asset(io_handler=handler)
    def sink(source):
        return source * 2

    @rs.Asset.external(io_handler=handler)
    def observed(context: rs.AssetExecutionContext):
        context.add_output_metadata({"row_count": rs.MetadataValue.int(100)})

    job = rs.Job(name="my_job", assets=[source, sink])

    @rs.Schedule(
        cron_schedule="0 0 * * *",
        job_name="my_job",
        name="daily_sched",
        default_status=rs.ScheduleStatus.Running,
    )
    def daily_sched(context: rs.ScheduleEvaluationContext):
        return rs.RunRequest()

    @rs.Sensor(
        job_name="my_job",
        name="my_sensor",
        default_status=rs.SensorStatus.Running,
    )
    def my_sensor(context: rs.SensorEvaluationContext):
        return rs.RunRequest(tags={"tick": "1"})

    repo = rs.CodeRepository(
        assets=[source, sink, observed],
        jobs=[job],
        schedules=[daily_sched],
        sensors=[my_sensor],
    )
    port = repo._start_grpc_server("127.0.0.1", 0)

    channel = grpc.insecure_channel(f"127.0.0.1:{port}")
    grpc.channel_ready_future(channel).result(timeout=5)

    pb2, pb2_grpc = grpc_stubs
    yield channel, pb2, pb2_grpc, repo
    channel.close()
    repo._stop_grpc_server()


# ── Tests ──


def test_ping(grpc_channel):
    channel, pb2, pb2_grpc, _ = grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)
    response = stub.Ping(pb2.PingRequest())
    assert response.status == "ok"
    assert response.location == ""


def test_get_info(grpc_channel):
    channel, pb2, pb2_grpc, _ = grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)
    response = stub.GetInfo(pb2.GetInfoRequest())
    assert set(response.asset_names) == {"upstream", "downstream", "ext_feed"}
    # Repository has no user-defined jobs in this fixture.
    assert list(response.job_names) == []


def test_get_assets_info(grpc_channel):
    channel, pb2, pb2_grpc, _ = grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)
    response = stub.GetAssetsInfo(pb2.GetAssetsInfoRequest())
    asset_keys = {a.asset_key for a in response.assets}
    assert "upstream" in asset_keys
    assert "downstream" in asset_keys
    assert "ext_feed" in asset_keys
    assert "remote_feed" not in asset_keys

    # Verify ext_feed is external
    ext = next(a for a in response.assets if a.asset_key == "ext_feed")
    assert ext.is_external is True

    # Verify upstream is not external
    up = next(a for a in response.assets if a.asset_key == "upstream")
    assert up.is_external is False


def test_materialize_remote_returns_error(grpc_channel):
    channel, pb2, pb2_grpc, _ = grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)
    with pytest.raises(grpc.RpcError) as exc_info:
        stub.Materialize(pb2.MaterializeRequest(selection=["remote_feed"]))
    assert exc_info.value.code() == grpc.StatusCode.INVALID_ARGUMENT
    assert "Cannot materialize remote asset 'remote_feed'" in exc_info.value.details()


def test_get_jobs(grpc_channel):
    channel, pb2, pb2_grpc, _ = grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)
    response = stub.GetJobs(pb2.GetJobsRequest())
    # Repository has no user-defined jobs in this fixture; ad-hoc materialize
    # runs no longer surface a synthetic job.
    assert list(response.jobs) == []


def test_get_schedules(grpc_channel):
    channel, pb2, pb2_grpc, _ = grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)
    response = stub.GetSchedules(pb2.GetSchedulesRequest())
    assert len(response.schedules) == 0


def test_get_sensors(grpc_channel):
    channel, pb2, pb2_grpc, _ = grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)
    response = stub.GetSensors(pb2.GetSensorsRequest())
    assert len(response.sensors) == 0


def test_materialize(grpc_channel):
    channel, pb2, pb2_grpc, _ = grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)
    response = stub.Materialize(pb2.MaterializeRequest(selection=["upstream"]))
    # gRPC `materialize` is fire-and-forget: returns the freshly minted
    # run_id immediately. The dispatcher mode comes back in `status`
    # ("direct" here, since the test fixture has no run-queue config).
    assert response.run_id != ""
    assert response.status == "direct"


def test_materialize_nonexistent_returns_error(grpc_channel):
    channel, pb2, pb2_grpc, _ = grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)
    with pytest.raises(grpc.RpcError) as exc_info:
        stub.Materialize(pb2.MaterializeRequest(selection=["nonexistent"]))
    # A caller error, not a server fault — the boundary validates and says so.
    assert exc_info.value.code() == grpc.StatusCode.INVALID_ARGUMENT
    assert "nonexistent" in exc_info.value.details()


@pytest.fixture
def no_handler_grpc_channel(grpc_stubs, storage):
    """Repo whose assets have no io_handler — selecting a downstream asset on
    its own can't build a plan, so the launch fails after the run record exists.
    """

    @rs.Asset
    def users():
        return [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}]

    @rs.Asset
    def active_users(users: list):
        return [u for u in users if u["name"] != "Bob"]

    @rs.Asset
    def user_count(active_users: list):
        return len(active_users)

    repo = rs.CodeRepository(assets=[users, active_users, user_count])
    repo.resolve(storage=storage)
    port = repo._start_grpc_server("127.0.0.1", 0)

    channel = grpc.insecure_channel(f"127.0.0.1:{port}")
    grpc.channel_ready_future(channel).result(timeout=5)

    pb2, pb2_grpc = grpc_stubs
    yield channel, pb2, pb2_grpc, repo, storage
    channel.close()
    repo._stop_grpc_server()


def test_materialize_launch_failure_records_reason(no_handler_grpc_channel):
    """A launch that dies before any step runs must leave the reason in storage.

    The run status alone tells the UI "failed" but not why — without an event
    the run detail renders an empty timeline and the error only ever reaches
    the terminal (issue #52). The reason has to be committed *before* the
    status flips, or a reader polling on status sees an empty timeline.
    """
    channel, pb2, pb2_grpc, _repo, storage = no_handler_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    run_id = stub.Materialize(pb2.MaterializeRequest(selection=["user_count"])).run_id

    wait_until(
        lambda: (
            (r := storage.get_run(run_id)) is not None
            and r.status in ("Success", "Failure", "Canceled")
        )
    )
    run = storage.get_run(run_id)
    assert run.status == "Failure"
    assert run.end_time is not None

    events = storage.get_events_for_run(run_id)
    launch_failed = [e for e in events if e.event_type == "RunLaunchFailed"]
    assert len(launch_failed) == 1, f"expected a RunLaunchFailed event, got {events}"

    assert launch_failed[0].timestamp <= run.end_time

    error = dict(launch_failed[0].metadata).get("error", "")
    # The reason the terminal printed has to be the reason the UI can read.
    assert "user_count" in error
    assert "io_handler" in error


def test_a_run_that_failed_to_launch_did_not_begin(no_handler_grpc_channel):
    """A launch that fails before the run starts leaves no start of execution."""
    channel, pb2, pb2_grpc, _repo, storage = no_handler_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    run_id = stub.Materialize(pb2.MaterializeRequest(selection=["user_count"])).run_id

    wait_until(
        lambda: (r := storage.get_run(run_id)) is not None and r.status == "Failure"
    )
    run = storage.get_run(run_id)
    assert run.end_time is not None
    assert run.execution_start_time is None


# ── Tests using full_grpc_channel (jobs, schedules, sensors, observe) ──


def test_execute_job(full_grpc_channel):
    channel, pb2, pb2_grpc, _ = full_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)
    response = stub.ExecuteJob(pb2.ExecuteJobRequest(job_name="my_job"))
    assert response.success is True
    assert response.run_id != ""


def test_execute_job_nonexistent(full_grpc_channel):
    """An unknown job is rejected at the boundary — nothing is dispatched."""
    channel, pb2, pb2_grpc, _ = full_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)
    with pytest.raises(grpc.RpcError) as exc_info:
        stub.ExecuteJob(pb2.ExecuteJobRequest(job_name="no_such_job"))
    assert exc_info.value.code() == grpc.StatusCode.NOT_FOUND
    assert "no_such_job" in exc_info.value.details()


def test_get_schedules_with_schedule(full_grpc_channel):
    channel, pb2, pb2_grpc, _ = full_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)
    response = stub.GetSchedules(pb2.GetSchedulesRequest())
    assert len(response.schedules) == 1
    sched = response.schedules[0]
    assert sched.name == "daily_sched"
    assert sched.cron_schedule == "0 0 * * *"
    assert sched.job_name == "my_job"
    assert sched.status == "RUNNING"


def test_get_sensors_with_sensor(full_grpc_channel):
    channel, pb2, pb2_grpc, _ = full_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)
    response = stub.GetSensors(pb2.GetSensorsRequest())
    assert len(response.sensors) == 1
    sensor = response.sensors[0]
    assert sensor.name == "my_sensor"
    assert sensor.job_name == "my_job"
    assert sensor.status == "RUNNING"


def test_get_jobs_with_job(full_grpc_channel):
    channel, pb2, pb2_grpc, _ = full_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)
    response = stub.GetJobs(pb2.GetJobsRequest())
    job_names = [j.name for j in response.jobs]
    assert "my_job" in job_names
    my_job = next(j for j in response.jobs if j.name == "my_job")
    assert set(my_job.asset_selection) == {"source", "sink"}


def test_evaluate_schedule(full_grpc_channel):
    channel, pb2, pb2_grpc, _ = full_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)
    response = stub.EvaluateSchedule(
        pb2.EvaluateScheduleRequest(schedule_name="daily_sched")
    )
    assert len(response.run_ids) == 1
    assert response.skip_reason == ""


def test_evaluate_schedule_nonexistent(full_grpc_channel):
    channel, pb2, pb2_grpc, _ = full_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)
    with pytest.raises(grpc.RpcError) as exc_info:
        stub.EvaluateSchedule(
            pb2.EvaluateScheduleRequest(schedule_name="no_such_schedule")
        )
    assert exc_info.value.code() == grpc.StatusCode.INTERNAL


def test_evaluate_sensor(full_grpc_channel):
    channel, pb2, pb2_grpc, _ = full_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)
    response = stub.EvaluateSensor(pb2.EvaluateSensorRequest(sensor_name="my_sensor"))
    assert len(response.run_ids) == 1
    assert response.skip_reason == ""


def test_evaluate_sensor_nonexistent(full_grpc_channel):
    channel, pb2, pb2_grpc, _ = full_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)
    with pytest.raises(grpc.RpcError) as exc_info:
        stub.EvaluateSensor(pb2.EvaluateSensorRequest(sensor_name="no_such_sensor"))
    assert exc_info.value.code() == grpc.StatusCode.INTERNAL


def test_run_action_observe(full_grpc_channel):
    """Observe is the built-in action — triggered via RunAction."""
    channel, pb2, pb2_grpc, repo = full_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)
    response = stub.RunAction(
        pb2.RunActionRequest(action="observe", selection=["observed"])
    )
    assert response.success is True
    assert response.run_id != ""
    assert response.error == ""
    # Fire-and-forget response — still prove the observation itself landed.
    record = wait_for_run_terminal(repo.storage, response.run_id, timeout=15)
    assert record is not None and record.status == "Success"
    assert record.action == "observe"
    assert repo.storage.get_asset_record("observed").last_timestamp is not None


# ── Tests: Run queue via gRPC ──


@pytest.fixture
def queued_grpc_channel(grpc_stubs, storage):
    """gRPC server with run_queue configured — runs should be queued, not executed."""
    handler = DictIOHandler()

    def _compact(ctx):
        return None

    compact = rs.AssetAction(name="compact", outcome=rs.Outcome.Unchanged)(_compact)

    @rs.Asset(io_handler=handler, actions=[compact])
    def alpha():
        return 1

    @rs.Asset(io_handler=handler)
    def beta(alpha):
        return alpha + 1

    job = rs.Job(name="test_job", assets=[alpha, beta])

    repo = rs.CodeRepository(
        assets=[alpha, beta],
        jobs=[job],
        default_executor=rs.Executor.in_process(),
        run_queue=rs.RunQueueConfig(max_concurrent_runs=2, dequeue_interval="50ms"),
    )
    repo.resolve(storage=storage)
    port = repo._start_grpc_server("127.0.0.1", 0)

    channel = grpc.insecure_channel(f"127.0.0.1:{port}")
    grpc.channel_ready_future(channel).result(timeout=5)

    pb2, pb2_grpc = grpc_stubs
    yield channel, pb2, pb2_grpc, repo, storage
    channel.close()
    repo._stop_grpc_server()


def test_launch_backfill_action_with_job_target_must_be_the_jobs_verb(
    queued_grpc_channel,
):
    """A Job target runs its own verb: `action` names the verb the caller
    showed for it, and a different one is refused rather than picked."""
    channel, pb2, pb2_grpc, _, _ = queued_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)
    with pytest.raises(grpc.RpcError) as exc:
        stub.LaunchBackfill(
            pb2.LaunchBackfillRequest(job_name="test_job", action="compact")
        )
    assert exc.value.code() == grpc.StatusCode.INVALID_ARGUMENT
    assert exc.value.details() == (
        "ExecutionError: job 'test_job' now runs 'materialize', not 'compact'; "
        "reload the page"
    )


def test_materialize_with_run_queue_creates_queued_run(queued_grpc_channel):
    """When run_queue is configured, Materialize gRPC should queue the run, not execute it."""
    channel, pb2, pb2_grpc, _, storage = queued_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    response = stub.Materialize(pb2.MaterializeRequest(selection=["alpha"]))
    assert response.status == "queued"
    assert response.run_id != ""

    # Verify the run record is Queued in storage
    runs = storage.get_runs(limit=10)
    matching = [r for r in runs if r.run_id == response.run_id]
    assert len(matching) == 1
    assert matching[0].status == "Queued"


def test_run_action_with_run_queue_creates_queued_run(queued_grpc_channel):
    """RunAction goes through the dispatcher like every other mutating RPC.

    Running the verb inline skipped the queue entirely — no concurrency limit,
    no tag limits, no priority, and under Kubernetes the verb executed in the
    code-location server pod instead of a Run CR.
    """
    channel, pb2, pb2_grpc, _, storage = queued_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    response = stub.RunAction(
        pb2.RunActionRequest(
            action="compact",
            selection=["alpha"],
            tags=[pb2.Tag(key="team", value="data")],
        )
    )
    assert response.success is True
    assert response.run_id != ""

    runs = storage.get_runs(limit=10)
    matching = [r for r in runs if r.run_id == response.run_id]
    assert len(matching) == 1
    assert matching[0].status == "Queued"
    assert matching[0].action == "compact"
    # Tags reach the record, so tag-based queue limits and filters apply.
    assert dict(matching[0].tags or {})["team"] == "data"


@pytest.fixture
def action_validation_channel(grpc_stubs, storage):
    """gRPC server with a partitioned actionable asset and a partitioned
    observable, for exercising the RunAction validation boundary."""
    handler = DictIOHandler()

    def _purge(ctx):
        return None

    purge = rs.AssetAction(name="purge", outcome=rs.Outcome.Unmaterialize)(_purge)

    @rs.Asset(
        io_handler=handler,
        actions=[purge],
        partitions_def=rs.PartitionsDefinition.static_(["p1", "p2"]),
    )
    def events():
        return 1

    class Feed(rs.ExternalAsset):
        io_handler = rs.InMemoryIOHandler()
        partitions_def = rs.PartitionsDefinition.static_(["p1", "p2"])

        @classmethod
        def observe(cls) -> rs.Observation:
            return rs.Observation(data_version="dv-1")

    repo = rs.CodeRepository(
        assets=[events, Feed],
        default_executor=rs.Executor.in_process(),
        run_queue=rs.RunQueueConfig(max_concurrent_runs=2, dequeue_interval="50ms"),
    )
    repo.resolve(storage=storage)
    port = repo._start_grpc_server("127.0.0.1", 0)

    channel = grpc.insecure_channel(f"127.0.0.1:{port}")
    grpc.channel_ready_future(channel).result(timeout=5)

    pb2, pb2_grpc = grpc_stubs
    yield channel, pb2, pb2_grpc, repo, storage
    channel.close()
    repo._stop_grpc_server()


def test_run_action_rejects_unknown_asset(action_validation_channel):
    """gRPC is the system boundary: the dispatcher hands the request to the run
    queue and swallows the error, so a typo'd asset would otherwise come back as
    success plus a run_id for a run that never starts."""
    channel, pb2, pb2_grpc, _, storage = action_validation_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    before = {r.run_id for r in storage.get_runs(limit=100)}
    with pytest.raises(grpc.RpcError) as exc:
        stub.RunAction(pb2.RunActionRequest(action="purge", selection=["typo"]))
    assert "typo" in exc.value.details()
    assert {r.run_id for r in storage.get_runs(limit=100)} == before, (
        "a rejected action must not leave a run record behind"
    )


def test_run_action_rejects_empty_selection(action_validation_channel):
    """`repeated` has no presence, so an empty selection read as "every asset
    declaring the verb". A caller that computed an empty list would silently fan
    a destructive verb across the whole code location; fan-out is now opt-in.
    """
    channel, pb2, pb2_grpc, _, storage = action_validation_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    before = {r.run_id for r in storage.get_runs(limit=100)}
    with pytest.raises(grpc.RpcError) as exc:
        stub.RunAction(pb2.RunActionRequest(action="purge", selection=[]))
    assert "all_assets" in exc.value.details()
    assert {r.run_id for r in storage.get_runs(limit=100)} == before, (
        "a rejected action must not leave a run record behind"
    )


def test_run_action_all_assets_fans_out(action_validation_channel):
    """Falsifier for the guard above: with `all_assets` the verb still reaches
    every asset declaring it (here the one partitioned `purge` target).
    """
    channel, pb2, pb2_grpc, _, storage = action_validation_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    response = stub.RunAction(
        pb2.RunActionRequest(
            action="purge",
            all_assets=True,
            partition_key=pb2.ProtoPartitionKey(
                single=pb2.SinglePartitionKey(keys=["p1"])
            ),
        )
    )
    assert response.success is True
    assert response.run_id != ""
    record = storage.get_run(response.run_id)
    assert record is not None and record.action == "purge"


def test_run_action_rejects_unsupported_verb_on_selection(action_validation_channel):
    """gRPC is the validation boundary: an asset that exists but does not
    define the verb must be rejected synchronously — otherwise the caller
    gets success plus a run_id for a run that can only fail at plan build,
    minutes later, with no synchronous error."""
    channel, pb2, pb2_grpc, _, storage = action_validation_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    before = {r.run_id for r in storage.get_runs(limit=100)}
    with pytest.raises(grpc.RpcError) as exc:
        stub.RunAction(
            pb2.RunActionRequest(
                action="purge",
                selection=["feed"],
                partition_key=pb2.ProtoPartitionKey(
                    single=pb2.SinglePartitionKey(keys=["p1"])
                ),
            )
        )
    assert exc.value.code() == grpc.StatusCode.INVALID_ARGUMENT
    assert "purge" in exc.value.details() and "feed" in exc.value.details()
    assert {r.run_id for r in storage.get_runs(limit=100)} == before, (
        "a rejected action must not leave a run record behind"
    )


def test_launch_backfill_action_rejects_empty_selection(action_validation_channel):
    """Same opt-in rule as RunAction: an empty selection with a verb must not
    read as "every asset declaring it" — a caller that computed an empty list
    would fan a destructive verb across the whole code location, one child run
    per partition."""
    channel, pb2, pb2_grpc, _, storage = action_validation_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    before = {r.run_id for r in storage.get_runs(limit=100)}
    with pytest.raises(grpc.RpcError) as exc:
        stub.LaunchBackfill(
            pb2.LaunchBackfillRequest(
                action="purge",
                selection=[],
                partition_keys=[
                    pb2.ProtoPartitionKey(single=pb2.SinglePartitionKey(keys=["p1"]))
                ],
                failure_policy="continue",
                max_concurrency=1,
            )
        )
    assert exc.value.code() == grpc.StatusCode.INVALID_ARGUMENT
    assert "selection" in exc.value.details()
    assert {r.run_id for r in storage.get_runs(limit=100)} == before, (
        "a rejected action backfill must not leave runs behind"
    )


def test_run_action_rejects_bad_partition_key(action_validation_channel):
    """Same boundary, partition side: a key outside the asset's definition."""
    channel, pb2, pb2_grpc, _, storage = action_validation_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    before = {r.run_id for r in storage.get_runs(limit=100)}
    with pytest.raises(grpc.RpcError) as exc:
        stub.RunAction(
            pb2.RunActionRequest(
                action="purge",
                selection=["events"],
                partition_key=pb2.ProtoPartitionKey(
                    single=pb2.SinglePartitionKey(keys=["nope"])
                ),
            )
        )
    assert exc.value.code() == grpc.StatusCode.INVALID_ARGUMENT
    assert "nope" in exc.value.details()
    assert {r.run_id for r in storage.get_runs(limit=100)} == before

    # And a missing key on a partitioned selection is equally invalid.
    with pytest.raises(grpc.RpcError) as exc:
        stub.RunAction(pb2.RunActionRequest(action="purge", selection=["events"]))
    assert exc.value.code() == grpc.StatusCode.INVALID_ARGUMENT
    assert "partition" in exc.value.details()


def test_run_action_allows_keyless_observe_on_partitioned_observable(
    action_validation_channel,
):
    """observe() is whole-asset, so the partition gate must not apply to it —
    the carve-out the inline path had and the validation must preserve."""
    channel, pb2, pb2_grpc, _, storage = action_validation_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    response = stub.RunAction(
        pb2.RunActionRequest(action="observe", selection=["feed"])
    )
    assert response.success is True
    assert response.run_id != ""


@pytest.fixture
def whole_asset_channel(grpc_stubs, storage):
    """gRPC server (direct dispatch) over a partitioned `events` and an
    unpartitioned `lookup`. Both define a `delete` with an Optional key whose
    keyless run empties the table; `events` also has a Keyless `vacuum`. One
    job per verb and asset. `rows` stands in for the tables' contents."""
    rows = {"events": {"p1", "p2"}, "lookup": {"row"}}
    vacuumed = []

    def _delete(ctx):
        if ctx.has_partition_key:
            rows[ctx.asset_name].discard(ctx.partition_key)
        else:
            rows[ctx.asset_name].clear()

    def _vacuum(ctx):
        vacuumed.append(ctx.asset_name)

    delete = rs.AssetAction(
        name="delete",
        outcome=rs.Outcome.Unmaterialize,
        partitioning=rs.ActionPartitioning.Optional,
    )(_delete)
    vacuum = rs.AssetAction(
        name="vacuum",
        outcome=rs.Outcome.Unchanged,
        partitioning=rs.ActionPartitioning.Keyless,
    )(_vacuum)

    @rs.Asset(
        io_handler=rs.InMemoryIOHandler(),
        actions=[delete, vacuum],
        partitions_def=rs.PartitionsDefinition.static_(["p1", "p2"]),
    )
    def events():
        return 1

    @rs.Asset(io_handler=rs.InMemoryIOHandler(), actions=[delete])
    def lookup():
        return 1

    repo = rs.CodeRepository(
        assets=[events, lookup],
        jobs=[
            rs.Job(name="delete_events", assets=[events], action="delete"),
            rs.Job(name="delete_lookup", assets=[lookup], action="delete"),
            rs.Job(name="vacuum_events", assets=[events], action="vacuum"),
        ],
        default_executor=rs.Executor.in_process(),
    )
    repo.resolve(storage=storage)
    port = repo._start_grpc_server("127.0.0.1", 0)

    channel = grpc.insecure_channel(f"127.0.0.1:{port}")
    grpc.channel_ready_future(channel).result(timeout=5)

    pb2, pb2_grpc = grpc_stubs
    yield pb2, pb2_grpc.CodeLocationServiceStub(channel), storage, rows, vacuumed
    channel.close()
    repo._stop_grpc_server()


def _launch(pb2, stub, rpc, verb, asset, **fields):
    """Run `verb` on `asset` through `rpc`: RunAction, or ExecuteJob of the
    `<verb>_<asset>` job. Returns the run id."""
    if rpc == "RunAction":
        resp = stub.RunAction(
            pb2.RunActionRequest(action=verb, selection=[asset], **fields)
        )
        assert resp.success, resp.error
        return resp.run_id
    return stub.ExecuteJob(
        pb2.ExecuteJobRequest(job_name=f"{verb}_{asset}", action=verb, **fields)
    ).run_id


@pytest.mark.parametrize("rpc", ["RunAction", "ExecuteJob"])
def test_keyless_optional_verb_on_partitioned_asset_needs_whole_asset(
    whole_asset_channel, rpc
):
    """A UI that could not build a key (a pick emptied by a live refresh, a
    job whose key windows do not overlap, definitions still loading) sent the
    run keyless, and an Optional `delete` read that as the whole asset: every
    row went. The whole asset is now an explicit choice."""
    pb2, stub, storage, rows, _ = whole_asset_channel

    with pytest.raises(grpc.RpcError) as exc:
        _launch(pb2, stub, rpc, "delete", "events")
    assert exc.value.code() == grpc.StatusCode.INVALID_ARGUMENT
    assert exc.value.details() == (
        "ExecutionError: Action 'delete' without partition_key runs on every "
        'partition of assets ["events"]. Pick a partition, or choose the whole '
        "asset (whole_asset)."
    )
    assert rows["events"] == {"p1", "p2"}
    assert storage.get_runs(limit=100) == [], "a rejected run must leave no record"

    # A key scopes the run, as before.
    run_id = _launch(
        pb2,
        stub,
        rpc,
        "delete",
        "events",
        partition_key=_single_partition_key(pb2, "p1"),
    )
    record = wait_for_run_terminal(storage, run_id, timeout=15)
    assert record is not None and record.status == "Success"
    assert rows["events"] == {"p2"}

    # The explicit choice runs it on the whole asset.
    run_id = _launch(pb2, stub, rpc, "delete", "events", whole_asset=True)
    record = wait_for_run_terminal(storage, run_id, timeout=15)
    assert record is not None and record.status == "Success"
    assert (record.action, record.partition_key) == ("delete", None)
    assert rows["events"] == set()


@pytest.mark.parametrize("rpc", ["RunAction", "ExecuteJob"])
def test_keyless_run_needs_no_whole_asset_choice_without_partition_scope(
    whole_asset_channel, rpc
):
    """Falsifier: the choice is asked only where a missing key widens the run.
    An unpartitioned asset has one scope, and a Keyless verb is whole-asset by
    declaration."""
    pb2, stub, storage, rows, vacuumed = whole_asset_channel

    run_id = _launch(pb2, stub, rpc, "delete", "lookup")
    record = wait_for_run_terminal(storage, run_id, timeout=15)
    assert record is not None and record.status == "Success"
    assert rows["lookup"] == set()

    run_id = _launch(pb2, stub, rpc, "vacuum", "events")
    record = wait_for_run_terminal(storage, run_id, timeout=15)
    assert record is not None and record.status == "Success"
    assert vacuumed == ["events"]
    assert rows["events"] == {"p1", "p2"}


def test_execute_job_with_run_queue_creates_queued_run(queued_grpc_channel):
    """When run_queue is configured, ExecuteJob gRPC should queue the run, not execute it."""
    channel, pb2, pb2_grpc, _, storage = queued_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    response = stub.ExecuteJob(pb2.ExecuteJobRequest(job_name="test_job"))
    assert response.success is True
    assert response.run_id != ""

    import time

    time.sleep(0.5)  # brief wait for async thread to create the record

    runs = storage.get_runs(limit=10)
    matching = [r for r in runs if r.run_id == response.run_id]
    assert len(matching) == 1
    assert matching[0].status == "Queued"
    # Regression: queued runs from ExecuteJob must carry the requested job_name,
    # not the default. The jobs-list page's "last run" column joins on it.
    assert matching[0].job_name == "test_job"


def test_execute_job_nonexistent_queued_creates_no_run(queued_grpc_channel):
    """Regression: the queued path used to dispatch an unknown job as a
    materialize-everything run; it must be rejected with no record written."""
    channel, pb2, pb2_grpc, _, storage = queued_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    before = len(storage.get_runs(limit=100))
    with pytest.raises(grpc.RpcError) as exc_info:
        stub.ExecuteJob(pb2.ExecuteJobRequest(job_name="no_such_job"))
    assert exc_info.value.code() == grpc.StatusCode.NOT_FOUND

    import time

    time.sleep(0.5)  # would-be async record creation window
    assert len(storage.get_runs(limit=100)) == before


def test_multiple_submits_all_queued(queued_grpc_channel):
    """Multiple gRPC calls should all create separate Queued runs."""
    channel, pb2, pb2_grpc, _, storage = queued_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    run_ids = []
    for _ in range(3):
        resp = stub.Materialize(pb2.MaterializeRequest(selection=["alpha"]))
        assert resp.run_id
        run_ids.append(resp.run_id)

    assert len(set(run_ids)) == 3  # all unique

    runs = storage.get_runs(limit=20)
    queued = [r for r in runs if r.run_id in run_ids and r.status == "Queued"]
    assert len(queued) == 3


def test_cancel_run_cancels_queued_run(queued_grpc_channel):
    """CancelRun on a still-queued run flips it to Canceled and removes it from
    the queue — regression: only the cancellation flag was set (consumed solely
    by the executor), so a queued run stayed Queued forever."""
    channel, pb2, pb2_grpc, _, storage = queued_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    resp = stub.ExecuteJob(pb2.ExecuteJobRequest(job_name="test_job"))
    assert resp.run_id

    cancel_resp = stub.CancelRun(pb2.CancelRunRequest(run_id=resp.run_id))
    assert cancel_resp.success

    assert storage.is_cancelled(resp.run_id)
    run = storage.get_run(resp.run_id)
    assert run is not None
    assert run.status == "Canceled"
    assert resp.run_id not in [r.run_id for r in storage.get_queued_runs()]


def test_delete_run_deletes_terminal_run(grpc_channel):
    """DeleteRun removes a finished run; a repeat delete reports not-found."""
    channel, pb2, pb2_grpc, repo = grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    resp = stub.Materialize(pb2.MaterializeRequest(selection=["upstream"]))
    assert resp.run_id
    storage = repo.storage
    assert wait_until(
        lambda: (
            (r := storage.get_run(resp.run_id)) is not None
            and r.status in ("Success", "Failure")
        )
    )
    assert storage.get_run(resp.run_id).status == "Success"

    delete_resp = stub.DeleteRun(pb2.DeleteRunRequest(run_id=resp.run_id))
    assert delete_resp.success
    assert storage.get_run(resp.run_id) is None

    # Idempotent from the caller's view: the run is simply gone now.
    delete_again = stub.DeleteRun(pb2.DeleteRunRequest(run_id=resp.run_id))
    assert not delete_again.success


def test_delete_run_refuses_active_run(queued_grpc_channel):
    """DeleteRun on a still-queued run fails with FAILED_PRECONDITION and
    leaves the run untouched — active runs must be canceled first."""
    channel, pb2, pb2_grpc, _, storage = queued_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    resp = stub.ExecuteJob(pb2.ExecuteJobRequest(job_name="test_job"))
    assert resp.run_id

    with pytest.raises(grpc.RpcError) as excinfo:
        stub.DeleteRun(pb2.DeleteRunRequest(run_id=resp.run_id))
    assert excinfo.value.code() == grpc.StatusCode.FAILED_PRECONDITION
    assert "cancel it" in excinfo.value.details()

    assert storage.get_run(resp.run_id) is not None


def test_rerun_rejects_run_from_another_code_location(grpc_stubs, storage, monkeypatch):
    """RerunRun must refuse a run owned by a different code location —
    regression: location bar rebuilt foo's run against its own definitions and
    dispatched a mangled copy stamped with bar's identity."""
    handler = DictIOHandler()

    def make_repo(cl_id):
        @rs.Asset(io_handler=handler)
        def alpha():
            return 1

        job = rs.Job(name="test_job", assets=[alpha])
        monkeypatch.setenv("RIVERS_CODE_LOCATION_ID", cl_id)
        repo = rs.CodeRepository(
            assets=[alpha],
            jobs=[job],
            default_executor=rs.Executor.in_process(),
            run_queue=rs.RunQueueConfig(max_concurrent_runs=2, dequeue_interval="50ms"),
        )
        repo.resolve(storage=storage)
        return repo

    pb2, pb2_grpc = grpc_stubs

    # One gRPC server at a time: create a queued run under cl-foo, stop.
    foo = make_repo("cl-foo")
    port = foo._start_grpc_server("127.0.0.1", 0)
    channel = grpc.insecure_channel(f"127.0.0.1:{port}")
    grpc.channel_ready_future(channel).result(timeout=5)
    run_id = (
        pb2_grpc.CodeLocationServiceStub(channel)
        .ExecuteJob(pb2.ExecuteJobRequest(job_name="test_job"))
        .run_id
    )
    channel.close()
    foo._stop_grpc_server()

    bar = make_repo("cl-bar")
    port = bar._start_grpc_server("127.0.0.1", 0)
    channel = grpc.insecure_channel(f"127.0.0.1:{port}")
    grpc.channel_ready_future(channel).result(timeout=5)
    try:
        with pytest.raises(grpc.RpcError) as exc_info:
            pb2_grpc.CodeLocationServiceStub(channel).RerunRun(
                pb2.RerunRunRequest(run_id=run_id)
            )
        assert "code location" in exc_info.value.details()
        # The original run is untouched.
        assert storage.get_run(run_id).status == "Queued"
    finally:
        channel.close()
        bar._stop_grpc_server()


@pytest.fixture
def slow_grpc_channel(grpc_stubs, storage):
    """gRPC server with a slow job (no run queue) — runs execute on background thread."""
    import time as _time

    handler = DictIOHandler()

    @rs.Asset(io_handler=handler)
    def slow_step():
        _time.sleep(5)
        return 1

    @rs.Asset(io_handler=handler)
    def after_slow(slow_step: int):
        return slow_step + 1

    job = rs.Job(name="slow_job", assets=[slow_step, after_slow])

    repo = rs.CodeRepository(
        assets=[slow_step, after_slow],
        jobs=[job],
        default_executor=rs.Executor.in_process(),
    )
    repo.resolve(storage=storage)
    port = repo._start_grpc_server("127.0.0.1", 0)

    channel = grpc.insecure_channel(f"127.0.0.1:{port}")
    grpc.channel_ready_future(channel).result(timeout=5)

    pb2, pb2_grpc = grpc_stubs
    yield channel, pb2, pb2_grpc, repo, storage
    channel.close()
    repo._stop_grpc_server()


def test_cancel_run_during_execution(slow_grpc_channel):
    """CancelRun gRPC cancels an actively executing run with local backend."""
    import time

    channel, pb2, pb2_grpc, _, storage = slow_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    resp = stub.ExecuteJob(pb2.ExecuteJobRequest(job_name="slow_job"))
    assert resp.run_id
    run_id = resp.run_id

    # Wait for run to start
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        runs = storage.get_runs(limit=10)
        run = next((r for r in runs if r.run_id == run_id), None)
        if run and run.status == "Started":
            break
        time.sleep(0.1)

    cancel_resp = stub.CancelRun(pb2.CancelRunRequest(run_id=run_id))
    assert cancel_resp.success
    assert storage.is_cancelled(run_id)
    # The executor is alive, so it ends the run itself once slow_step returns.
    assert storage.get_run(run_id).status == "Started"

    # Wait for run to finish (slow_step completes, after_slow skipped due to cancel)
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        runs = storage.get_runs(limit=10)
        run = next((r for r in runs if r.run_id == run_id), None)
        if run and run.status in ("Success", "Failure"):
            break
        time.sleep(0.2)

    assert run is not None
    assert run.status == "Canceled"


def test_cancel_run_before_its_launch_executes(slow_grpc_channel, monkeypatch):
    """CancelRun between the Started record and the start of execution leaves
    the run to its executor — regression: the dispatcher writes the Started
    record before its launch thread executes, and a cancel in between took the
    run for one without an executor and ended it at once."""
    import threading

    import rivers._capture as capture

    channel, pb2, pb2_grpc, _, storage = slow_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    # The launch thread calls `rivers._capture.install` before executing the
    # run: hold it there.
    launching = threading.Event()
    release = threading.Event()
    install = capture.install

    def held_install(*args, **kwargs):
        launching.set()
        release.wait(10)
        return install(*args, **kwargs)

    monkeypatch.setattr(capture, "install", held_install)
    try:
        run_id = stub.ExecuteJob(pb2.ExecuteJobRequest(job_name="slow_job")).run_id
        assert launching.wait(10)
        assert stub.CancelRun(pb2.CancelRunRequest(run_id=run_id)).success
        assert storage.get_run(run_id).status == "Started"
    finally:
        release.set()

    assert wait_until(lambda: storage.get_run(run_id).status == "Canceled", timeout=15)


def test_cancel_run_without_executor(slow_grpc_channel):
    """CancelRun ends a Started run that no executor runs any more —
    regression: when the process running it died (a code location pod
    replaced mid-run), only the cancellation flag was set, and the run
    stayed Started forever."""
    import time

    channel, pb2, pb2_grpc, _, storage = slow_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    run_id = "orphaned-run"
    storage._create_run(run_id, "slow_job", "Started", time.time_ns())

    cancel_resp = stub.CancelRun(pb2.CancelRunRequest(run_id=run_id))
    assert cancel_resp.success

    assert storage.is_cancelled(run_id)
    run = storage.get_run(run_id)
    assert run is not None
    assert run.status == "Canceled"
    assert run.end_time is not None


def test_cancel_run_leaves_ended_run_alone(slow_grpc_channel):
    """CancelRun on a run that already ended keeps its status."""
    channel, pb2, pb2_grpc, _, storage = slow_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    storage._create_run("ended-run", "slow_job", "Success", 1000)

    cancel_resp = stub.CancelRun(pb2.CancelRunRequest(run_id="ended-run"))
    assert cancel_resp.success
    assert storage.get_run("ended-run").status == "Success"


# ── Tests: Backfill via gRPC ──


@pytest.fixture
def backfill_grpc_channel(grpc_stubs, storage):
    """gRPC server with a partitioned asset for backfill tests."""
    handler = DictIOHandler()
    pd = rs.PartitionsDefinition.static_(["p1", "p2", "p3"])
    compact = rs.AssetAction(name="compact", outcome=rs.Outcome.Unchanged)(
        lambda ctx: None
    )

    @rs.Asset(io_handler=handler, partitions_def=pd, actions=[compact])
    def partitioned_asset(context: rs.AssetExecutionContext):
        return context.partition_key

    repo = rs.CodeRepository(
        assets=[partitioned_asset],
        jobs=[rs.Job(name="compact_job", assets=[partitioned_asset], action="compact")],
        default_executor=rs.Executor.in_process(),
    )
    repo.resolve(storage=storage)
    port = repo._start_grpc_server("127.0.0.1", 0)

    channel = grpc.insecure_channel(f"127.0.0.1:{port}")
    grpc.channel_ready_future(channel).result(timeout=5)

    pb2, pb2_grpc = grpc_stubs
    yield channel, pb2, pb2_grpc, repo, storage
    channel.close()
    repo._stop_grpc_server()


def _single_partition_key(pb2, key: str):
    return pb2.ProtoPartitionKey(single=pb2.SinglePartitionKey(keys=[key]))


def test_launch_backfill(backfill_grpc_channel):
    channel, pb2, pb2_grpc, _, _ = backfill_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    response = stub.LaunchBackfill(
        pb2.LaunchBackfillRequest(
            selection=["partitioned_asset"],
            partition_keys=[
                _single_partition_key(pb2, "p1"),
                _single_partition_key(pb2, "p2"),
            ],
            failure_policy="continue",
            max_concurrency=1,
            dry_run=False,
        )
    )
    assert response.backfill_id != ""
    assert response.num_partitions == 2
    assert response.is_dry_run is False


def test_launch_backfill_dry_run(backfill_grpc_channel):
    channel, pb2, pb2_grpc, _, _ = backfill_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    response = stub.LaunchBackfill(
        pb2.LaunchBackfillRequest(
            selection=["partitioned_asset"],
            partition_keys=[_single_partition_key(pb2, "p1")],
            failure_policy="continue",
            max_concurrency=1,
            dry_run=True,
        )
    )
    assert response.is_dry_run is True
    assert response.num_partitions == 1


@pytest.fixture
def multi_backfill_grpc_channel(grpc_stubs, storage):
    """gRPC server with a Multi-partitioned asset for strategy validation."""
    handler = DictIOHandler()
    pd = rs.PartitionsDefinition.multi(
        {
            "date": rs.PartitionsDefinition.static_(["d1", "d2"]),
            "region": rs.PartitionsDefinition.static_(["eu", "us"]),
        }
    )

    @rs.Asset(io_handler=handler, partitions_def=pd)
    def multi_asset(context: rs.AssetExecutionContext):
        return context.partition_key

    repo = rs.CodeRepository(
        assets=[multi_asset],
        default_executor=rs.Executor.in_process(),
    )
    repo.resolve(storage=storage)
    port = repo._start_grpc_server("127.0.0.1", 0)

    channel = grpc.insecure_channel(f"127.0.0.1:{port}")
    grpc.channel_ready_future(channel).result(timeout=5)

    pb2, pb2_grpc = grpc_stubs
    yield channel, pb2, pb2_grpc
    channel.close()
    repo._stop_grpc_server()


def _multi_partition_key(pb2, date: str, region: str):
    return pb2.ProtoPartitionKey(
        multi=pb2.MultiPartitionKey(
            dimensions=[
                pb2.MultiPartitionDimension(name="date", keys=[date]),
                pb2.MultiPartitionDimension(name="region", keys=[region]),
            ]
        )
    )


@pytest.mark.parametrize(
    "multi_run, single_run, message",
    [
        ([], ["region"], "multi_run must contain at least one dimension"),
        (["date"], [], "single_run must contain at least one dimension"),
        (
            ["date"],
            ["date"],
            "dimension 'date' cannot be in both multi_run and single_run",
        ),
    ],
)
def test_launch_backfill_per_dimension_invariants_enforced(
    multi_backfill_grpc_channel, multi_run, single_run, message
):
    """The proto path must enforce the same PerDimension invariants as the
    Python constructor — an empty multi_run list otherwise collapses the
    whole backfill into a single run."""
    channel, pb2, pb2_grpc = multi_backfill_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    with pytest.raises(grpc.RpcError) as exc_info:
        stub.LaunchBackfill(
            pb2.LaunchBackfillRequest(
                selection=["multi_asset"],
                partition_keys=[
                    _multi_partition_key(pb2, "d1", "eu"),
                    _multi_partition_key(pb2, "d2", "us"),
                ],
                strategy=pb2.BackfillStrategyProto(
                    per_dimension=pb2.PerDimensionStrategy(
                        multi_run_dimensions=multi_run,
                        single_run_dimensions=single_run,
                    )
                ),
                failure_policy="continue",
                max_concurrency=1,
                dry_run=True,
            )
        )
    assert message in exc_info.value.details()


def test_get_backfill_status(backfill_grpc_channel):
    channel, pb2, pb2_grpc, _, _ = backfill_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    launch = stub.LaunchBackfill(
        pb2.LaunchBackfillRequest(
            selection=["partitioned_asset"],
            partition_keys=[
                _single_partition_key(pb2, "p1"),
                _single_partition_key(pb2, "p2"),
            ],
            failure_policy="continue",
            max_concurrency=1,
        )
    )
    assert launch.backfill_id

    status = stub.GetBackfillStatus(
        pb2.GetBackfillStatusRequest(backfill_id=launch.backfill_id)
    )
    assert status.backfill_id == launch.backfill_id
    assert status.total_partitions == 2


def test_get_backfill_status_carries_the_verb(backfill_grpc_channel):
    """A client polling a purge must be able to tell it from a rebuild."""
    channel, pb2, pb2_grpc, _, _ = backfill_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    def launch(**kw):
        resp = stub.LaunchBackfill(
            pb2.LaunchBackfillRequest(
                selection=["partitioned_asset"],
                partition_keys=[_single_partition_key(pb2, "p1")],
                failure_policy="continue",
                max_concurrency=1,
                **kw,
            )
        )
        return stub.GetBackfillStatus(
            pb2.GetBackfillStatusRequest(backfill_id=resp.backfill_id)
        )

    assert launch(action="compact").action == "compact"
    assert not launch().HasField("action")


def test_job_backfill_records_the_jobs_verb(backfill_grpc_channel):
    """The children of an action job's backfill run the job's verb, so the
    record must name it: the condition cache's in-flight rule, the UI's
    two-click replay and GetBackfillStatus all read it."""
    channel, pb2, pb2_grpc, repo, _ = backfill_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    def status(backfill_id):
        return stub.GetBackfillStatus(
            pb2.GetBackfillStatusRequest(backfill_id=backfill_id)
        )

    launch = stub.LaunchBackfill(
        pb2.LaunchBackfillRequest(
            job_name="compact_job",
            partition_keys=[
                _single_partition_key(pb2, "p1"),
                _single_partition_key(pb2, "p2"),
            ],
            failure_policy="continue",
            max_concurrency=1,
            action="compact",
        )
    )
    assert status(launch.backfill_id).action == "compact"
    assert repo.get_backfill(launch.backfill_id).action == "compact"

    # A rerun replays the recorded verb, which the job still runs.
    rerun = stub.RerunBackfill(
        pb2.RerunBackfillRequest(backfill_id=launch.backfill_id, dry_run=False)
    )
    assert status(rerun.backfill_id).action == "compact"
    assert repo.rerun_backfill(launch.backfill_id).num_partitions == 2


def test_get_backfill_status_carries_launched_by(backfill_grpc_channel):
    """The gRPC status surface must expose provenance, like the storage path."""
    channel, pb2, pb2_grpc, _, _ = backfill_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    launch = stub.LaunchBackfill(
        pb2.LaunchBackfillRequest(
            selection=["partitioned_asset"],
            partition_keys=[_single_partition_key(pb2, "p1")],
            failure_policy="continue",
            max_concurrency=1,
            user=_user_ref(pb2),
        )
    )
    status = stub.GetBackfillStatus(
        pb2.GetBackfillStatusRequest(backfill_id=launch.backfill_id)
    )
    assert status.launched_by_kind == "manual"
    assert status.launched_by_user.subject == "sub-42"
    assert status.launched_by_user.name == "John Doe"


def test_cancel_backfill_after_completion_keeps_outcome(backfill_grpc_channel):
    """A cancel that lands after every run finished prevented nothing — the
    backfill keeps its derived CompletedSuccess instead of flipping to
    Canceled."""
    channel, pb2, pb2_grpc, repo, _ = backfill_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    # Inline (blocking) execution: the backfill is CompletedSuccess before
    # the cancel goes out.
    result = repo.backfill(
        selection=["partitioned_asset"],
        partition_keys=[rs.PartitionKey.single("p1"), rs.PartitionKey.single("p2")],
    )
    assert result.status == "CompletedSuccess"

    stub.CancelBackfill(pb2.CancelBackfillRequest(backfill_id=result.backfill_id))

    status = stub.GetBackfillStatus(
        pb2.GetBackfillStatusRequest(backfill_id=result.backfill_id)
    )
    assert status.status == "CompletedSuccess"


@pytest.fixture
def queued_backfill_grpc_channel(grpc_stubs, storage):
    """gRPC server with a partitioned asset and a run queue — backfill runs
    are submitted Queued and (with no coordinator running) stay there."""
    handler = DictIOHandler()
    pd = rs.PartitionsDefinition.static_(["p1", "p2", "p3"])

    @rs.Asset(io_handler=handler, partitions_def=pd)
    def qb_asset(context: rs.AssetExecutionContext):
        return context.partition_key

    repo = rs.CodeRepository(
        assets=[qb_asset],
        default_executor=rs.Executor.in_process(),
        run_queue=rs.RunQueueConfig(max_concurrent_runs=2, dequeue_interval="50ms"),
    )
    repo.resolve(storage=storage)
    port = repo._start_grpc_server("127.0.0.1", 0)

    channel = grpc.insecure_channel(f"127.0.0.1:{port}")
    grpc.channel_ready_future(channel).result(timeout=5)

    pb2, pb2_grpc = grpc_stubs
    yield channel, pb2, pb2_grpc, repo, storage
    channel.close()
    repo._stop_grpc_server()


def test_cancel_backfill_cascades_to_queued_runs(queued_backfill_grpc_channel):
    """Canceling a queued-mode backfill cancels its still-queued child runs —
    regression: only the backfill record flipped Canceled while every child
    run stayed in the queue and executed anyway."""
    channel, pb2, pb2_grpc, repo, storage = queued_backfill_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    launch = stub.LaunchBackfill(
        pb2.LaunchBackfillRequest(
            selection=["qb_asset"],
            partition_keys=[
                _single_partition_key(pb2, "p1"),
                _single_partition_key(pb2, "p2"),
                _single_partition_key(pb2, "p3"),
            ],
            failure_policy="continue",
            max_concurrency=2,
        )
    )
    bf_id = launch.backfill_id

    # Submit the queued run set synchronously (the daemon's job in
    # production); with no coordinator running they stay Queued.
    repo.execute_backfill_queued(bf_id)
    status = stub.GetBackfillStatus(pb2.GetBackfillStatusRequest(backfill_id=bf_id))
    assert len(status.run_ids) == 3
    assert len(storage.get_queued_runs()) == 3

    stub.CancelBackfill(pb2.CancelBackfillRequest(backfill_id=bf_id))

    status = stub.GetBackfillStatus(pb2.GetBackfillStatusRequest(backfill_id=bf_id))
    assert status.status == "Canceled"
    for run_id in status.run_ids:
        run = storage.get_run(run_id)
        assert run is not None
        assert run.status == "Canceled", f"child run {run_id} not canceled"
    assert storage.get_queued_runs() == []


def test_get_backfill_status_not_found(backfill_grpc_channel):
    channel, pb2, pb2_grpc, _, _ = backfill_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    with pytest.raises(grpc.RpcError) as exc_info:
        stub.GetBackfillStatus(pb2.GetBackfillStatusRequest(backfill_id="missing-id"))
    assert exc_info.value.code() == grpc.StatusCode.NOT_FOUND


def test_cancel_backfill(backfill_grpc_channel):
    channel, pb2, pb2_grpc, _, _ = backfill_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    launch = stub.LaunchBackfill(
        pb2.LaunchBackfillRequest(
            selection=["partitioned_asset"],
            partition_keys=[_single_partition_key(pb2, "p1")],
            failure_policy="continue",
            max_concurrency=1,
        )
    )
    assert launch.backfill_id

    cancel = stub.CancelBackfill(
        pb2.CancelBackfillRequest(backfill_id=launch.backfill_id)
    )
    # success=true means a live coordinator was signalled; the no-coordinator
    # branch (Requested/already-finished record) returns false but still flips
    # the storage record to Canceled. Both are valid here.
    assert isinstance(cancel.success, bool)

    # Status should reflect cancellation regardless of which branch fired.
    status = stub.GetBackfillStatus(
        pb2.GetBackfillStatusRequest(backfill_id=launch.backfill_id)
    )
    assert status.status == "Canceled"


def test_rerun_backfill(backfill_grpc_channel):
    channel, pb2, pb2_grpc, _, _ = backfill_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    original = stub.LaunchBackfill(
        pb2.LaunchBackfillRequest(
            selection=["partitioned_asset"],
            partition_keys=[
                _single_partition_key(pb2, "p1"),
                _single_partition_key(pb2, "p2"),
            ],
            failure_policy="continue",
            max_concurrency=1,
        )
    )
    assert original.backfill_id

    rerun = stub.RerunBackfill(
        pb2.RerunBackfillRequest(backfill_id=original.backfill_id, dry_run=False)
    )
    assert rerun.backfill_id != ""
    assert rerun.backfill_id != original.backfill_id
    assert rerun.num_partitions == 2


def test_rerun_backfill_dry_run(backfill_grpc_channel):
    channel, pb2, pb2_grpc, _, _ = backfill_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    original = stub.LaunchBackfill(
        pb2.LaunchBackfillRequest(
            selection=["partitioned_asset"],
            partition_keys=[_single_partition_key(pb2, "p1")],
            failure_policy="continue",
            max_concurrency=1,
        )
    )
    assert original.backfill_id

    rerun = stub.RerunBackfill(
        pb2.RerunBackfillRequest(backfill_id=original.backfill_id, dry_run=True)
    )
    assert rerun.is_dry_run is True


def test_rerun_backfill_not_found(backfill_grpc_channel):
    channel, pb2, pb2_grpc, _, _ = backfill_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    with pytest.raises(grpc.RpcError) as exc_info:
        stub.RerunBackfill(
            pb2.RerunBackfillRequest(backfill_id="missing-id", dry_run=False)
        )
    assert exc_info.value.code() == grpc.StatusCode.INTERNAL


def test_rerun_backfill_leaves_out_a_retired_dynamic_value(grpc_stubs, storage):
    """A rerun from the UI follows the rule of `repo.rerun_backfill`: a tenant
    deleted since the original backfill leaves the key; the rest of the key
    stays."""
    pb2, pb2_grpc = grpc_stubs

    @rs.Asset(
        io_handler=DictIOHandler(),
        partitions_def=rs.PartitionsDefinition.dynamic("tenants"),
    )
    def per_tenant(context: rs.AssetExecutionContext):
        return context.partition_key

    repo = rs.CodeRepository(
        assets=[per_tenant],
        default_executor=rs.Executor.in_process(),
        run_queue=rs.RunQueueConfig(max_concurrent_runs=2, dequeue_interval="50ms"),
    )
    repo.resolve(storage=storage)
    storage.add_dynamic_partitions("tenants", ["acme", "globex", "initech"])
    port = repo._start_grpc_server("127.0.0.1", 0)
    channel = grpc.insecure_channel(f"127.0.0.1:{port}")
    grpc.channel_ready_future(channel).result(timeout=5)

    def launch(stub, tenants):
        key = pb2.ProtoPartitionKey(single=pb2.SinglePartitionKey(keys=tenants))
        return stub.LaunchBackfill(
            pb2.LaunchBackfillRequest(
                selection=["per_tenant"],
                partition_keys=[key],
                failure_policy="continue",
                max_concurrency=1,
            )
        )

    try:
        stub = pb2_grpc.CodeLocationServiceStub(channel)
        every_tenant = launch(stub, ["acme", "globex", "initech"])
        assert every_tenant.num_partitions == 3
        one_tenant = launch(stub, ["globex"])

        storage.delete_dynamic_partition("tenants", "globex")
        rerun = stub.RerunBackfill(
            pb2.RerunBackfillRequest(
                backfill_id=every_tenant.backfill_id, dry_run=False
            )
        )
        assert (rerun.num_partitions, rerun.num_runs) == (2, 2)

        repo.execute_backfill_queued(rerun.backfill_id)
        assert sorted(str(run.partition_key) for run in storage.get_queued_runs()) == [
            "acme",
            "initech",
        ]

        with pytest.raises(grpc.RpcError) as nothing_left:
            stub.RerunBackfill(
                pb2.RerunBackfillRequest(
                    backfill_id=one_tenant.backfill_id, dry_run=False
                )
            )
        assert nothing_left.value.code() == grpc.StatusCode.INTERNAL
        assert (
            "none of its 1 partitions are valid for the current definitions"
            in nothing_left.value.details()
        )
    finally:
        channel.close()
        repo._stop_grpc_server()


# ── rerun_run ──


@pytest.fixture
def rerun_grpc_channel(grpc_stubs, storage):
    """gRPC server with a partitioned asset and a job over it, for rerun_run tests."""
    handler = DictIOHandler()
    pd = rs.PartitionsDefinition.static_(["p1", "p2", "p3"])

    @rs.Asset(io_handler=handler, partitions_def=pd)
    def part_asset(context: rs.AssetExecutionContext):
        return context.partition_key

    job = rs.Job(name="part_job", assets=[part_asset])
    repo = rs.CodeRepository(
        assets=[part_asset],
        jobs=[job],
        default_executor=rs.Executor.in_process(),
    )
    repo.resolve(storage=storage)
    port = repo._start_grpc_server("127.0.0.1", 0)

    channel = grpc.insecure_channel(f"127.0.0.1:{port}")
    grpc.channel_ready_future(channel).result(timeout=5)

    pb2, pb2_grpc = grpc_stubs
    yield channel, pb2, pb2_grpc, repo, storage
    channel.close()
    repo._stop_grpc_server()


def test_rerun_run_reuses_partition(rerun_grpc_channel):
    """Re-executing a materialization run replays it on the SAME partition and
    links back via the rerun_of tag — the run-detail "Retry from" path (#49)."""
    channel, pb2, pb2_grpc, _, storage = rerun_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    original = stub.Materialize(
        pb2.MaterializeRequest(
            selection=["part_asset"],
            partition_key=_single_partition_key(pb2, "p2"),
        )
    )
    assert original.run_id != ""
    orig_record = storage.get_run(original.run_id)
    assert orig_record is not None
    assert orig_record.partition_key == rs.PartitionKey.single("p2")

    rerun = stub.RerunRun(pb2.RerunRunRequest(run_id=original.run_id))
    assert rerun.run_id != ""
    assert rerun.run_id != original.run_id

    rerun_record = storage.get_run(rerun.run_id)
    assert rerun_record is not None
    # No job; partition reused, origin tagged.
    assert rerun_record.job_name is None
    assert rerun_record.partition_key == rs.PartitionKey.single("p2")
    assert ("rivers/rerun_of", original.run_id) in rerun_record.tags


def test_rerun_run_job_reuses_partition(rerun_grpc_channel):
    """The job branch of rerun_run replays the same job on the same partition."""
    channel, pb2, pb2_grpc, _, storage = rerun_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    original = stub.ExecuteJob(
        pb2.ExecuteJobRequest(
            job_name="part_job",
            partition_key=_single_partition_key(pb2, "p3"),
        )
    )
    assert original.run_id != ""

    rerun = stub.RerunRun(pb2.RerunRunRequest(run_id=original.run_id))
    assert rerun.run_id != ""
    assert rerun.run_id != original.run_id

    rerun_record = storage.get_run(rerun.run_id)
    assert rerun_record is not None
    assert rerun_record.job_name == "part_job"
    assert rerun_record.partition_key == rs.PartitionKey.single("p3")
    # No rerun_of-tag assertion here: job reruns don't persist per-run tags yet
    # (`RunRequestData.tags` is unused), so the marker only lands on materialization reruns.


def test_execute_job_action_records_the_verb(grpc_stubs, storage):
    """A dispatched run of an action job records its verb — regression: the
    record was written verbless, so the condition cache treated the run as a
    materialization attempt and the UI showed no verb."""
    calls = []
    materialized = []

    class Events(rs.Asset):
        io_handler = rs.InMemoryIOHandler()

        @classmethod
        def materialize(cls):
            materialized.append("m")
            return 1

        @rs.action(outcome=rs.Outcome.Unchanged)
        @classmethod
        def compact(cls, ctx):
            calls.append("c")

    job = rs.Job(name="compact_job", assets=[Events], action="compact")
    repo = rs.CodeRepository(
        assets=[Events], jobs=[job], default_executor=rs.Executor.in_process()
    )
    repo.resolve(storage=storage)
    port = repo._start_grpc_server("127.0.0.1", 0)
    channel = grpc.insecure_channel(f"127.0.0.1:{port}")
    grpc.channel_ready_future(channel).result(timeout=5)
    pb2, pb2_grpc = grpc_stubs
    try:
        stub = pb2_grpc.CodeLocationServiceStub(channel)
        resp = stub.ExecuteJob(
            pb2.ExecuteJobRequest(job_name="compact_job", action="compact")
        )
        assert resp.run_id

        record = wait_for_run_terminal(storage, resp.run_id, timeout=15)
        assert record is not None and record.status == "Success"
        assert record.action == "compact"
        assert calls == ["c"]
        assert materialized == [], "an action job must not run materialize"
    finally:
        channel.close()
        repo._stop_grpc_server()


def test_rerun_run_action_replays_the_action(grpc_stubs, storage):
    """Rerunning an action run replays the ACTION — regression: the verb was
    dropped from the rerun request and a rerun of e.g. `delete` silently
    re-materialized the asset."""
    calls = []
    materialized = []

    class Events(rs.Asset):
        io_handler = rs.InMemoryIOHandler()

        @classmethod
        def materialize(cls, context: rs.AssetExecutionContext):
            materialized.append("m")
            return 1

        @rs.action(outcome=rs.Outcome.Unchanged)
        @classmethod
        def compact(cls, ctx):
            calls.append("c")

    repo = rs.CodeRepository(assets=[Events], default_executor=rs.Executor.in_process())
    repo.resolve(storage=storage)
    port = repo._start_grpc_server("127.0.0.1", 0)
    channel = grpc.insecure_channel(f"127.0.0.1:{port}")
    grpc.channel_ready_future(channel).result(timeout=5)
    pb2, pb2_grpc = grpc_stubs
    try:
        stub = pb2_grpc.CodeLocationServiceStub(channel)
        original = repo.run_action("compact")
        assert original.success
        assert calls == ["c"]

        rerun = stub.RerunRun(pb2.RerunRunRequest(run_id=original.run_id))
        assert rerun.run_id != original.run_id

        record = wait_for_run_terminal(storage, rerun.run_id, timeout=15)
        assert record is not None and record.status == "Success"
        assert record.action == "compact"
        assert calls == ["c", "c"]
        assert materialized == []
    finally:
        channel.close()
        repo._stop_grpc_server()


def test_rerun_run_not_found(rerun_grpc_channel):
    channel, pb2, pb2_grpc, _, _ = rerun_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    with pytest.raises(grpc.RpcError) as exc_info:
        stub.RerunRun(pb2.RerunRunRequest(run_id="missing-id"))
    assert exc_info.value.code() == grpc.StatusCode.INTERNAL


# ── A job's verb: launches name the one shown, reruns and pickups the recorded one ──


def _nightly_repo(storage, rows, action, **repo_kwargs):
    """A code location whose `nightly` job runs `action` (`None` materializes)
    on a partitioned `events`. `rows` stands in for the table: materialize
    adds the partition, the Optional-key `delete` removes it."""

    def _delete(ctx):
        rows.discard(ctx.partition_key)

    delete = rs.AssetAction(
        name="delete",
        outcome=rs.Outcome.Unmaterialize,
        partitioning=rs.ActionPartitioning.Optional,
    )(_delete)

    @rs.Asset(
        io_handler=rs.InMemoryIOHandler(),
        actions=[delete],
        partitions_def=rs.PartitionsDefinition.static_(["p1", "p2"]),
    )
    def events(context: rs.AssetExecutionContext):
        rows.add(context.partition_key)
        return 1

    repo = rs.CodeRepository(
        assets=[events],
        jobs=[rs.Job(name="nightly", assets=[events], action=action)],
        default_executor=rs.Executor.in_process(),
        **repo_kwargs,
    )
    repo.resolve(storage=storage)
    return repo


@contextlib.contextmanager
def _serving(repo, grpc_stubs):
    """`repo`'s gRPC server and a stub for it. Stopping the server waits for
    the runs it launched."""
    port = repo._start_grpc_server("127.0.0.1", 0)
    channel = grpc.insecure_channel(f"127.0.0.1:{port}")
    grpc.channel_ready_future(channel).result(timeout=5)
    pb2, pb2_grpc = grpc_stubs
    try:
        yield pb2, pb2_grpc.CodeLocationServiceStub(channel)
    finally:
        channel.close()
        repo._stop_grpc_server()


def _shown(verb):
    """Request fields naming `verb` as the one the caller showed."""
    return {} if verb is None else {"action": verb}


def _nightly_backfill(pb2, **fields):
    return pb2.LaunchBackfillRequest(
        job_name="nightly",
        partition_keys=[
            _single_partition_key(pb2, "p1"),
            _single_partition_key(pb2, "p2"),
        ],
        failure_policy="continue",
        max_concurrency=1,
        **fields,
    )


@pytest.mark.parametrize("queued", [False, True], ids=["direct", "queued"])
@pytest.mark.parametrize(
    "shown, verb",
    [(None, "delete"), ("delete", None)],
    ids=["not-loaded", "redeployed"],
)
def test_execute_job_refuses_a_verb_the_caller_did_not_show(
    grpc_stubs, storage, queued, shown, verb
):
    """The job pages chose the dialog, warning and confirm from the UI's copy
    of the job's verb, but ExecuteJob named only the job and the server ran
    the job's current verb. A page still loading the job, or loaded before a
    redeploy, deleted with one click and no confirm. The request now names the
    verb the caller showed, and another verb is refused before a run exists."""
    rows = {"p1", "p2"}
    queue = (
        {"run_queue": rs.RunQueueConfig(max_concurrent_runs=2, dequeue_interval="50ms")}
        if queued
        else {}
    )
    repo = _nightly_repo(storage, rows, verb, **queue)
    with _serving(repo, grpc_stubs) as (pb2, stub):
        key = _single_partition_key(pb2, "p1")
        with pytest.raises(grpc.RpcError) as exc:
            stub.ExecuteJob(
                pb2.ExecuteJobRequest(
                    job_name="nightly", partition_key=key, **_shown(shown)
                )
            )
        assert exc.value.code() == grpc.StatusCode.INVALID_ARGUMENT
        assert exc.value.details() == (
            f"ExecutionError: job 'nightly' now runs '{verb or 'materialize'}', "
            f"not '{shown or 'materialize'}'; reload the page"
        )
        assert storage.get_runs(limit=100) == []
        assert rows == {"p1", "p2"}

        run_id = stub.ExecuteJob(
            pb2.ExecuteJobRequest(job_name="nightly", partition_key=key, **_shown(verb))
        ).run_id
        if not queued:
            wait_for_run_terminal(storage, run_id, timeout=15)

    record = storage.get_run(run_id)
    assert (record.action, record.status) == (verb, "Queued" if queued else "Success")
    assert rows == ({"p2"} if verb == "delete" and not queued else {"p1", "p2"})


@pytest.mark.parametrize(
    "shown, verb",
    [(None, "delete"), ("delete", None)],
    ids=["not-loaded", "redeployed"],
)
def test_job_backfill_refuses_a_verb_the_caller_did_not_show(
    grpc_stubs, storage, shown, verb
):
    """The job dialog backfills more than two keys. Like ExecuteJob, the
    backfill named only the job, and its children ran the job's current verb."""
    rows = {"p1", "p2"}
    repo = _nightly_repo(storage, rows, verb)
    with _serving(repo, grpc_stubs) as (pb2, stub):
        with pytest.raises(grpc.RpcError) as exc:
            stub.LaunchBackfill(_nightly_backfill(pb2, **_shown(shown)))
        assert exc.value.code() == grpc.StatusCode.INVALID_ARGUMENT
        assert exc.value.details() == (
            f"ExecutionError: job 'nightly' now runs '{verb or 'materialize'}', "
            f"not '{shown or 'materialize'}'; reload the page"
        )

        launch = stub.LaunchBackfill(_nightly_backfill(pb2, **_shown(verb)))

    repo.execute_backfill(launch.backfill_id)
    status = repo.get_backfill(launch.backfill_id)
    assert (status.status, status.action) == ("CompletedSuccess", verb)
    assert [r.action for r in storage.get_runs(limit=100)] == [verb, verb]
    assert rows == (set() if verb == "delete" else {"p1", "p2"})


@pytest.mark.parametrize("rerun", ["RerunBackfill", "rerun_backfill"])
def test_backfill_rerun_refuses_a_job_whose_verb_changed(grpc_stubs, storage, rerun):
    """A rerun replayed a job backfill by the job's name, so it ran the job's
    verb as it is now, while the backfill page confirmed (or did not confirm)
    the recorded one. After a redeploy turned `nightly` into a delete, one
    click on a materialize backfill's "Re-execute" deleted every partition.
    A rerun runs the recorded verb or nothing."""
    rows = set()
    original = _nightly_repo(storage, rows, None)
    with _serving(original, grpc_stubs) as (pb2, stub):
        launch = stub.LaunchBackfill(_nightly_backfill(pb2))
    original.execute_backfill(launch.backfill_id)
    assert rows == {"p1", "p2"}

    redeployed = _nightly_repo(storage, rows, "delete")
    if rerun == "RerunBackfill":
        with _serving(redeployed, grpc_stubs) as (pb2, stub):
            with pytest.raises(grpc.RpcError) as exc:
                stub.RerunBackfill(
                    pb2.RerunBackfillRequest(backfill_id=launch.backfill_id)
                )
        message = exc.value.details()
    else:
        with pytest.raises(ExecutionError) as exc:
            redeployed.rerun_backfill(launch.backfill_id)
        message = str(exc.value)
    assert "job 'nightly' now runs 'delete', not 'materialize'" in message
    assert rows == {"p1", "p2"}
    assert len(storage.get_runs(limit=100)) == 2, "only the original backfill's runs"


def test_run_rerun_refuses_a_job_whose_verb_changed(grpc_stubs, storage):
    """ "Retry from" replayed a job run by the job's name. A run of a
    materialize job, retried after a redeploy to `action="delete"`, deleted
    its partition on the first click. The rerun runs the recorded verb or
    nothing."""
    rows = set()
    original = _nightly_repo(storage, rows, None)
    with _serving(original, grpc_stubs) as (pb2, stub):
        run_id = stub.ExecuteJob(
            pb2.ExecuteJobRequest(
                job_name="nightly", partition_key=_single_partition_key(pb2, "p1")
            )
        ).run_id
        record = wait_for_run_terminal(storage, run_id, timeout=15)
        assert record is not None and record.status == "Success"
    assert rows == {"p1"}

    redeployed = _nightly_repo(storage, rows, "delete")
    with _serving(redeployed, grpc_stubs) as (pb2, stub):
        with pytest.raises(grpc.RpcError) as exc:
            stub.RerunRun(pb2.RerunRunRequest(run_id=run_id))
    assert "job 'nightly' now runs 'delete', not 'materialize'" in exc.value.details()
    assert rows == {"p1"}
    assert [r.run_id for r in storage.get_runs(limit=100)] == [run_id]


@pytest.mark.parametrize("pickup", ["execute_backfill", "execute_backfill_queued"])
def test_job_backfill_pickup_refuses_a_job_whose_verb_changed(
    grpc_stubs, storage, pickup
):
    """A job backfill still Requested at a redeploy was picked up by the new
    code, and its children ran the job's new verb while the record, the UI
    and the condition cache read a materialize backfill. The pickup fails the
    backfill instead."""
    rows = {"p1", "p2"}
    original = _nightly_repo(storage, rows, None)
    with _serving(original, grpc_stubs) as (pb2, stub):
        launch = stub.LaunchBackfill(_nightly_backfill(pb2))

    queue = (
        {"run_queue": rs.RunQueueConfig(max_concurrent_runs=2, dequeue_interval="50ms")}
        if pickup == "execute_backfill_queued"
        else {}
    )
    redeployed = _nightly_repo(storage, rows, "delete", **queue)
    message = "job 'nightly' now runs 'delete', not 'materialize'"
    with pytest.raises(ExecutionError, match=re.escape(message)):
        getattr(redeployed, pickup)(launch.backfill_id)

    status = redeployed.get_backfill(launch.backfill_id)
    assert (status.status, status.error, status.run_ids) == (
        "CompletedFailed",
        f"ExecutionError: {message}",
        [],
    )
    assert storage.get_runs(limit=100) == []
    assert rows == {"p1", "p2"}


# ── materialize_missing ──


def test_materialize_missing_backfills_all_when_none_materialized(
    backfill_grpc_channel,
):
    """Nothing materialized yet → the backfill covers the full partition set."""
    channel, pb2, pb2_grpc, _, _ = backfill_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    resp = stub.MaterializeMissing(
        pb2.MaterializeMissingRequest(asset_key="partitioned_asset", max_concurrency=4)
    )
    assert resp.backfill_id != ""
    assert resp.num_partitions == 3  # p1, p2, p3 — all missing


def test_materialize_missing_excludes_already_materialized(backfill_grpc_channel):
    """The backfill skips partitions already materialized in storage."""
    channel, pb2, pb2_grpc, _, storage = backfill_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    # Materialize p1, then wait until storage records it.
    stub.Materialize(
        pb2.MaterializeRequest(
            selection=["partitioned_asset"],
            partition_key=_single_partition_key(pb2, "p1"),
        )
    )
    _wait_for_asset_materialized(storage, "partitioned_asset")
    assert rs.PartitionKey.single("p1") in storage.get_materialized_partitions(
        "partitioned_asset"
    )

    resp = stub.MaterializeMissing(
        pb2.MaterializeMissingRequest(asset_key="partitioned_asset", max_concurrency=4)
    )
    assert resp.backfill_id != ""
    assert resp.num_partitions == 2  # only p2, p3 remain


def test_materialize_missing_unpartitioned_errors(backfill_grpc_channel):
    channel, pb2, pb2_grpc, _, _ = backfill_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    with pytest.raises(grpc.RpcError) as exc_info:
        stub.MaterializeMissing(
            pb2.MaterializeMissingRequest(asset_key="does_not_exist", max_concurrency=4)
        )
    assert exc_info.value.code() == grpc.StatusCode.INTERNAL


# ── launch_backfill: job-aware vs ad-hoc target ──


def test_launch_backfill_for_job_runs_as_job(rerun_grpc_channel):
    """A job-targeted backfill runs each partition with the job's own spec — its
    runs are attributed to the job (job_name set), not ad-hoc materializations."""
    channel, pb2, pb2_grpc, repo, storage = rerun_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    resp = stub.LaunchBackfill(
        pb2.LaunchBackfillRequest(
            job_name="part_job",
            partition_keys=[_single_partition_key(pb2, k) for k in ("p1", "p2", "p3")],
            failure_policy="continue",
            max_concurrency=1,
        )
    )
    assert resp.backfill_id != ""
    assert resp.num_partitions == 3

    # No daemon in this fixture, so execute inline, then check attribution.
    repo.execute_backfill(resp.backfill_id)
    job_runs = [r for r in storage.get_runs(100) if r.job_name == "part_job"]
    assert len(job_runs) == 3
    assert {repr(r.partition_key) for r in job_runs} == {
        repr(rs.PartitionKey.single(k)) for k in ("p1", "p2", "p3")
    }


def test_launch_backfill_without_job_is_ad_hoc(rerun_grpc_channel):
    """A selection-targeted backfill (no job_name) runs ad-hoc materializations —
    its runs carry no job_name."""
    channel, pb2, pb2_grpc, repo, storage = rerun_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    resp = stub.LaunchBackfill(
        pb2.LaunchBackfillRequest(
            selection=["part_asset"],
            partition_keys=[_single_partition_key(pb2, k) for k in ("p1", "p2")],
            failure_policy="continue",
            max_concurrency=1,
        )
    )
    assert resp.num_partitions == 2

    repo.execute_backfill(resp.backfill_id)
    runs = [r for r in storage.get_runs(100) if r.partition_key is not None]
    assert runs, "expected partitioned runs"
    assert all(r.job_name is None for r in runs)


# ── User attribution on manual launches ──


def _user_ref(pb2, subject="sub-42", email="john.doe@example.com", name="John Doe"):
    return pb2.UserRef(subject=subject, email=email, name=name)


def test_materialize_stamps_user_on_run(rerun_grpc_channel):
    channel, pb2, pb2_grpc, _, storage = rerun_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    resp = stub.Materialize(
        pb2.MaterializeRequest(
            selection=["part_asset"],
            partition_key=_single_partition_key(pb2, "p1"),
            user=_user_ref(pb2),
        )
    )
    record = storage.get_run(resp.run_id)
    assert record is not None
    assert record.launched_by.kind == "manual"
    user = record.launched_by.user
    assert user is not None
    assert user.subject == "sub-42"
    assert user.email == "john.doe@example.com"
    assert user.name == "John Doe"
    assert user.display == "John Doe"


def test_materialize_without_user_has_no_attribution(rerun_grpc_channel):
    channel, pb2, pb2_grpc, _, storage = rerun_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    resp = stub.Materialize(
        pb2.MaterializeRequest(
            selection=["part_asset"],
            partition_key=_single_partition_key(pb2, "p1"),
        )
    )
    record = storage.get_run(resp.run_id)
    assert record is not None
    assert record.launched_by.kind == "manual"
    assert record.launched_by.user is None
    assert record.launched_by == rs.LaunchedBy.manual()


def test_execute_job_stamps_user_on_run(rerun_grpc_channel):
    channel, pb2, pb2_grpc, _, storage = rerun_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    resp = stub.ExecuteJob(
        pb2.ExecuteJobRequest(
            job_name="part_job",
            partition_key=_single_partition_key(pb2, "p2"),
            user=_user_ref(pb2, subject="job-user", email="job@example.com", name="Jo"),
        )
    )
    assert resp.success is True
    record = storage.get_run(resp.run_id)
    assert record is not None
    assert record.launched_by.kind == "manual"
    user = record.launched_by.user
    assert user is not None
    assert user.subject == "job-user"
    assert user.display == "Jo"


def test_rerun_run_stamps_the_rerunning_user(rerun_grpc_channel):
    """The rerun's attribution is the user who clicked rerun — not the
    original launcher."""
    channel, pb2, pb2_grpc, _, storage = rerun_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    original = stub.Materialize(
        pb2.MaterializeRequest(
            selection=["part_asset"],
            partition_key=_single_partition_key(pb2, "p3"),
            user=_user_ref(
                pb2, subject="alice", email="alice@example.com", name="Alice"
            ),
        )
    )
    rerun = stub.RerunRun(
        pb2.RerunRunRequest(
            run_id=original.run_id,
            user=_user_ref(pb2, subject="bob", email="bob@example.com", name="Bob"),
        )
    )
    assert rerun.run_id != original.run_id
    orig_record = storage.get_run(original.run_id)
    rerun_record = storage.get_run(rerun.run_id)
    assert orig_record.launched_by.user.subject == "alice"
    assert rerun_record.launched_by.user.subject == "bob"


def test_backfill_status_exposes_launched_by(rerun_grpc_channel):
    """Backfill provenance must be readable back through the Python API,
    not just stored and rendered in the web UI."""
    channel, pb2, pb2_grpc, repo, _ = rerun_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    launch = stub.LaunchBackfill(
        pb2.LaunchBackfillRequest(
            selection=["part_asset"],
            partition_keys=[
                _single_partition_key(pb2, "p1"),
                _single_partition_key(pb2, "p2"),
            ],
            failure_policy="continue",
            max_concurrency=1,
            dry_run=False,
            user=_user_ref(pb2),
        )
    )
    status = repo.get_backfill(launch.backfill_id)
    assert status is not None
    assert status.launched_by.kind == "manual"
    user = status.launched_by.user
    assert user is not None
    assert user.subject == "sub-42"
    assert user.display == "John Doe"


def test_backfill_status_launched_by_without_user(rerun_grpc_channel):
    channel, pb2, pb2_grpc, repo, _ = rerun_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    launch = stub.LaunchBackfill(
        pb2.LaunchBackfillRequest(
            selection=["part_asset"],
            partition_keys=[_single_partition_key(pb2, "p3")],
            failure_policy="continue",
            max_concurrency=1,
            dry_run=False,
        )
    )
    status = repo.get_backfill(launch.backfill_id)
    assert status.launched_by == rs.LaunchedBy.manual()
    assert status.launched_by.user is None


def test_rerun_backfill_stamps_the_rerunning_user(rerun_grpc_channel):
    """A backfill rerun is attributed to the user who reran it, not the
    original launcher."""
    channel, pb2, pb2_grpc, repo, _ = rerun_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    original = stub.LaunchBackfill(
        pb2.LaunchBackfillRequest(
            selection=["part_asset"],
            partition_keys=[_single_partition_key(pb2, "p1")],
            failure_policy="continue",
            max_concurrency=1,
            dry_run=False,
            user=_user_ref(
                pb2, subject="alice", email="alice@example.com", name="Alice"
            ),
        )
    )
    rerun = stub.RerunBackfill(
        pb2.RerunBackfillRequest(
            backfill_id=original.backfill_id,
            dry_run=False,
            user=_user_ref(pb2, subject="bob", email="bob@example.com", name="Bob"),
        )
    )
    assert rerun.backfill_id != original.backfill_id
    assert repo.get_backfill(original.backfill_id).launched_by.user.subject == "alice"
    assert repo.get_backfill(rerun.backfill_id).launched_by.user.subject == "bob"


def test_materialize_missing_stamps_user(rerun_grpc_channel):
    """Materialize-missing stamps the acting user onto the backfill record."""
    channel, pb2, pb2_grpc, repo, _ = rerun_grpc_channel
    stub = pb2_grpc.CodeLocationServiceStub(channel)

    resp = stub.MaterializeMissing(
        pb2.MaterializeMissingRequest(
            asset_key="part_asset",
            max_concurrency=4,
            user=_user_ref(
                pb2, subject="carol", email="carol@example.com", name="Carol"
            ),
        )
    )
    status = repo.get_backfill(resp.backfill_id)
    assert status is not None
    assert status.launched_by.kind == "manual"
    assert status.launched_by.user.subject == "carol"
