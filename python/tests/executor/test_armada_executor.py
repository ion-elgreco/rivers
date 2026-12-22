"""``Executor.armada(...)``: the factory, and what it refuses before it
submits anything. Running steps on Armada needs an Armada and is covered by
the Kubernetes integration suite."""

import json
import os
import subprocess
import sys
import textwrap

import obstore.store
import pytest

import rivers as rs


def test_factory_defaults():
    executor = rs.Executor.armada("team-data")

    assert isinstance(executor, rs.Executor.Armada)
    assert executor.queue == "team-data"
    assert executor.worker_image is None
    assert executor.namespace is None
    assert executor.service_account == "rivers-executor"
    assert executor.priority_class is None
    assert executor.priority_base == 1000
    assert executor.retries == "hybrid"
    assert repr(executor) == "Executor.Armada(queue='team-data', retries='hybrid')"


def test_factory_takes_everything_but_the_queue_by_keyword():
    executor = rs.Executor.armada(
        "team-data",
        worker_image="registry/pipelines:1",
        namespace="rivers",
        service_account="steps",
        worker_cpu="2",
        worker_memory="4Gi",
        priority_class="rivers-default",
        priority_base=500,
        retries="armada",
    )

    assert executor.worker_image == "registry/pipelines:1"
    assert executor.namespace == "rivers"
    assert executor.service_account == "steps"
    assert (executor.worker_cpu, executor.worker_memory) == ("2", "4Gi")
    assert executor.priority_class == "rivers-default"
    assert executor.priority_base == 500
    assert executor.retries == "armada"

    with pytest.raises(TypeError):
        rs.Executor.armada("team-data", "registry/pipelines:1")


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        pytest.param({"queue": ""}, "name of an Armada queue", id="no-queue"),
        pytest.param(
            {"queue": "q", "retries": "sometimes"},
            "unknown retries mode 'sometimes'",
            id="unknown-retry-mode",
        ),
        pytest.param(
            {"queue": "q", "priority_base": -1},
            "priority_base cannot be negative",
            id="negative-priority-base",
        ),
    ],
)
def test_factory_refuses(kwargs, message):
    with pytest.raises(rs.exceptions.ConfigurationError, match=message):
        rs.Executor.armada(**kwargs)


def test_metadata_cannot_select_the_armada_executor():
    """Like Kubernetes, Armada is chosen on the job or the repository, where
    its queue and image are given; asset metadata names only executors that
    need no settings."""

    @rs.Asset(metadata={"rivers/executor": "armada"})
    def step() -> int:
        return 1

    repo = rs.CodeRepository(assets=[step])
    with pytest.raises(rs.exceptions.ConfigurationError, match="Unknown executor"):
        repo.materialize()


def test_steps_fail_with_the_missing_setting_when_no_armada_is_configured(
    monkeypatch, tmp_path
):
    """The Armada address is an installation setting, not an executor
    parameter. Without it the step fails before anything is submitted, and
    the error names the setting."""
    monkeypatch.delenv("RIVERS_ARMADA_URL", raising=False)
    store = obstore.store.LocalStore(str(tmp_path), mkdir=True)

    @rs.Asset(io_handler=rs.PickleIOHandler(store=store))
    def armada_step() -> int:
        return 1

    repo = rs.CodeRepository(
        assets=[armada_step],
        default_executor=rs.Executor.armada("team-data", worker_image="img:latest"),
    )
    result = repo.materialize(raise_on_error=False)

    assert not result.success
    [(name, error)] = result.failed_assets
    assert name == "armada_step"
    assert "RIVERS_ARMADA_URL" in str(error)


# --- pools ---------------------------------------------------------------


def test_armada_resource_needs_a_name():
    resource = rs.ArmadaResource("rivers-warehouse")
    assert resource.name == "rivers-warehouse"
    assert resource == rs.ArmadaResource("rivers-warehouse")
    assert repr(resource) == "ArmadaResource('rivers-warehouse')"
    with pytest.raises(rs.exceptions.ConfigurationError, match="floating resource"):
        rs.ArmadaResource("")


def _pooled_assets():
    @rs.Asset(pool="warehouse", pool_slots=2, io_handler=rs.InMemoryIOHandler())
    def heavy_query() -> int:
        return 1

    @rs.Asset(pool="db", io_handler=rs.InMemoryIOHandler())
    def small_query() -> int:
        return 1

    return heavy_query, small_query


_POOL_LIMITS = {"db": 4, "warehouse": rs.ArmadaResource("rivers-warehouse")}


def test_a_pool_counted_by_armada_has_no_slots_in_rivers():
    """Nothing in rivers may claim a pool that Armada counts, so it gets no
    row; the pool rivers counts keeps its cap."""
    from rivers.testing import memory_storage

    storage = memory_storage()
    repo = rs.CodeRepository(
        assets=list(_pooled_assets()),
        default_executor=rs.Executor.armada("team-data", worker_image="img:1"),
        pool_limits=_POOL_LIMITS,
    )
    repo.resolve(storage=storage)

    limits = {limit.pool_key: limit.slot_limit for limit in storage.get_pool_limits()}
    assert limits == {"db": 4}


@pytest.mark.parametrize(
    ("default_executor", "message"),
    [
        pytest.param(None, "the repository's default executor", id="implicit-default"),
        pytest.param(
            rs.Executor.in_process(),
            "the repository's default executor runs it with Executor.InProcess",
            id="in-process-default",
        ),
        pytest.param(
            rs.Executor.kubernetes("img:1"),
            "the repository's default executor",
            id="kubernetes-default",
        ),
    ],
)
def test_a_pool_counted_by_armada_needs_the_armada_executor(default_executor, message):
    from rivers.testing import memory_storage

    repo = rs.CodeRepository(
        assets=list(_pooled_assets()),
        default_executor=default_executor,
        pool_limits=_POOL_LIMITS,
    )
    with pytest.raises(rs.exceptions.ConfigurationError) as raised:
        repo.resolve(storage=memory_storage())

    error = str(raised.value)
    assert "'heavy_query' claims pool 'warehouse'" in error
    assert "rivers-warehouse" in error
    assert message in error


def test_a_job_on_another_executor_cannot_claim_a_pool_counted_by_armada():
    from rivers.testing import memory_storage

    heavy_query, small_query = _pooled_assets()
    repo = rs.CodeRepository(
        assets=[heavy_query, small_query],
        jobs=[
            rs.Job("local", [heavy_query], executor=rs.Executor.in_process()),
            # Only claims the pool that rivers counts: fine anywhere.
            rs.Job("small", [small_query], executor=rs.Executor.in_process()),
        ],
        default_executor=rs.Executor.armada("team-data", worker_image="img:1"),
        pool_limits=_POOL_LIMITS,
    )
    with pytest.raises(
        rs.exceptions.ConfigurationError, match="job 'local' runs it with"
    ):
        repo.resolve(storage=memory_storage())


def test_metadata_cannot_move_a_step_off_armada_with_its_pool():
    from rivers.testing import memory_storage

    @rs.Asset(
        pool="warehouse",
        metadata={"rivers/executor": "in_process"},
        io_handler=rs.InMemoryIOHandler(),
    )
    def heavy_query() -> int:
        return 1

    repo = rs.CodeRepository(
        assets=[heavy_query],
        default_executor=rs.Executor.armada("team-data", worker_image="img:1"),
        pool_limits=_POOL_LIMITS,
    )
    with pytest.raises(
        rs.exceptions.ConfigurationError,
        match="its metadata selects the 'in_process' executor",
    ):
        repo.resolve(storage=memory_storage())


@pytest.mark.parametrize(
    ("step_pools", "claims"),
    [
        pytest.param(None, True, id="pod-claims-its-own-slots"),
        pytest.param("orchestrator", False, id="run-pod-already-counted-them"),
    ],
)
def test_a_step_pod_leaves_pools_alone_when_its_run_pod_counts_them(
    step_pools, claims, tmp_path
):
    """On Armada a step pod must not wait for a slot: it would hold a node
    while it does. The run pod claims before it submits (or Armada counts),
    and tells the pod so. Subprocess because the step-pod flags are read once
    per process."""
    script = textwrap.dedent(
        """
        import json
        import os

        import obstore.store

        import rivers as rs
        from rivers.testing import memory_storage

        store = obstore.store.LocalStore(os.environ["TEST_STORE_DIR"], mkdir=True)

        @rs.Asset(pool="db", io_handler=rs.PickleIOHandler(store=store))
        def small_query() -> int:
            return 1

        storage = memory_storage()
        repo = rs.CodeRepository(assets=[small_query], pool_limits={"db": 1})
        repo.resolve(storage=storage)
        result = repo.materialize(selection=["small_query"])
        events = storage.get_events_for_run(result.run_id)
        print(
            json.dumps(
                {
                    "success": result.success,
                    "claimed": any(
                        "StepSlotClaimed" in str(e.event_type) for e in events
                    ),
                }
            )
        )
        """
    )
    env = dict(os.environ, RIVERS_STEP_POD="1", TEST_STORE_DIR=str(tmp_path))
    env.pop("RIVERS_STEP_POOLS", None)
    if step_pools is not None:
        env["RIVERS_STEP_POOLS"] = step_pools
    proc = subprocess.run(
        [sys.executable, "-c", script],
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )

    assert proc.returncode == 0, f"stdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
    assert json.loads(proc.stdout.splitlines()[-1]) == {
        "success": True,
        "claimed": claims,
    }


def test_pools_commands_say_which_pools_armada_manages(tmp_path, monkeypatch):
    """A pool that Armada counts has no slots in rivers. The CLI still lists
    it, says who manages it, and refuses to give it a rivers limit."""
    from typer.testing import CliRunner

    from rivers._core.storage import Storage
    from rivers.cli import app

    path = str(tmp_path / "storage")
    storage = Storage.embedded(path)
    repo = rs.CodeRepository(
        assets=list(_pooled_assets()),
        default_executor=rs.Executor.armada("team-data", worker_image="img:1"),
        pool_limits=_POOL_LIMITS,
    )
    repo.resolve(storage=storage)
    assert storage.get_armada_pools() == {"warehouse": "rivers-warehouse"}
    # One open store per file: on Windows a second open fails on its lock.
    monkeypatch.setattr(
        "rivers.cli.pools.Storage",
        type("OpenStore", (), {"embedded": staticmethod(lambda _path: storage)}),
    )

    runner = CliRunner()
    listed = runner.invoke(app, ["pools", "list", "--storage-path", path])
    assert listed.exit_code == 0, listed.output
    assert "db" in listed.output
    assert (
        "warehouse                managed by Armada (floating resource rivers-warehouse)"
        in listed.output
    )

    info = runner.invoke(app, ["pools", "info", "warehouse", "--storage-path", path])
    assert info.exit_code == 0, info.output
    assert "Armada (floating resource rivers-warehouse)" in info.output

    changed = runner.invoke(
        app, ["pools", "set", "warehouse", "8", "--storage-path", path]
    )
    assert changed.exit_code == 1
    assert "managed by Armada" in changed.output


def test_a_repository_without_armada_pools_lists_none():
    from rivers.testing import memory_storage

    storage = memory_storage()
    assert storage.get_armada_pools() == {}
    repo = rs.CodeRepository(assets=list(_pooled_assets()), pool_limits={"db": 4})
    repo.resolve(storage=storage)
    assert storage.get_armada_pools() == {}
