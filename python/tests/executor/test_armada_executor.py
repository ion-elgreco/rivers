"""``Executor.armada(...)``: the factory, and what it refuses before it
submits anything. Running steps on Armada needs an Armada and is covered by
the Kubernetes integration suite."""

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
