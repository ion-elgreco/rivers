"""Integration tests for the Armada executor against a real Armada.

Armada runs next to the k3d cluster and uses it as its one worker cluster, so
the same cluster holds the rivers installation and the step pods.

    RIVERS_K8S_ARCH=amd64 RIVERS_K8S_ARMADA=1 just k8s-up
    just k8s-test-armada

Armada publishes amd64 images only. Skipped unless RIVERS_K8S_ARMADA=1.
"""

import os
import time

import pytest
from kr8s import NotFoundError
from kr8s.objects import Pod, Service

from .conftest import KUBECTL_CONTEXT, cluster_gate, free_port, kube_api
from .test_codelocation_integration import CodeLocation
from .test_k8s_integration import (
    GRPC_PORT,
    NAMESPACE,
    TERMINAL_PHASES,
    GrpcChannel,
    _cluster_reachable,
    _delete_runs_and_workers,
    _dump_debug_info,
    _query_run_events,
    _run_status,
    _wait_for_phase,
    _wait_for_run_cr,
)

ARMADA_ENABLED = os.environ.get("RIVERS_K8S_ARMADA") == "1"
CODE_LOCATION = "armada-test-pipeline"
QUEUE = os.environ.get("RIVERS_ARMADA_TEST_QUEUE", "rivers-test")
STEP_PODS = "rivers.io/component=step-worker"

pytestmark = [
    pytest.mark.skipif(not ARMADA_ENABLED, reason="RIVERS_K8S_ARMADA is not 1"),
    # Each step waits for Armada's scheduling round and a pod start.
    pytest.mark.timeout(900),
]
if ARMADA_ENABLED:
    pytestmark.append(
        cluster_gate(
            _cluster_reachable(),
            f"k3d cluster '{KUBECTL_CONTEXT}' not reachable or namespace '{NAMESPACE}' missing",
        )
    )


class ArmadaChannel(GrpcChannel):
    """gRPC channel to the code location whose steps run on Armada."""

    def __init__(self, grpc_stubs):
        self._pb2, self._pb2_grpc = grpc_stubs
        svc = Service.get(f"{CODE_LOCATION}-grpc", namespace=NAMESPACE, api=kube_api())
        self._pf_ctx = svc.portforward(remote_port=GRPC_PORT, local_port=free_port())
        self._channel = None


@pytest.fixture(scope="module", autouse=True)
def code_location_ready():
    """`just k8s-wait` waits for the baseline code location only."""
    deadline = time.monotonic() + 300
    phase = None
    while time.monotonic() < deadline:
        try:
            location = CodeLocation.get(
                CODE_LOCATION, namespace=NAMESPACE, api=kube_api()
            )
            phase = (location.raw.get("status") or {}).get("phase")
        except NotFoundError:
            phase = None
        if phase == "Ready":
            return
        time.sleep(5)
    pytest.fail(f"CodeLocation {CODE_LOCATION} never reached Ready (phase={phase})")


def _events(run_id: str) -> list[dict]:
    return _query_run_events(
        run_id, fields="event_type, asset_key, metadata, timestamp"
    )


def _metadata(event: dict) -> dict:
    return {k: v for k, v in (event.get("metadata") or [])}


def _wait_for_events(run_id: str, predicate, timeout: int = 90) -> list[dict]:
    deadline = time.monotonic() + timeout
    events: list[dict] = []
    while time.monotonic() < deadline:
        events = _events(run_id)
        if predicate(events):
            return events
        time.sleep(3)
    return events


def _of_type(events: list[dict], event_type: str) -> list[dict]:
    return [e for e in events if e["event_type"] == event_type]


def _step_pods() -> list[Pod]:
    return list(Pod.list(namespace=NAMESPACE, label_selector=STEP_PODS, api=kube_api()))


class TestArmadaExecutor:
    def setup_method(self):
        _delete_runs_and_workers()

    def teardown_method(self):
        _delete_runs_and_workers()

    def _launch(self, ch, job_name: str) -> tuple[str, str]:
        resp = ch.stub.ExecuteJob(ch.pb2.ExecuteJobRequest(job_name=job_name))
        assert resp.run_id
        run_name = _wait_for_run_cr(timeout=30)
        assert run_name, "No Run CR appeared after ExecuteJob call"
        return resp.run_id, run_name

    def _run_to_phase(self, grpc_stubs, job_name: str, want: str) -> str:
        with ArmadaChannel(grpc_stubs) as ch:
            run_id, run_name = self._launch(ch, job_name)
            phase = _wait_for_phase(run_name, TERMINAL_PHASES, timeout=600)
            if phase != want:
                pytest.fail(
                    f"Run '{run_name}' ended with phase '{phase}' (expected {want})\n"
                    f"{_dump_debug_info(run_name)}"
                )
            return run_id

    def test_steps_run_as_armada_jobs(self, grpc_stubs):
        """Each step is submitted to the queue, recorded as queued with its
        Armada job, and run by a pod Armada created."""
        run_id = self._run_to_phase(grpc_stubs, "armada_step_job", "Succeeded")

        events = _wait_for_events(
            run_id, lambda evs: len(_of_type(evs, "StepSuccess")) >= 2
        )
        assert {e["asset_key"] for e in _of_type(events, "StepSuccess")} == {
            "armada_source",
            "armada_report",
        }
        queued = _of_type(events, "StepQueued")
        assert {e["asset_key"] for e in queued} == {"armada_source", "armada_report"}
        for event in queued:
            metadata = _metadata(event)
            assert metadata["rivers/armada_queue"] == QUEUE
            assert metadata["rivers/armada_job_id"]
        assert not _of_type(events, "StepFailure")

    def test_a_failing_step_is_retried_by_rivers(self, grpc_stubs):
        """In the default "hybrid" mode a failure of the step's own code is
        retried by rivers, each attempt as a new Armada job."""
        run_id = self._run_to_phase(grpc_stubs, "armada_retry_exhausted_job", "Failed")

        events = _wait_for_events(
            run_id, lambda evs: len(_of_type(evs, "StepFailure")) >= 2
        )
        assert len(_of_type(events, "StepFailure")) == 2, events
        assert len(_of_type(events, "StepRetry")) == 1, events
        job_ids = {
            _metadata(e)["rivers/armada_job_id"] for e in _of_type(events, "StepQueued")
        }
        assert len(job_ids) == 2, events
        assert not _of_type(events, "StepSuccess")

    def test_cancelling_a_run_stops_its_armada_job(self, grpc_stubs):
        """Cancelling the run cancels the job in Armada, which removes the
        step pod: nothing keeps running under a run that is over."""
        with ArmadaChannel(grpc_stubs) as ch:
            run_id, run_name = self._launch(ch, "armada_slow_job")
            started = _wait_for_events(
                run_id, lambda evs: bool(_of_type(evs, "StepStart")), timeout=300
            )
            assert _of_type(started, "StepStart"), (
                f"the step never started\n{_dump_debug_info(run_name)}"
            )
            assert _step_pods()

            assert ch.stub.CancelRun(ch.pb2.CancelRunRequest(run_id=run_id)).success
            phase = _wait_for_phase(run_name, TERMINAL_PHASES, timeout=120)
            assert phase == "Cancelled", (
                f"Expected Cancelled but got '{phase}'\n{_dump_debug_info(run_name)}"
            )

            deadline = time.monotonic() + 120
            leftover = _step_pods()
            while leftover and time.monotonic() < deadline:
                time.sleep(3)
                leftover = [
                    pod
                    for pod in _step_pods()
                    if pod.status.phase in ("Pending", "Running")
                ]
            assert not leftover, [pod.name for pod in leftover]
            assert _run_status(run_name).get("phase") == "Cancelled"

    def test_a_pool_counted_by_armada_runs_one_step_at_a_time(self, grpc_stubs):
        """Two independent steps each ask for the one unit of a floating
        resource. Armada keeps the second queued until the first is done."""
        run_id = self._run_to_phase(grpc_stubs, "armada_pool_job", "Succeeded")

        events = _wait_for_events(
            run_id, lambda evs: len(_of_type(evs, "StepSuccess")) >= 2
        )
        windows = []
        for asset in ("armada_pooled_a", "armada_pooled_b"):
            start = min(
                e["timestamp"]
                for e in _of_type(events, "StepStart")
                if e["asset_key"] == asset
            )
            end = max(
                e["timestamp"]
                for e in _of_type(events, "StepSuccess")
                if e["asset_key"] == asset
            )
            windows.append((start, end))
        (first_start, first_end), (second_start, second_end) = sorted(windows)
        assert second_start >= first_end, (
            f"the steps overlapped: {windows}; Armada did not count the pool"
        )
        # Counted by Armada, so nothing was claimed in rivers.
        assert not _of_type(events, "StepSlotClaimed")
