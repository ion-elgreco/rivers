"""Jobs whose steps run as Armada jobs.

Deployed as the `armada-test-pipeline` code location when the k3d cluster is
brought up with RIVERS_K8S_ARMADA=1 (see dev/k3d/armada/up.sh); exercised by
python/tests/integration/kubernetes/test_armada.py.
"""

import os
import time

import obstore.store
from rivers import (
    ArmadaResource,
    Asset,
    CodeRepository,
    Executor,
    Job,
    Output,
    PickleIOHandler,
    RetryPolicy,
    RunBackendConfig,
    RunQueueConfig,
)

QUEUE = os.environ.get("RIVERS_ARMADA_TEST_QUEUE", "rivers-test")
# The floating resource up.sh configures in Armada's scheduler, one unit.
FLOATING_RESOURCE = os.environ.get("RIVERS_ARMADA_TEST_RESOURCE", "rivers-armada-test")

s3_store = obstore.store.S3Store(
    os.environ.get("RIVERS_S3_BUCKET", "rivers-io"),
    endpoint_url=os.environ.get("RIVERS_S3_ENDPOINT", "http://rustfs.rivers.svc:9000"),
    access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", "rivers"),
    secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "riverstest"),
    region="us-east-1",
    skip_signature=False,
    virtual_hosted_style_request=False,
    client_options={"allow_http": "true"},
)
s3_io = PickleIOHandler(store=s3_store, prefix="armada-test")


@Asset(io_handler=s3_io)
def armada_source():
    return Output(value={"rows": 3})


@Asset(io_handler=s3_io)
def armada_report(armada_source: dict):
    return Output(value={"rows": armada_source["rows"], "reported": True})


armada_step_job = Job(name="armada_step_job", assets=[armada_source, armada_report])


@Asset(io_handler=s3_io, retry=RetryPolicy(max_retries=1))
def armada_always_fails():
    raise RuntimeError("intentional failure, retried until the budget runs out")


armada_retry_exhausted_job = Job(
    name="armada_retry_exhausted_job", assets=[armada_always_fails]
)


@Asset(io_handler=s3_io)
def armada_slow():
    time.sleep(300)
    return Output(value={"done": True})


armada_slow_job = Job(name="armada_slow_job", assets=[armada_slow])


# Two steps with no dependency between them, each asking Armada for the one
# unit of the resource: Armada may not run them at the same time.
@Asset(io_handler=s3_io, pool="warehouse")
def armada_pooled_a():
    time.sleep(15)
    return Output(value={"done": "a"})


@Asset(io_handler=s3_io, pool="warehouse")
def armada_pooled_b():
    time.sleep(15)
    return Output(value={"done": "b"})


armada_pool_job = Job(name="armada_pool_job", assets=[armada_pooled_a, armada_pooled_b])


repo = CodeRepository(
    assets=[
        armada_source,
        armada_report,
        armada_always_fails,
        armada_slow,
        armada_pooled_a,
        armada_pooled_b,
    ],
    jobs=[
        armada_step_job,
        armada_retry_exhausted_job,
        armada_slow_job,
        armada_pool_job,
    ],
    default_executor=Executor.armada(
        QUEUE,
        worker_cpu="250m",
        worker_memory="256Mi",
    ),
    pool_limits={"warehouse": ArmadaResource(FLOATING_RESOURCE)},
    run_queue=RunQueueConfig(max_concurrent_runs=3),
    run_backend=RunBackendConfig.kubernetes(
        run_cpu="250m",
        run_memory="256Mi",
        worker_cpu="250m",
        worker_memory="256Mi",
    ),
)
