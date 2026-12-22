# Armada

[Armada](https://armadaproject.io) schedules batch jobs across many Kubernetes clusters, with queues, fair share and preemption. With `Executor.armada(...)`, rivers submits each step of a run as an Armada job instead of creating a pod itself.

- The rivers installation stays in one cluster, the **home cluster**: operator, UI, storage, code location pods and run pods. See [Kubernetes](kubernetes.md).
- Step pods run in whichever **worker cluster** Armada picks. A step pod runs `rivers execute-step` and writes its events and outputs straight to rivers storage, as on the Kubernetes executor.
- The run pod submits the jobs, follows their events, retries steps, and cancels what is left when the run ends.

Only steps go to Armada. Runs are still launched by the rivers operator, and [action](../concepts/actions.md#where-actions-run) steps still execute in the run pod.

## Before you begin

- Armada **v0.22.5 or later**. Rivers reads the `retryable` flag on job failure events, which older servers do not send.
- An Armada queue for rivers jobs, and permission for rivers' identity to submit to it, watch it and cancel in it.
- A network route from every worker cluster to rivers storage. Step pods connect to it directly.
- Code baked into the worker image. [Git-sourced code locations](git-code-locations.md) are not supported: their checkout lives on a volume in the home cluster, and a step fails with that message before anything is submitted.

## Connect the home cluster to Armada

Set the `armada` block of the home chart. Nothing about the connection goes into pipeline code.

```yaml
armada:
  url: armada.example.com:443
  lookoutUrl: https://lookout.example.com   # optional: steps link to their job in Armada's UI
  riversUrl: https://rivers.example.com     # optional: Armada jobs link back to their run
  workerSurrealEndpoint: wss://surreal.example.com   # required with SurrealDB storage
  auth:
    type: kubernetes
```

The operator forwards the connection to the code location pods and run pods it creates. Step pods never receive it.

| Value | Default | Description |
|---|---|---|
| `armada.url` | `""` | `host:port` of the Armada server's gRPC API. Empty leaves Armada out. |
| `armada.tls` | `true` | Use TLS, verified against the system roots. |
| `armada.ca.existingSecret`, `.secretKey` | `""`, `ca.crt` | Secret with the PEM bundle that signs the Armada server's certificate, when that is not a system root. Mounted into the operator, code location pods and run pods. |
| `armada.lookoutUrl` | `""` | Base address of Armada's UI. When set, each queued step carries a link to `<lookoutUrl>/jobs/<job id>`. |
| `armada.riversUrl` | `""` | Base address of the rivers UI. When set, each Armada job carries a link to its run. |
| `armada.workerSurrealEndpoint` | `""` | Address of SurrealDB as worker clusters reach it. Required with SurrealDB storage; see [Storage from a worker cluster](#storage-from-a-worker-cluster). |
| `armada.auth.type` | `none` | `none`, `kubernetes`, `oidc`, `bearer` or `basic`. |
| `armada.auth.existingSecret` | `""` | Secret in the rivers namespace with the one secret of the type: the client secret (`oidc`), the token (`bearer`) or the password (`basic`). |
| `armada.auth.secretKey` | `secret` | Key of that value in the Secret. |
| `armada.auth.username` | `""` | User name, for `basic`. |
| `armada.auth.oidc.tokenUrl`, `.clientId`, `.scopes` | | Token endpoint, client id and scopes of the client-credentials grant, for `oidc`. |

### Authentication

| Type | What rivers sends | When to use |
|---|---|---|
| `kubernetes` | The pod's own service account token. Armada asks the home cluster to review it. | Recommended: nothing to store or rotate. Armada's `kubernetesAuth` must be enabled and must trust the home cluster. The chart binds `system:auth-delegator` to the operator's and the run pods' service accounts, which the review needs. |
| `oidc` | A token from a client-credentials grant, renewed before it expires. | An identity provider that Armada already trusts. |
| `bearer` | A fixed token from the Secret. | A static token. |
| `basic` | User name and password. | Test installations. |
| `none` | Nothing. | A local Armada without authentication. |

The secret reaches pods by reference (`secretKeyRef`), never as a value in a pod spec.

!!! note "Not verified against a live Armada"
    `kubernetes` authentication builds the header Armada's server documents, but has not been tested against a running Armada yet.

## Prepare each worker cluster

Armada copies nothing between clusters, and a step pod's spec names a service account and a storage Secret that Kubernetes looks up where the pod is created. Install the `rivers-armada-worker` chart in every worker cluster; it creates those two and nothing else.

=== "SurrealDB"

    ```bash
    helm install rivers-worker oci://ghcr.io/ion-elgreco/charts/rivers-armada-worker \
      --namespace rivers --create-namespace \
      --set storage.surrealdb.username=rivers \
      --set storage.surrealdb.password="$(kubectl --context home -n rivers get secret rivers-surrealdb-auth -o jsonpath='{.data.password}' | base64 -d)"
    ```

=== "PostgreSQL"

    ```bash
    helm install rivers-worker oci://ghcr.io/ion-elgreco/charts/rivers-armada-worker \
      --namespace rivers --create-namespace \
      --set storage.postgresql.secretName=rivers-postgresql \
      --set storage.postgresql.url='postgres://rivers:...@db.example.com:5432/rivers'
    ```

| Value | Default | Must match |
|---|---|---|
| `namespace` | `rivers` | `Executor.armada(namespace=...)`; by default the home cluster's rivers namespace. |
| `serviceAccount.name` | `rivers-executor` | The home chart's `executor.serviceAccountName`, or `Executor.armada(service_account=...)`. |
| `storage.surrealdb.secretName`, `.secretKeys` | `rivers-surrealdb-auth`, `username` / `password` | The home chart's `surrealdb.auth.existingSecret` and `surrealdb.auth.secretKeys`. |
| `storage.postgresql.secretName`, `.secretKey` | `""`, `url` | The home chart's `postgresql.existingSecret` and `postgresql.secretKey`. |
| `storage.*.existingSecret` | `""` | Set when the Secret is managed outside the chart, which then creates none. |

The service account gets no role: a step pod calls no Kubernetes API.

Still yours to provide in each worker cluster:

- any Secret or ConfigMap that a CodeLocation's `spec.env` refers to by name;
- image pull secrets for the worker image.

### Storage from a worker cluster

- **PostgreSQL.** Step pods read the whole storage URL from the Secret, and each cluster has its own copy. A worker cluster can therefore use another host name for the same database.
- **SurrealDB.** Only the user name and password come from the Secret. The address is a plain value that the run pod writes into each step pod, and the home cluster's address is usually an in-cluster name. Set `armada.workerSurrealEndpoint` to the address as worker clusters reach it; the home chart refuses to render without it. The SurrealDB bundled with the home chart works only if you also expose it at such an address.

### `rivers.toml`

The home chart's [`riversToml`](kubernetes.md#riverstoml-from-the-chart) is a ConfigMap in the home cluster, which a step pod elsewhere cannot mount. The run pod passes the file's text to each step pod in `RIVERS_CONFIG_INLINE` instead. Like everything in a pod spec, it is stored by Armada and visible in its UI, so it must hold no secrets.

Armada rejects a pod spec above `maxPodSpecSizeBytes` (65,535 bytes by default). Rivers checks the size before it submits and fails the step with the size when it is over.

## Use the executor

```python
repo = rs.CodeRepository(
    assets=[...],
    default_executor=rs.Executor.armada(
        "team-data",
        worker_image="registry.example.com/pipelines:1.4.0",
    ),
)
```

See [`Executor.armada()`](../api-reference/executors.md#executorarmada) for every parameter, [Concurrency](../concepts/concurrency.md#executorarmadaqueue) for how pools and priority work there, and [Retries](../concepts/retries.md#retries-on-armada) for who retries what.

## What you see

- A run is one Armada **job set**, named after the run id. Each step attempt is one job in it.
- A step that waits in Armada has a `StepQueued` event with the job's id, its queue and, when `armada.lookoutUrl` is set, a link to the job.
- Cancelling a run, a run timing out, and deleting a `Run` all cancel its job set, in every queue it used. A step pod that starts after its run was cancelled does nothing and exits.
- If the run pod restarts, it resubmits its attempts under the same names (the job's `client_id`), so that Armada returns the jobs that already exist instead of starting new ones, and replays their events. Whether Armada also does this for a job that has already finished has not been verified; a step that already recorded its success is not resubmitted either way.

## Recommended queue retry policy

With the default `retries="hybrid"`, let Armada retry only what never reached your code, and leave the rest to the step's `RetryPolicy`:

```yaml
apiVersion: armadaproject.io/v1beta1
kind: RetryPolicy
name: rivers-infrastructure
retryLimit: 2
defaultAction: Fail
rules:
  - action: Retry
    onCategory: internal
    onSubcategory: lease-expired
```

The budgets multiply: at worst a step starts (rivers retries + 1) × (Armada `retryLimit` + 1) pods, so keep Armada's limit small.
