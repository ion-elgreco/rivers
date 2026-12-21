# Environment Variables

rivers reads a number of environment variables to configure the daemon, the operator, and the standalone UI binary. Most have sensible defaults.

This page lists user-settable env vars that rivers itself reads. Variables consumed by user code (e.g. `pydantic_settings.BaseSettings`) are out of scope — see [Configuration](../concepts/configuration.md) for that pattern. Operator- and CLI-injected variables (run context, step-pod plumbing) are also omitted — they are managed by rivers itself.

## Deployment

| Variable | Default | Description |
|----------|---------|-------------|
| `RIVERS_DEPLOYMENT` | unset (treated as `dev`) | Either `dev` or `cloud`. `cloud` activates strict checks — most importantly, code-location identity becomes mandatory and rivers panics rather than silently writing under a default identity. Set automatically by `rivers serve` / `execute` / `execute-step`. |
| `RIVERS_CODE_LOCATION_ID` | unset (code location `default`) | The code location that runs, asset state and pool claims are recorded under. The operator sets it on rivers pods to the `spec.identity` of the `CodeLocation`. Outside those pods, set it (or pass `--code-location-id`) when a [CLI](cli.md#storage-flags) command acts on a deployed code location. `rivers dev` and `rivers serve` also use it as the code location's name when `RIVERS_CODE_LOCATION_NAME` is not set. They stop at start when that name or `RIVERS_CODE_LOCATION_NAMESPACE` contains `/`, whitespace or a control character. |
| `RIVERS_CODE_LOCATION_NAMESPACE` | `dev` outside Kubernetes | The namespace in the code location's `namespace/name`, the name other code locations use to refer to it. The operator sets it on rivers pods to the namespace of the `CodeLocation`. Under `RIVERS_DEPLOYMENT=cloud` without it, rivers uses the pod's namespace. |
| `RIVERS_CODE_LOCATION_GRPC_ENDPOINT` | unset | The gRPC endpoint that a serving code location writes to the code location directory, where the UI and other processes find it. The operator sets it on code-location pods to the address of the `CodeLocation`'s Service, `<name>-grpc.<namespace>.svc.cluster.local:<grpcPort>`. Without it, the code location writes `http://<host>:<grpc-port>`, with `127.0.0.1` for a wildcard host. |

## Storage

| Variable | Default | Description |
|----------|---------|-------------|
| `RIVERS_STORAGE_URL` | unset | The storage URL; the scheme selects the backend (see [`Storage.open`](storage.md#storageopenurl)). Read by the [CLI](cli.md#storage-flags) as `--storage-url`, by the operator and by the `rivers-ui` binary. It wins over `RIVERS_SURREAL_ENDPOINT`; a storage flag on the command line wins over it (see [Which store a command opens](cli.md#which-store-a-command-opens)). A PostgreSQL URL holds a password: give it to pods only from a Secret. |
| `RIVERS_STORAGE_URL_SECRET_NAME`, `RIVERS_STORAGE_URL_SECRET_KEY` | unset | The Secret and the key in it that hold `RIVERS_STORAGE_URL`. The operator, and a run pod that uses the Kubernetes step executor, give the pods they start `RIVERS_STORAGE_URL` as a `secretKeyRef` to this Secret, never as a value. Set both or neither, together with a PostgreSQL URL in `RIVERS_STORAGE_URL`. With other settings the operator does not start, and the Kubernetes executor fails each step before it starts a pod: `RIVERS_STORAGE_URL` without them, them without `RIVERS_STORAGE_URL`, or a URL that is not a PostgreSQL URL (a SurrealDB server goes in `RIVERS_SURREAL_ENDPOINT`). |

## Daemon and automation

| Variable | Default | Description |
|----------|---------|-------------|
| `RIVERS_TICK_BATCH_SIZE` | `32` (in-memory storage), `256` (SurrealDB) | Maximum number of automation tick records to accumulate before flushing. The tick writer flushes on a 500 ms timer or when this batch fills. |
| `RIVERS_MAX_CONDITION_EVALS` | `100` | Number of condition evaluations to retain per automation before pruning. Bounds growth of the eval-history table. Falls back to default on parse failure. |

## Concurrency-pool claim loop

Tunes how step workers wait for available slots in a concurrency pool. Durations are parsed with `humantime` (e.g. `"500ms"`, `"30s"`, `"5m"`).

| Variable | Default | Description |
|----------|---------|-------------|
| `RIVERS_CLAIM_POLL_INTERVAL` | `1s` | How often to re-check storage for an available slot. Shorter = faster pickup, more storage load. |
| `RIVERS_CLAIM_POLL_JITTER` | `500ms` | Maximum random jitter added to the poll interval to break up correlated retries. |
| `RIVERS_CLAIM_TIMEOUT` | `600s` (~10 min) | Total time a step waits for a slot before failing with a claim timeout. Time spent waiting on an asset's own pool (behind an exclusive [action](../concepts/actions.md)) does not count. |

## Operator

Read by the `rivers-operator` binary at startup.

| Variable | Default | Description |
|----------|---------|-------------|
| `RIVERS_METRICS_ADDR` | `0.0.0.0:9090` | Bind address for the operator's Prometheus `/metrics` and health endpoints. |
| `RIVERS_CODE_LOCATION_SERVICE_ACCOUNT` | `rivers-code-location` | ServiceAccount the operator stamps onto code-location pods (governs their RBAC). |
| `RIVERS_REGISTRY_ADDR` | `0.0.0.0:50052` | Bind address for the operator's `CodeLocationRegistry` gRPC service. |
| `RIVERS_REGISTRY_TOKEN` | unset | Bearer token clients must present to the registry. Leave unset to disable auth. |
| `RIVERS_WEBHOOK_ADDR` | `0.0.0.0:9443` | Bind address for the mutating-admission webhook (HTTPS). |
| `RIVERS_WEBHOOK_CERT_DIR` | `/etc/webhook-cert` | Directory holding `tls.crt` / `tls.key` (the conventional `kubernetes.io/tls` Secret layout — works with cert-manager out of the box). |
| `RIVERS_WEBHOOK_DISABLED` | unset (`"1"` to disable) | Disables the webhook entirely. Useful for local operator dev where you don't want to set up cert-manager. |

## Kubernetes step pods

Stamped by the executor onto every step pod (read them from asset/task code).

| Variable | Default | Description |
|----------|---------|-------------|
| `RIVERS_STEP_ATTEMPT` | `1` | 1-indexed attempt number of this step pod — increments on each [retry](retries.md). |
| `RIVERS_STEP_RETRY_POLICY` | unset | The step's retry policy as JSON, unset when it has none. With the attempt number it tells the pod whether a failure will be retried, so failure hooks fire only on the last attempt. |

The Armada executor also sets these on its step pods:

| Variable | Default | Description |
|----------|---------|-------------|
| `RIVERS_STEP_POOLS` | unset | `orchestrator` when the pod's pools are already counted, by the run pod or by Armada. The pod then claims none. |
| `RIVERS_STEP_FAILURE_HOOKS` | unset | `orchestrator` when the run pod fires the step's failure hooks (`retries="armada"`). The pod then fires none. |
| `RIVERS_STEP_MEMORY_LIMIT_BYTES` | unset | The container's memory limit as the node enforces it, set with `retries="armada"`. |
| `RIVERS_CONFIG_INLINE` | unset | Text of a `rivers.toml`, used in place of a discovered `rivers.toml`: a pod in a worker cluster cannot mount the home chart's ConfigMap. `RIVERS_CONFIG` and `--config` win over it. |

## Armada

Set by the [Helm chart's `armada` block](../installation/armada.md#connect-the-home-cluster-to-armada) on the operator, which forwards them to code location and run pods. Step pods never get them.

| Variable | Default | Description |
|----------|---------|-------------|
| `RIVERS_ARMADA_URL` | unset | `host:port` of the Armada server's gRPC API. Unset means no Armada. |
| `RIVERS_ARMADA_TLS` | `true` | Use TLS. |
| `RIVERS_ARMADA_CA_FILE` | system roots | PEM bundle that signs the server's certificate. |
| `RIVERS_ARMADA_CA_SECRET_NAME` | unset | Secret holding that bundle. With it set, the operator mounts the Secret at the file's directory in the pods it creates. |
| `RIVERS_ARMADA_LOOKOUT_URL` | unset | Base address of Armada's UI, for links to a job. |
| `RIVERS_ARMADA_RIVERS_URL` | unset | Base address of the rivers UI, for links from a job to its run. |
| `RIVERS_ARMADA_WORKER_SURREAL_ENDPOINT` | unset | SurrealDB address as worker clusters reach it. Required with SurrealDB server storage. |
| `RIVERS_ARMADA_AUTH_TYPE` | `none` | `none`, `kubernetes`, `oidc`, `bearer` or `basic`. |
| `RIVERS_ARMADA_AUTH_SECRET_NAME`, `RIVERS_ARMADA_AUTH_SECRET_KEY` | unset | The Secret and key of the type's secret, so that the operator can hand pods a reference instead of the value. |
| `RIVERS_ARMADA_USERNAME`, `RIVERS_ARMADA_PASSWORD` | unset | For `basic`. |
| `RIVERS_ARMADA_TOKEN` | unset | For `bearer`. |
| `RIVERS_ARMADA_OIDC_TOKEN_URL`, `RIVERS_ARMADA_OIDC_CLIENT_ID`, `RIVERS_ARMADA_OIDC_CLIENT_SECRET`, `RIVERS_ARMADA_OIDC_SCOPES` | unset | For `oidc`; scopes are space-separated. |

## Standalone UI binary

Read by `rivers-ui` (the standalone UI server, distinct from the in-process UI started by `rivers dev`). Both flag and env-var forms are accepted.

| Variable | Default | Description |
|----------|---------|-------------|
| `RIVERS_REGISTRY_URL` | unset | Operator's `CodeLocationRegistry` gRPC URL (e.g. `http://rivers-operator-registry.rivers.svc:50052`). When unset, the UI lists the code locations in the storage's code location directory. |
| `RIVERS_REGISTRY_TOKEN` | unset | Bearer token for the registry. Required when `RIVERS_REGISTRY_URL` is set. Passed via env so it doesn't show up in process listings. |

## Observability

| Variable | Default | Description |
|----------|---------|-------------|
| `OTEL_EXPORTER_OTLP_ENDPOINT` | unset | OTLP/gRPC endpoint. When set, rivers installs an OpenTelemetry tracing layer that exports to it. `https://` endpoints use TLS and verify the server against the system roots plus bundled Mozilla roots. Leave unset to disable OTel export entirely. |
| `OTEL_EXPORTER_OTLP_HEADERS` | unset | Headers sent with every export, as comma-separated `key=value` pairs. This is where API keys and bearer tokens go, e.g. `authorization=Bearer <token>` or `x-honeycomb-team=<key>`. |
| `OTEL_EXPORTER_OTLP_CERTIFICATE` | unset | Path to a PEM file holding the CA that signs the collector's certificate. Replaces the system and bundled roots. Requires an `https://` endpoint. |
| `OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE` / `OTEL_EXPORTER_OTLP_CLIENT_KEY` | unset | Paths to a PEM client certificate and private key for mutual TLS. Set both or neither. Requires an `https://` endpoint. |
| `OTEL_EXPORTER_OTLP_TIMEOUT` | `10000` | Export timeout in milliseconds. |
| `OTEL_EXPORTER_OTLP_TRACES_*` | unset | Traces-specific form of each variable above (`..._TRACES_ENDPOINT`, `..._TRACES_HEADERS`, ...). Takes precedence over the generic one. An empty `..._TRACES_ENDPOINT`, `..._TRACES_HEADERS` or certificate variable counts as unset. |
| `OTEL_SERVICE_NAME` | `rivers` | `service.name` on exported spans. A `service.name` entry in `OTEL_RESOURCE_ATTRIBUTES` also sets it. Set one or the other, not both. |
| `OTEL_RESOURCE_ATTRIBUTES` | unset | Extra resource attributes on exported spans, as comma-separated `key=value` pairs. |
| `RUST_LOG` | `info` | Standard `tracing-subscriber` env filter. Honoured by the operator and the UI binary. |

If the exporter cannot be built (for example an unreadable certificate file, or a certificate variable with an `http://` endpoint), rivers logs one error at startup naming the variable and runs with export disabled. Spans are sent in batches; when the process exits normally, rivers sends the spans still queued and waits at most five seconds for the collector. On Kubernetes the [Helm chart](../installation/kubernetes.md#opentelemetry-export) sets the endpoint and headers on every pod for you. The operator reads the endpoint from `RIVERS_OTEL_ENDPOINT`, not from `OTEL_EXPORTER_OTLP_ENDPOINT`.
