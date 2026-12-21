set shell := ["bash", "-uc"]

# Cargo profile for `just develop` / `just test-rust`. Defaults to `dev`
# for fast local iteration; CI sets PROFILE=ci which selects [profile.ci]
# (incremental off so sccache works, deps at opt-level=3).

profile := env_var_or_default("PROFILE", "dev")

# Cargo's `dev` profile outputs to `target/<triple>/debug/`; every other
# profile (release, ci, ...) outputs to `target/<triple>/<profile>/`.

profile_dir := if profile == "dev" { "debug" } else { profile }
# The pod-side binary the k8s tests run (python/tests/k8s), built by `_runtime-bin`.
runtime_bin := justfile_directory() + "/target/" + profile_dir + "/rivers-runtime"

# pytest-xdist: one worker per CPU. `xdist_group` keeps a group's tests on one worker;
# the test recipes run `serial` tests alone afterwards. A crashed worker ends the run:
# after a restart, loadgroup hands out the dead worker's finished tests again and waits forever.
xdist := "-n logical --dist loadgroup --max-worker-restart=0"

# Pinned zig for the maturin/zigbuild builds — zig releases change bundled-clang
# behavior. Keep in sync with the pipx install in .github/actions/setup-env
# and the maturin install in .github/workflows/python_build.yaml.

ziglang_version := "0.16.0"

_default:
    just --list

# Sync venv with all deps (without building rivers native extension)
venv:
    uv sync --no-install-workspace --all-extras --all-packages

# Free-threaded (3.14t) venv in .venv-ft, without deps that lack free-threaded wheels (gRPC client, dbt, delta/polars/datafusion)
venv-ft:
    UV_PROJECT_ENVIRONMENT='{{ justfile_directory() }}/.venv-ft' uv sync --no-install-workspace --all-packages --python 3.14t --no-group grpc --no-group dbt --extra pyarrow --extra pandas --extra otel

# Build the UI's hydration WASM (release).
wasm:
    cargo build -p rivers-ui --target wasm32-unknown-unknown --release --no-default-features --features hydrate
    wasm-bindgen target/wasm32-unknown-unknown/release/rivers_ui.wasm --out-dir rust/rivers-ui/pkg --target web --no-typescript

# Build WASM in dev mode — preserves panic messages/symbols for debugging.
# Honors $PROFILE so host build-deps (proc-macros, build.rs deps) land in the same
# `target/<profile>/` dir as the follow-up `maturin develop --profile $PROFILE`,
# letting the two steps share artifacts. wasm-pack hardcodes `dev`/`release` and

# can't be pointed at a custom profile like `ci`.
wasm-dev:
    cargo build -p rivers-ui --target wasm32-unknown-unknown --profile {{ profile }} --no-default-features --features hydrate
    wasm-bindgen target/wasm32-unknown-unknown/{{ profile_dir }}/rivers_ui.wasm --out-dir rust/rivers-ui/pkg --target web --no-typescript

# Build and install rivers as editable (release WASM — use for UI work or shipping)
develop: venv wasm _runtime-bin
    cd python && VIRTUAL_ENV='{{ justfile_directory() }}/.venv' uvx --from 'maturin[zig]' --with 'ziglang=={{ ziglang_version }}' maturin develop --profile {{ profile }}

# Faster develop for non-UI work — dev-profile WASM build (preserves panic symbols, larger blob; don't use for k8s/release)
develop-fast: venv wasm-dev _runtime-bin
    cd python && VIRTUAL_ENV='{{ justfile_directory() }}/.venv' uvx --from 'maturin[zig]' --with 'ziglang=={{ ziglang_version }}' maturin develop --profile {{ profile }}

# develop-fast for free-threaded Python (3.14t), into .venv-ft
develop-ft: venv-ft wasm-dev _runtime-bin
    cd python && VIRTUAL_ENV='{{ justfile_directory() }}/.venv-ft' uvx --from 'maturin[zig]' --with 'ziglang=={{ ziglang_version }}' maturin develop --profile {{ profile }}

# Build and install rivers as editable (release mode, stripped WASM)
develop-release: venv wasm _runtime-bin
    cd python && VIRTUAL_ENV='{{ justfile_directory() }}/.venv' uvx --from 'maturin[zig]' --with 'ziglang=={{ ziglang_version }}' maturin develop --release

# rivers-runtime for the host, as `just test` runs it; the profile follows PROFILE like maturin's.
_runtime-bin:
    cargo build -p rivers-runtime --profile {{ profile }}

# Run Python tests
test: _runtime-bin
    RIVERS_RUNTIME_BIN='{{ runtime_bin }}' uv run --no-sync pytest {{ xdist }} -m "not serial and not spark_test" python/
    RIVERS_RUNTIME_BIN='{{ runtime_bin }}' uv run --no-sync pytest {{ xdist }} -m "spark_test and delta_spark" python/
    RIVERS_RUNTIME_BIN='{{ runtime_bin }}' uv run --no-sync pytest {{ xdist }} -m "spark_test and iceberg_spark" python/
    RIVERS_RUNTIME_BIN='{{ runtime_bin }}' uv run --no-sync pytest -m serial python/

# Run Python tests on free-threaded Python; an import that turns the GIL back on fails
test-ft: _runtime-bin
    UV_PROJECT_ENVIRONMENT='{{ justfile_directory() }}/.venv-ft' RIVERS_RUNTIME_BIN='{{ runtime_bin }}' PYTHONWARNINGS='error:The global interpreter lock (GIL) has been enabled:RuntimeWarning' uv run --no-sync pytest {{ xdist }} -m "not serial and not spark_test" python/
    UV_PROJECT_ENVIRONMENT='{{ justfile_directory() }}/.venv-ft' RIVERS_RUNTIME_BIN='{{ runtime_bin }}' PYTHONWARNINGS='error:The global interpreter lock (GIL) has been enabled:RuntimeWarning' uv run --no-sync pytest -m serial python/

test-spark: _runtime-bin
    RIVERS_RUNTIME_BIN='{{ runtime_bin }}' uv run --no-sync pytest {{ xdist }} -m "spark_test and delta_spark" python/
    RIVERS_RUNTIME_BIN='{{ runtime_bin }}' uv run --no-sync pytest {{ xdist }} -m "spark_test and iceberg_spark" python/

# Run Python tests (excluding spark tests)
test-dev: _runtime-bin
    RIVERS_RUNTIME_BIN='{{ runtime_bin }}' uv run --no-sync pytest {{ xdist }} -m "not serial and not spark_test" python/
    RIVERS_RUNTIME_BIN='{{ runtime_bin }}' uv run --no-sync pytest -m "serial and not spark_test" python/

# Run the tests that need a SurrealDB server: only a server has a message limit
# and a queue of live-query notifications.
# Starts a server in Docker on a free port and removes it at the end.
test-server:
    #!/usr/bin/env bash
    set -euo pipefail
    name="rivers-test-surreal-$$"
    docker run -d --name "$name" -p 127.0.0.1::8000 surrealdb/surrealdb:v4 \
        start --unauthenticated --bind 0.0.0.0:8000 memory >/dev/null
    trap 'docker rm -f "$name" >/dev/null' EXIT
    port="$(docker port "$name" 8000/tcp | cut -d: -f2)"
    for _ in $(seq 60); do
        curl -sf "http://127.0.0.1:${port}/health" >/dev/null && break
        sleep 0.5
    done
    export RIVERS_TEST_SURREAL_ENDPOINT="ws://127.0.0.1:${port}"
    cargo test --profile {{ profile }} -p rivers-core --lib -- message_limit live_queries
    uv run --no-sync pytest python/tests/backfill/test_backfill_message_limit.py

# Run the tests on PostgreSQL: the rivers-core tests take their stores from a
# PostgreSQL server, then the Python tests that open a PostgreSQL store.
# Starts a server in Docker on a free port and removes it at the end. The
# server does not sync to disk: it holds test data only.
test-postgres:
    #!/usr/bin/env bash
    set -euo pipefail
    name="rivers-test-postgres-$$"
    docker run -d --name "$name" -e POSTGRES_PASSWORD=rivers -e POSTGRES_DB=rivers \
        -p 127.0.0.1::5432 postgres:18-alpine \
        -c max_connections=1000 -c fsync=off -c synchronous_commit=off -c full_page_writes=off >/dev/null
    trap 'docker rm -f "$name" >/dev/null' EXIT
    port="$(docker port "$name" 5432/tcp | cut -d: -f2)"
    # Over TCP: the server that sets up the database listens on its socket only.
    for _ in $(seq 120); do
        docker exec "$name" pg_isready -q -h 127.0.0.1 -U postgres -d rivers && break
        sleep 0.5
    done
    docker exec "$name" pg_isready -q -h 127.0.0.1 -U postgres -d rivers \
        || { echo "PostgreSQL did not start" >&2; exit 1; }
    export RIVERS_TEST_POSTGRES_URL="postgres://postgres:rivers@127.0.0.1:${port}/rivers"
    cargo test --profile {{ profile }} -p rivers-core --lib
    uv run --no-sync pytest python/tests/storage/test_postgres.py python/tests/cli/test_cli_postgres.py

# Run all Rust workspace tests.
# - `wasm-dev` is a prerequisite so rivers-ui's `include_bytes!("../pkg/...")`
#   can resolve when the crate is built with `ssr`.
# - `rivers` (PyO3 cdylib) is excluded; its Rust unit tests need a libpython
#   link step bare `cargo test` doesn't provide and are exercised indirectly
#   by the Python test suite.
# - `rivers-ui/ssr` pulls in the native deps its non-wasm tests need
#   (channel_loop, code_location_registry, ...). One invocation, so the
#   dependencies build once, with one set of features.
test-rust: wasm-dev
    cargo test --profile {{ profile }} --workspace --exclude rivers --features rivers-ui/ssr

# Run Helm chart unit tests (requires `helm plugin install https://github.com/helm-unittest/helm-unittest`)
test-helm:
    helm dependency update deploy/helm/rivers >/dev/null
    helm unittest deploy/helm/rivers deploy/helm/rivers-armada-worker

# Run rivers-ui browser component tests in headless `chrome` (default) or `firefox` — requires matching driver on PATH
wasm-test browser="chrome":
    cd rust/rivers-ui && wasm-pack test --headless --{{ browser }} --no-default-features --features csr

# Run linter, formatter, static type checker
pre-commit:
    uv run --no-sync rumdl check . --fix --flavor mkdocs --fail-on never --disable MD013,MD033,MD041
    uv run --no-sync ruff check python/
    uv run --no-sync ruff format python/
    cd python && uv run --no-sync pyright .

# Run linter, formatter, static type checker in CI
pre-commit-check:
    uv run --no-sync rumdl check . --flavor mkdocs --fail-on never --disable MD013,MD033,MD041
    uv run --no-sync ruff check python/
    uv run --no-sync ruff format --check --diff python/
    uv run --no-sync typos .
    cd python && uv run --no-sync pyright .

# Start the example project dev UI (optionally with a synthetic graph: just demo 1k)
demo nodes="":
    uv run --no-sync rivers dev examples.demo_project.pipeline {{ if nodes != "" { "--synthetic " + nodes } else { "" } }}

# Build documentation
docs-build:
    uvx zensical build

# Serve documentation with live reload
docs-serve:
    uvx zensical serve

# squidfunk's fork of mike, pinned to a specific commit (zensical's
# versioning provider expects fixes that haven't landed in upstream yet).
# Bump when zensical updates its versioning guidance.

mike_pkg := "git+https://github.com/squidfunk/mike.git@2d4ad799442f4592db8ad53b179bfb33db8c69ac"

# Deploy a versioned docs build. push="--push" is the default for CI;
# pass push="" for a local dry-run that mutates only the local gh-pages

# branch without pushing it. Example: `just docs-deploy 0.1.0 ""`.
docs-deploy version push="--push":
    uvx --from "{{ mike_pkg }}" --with zensical mike deploy --deploy-prefix docs {{ push }} --update-aliases {{ version }} latest

# Set the `latest` alias as the default — installs the root redirect

# from `/docs/` to `/docs/latest/`. Idempotent; runs once per release.
docs-set-default push="--push":
    uvx --from "{{ mike_pkg }}" --with zensical mike set-default --deploy-prefix docs {{ push }} latest

# Preview the whole site locally in the exact layout it deploys to:
# landing page at `/`, versioned docs at `/docs/latest/`. Use this to check
# the links between the two. For live-reload docs editing, use `docs-serve`.
site-serve port="8090":
    #!/usr/bin/env bash
    set -euo pipefail
    preview="site-preview"
    uvx zensical build
    rm -rf "$preview"
    mkdir -p "$preview/docs"
    cp -R www/. "$preview/"
    cp -R site/. "$preview/docs/latest/"
    # Stands in for the redirect that `mike set-default` installs in production.
    printf '<!doctype html><meta http-equiv="refresh" content="0; url=./latest/">\n' > "$preview/docs/index.html"
    echo ""
    echo "  landing page   http://localhost:{{ port }}/"
    echo "  docs           http://localhost:{{ port }}/docs/latest/"
    echo ""
    python3 -m http.server {{ port }} -d "$preview"

# Publish the landing page (www/) to the ROOT of the gh-pages branch.
# mike owns `docs/<version>/`; this recipe owns only the root files it
# copies. Pass push="" for a local dry-run that builds the commit without
# pushing it. Example: `just site-deploy ""`.
site-deploy push="--push":
    #!/usr/bin/env bash
    set -euo pipefail
    work=$(mktemp -d)
    trap 'git worktree remove --force "$work" 2>/dev/null || true' EXIT
    git fetch origin gh-pages
    git worktree add --detach "$work" origin/gh-pages
    # Mirror www/ onto the root and leave docs/ alone — mike owns that subtree.
    # Naming the files explicitly meant a new one (like _headers) was copied but
    # never staged, so clear and stage by pathspec instead.
    find "$work" -mindepth 1 -maxdepth 1 \
        ! -name docs ! -name .git ! -name .nojekyll -exec rm -rf {} +
    cp -R www/. "$work/"
    touch "$work/.nojekyll"
    git -C "$work" add -A -- . ':!docs'
    if git -C "$work" diff --cached --quiet; then
        echo "landing page unchanged — nothing to publish"
        exit 0
    fi
    git -C "$work" commit -m "site: publish landing page"
    if [ -n "{{ push }}" ]; then
        git -C "$work" push origin HEAD:gh-pages
    fi

# === K8s Integration Testing ===

# Architecture of the k3d cluster's images; dev/k3d/setup.sh reads it too.
k8s_arch := env_var_or_default("RIVERS_K8S_ARCH", "arm64")
linux_target := if k8s_arch == "amd64" { "x86_64-unknown-linux-gnu" } else { "aarch64-unknown-linux-gnu" }
# rivers-runtime is static: the runtime image copies it whatever its libc.
linux_musl_target := if k8s_arch == "amd64" { "x86_64-unknown-linux-musl" } else { "aarch64-unknown-linux-musl" }
cluster_name := env_var_or_default("RIVERS_K3D_CLUSTER", "rivers-test")

# Regenerate CRD YAML from Rust types (source of truth) into the rivers-crds Helm chart
gen-crds:
    cargo run -p rivers-k8s --bin rivers-gen-crd -- codelocation > deploy/helm/rivers-crds/crds/codelocations.rivers.io.yaml
    cargo run -p rivers-k8s --bin rivers-gen-crd -- run > deploy/helm/rivers-crds/crds/runs.rivers.io.yaml
    @echo "Regenerated CodeLocation + Run CRDs from Rust types."

# Cross-compile Rust binaries + Python wheel for Linux, then build the Docker images
k8s-build: _k8s-compile
    #!/usr/bin/env bash
    set -euo pipefail
    # RIVERS_K8S_SKIP_UI=1 / RIVERS_K8S_SKIP_DEMO=1 drop the UI + demo images
    # (CI's k8s integration suite needs neither).
    mkdir -p deploy/staging
    cp target/{{ linux_target }}/debug/rivers-operator deploy/staging/
    cp dist/*.whl deploy/staging/
    docker build -f deploy/docker/Dockerfile.operator -t rivers-operator:latest deploy/staging
    if [ "${RIVERS_K8S_SKIP_UI:-}" != "1" ]; then
        cp target/{{ linux_target }}/debug/rivers-ui deploy/staging/
        docker build -f deploy/docker/Dockerfile.ui -t rivers-ui:latest deploy/staging
    fi
    cp python/pyproject.toml deploy/staging/pyproject.toml
    cp -r dev/k3d/k8s_test_pipeline deploy/staging/k8s_test_pipeline
    docker build -f dev/k3d/Dockerfile.code-location -t rivers-code-location:latest deploy/staging
    # rivers-runtime: the git-sourced CodeLocation base image.
    mkdir -p deploy/staging/wheels && cp dist/*.whl deploy/staging/wheels/
    cp target/{{ linux_musl_target }}/debug/rivers-runtime deploy/staging/
    docker build -f deploy/docker/Dockerfile.runtime -t rivers-runtime:latest deploy/staging
    if [ "${RIVERS_K8S_SKIP_DEMO:-}" != "1" ]; then
        cp -r examples/demo_project deploy/staging/demo_project
        docker build -f dev/k3d/Dockerfile.demo -t rivers-demo:latest deploy/staging
    fi
    rm -rf deploy/staging

# Cross-compile all artifacts for Linux (no Docker). RIVERS_K8S_SKIP_UI=1
# skips the standalone rivers-ui server binary — the wheel still compiles the
# rivers-ui lib and embeds its WASM; only the separate UI server (which the
# integration suite never deploys) is dropped.
_k8s-compile: _k8s-wasm _k8s-wheel
    #!/usr/bin/env bash
    set -euo pipefail
    cargo zigbuild -p rivers-operator --target {{ linux_target }}
    rustup target add {{ linux_musl_target }} >/dev/null
    cargo zigbuild -p rivers-runtime --target {{ linux_musl_target }}
    if [ "${RIVERS_K8S_SKIP_UI:-}" != "1" ]; then
        cargo zigbuild -p rivers-ui --target {{ linux_target }} --features ssr
    fi

# The WASM the wheel embeds. With RIVERS_K8S_SKIP_UI=1 nothing serves it, so
# the faster dev build is enough.
_k8s-wasm:
    #!/usr/bin/env bash
    set -euo pipefail
    if [ "${RIVERS_K8S_SKIP_UI:-}" = "1" ]; then
        {{ just_executable() }} wasm-dev
    else
        {{ just_executable() }} wasm
    fi

# Cross-compile just the Python wheel for Linux
_k8s-wheel:
    cd python && CARGO_TARGET_DIR='{{ justfile_directory() }}/target/maturin' VIRTUAL_ENV='{{ justfile_directory() }}/.venv' uvx --from 'maturin[zig]' --with 'ziglang=={{ ziglang_version }}' maturin build --target {{ linux_target }} --zig --no-default-features --out ../dist

# Create k3d cluster, build images, deploy with Helm
k8s-up: k8s-build
    dev/k3d/setup.sh

# Port-forward the UI + FerrisKey (api + login SPA) for a browser OIDC login (RIVERS_K8S_AUTH=1 deploy)
k8s-auth-forward:
    #!/usr/bin/env bash
    set -euo pipefail
    ctx="k3d-${RIVERS_K3D_CLUSTER:-rivers-test}"
    echo "Forwarding UI :3000  ferriskey-api :3333  ferriskey login :8080  (Ctrl-C to stop)"
    trap 'kill 0' EXIT
    kubectl --context "$ctx" -n rivers port-forward svc/rivers-ui 3000:3000 &
    kubectl --context "$ctx" -n rivers port-forward svc/ferriskey-api 3333:3333 &
    kubectl --context "$ctx" -n rivers port-forward svc/ferriskey-webapp 8080:80 &
    wait

# Tear down k3d cluster
k8s-down:
    k3d cluster delete {{ cluster_name }}

# Run K8s integration tests (cluster must be running)
k8s-test:
    uv run --no-sync pytest python/tests/integration/kubernetes/ -v

# Run the Armada integration tests (cluster brought up with RIVERS_K8S_ARMADA=1)
k8s-test-armada:
    RIVERS_K8S_ARMADA=1 uv run --no-sync pytest python/tests/integration/kubernetes/test_armada.py -v

# Block until the deployed stack is ready (operator, storage, baseline CodeLocation)
k8s-wait:
    #!/usr/bin/env bash
    set -euo pipefail
    # Gate operator + SurrealDB + RustFS, then the baseline CodeLocation reaching
    # Ready (operator reconciled its pod, storage reachable). CI runs this before
    # the suite so a broken deploy fails loudly instead of the tests silently
    # skipping. RIVERS_K8S_SKIP_UI=1 drops the UI rollout wait.
    ns=rivers
    # Pin the context like the tests do, so this never waits on the wrong cluster.
    kc=(kubectl --context "k3d-${RIVERS_K3D_CLUSTER:-rivers-test}" -n "$ns")
    echo "==> Waiting for operator + storage + object store"
    "${kc[@]}" rollout status deploy/rivers-operator --timeout=240s
    "${kc[@]}" wait --for=condition=Ready pod -l app.kubernetes.io/name=surrealdb --timeout=240s
    "${kc[@]}" wait --for=condition=Ready pod -l app.kubernetes.io/name=rustfs --timeout=180s
    "${kc[@]}" wait --for=condition=Ready pod -l app.kubernetes.io/name=otel-collector --timeout=180s
    if [ "${RIVERS_K8S_SKIP_UI:-}" != "1" ]; then
        "${kc[@]}" rollout status deploy/rivers-ui --timeout=180s
    fi
    cl="${RIVERS_K8S_TEST_CODE_LOCATION:-k8s-test-pipeline}"
    echo "==> Waiting for CodeLocation ${cl} to reach Ready"
    phase=""
    for _ in $(seq 1 60); do
        phase="$("${kc[@]}" get codelocation "$cl" -o jsonpath='{.status.phase}' 2>/dev/null || true)"
        echo "    ${cl}: ${phase:-<pending>}"
        [ "$phase" = "Ready" ] && break
        sleep 5
    done
    if [ "$phase" != "Ready" ]; then
        echo "==> CodeLocation ${cl} never reached Ready (phase=${phase:-<none>})" >&2
        "${kc[@]}" get pods,codelocations || true
        exit 1
    fi
    echo "==> Cluster ready."

# Build a code-location Docker image (test or demo). Rebuilds only the Python wheel.
k8s-code-location project="test": _k8s-wheel
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p deploy/staging
    cp dist/*.whl deploy/staging/
    cp python/pyproject.toml deploy/staging/pyproject.toml
    if [ "{{ project }}" = "demo" ]; then
        cp -r examples/demo_project deploy/staging/demo_project
        docker build -f dev/k3d/Dockerfile.demo -t rivers-demo:latest deploy/staging
    else
        cp -r dev/k3d/k8s_test_pipeline deploy/staging/k8s_test_pipeline
        docker build -f dev/k3d/Dockerfile.code-location -t rivers-code-location:latest deploy/staging
    fi
    rm -rf deploy/staging

# Push a code-location image to the k3d local registry and re-roll the
# code-location deployments with the new digest (test, or demo and demo-downstream). The operator
# resolves digests directly (allowInsecureRegistry=true on this cluster), but
# its in-memory cache is keyed by (registry, repo, tag) so we restart the
# operator to drop the cached `latest` digest before reconcile picks up the

# new push.
k8s-deploy project="test": (k8s-code-location project)
    #!/usr/bin/env bash
    set -euo pipefail
    REGISTRY_HOST="localhost:5111"
    if [ "{{ project }}" = "demo" ]; then
        SRC_IMAGE="rivers-demo:latest"
        REPO="rivers-demo"
        DEMO="${RIVERS_K8S_DEMO_CODE_LOCATION:-demo}"
        CR_NAMES="${DEMO} ${DEMO}-downstream"
    else
        SRC_IMAGE="rivers-code-location:latest"
        REPO="rivers-code-location"
        CR_NAMES="${RIVERS_K8S_TEST_CODE_LOCATION:-k8s-test-pipeline}"
    fi
    docker tag "$SRC_IMAGE" "${REGISTRY_HOST}/${REPO}:latest"
    docker push "${REGISTRY_HOST}/${REPO}:latest"
    DIGEST=$(docker inspect "${REGISTRY_HOST}/${REPO}:latest" | jq -r '.[0].RepoDigests[0]' | cut -d@ -f2)
    kubectl -n rivers rollout restart deployment/rivers-operator
    kubectl -n rivers rollout status deployment/rivers-operator --timeout=60s
    # The operator re-resolves the pushed digest on reconcile; `rollout status`
    # alone returns instantly against the still-converged old ReplicaSet, so
    # wait for the new digest to land on the deployment first.
    for CR_NAME in ${CR_NAMES}; do
        CUR=""
        for _ in $(seq 1 60); do
            CUR=$(kubectl -n rivers get deployment "${CR_NAME}" -o jsonpath='{.spec.template.spec.containers[0].image}' | cut -d@ -f2 || true)
            [ "$CUR" = "$DIGEST" ] && break
            sleep 2
        done
        if [ "$CUR" != "$DIGEST" ]; then
            echo "deployment ${CR_NAME} never picked up pushed digest ${DIGEST} (still ${CUR})" >&2
            exit 1
        fi
        kubectl -n rivers rollout status deployment "${CR_NAME}" --timeout=120s
    done

# Full cycle: create cluster, deploy, test, tear down
k8s-integration: k8s-up k8s-test

# === Orchestrator comparison benchmark ===

# One-time setup: create the Dagster and Prefect virtualenvs (see bench/README.md)
bench-setup:
    bench/setup.sh

# Quick smoke pass over the comparison benchmark — about 15 minutes
bench-quick:
    bench/run.sh --quick

# Full local comparison sweep — about two hours
bench:
    bench/run.sh

# Full sweep plus Kubernetes startup — about three hours, needs docker/k3d/helm
bench-k8s:
    bench/run.sh --with-k8s

# Remove environment and caches
[confirm("Are you sure?")]
clean:
    @rm -rf .venv/
    @rm -rf .pytest_cache/
    @rm -rf .ruff_cache/
