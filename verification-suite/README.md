# GKE gVisor E2E Live Migration Verification Suite

This folder houses the E2E verification manifests, setup runbooks, patches, and
automated driver scripts used to validate the compatibility of 30 common
containerized applications under GKE's gVisor `onDelete` (Option A) runtime
eviction. It also holds the CRIU engine's E2E on kind (`kind/up.sh`,
`run_criu_kind_e2e.sh`), which needs none of the GKE prerequisites below.

---

## 1. Directory Structure

- `run_app_validation.sh`: The master CLI driver script to deploy, seed,
  migrate, uncordon, and verify any of the supported workloads.
- `manifests/`: Cleaned, non-root, gVisor-compatible StatefulSet and Job
  templates.
- `patches/`: Code patches, configuration tweaks, and runbooks addressing
  specific application runtime gaps.
- `runbooks/`: Step-by-step text guides for manual verification.
- `demo/`: Interactive tools (e.g., streaming clients, websockets) to
  demonstrate active state survival.
- `dashboard/`: Static web UI visualization showing test outcomes.
- `run_scale_drain_gate.sh`: 100-pod concurrent drain scale regression gate
  runner under strict invariant mode (#251).
- `run_workload_class_e2e.sh`: Joint gke-labs/workload-class × pod-migration
  verification suite scaffold (Part of #296). Provides scenario definitions,
  manifest generators, and offline schema/contract self-testing for Scenarios 1–12
  (disruption windows, per-pod PDB leasing, Spot preemption bypass, and workload age
  preservation); live multi-scenario cluster execution depends on in-flight WorkloadClass
  and PodMigration dependencies (#292, #294, #298, #303/#308, and upstream `liveMigration`).
- `run_benchmark_compare.sh`: benchmarks CRIU (runc) against GKE Pod Snapshots
  (gVisor) for the alpha release (Part of #354); see
  [Engine benchmark](#5-engine-benchmark-run_benchmark_comparesh).
- `kind/up.sh` and `run_criu_kind_e2e.sh`: the CRIU engine E2E on a local
  kind cluster that CI runs on pull requests (no GKE or cloud credentials
  needed); see
  [End-to-end test on kind](../engines/criu/README.md#end-to-end-test-on-kind).

---

## 2. Prerequisites

To execute E2E validation runs, ensure the following GKE environment parameters
are met:

1.  **gVisor Runtime**: A GKE cluster node pool configured with
    `runtimeClassName: gvisor`.
2.  **Pod Snapshot Admission Webhook**: The `gke-pod-snapshot-agent` daemonset
    and its associated validating webhook active in the cluster.
3.  **Authentication**: Your local `kubectl` context pointing to the target
    evaluation cluster.

---

## 3. How to Run Validation Tests

To run the automated E2E migration check for any application:

```bash
# Run validation for a single application
./run_app_validation.sh <app_name>

# Example:
./run_app_validation.sh redis
./run_app_validation.sh kafka
```

### Supported Application Target Names:

- `redis`, `valkey`, `memcached`, `dragonfly`, `vault`, `etcd`, `consul`,
  `nats`
- `mysql`, `mariadb`, `postgres`, `zookeeper`, `kafka`
- `nginx`, `haproxy`, `traefik`, `caddy`, `python`
- `go` (Job), `node` (Job)
- `multicontainer` (StatefulSet with initContainer, app, and sidecar — not yet verified end to end)

---

## 4. Key Workarounds Applied

Several critical workarounds are embedded into the manifests and validation
script:

1.  **MySQL / MariaDB**: Disabled InnoDB native AIO
    (`--innodb_use_native_aio=OFF`) to bypass the host-level `io_uring` seccomp
    block.
2.  **ZooKeeper**: Redirected data directories to `/tmp/zookeeper` to bypass
    host-level emptyDir serialization crashes.
3.  **Kafka / JVM**: Added `KAFKA_OPTS="-XX:-UseContainerSupport"` to the
    environment to prevent JDK metrics NullPointerExceptions on restored nodes.
4.  **MinIO**: Overrode data directories to avoid image-declared emptyDir volume
    gaps.

---

## 5. Engine benchmark (`run_benchmark_compare.sh`)

Runs the same scenarios on both engines and turns them into a markdown table
with `pmprofiler`:

- **B1**: a `busybox` counter (in-memory id and count served over HTTP).
- **B2**: `redis:7-alpine` with 50,000 keys and live writes (the `pmprofiler
  continuity` probe writes a sequence during the migration).

Each engine x scenario runs 1 warmup trial (not measured) and then N measured
trials (default 10), each on a fresh pod: the script drains the pod's node with
a pod selector, waits for the PodMigrationJob and the Ready replacement,
uncordons the node, and records the app checks. Each trial first deletes the
migration descriptors the one before left in the namespace (jobs, triggers and
snapshots of both engines): it recreates its StatefulSet under the same name,
and a job left behind would name the new StatefulSet's pod, which the
controller's invariant check reports (I6). Each cell has its own namespace,
`<prefix>-<engine>-<scenario>` (for example `pm-bench-gvisor-b1`), deleted when
the cell ends, and its own storage location, `gs://<bucket>/<namespace>[/<prefix>]`
from `--<engine>-location gs://<bucket>[/<prefix>]`: the controller and the
`pod-migration-storage-location` admission policy require the namespace as
the first path segment.

Requirements checked by the preflight (`--preflight-only` runs only that):

- `--context`: the script refuses any other current kubectl context, then pins
  it in a single-context kubeconfig in the run directory (created mode 600,
  deleted on exit) for the rest of the run.
- `kubectl`, `jq` and `gcloud` (the collector samples archive sizes with
  `gcloud storage du`).
- The controller, GKE Pod Snapshots (`podsnapshot.gke.io`) and the CRIU engine
  (`criu.podmigration.gke.io`) installed. The controller Deployment's flags
  must evaluate invariants (`--invariant-mode=observe` or `strict`), migrate
  both runtime classes (`--migratable-runtime-classes=gvisor,@default`) and
  register CRIU (`--runtime-class-engines` with a route to `criu`, e.g.
  `gvisor=gke-pod-snapshots,@default=criu`, or a set `--criu-api-group`). Each benchmark `PodMigration`
  also routes its namespace explicitly with the
  `pod-migration.gke.io/runtime-class-engines` annotation, and each trial
  checks the job's `pod-migration.gke.io/engine`.
- No controller pod that started before the CRIU CRDs were created: the
  controller picks the snapshot CRDs it watches when it starts, and such a pod
  polls the CRIU snapshots every 30 s instead, which adds up to 30 s to every
  CRIU pause. Restart the controller after installing the CRIU engine.
- A gVisor pool with Pod Snapshots enabled and a CRIU pool labeled
  `pod-migrate.io.node-restriction.kubernetes.io/criu-node=true` (and
  `pod-migrate.io/criu-ready=true` from the node agent), with 2+ Ready nodes
  each.
- Workload images pinned by digest (`--busybox-image`, `--redis-image`);
  `--publish` also needs `--controller-image` and `--criu-engine-image`
  (and verifies `--holder-image` on the CRIU engine deployment is pinned by digest;
  optional `--criu-holder-image` cross-checks that digest). The running CRIU node
  agent's image digest (it carries the CRIU binary) is recorded too.
- `--gvisor-location` and `--criu-location` are `gs://<bucket>[/<prefix>]`
  with no empty, `.` or `..` path segment, so every namespace's location
  passes the controller's check.

Not checked, set these up yourself: use a bucket only the CRIU engine uses for
CRIU. With `podKSA`, the gVisor bucket must grant the `default` service
account of each gVisor benchmark namespace. The script creates those
namespaces afresh on every run, so a grant by UID made beforehand can't match
them: grant each namespace instead
(`principalSet://iam.googleapis.com/projects/<PROJECT_NUMBER>/locations/global/workloadIdentityPools/<PROJECT_ID>.svc.id.goog/namespace/<NAMESPACE>`).
That grant also matches the namespace of that name in the project's other
clusters, so use a bucket and a project that only the benchmark uses (see
`docs/storage-multitenancy.md`). A later run of `patches/setup-storage.sh` on
that bucket stops on those grants, as grants it doesn't manage. The script
labels the namespaces it creates
(`pod-migration.gke.io/benchmark-owner`) and refuses to delete an existing
namespace without that label.

```bash
# offline: argument parsing, manifests, report generation and the publish check
./run_benchmark_compare.sh --self-test   # CI runs it: make -C controller test-benchmark-compare

./run_benchmark_compare.sh --context <KUBE_CONTEXT> \
  --gvisor-location gs://<YOUR_GVISOR_BUCKET> \
  --criu-location gs://<YOUR_CRIU_BUCKET> \
  --busybox-image busybox:1.36@sha256:<DIGEST> \
  --redis-image redis:7-alpine@sha256:<DIGEST> \
  --controller-image <YOUR_CONTROLLER_IMAGE>@sha256:<DIGEST> \
  --criu-engine-image <YOUR_CRIU_ENGINE_IMAGE>@sha256:<DIGEST> \
  --criu-holder-image <YOUR_CRIU_HOLDER_IMAGE>@sha256:<DIGEST> \
  --trials 10 --publish
```

Each run writes into a fresh private run directory, `mktemp -d
<out-dir>/run.XXXXXX`, logged at the start. `--out-dir` defaults to a new
`mktemp -d` directory; a given one must be owned by you, not a symlink, and not
group- or world-writable, and a missing one is created with `mkdir -m 700`
(its parent must exist). The run directory holds one `pmprofiler` run per
cell in `runs/`, the trial ledger `ledger.tsv`, `report.html` and
`benchmark.md`, plus `environment.json` (server version, controller flags,
image digests, including the CRIU holder and running CRIU node agent), which the table lists under Environment. Only this
invocation's engine x scenario cells are reported, never other cells in the run directory.

`--publish` writes `docs/benchmarks/v0.1.0-alpha.md` only when the ledger shows
exactly N completed trials and no failed one for every cell, `environment.json`
records the controller, CRIU engine, CRIU holder, and CRIU node agent image digests and an invariant mode of
`observe` or `strict`, and `pmprofiler report --require-trials` (with
`--require-continuity B2`) accepts the analyzed runs. Cold starts and failed
app checks of cold-started trials are published as measurements; a failed
check on a trial reported as restored blocks publishing. Runs recorded before the
CRIU holder gate existed are exempt from recording `criuHolder` for `--publish`.
`--report-only [--publish] --out-dir <run directory>` re-runs the report in the
`run.XXXXXX` directory of an earlier run, using the `environment.json` its
preflight wrote. On legacy runs without `criuHolder`, passing `--criu-holder-image <digest>`
with `--publish` backfills `images.criuHolder` into `environment.json`.
