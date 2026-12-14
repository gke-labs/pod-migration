# pmprofiler

> Profiler, invariant analyzer, and HTML report generator for `gke-labs/pod-migration`.
> Watches the `podmigration.gke.io` API group and the snapshot groups of both
> engines, `podsnapshot.gke.io` (GKE Pod Snapshots) and
> `criu.podmigration.gke.io` (CRIU) (plus
> optional `pod-migrate.io` for cross-system comparisons), scrapes controller
> Prometheus `/metrics` (`pod_migration_invariant_violations_total`), and
> reconstructs per-pod migration timelines and invariant verification checks.

`pmprofiler` profiles pod-migration activity on a cluster and renders the
results as machine-readable JSON and a self-contained HTML report with an
engineering view (phase timings, timelines, failures, controller usage) and a
value view (restore rates, service gaps, verified application checks).

It is a standalone Go module with no runtime dependencies beyond cluster
credentials. `gcloud` is only invoked when GCS snapshot-size sampling is
enabled.

## How it works

`collect` opens list+watch streams (with automatic re-list on expiry) against:

- `podmigrationjobs.podmigration.gke.io` and every other resource in that group
- every resource in each snapshot engine group: `podsnapshot.gke.io` (GKE Pod
  Snapshots) and `criu.podmigration.gke.io` (CRIU) by default; a cluster that
  serves CRIU under another group passes `--snapshot-groups
podsnapshot.gke.io,<CRIU_GROUP>`. A group the cluster doesn't serve is
  skipped and logged.
- workload pods (label selector, default `pod-migration.gke.io/enabled=true`)
- controller pods, events, and nodes
- controller `:8080/metrics` via the Kubernetes API server pod proxy (capturing `pod_migration_invariant_violations_total` across all controller replicas)

Every observed transition is appended to `records.ndjson` with an exact
receipt timestamp, so nothing is lost to poll sampling. Periodic samplers add
`metrics.k8s.io` pod/node usage, controller Prometheus metrics (`prommetrics`),
GCS snapshot object sizes, and controller log streams (`controller-<pod>.log`).

`analyze` reconstructs one timeline per `PodMigrationJob` — intercept →
checkpoint ready → source evicted → replacement Ready — preferring
object-carried timestamps (condition `lastTransitionTime`, `deletionTimestamp`,
`evictingStartTime`, `completionTime`) and falling back to receipt times only
where the API server does not timestamp a transition. Each migration is
classified as `restored`, `cold-start`, `replaced`, `failed`, `wedged`, or
`no-replacement`, with warning events, invariant violations (by invariant ID), and
snapshot sizes joined in. Output is `run.json`.

By default, `analyze` enforces `--assert-zero-invariants=true`, exiting non-zero
if `sum(pod_migration_invariant_violations_total) > 0` or any
`Reason=InvariantViolation` Kubernetes Warning event was observed. Pass
`--assert-clean-outcomes` (and optionally `--allow-cold-start` for intentional
`I9` fallback scenarios) to fail if any wedged, failed, no-replacement, or
failed driver check is present. Pass `--enforce-slo` to enforce wall-clock
latency SLO thresholds (`T`) across the measured migration population:

- `--slo-gate-hold-p95` (default `60s`): `I3` scheduling-gate hold duration (`gateHoldS = tGateReleased - tDstCreated`)
- `--slo-downtime-p95` (default `60s`): `I4` serving blackout window (`downtimeS = tDstReady - tSrcDeleted`)
- `--slo-e2e-p95` (default `180s`): `I4` end-to-end migration duration (`e2eS = tDstReady - t0`)

Each migration also records which engine served it and two timings measured
the same way for both engines (#354):

- `engine`: the job's `pod-migration.gke.io/engine` annotation (falling back
  to the CRIU PodSnapshot's `pod-migrate.io/engine` label; `engineSource`
  says which). Absent when neither is recorded: the controller's default
  engine is configurable, so it is never assumed.
- `snapshotGroup`: the API group of the PodSnapshot that served it.
- `checkpointS`: the job's `status.snapshottingStartTime` to the PodSnapshot
  becoming ready (`Ready`, `Uploaded` or `Finalized` True): trigger, checkpoint
  and upload.
- `appPauseS`: the job's `status.applicationPauseDuration`, as the controller
  recorded it (traffic stopped on the source until the replacement was first
  Ready).

Unrecorded values stay absent (`null`), and `run.json` carries
`invariantMetricsSamples`, the number of controller `/metrics` payloads read,
so a zero violation count without a scrape isn't mistaken for a clean run.

`report` renders one or more `run.json` files into a single offline HTML file
(inline SVG, no external assets, light and dark themes, hover tooltips, and a
table view per chart).

`report --markdown-out <file>` also writes an engine x scenario comparison
table for `docs/benchmarks`: trials, restored, checkpoint + upload, archive
size (from GCS sampling), application pause, end-to-end, state survival, write
continuity, cold-fallback rate and invariant violations. Durations are p50 /
p95 over completed trials in whole seconds (Kubernetes timestamps have 1 s
resolution); `n/r` marks a cell the runs didn't record, and `n/a` marks a check
not applicable to that scenario (such as write continuity on B1). `--environment
<file.json>` lists a JSON object (for example the benchmark's image digests and
controller flags) under Environment. The invariant column is the sum of
`pod_migration_invariant_violations_total` across controller pods for each
invariant (cumulative since each pod started, across the cluster, not only this
row), or InvariantViolation events seen during the run, whichever is higher, so
it is only meaningful with `--invariant-mode=observe` or `strict`.

The publish gate, `--require-trials N` (with optional `--require-engines
criu,gke-pod-snapshots` and `--require-continuity B2`), writes nothing unless:

- every row has exactly N measured trials from a recorded engine, none failed
  (failed, wedged, no-replacement, in-flight, refused, or completed without a
  restore verdict), and no run mixes engines;
- every row has N state-survival checks, and N write-continuity checks when
  any are recorded or its scenario name starts with a `--require-continuity`
  prefix;
- no row has more failed state-survival or write-continuity checks than cold
  starts (a trial reported as restored must keep its state);
- end-to-end is recorded for every completed trial, and checkpoint + upload
  and app pause for at least every restored one (a cold start may have no
  Ready snapshot, and the controller records the app pause only for some cold
  starts); a cell with fewer samples than completed trials shows the count,
  e.g. `2 s / 5 s (9 of 10)`;
- every row has a controller `/metrics` scrape and zero invariant violations;
- with `--require-engines`, every scenario has a row for each listed engine
  and no other engine has a row.

A cold start is a measurement, not a failure: it shows in the cold-fallback
column. `--out ""` skips the HTML report.

## Usage

```sh
# during a scenario
pmprofiler collect --run runs/s1 --scenario "S1 rolling upgrade during drain" \
    --gcs-bucket gs://my-snapshots --controller-ns pod-migration-system

# scenario drivers record application-level verifications; --value/--total
# carry the verified-of-attempted magnitude (the report's "State verified"
# headline is sum(value)/sum(total) over the state-survival checks)
pmprofiler check --run runs/s1 --name "state survived (token-verified)" \
    --group redis --pass --value 50000 --total 50000 \
    --detail "50000/50000 populated keys + per-cycle nonce preserved"

# ingest an external timeseries (e.g. memtier p99 latency)
pmprofiler check --run runs/s1 --name "p99 latency" --unit ms \
    --series-file latency.txt   # lines: "<unix-seconds> <value>"

# after the scenario (asserts 0 invariant violations, clean outcomes, and wall-clock SLOs)
pmprofiler analyze --run runs/s1 --assert-zero-invariants --assert-clean-outcomes --enforce-slo
pmprofiler report --out report.html --title "Guardrail T2/T3 Suite" runs/*/run.json

# engine comparison table, gated for publishing (see verification-suite/run_benchmark_compare.sh)
pmprofiler report --out "" --markdown-out benchmark.md \
    --require-trials 10 --require-engines criu,gke-pod-snapshots runs/*/run.json
```

## Files in a run directory

| File                   | Written by | Content                                                             |
| ---------------------- | ---------- | ------------------------------------------------------------------- |
| `records.ndjson`       | collect    | every watch event, metrics sample, prommetrics sample, GCS sample   |
| `meta.json`            | collect    | server version, node inventory, scenario tag                        |
| `controller-<pod>.log` | collect    | streamed controller logs                                            |
| `checks.ndjson`        | check      | app-level verifications and ingested series                         |
| `run.json`             | analyze    | reconstructed migrations, invariant counts, stats, failure taxonomy |

## Development

```sh
go build ./...
go test -v -race ./...
```
