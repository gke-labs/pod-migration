# CRIU Snapshot Engine (`engines/criu`)

> [!WARNING]
> **EXPERIMENTAL — FOR NON-PRODUCTION TEST CLUSTERS ONLY: the security requirements R1 and R3 are still open (C10 in [`docs/design/engine-contract.md`](../../docs/design/engine-contract.md)).**
> `engines/criu` runs a privileged node DaemonSet (`hostPID`, `hostNetwork`,
> host containerd/kubelet mounts). It serves its own dedicated
> `criu.podmigration.gke.io` CRD group so it can coexist alongside the managed
> GKE Pod Snapshots addon (`podsnapshot.gke.io`) in test clusters, and its
> DaemonSet targets Linux (`kubernetes.io/os=linux`), non-`gVisor`
> (`sandbox.gke.io/runtime` not `gvisor`) nodes explicitly opted in with
> `pod-migrate.io.node-restriction.kubernetes.io/criu-node=true`. It runs on
> both Ubuntu and COS node images (see [Node images](#node-images)).
> Never apply `deploy/crds.yaml` or `deploy/deploy.yaml` to a production
> cluster.
>
> **Security status:** archive provenance (R2), node posture (R4), archive
> handling (R5) and hardened unpacking (R6) are in place, with the residual
> risks in the items below. The other items are open. See
> [Known Limitations (v0.1.0-alpha)](../../docs/threat-model-criu.md#7-known-limitations-v010-alpha)
> in the CRIU threat model for the security limitations that remain in
> v0.1.0-alpha, current mitigations, and planned work.
>
> - **Archive provenance (`R2`) & dedicated GCS credentials (`R5`) ([#244](https://github.com/gke-labs/pod-migration/issues/244)):**
>   Checkpoint archives in GCS (`manifest.json`, `spec.json`, `checkpoint.tar`)
>   are SHA-256 and MD5 integrity-checked, and restore binds the OCI runtime
>   security posture (`Capabilities`, `User`, `Seccomp`, `MaskedPaths`,
>   `ReadonlyPaths`, `Devices`, `Mounts`, and canonical sandbox `Namespaces`)
>   to the kubelet-created destination container spec. The node agent signs
>   each archive's manifest with a key from the
>   `pod-migrate-archive-signing-keys` Secret, which only the agent mounts, and
>   binds the archive to its snapshot, pod, location, PodMigrationJob and
>   cluster; a restoring agent refuses an archive that doesn't verify, and
>   the replacement cold-starts (see [Archive signing](#archive-signing)). So
>   writing to the checkpoint bucket no longer gets a restoring node to run an
>   attacker's process image. CRIU still restores process credentials and
>   seccomp state from the checkpoint image files themselves, though, so
>   **anyone who can read Secrets in `pod-migration-criu-system`, or who
>   compromises a node agent, can sign an archive that gets root on a
>   restoring node**. The engine uses the bucket as its own two Kubernetes
>   service accounts: the `hostNetwork` node agent exchanges its own
>   projected service account token at Google's Security Token Service
>   instead of using the node's VM service account. R5 holds only for a
>   bucket that only the CRIU engine uses and that grants object access to
>   those two alone, by UID (`patches/setup-criu-storage.sh`, see
>   [Storage credentials](#storage-credentials)). A namespace that both
>   engines serve has one storage location for both, on a bucket that also
>   grants GKE Pod Snapshots' workloads, so its CRIU archives don't meet R5.
>   Even on a CRIU-only bucket, anyone who can get a token for either service
>   account (create pods, or workloads that create them, in
>   `pod-migration-criu-system`, exec into the agent's pods, or create
>   `serviceaccounts/token` for them), who has storage access through the
>   project, or who compromises a node, can still read archives, and delete
>   or corrupt them to force cold starts.
> - **Hardened unpacking (`R6`):** Both checkpoint upload and restore `fetch()`
>   enforce a 4 MiB cap on metadata (`manifest.json`, `spec.json`) and an 8 GiB
>   cap on `checkpoint.tar` (shared with unpack via `contract.MaxCheckpointTarBytes`).
>   `checkpoint.tar` is validated and unpacked as directories and regular files
>   only (rejecting `..` traversal, absolute paths, symlinks, hardlinks, device
>   nodes, FIFOs and GNU/PAX sparse entries) with explicit caps of 4096 entries,
>   8 GiB total payload bytes, 4096-byte entry and link names, and 1 MiB of
>   header metadata (names, link names and PAX records, summed over entries),
>   checked before writing. `rootfs-diff.tar` is applied into the mounted
>   containerd snapshot through containerd's `archive.Apply` with a counting
>   reader capping decompressed bytes at 8 GiB and an `archive.WithFilter`
>   capping entries at 100,000, entry and link names at 4096 bytes and header
>   metadata at 64 MiB (following what `archive.Apply` keeps: a directory's name
>   counts twice, each PAX record 128 bytes more, extended attributes twice),
>   and rejecting block and character device entries and sparse entries. The
>   `rootfs-diff.tar` limits are checked only at restore: a checkpoint whose
>   `rootfs-diff.tar` exceeds them is still uploaded, and its restore is
>   refused. Any violation fails the restore closed with `ArchiveRejected` so
>   the replacement cold-starts.
> - **Node posture (`R4`):** the node agent puts its `criu` wrapper on
>   containerd's `PATH` only once the running containerd has no known unsafe
>   restore path (restore through `CreateContainer`,
>   [GHSA-p7v4-vr35-mj6f](https://github.com/containerd/containerd/security/advisories/GHSA-p7v4-vr35-mj6f)),
>   checks again whenever containerd restarts, and otherwise takes the wrapper
>   off and marks the node not ready (see the containerd requirement under
>   [Node & Cluster Requirements](#node--cluster-requirements)). Residual
>   risks: while the agent isn't running, nothing checks containerd; normally
>   up to about 10 seconds after containerd restarts unsafe; a node the agent
>   left keeps the wrapper (see
>   [Removing a node from CRIU](#removing-a-node-from-criu)); a node's own
>   CRIU elsewhere on containerd's `PATH` stays; restore placement doesn't
>   consider a node's `criu-ready` yet, so a replacement can land on a refused
>   node and start cold; an agent that starts during
>   an API server outage checks containerd only once it reaches the API
>   server; a vendor build is judged by the version and configuration it
>   reports.
> - **Agent RBAC Breadth (`pod-migrate-psengine-agent`):** The node DaemonSet holds
>   cluster-wide `pods` (`get`, `list`, `watch`, `update`, `patch`), `nodes` (`get`,
>   `patch`), and `nodes/checkpoint` (`create`) permissions to annotate restored pods
>   with `pod-migrate.io/psengine-restore` (and, on a failure,
>   `pod-migrate.io/psengine-restore-reason`) and trigger Kubelet container checkpoints.
> - **Residual Dual-Start Window:** If the holder container downward-API poll times out
>   or falls through to cold-start execution before sibling restore initiates, a residual
>   dual-start race window exists where both cold-started app processes and restored CRIU
>   processes could execute concurrently.
> - **Known follow-ups:**
>   - `cmd/holder`: downward-API volume propagation lag after gate removal can
>     exceed the initial 2s `ps-name` poll window and trigger a cold-start
>     fallback before the annotation projects into `/pminfo/annotations`.
>   - `internal/node/node.go`: `Bootstrap` installs `/usr/local/sbin/criu`
>     (on COS, a bind mount over `/usr/local`) and `/etc/criu/runc.conf` on the
>     host node; removing the DaemonSet does not automatically uninstall those
>     host files or remove that bind mount.

`engines/criu` is a standalone snapshot engine for the `gke-labs/pod-migration`
controller that implements the snapshot engine CustomResource contract
(`criu.podmigration.gke.io/v1` by default; see [API group](#api-group)) for
single-container `runc` pods using [CRIU](https://criu.org/).

## Architecture

The CRIU snapshot engine consists of three binaries built from this Go module
(`github.com/gke-labs/pod-migration/engines/criu`):

1. **`cmd/engine` (cluster controller + mutating webhook):**
   - Runs a startup preflight (`psengine.Preflight`) before it serves
     anything. It refuses to start if the contract CRDs of its API group are
     missing or owned by another provider (for example, if `--api-group` is
     overridden to `podsnapshot.gke.io` on an addon-enabled cluster).
   - Reconciles `PodSnapshotPolicy` objects labeled
     `pod-migrate.io/engine: criu`, probing the referenced
     `PodSnapshotStorageConfig` GCS bucket and publishing `Ready=True` +
     `ScopeSingleContainer=True`.
   - Reconciles `PodSnapshotManualTrigger` objects for pods matching a `Ready`
     CRIU policy, materializing a `PodSnapshot` work order and setting
     `status.snapshotCreated.name`. It decides eligibility once, when it
     creates the work order: an ineligible pod's order gets no bucket and is
     marked `Refused` (or `Failed` if storage can't be resolved). An order
     with a bucket belongs to the node agent: the controller's later passes
     don't re-check eligibility, and write only the non-terminal `Pending`
     (or, once the trigger is deleted, `CancelRequested`) onto it (#218). A
     trigger re-created for the same pod instance takes over an unfinished
     work order without a new eligibility check. A work order that an
     earlier instance of the trigger left with an outcome (`Ready`, `Failed`,
     `Refused` or `Cancelled`) is deleted instead, and the trigger gets a new
     one once it's gone (#262). `CheckpointTimedOut` is left as it is. A work
     order that a job or pod still uses is never deleted. The engine checks
     live for a PodMigrationJob whose `status.snapshotRef` names it, and for
     a pod whose restore order names it and hasn't finished restoring. If
     that job owns the trigger (the job created its trigger again), the
     trigger takes the work order over and is answered with it. Otherwise
     the trigger stays unanswered and is looked at again every 30 s, so its
     job waits until its migration timeout and falls back to a cold
     eviction. A work order from before the trigger UID was recorded is
     answered as before in that case. The trigger records why: a
     `WorkOrderInUse` Warning event naming the work order and the job or
     pod that uses it. Look for it with
     `kubectl describe podsnapshotmanualtrigger <name>` when a job timed out
     in `Snapshotting`.
   - Serves `/psengine-restore-inject` to speculatively inject the `holder`
     initContainer and command wrapper into CRIU-routed gated replacement pods
     at `CREATE` (checking single-container `runc`/default pod shape in memory
     first so `gVisor`, sidecar, `hostNetwork`, and ungated pods short-circuit
     with zero API reads, then reading the assigned `PodMigrationJob` to verify
     `pod-migration.gke.io/engine: criu` so other engines' pods are never touched).
2. **`cmd/agent` (privileged node DaemonSet):**
   - At startup (`node.Bootstrap`), first checks containerd for a known unsafe
     restore path (contract clause C10 R4; see the containerd requirement under
     [Node & Cluster Requirements](#node--cluster-requirements)): until a check
     finds none, it installs nothing and marks the node
     `pod-migrate.io/criu-ready: false`. Then it installs a self-contained CRIU >= 4.2.1
     bundle (older CRIU fails dumps on Linux >= 6.16; the image builds it from
     Debian forky pinned to a snapshot.debian.org timestamp)
     into `/var/lib/pod-migrate/criu-bundle` and `/usr/local/sbin/criu`
     (on COS, under `/home/kubernetes/bin`; see [Node images](#node-images)),
     writes `/etc/criu/runc.conf`, runs `criu check --all` in the host namespaces via
     `nsenter` (controlled by `PODMIG_CRIU_CHECK`, default: `all`), verifies containerd readiness (inspecting containerd's process
     PATH or shim PATH and ensuring `enable_criu != false` in containerd configuration
     before declaring the node ready), and stamps `pod-migrate.io/criu-ready` and
     `pod-migrate.io/criu-version` on the `Node`.
     The node reaches `pod-migrate.io/criu-ready: true` if core checkpoint/restore features
     pass and all required feature probes pass (`cgroupns`, `fdinfo_lock`, `mem_dirty_track`,
     `seccomp_filters`, `seccomp_suspend`, and `uffd`). Missing optional features (such as
     `timer_cr_ids` or `pagemap_scan_guard_pages` on Linux 6.12) are recorded in
     `pod-migrate.io/criu-reason`. Setting `PODMIG_CRIU_CHECK=core` relaxes the kernel check
     to plain `criu check` (core C/R features only).
     If containerd cannot resolve CRIU on its PATH/shim PATH, or CRIU is disabled
     by configuration, or containerd cached a failed CRIU lookup, or the CRIU
     containerd resolves is older than 4.2.1 (the bundle's minimum: older CRIU
     fails dumps on Linux >= 6.16), or a required kernel feature is missing, the agent marks
     the node `pod-migrate.io/criu-ready: false` with reason and remediation
     annotations (`pod-migrate.io/criu-reason` and `pod-migrate.io/criu-remediation`).
     This prevents orchestrators from dispatching checkpoints to nodes where containerd
     would poison its CRIU lookup cache (#130), or dump with a CRIU too old for
     the kernel.
     The readiness check reads containerd's main configuration file (from
     `--config` / `-c` or default `/etc/containerd/config.toml`) for
     `enable_criu` and the shim `PATH`, without its `imports` / `conf.d`
     drop-ins; the restore path check asks the running containerd for the CRI
     configuration it runs with instead (CRI `Status`, what `crictl info`
     shows).
     The agent mounts `/run/containerd` and probes containerd's socket every
     10s. Once containerd restarts, the agent detects the new socket inode and
     checks the node again, ready or not: containerd's restore paths first, then
     readiness and the kernel checks, and sets `pod-migrate.io/criu-ready` from
     the result.
   - Reconciles `PodSnapshot` work orders scheduled on its node
     (`psengine.NodeSnapshotReconciler`): implements the `Frozen` fencing mode
     (contract clause C4, #148). Pauses (freezes) the source container task via
     containerd before the checkpoint and records `SourceFrozen=True` on the
     `PodSnapshot`. Drives the kubelet `ContainerCheckpoint` API, captures the
     source container's OCI spec, uploads `spec.json`, `checkpoint.tar`, and a
     signed `manifest.json` (see [Archive signing](#archive-signing)) to GCS
     as its own service account (see [Storage credentials](#storage-credentials))
     with MD5/size verification, and marks the
     `PodSnapshot` `Ready=True` while keeping the source container frozen for
     cold eviction by the controller (eliminating lost acknowledged writes and
     empty-state restarts). Note: the controller does not read `SourceFrozen` yet
     (pending under #148); currently the Stopped rule covers it. While frozen
     through dump, upload, and eviction, liveness probes can fail and trigger container
     restarts, and eviction waits out the termination grace period since `SIGTERM`
     is not delivered to a paused task. If a kubelet checkpoint times out,
     `CheckpointTimedOut` is recorded and the source is not thawed—it stays frozen until
     eviction (C9). The kubelet can still write the tar after the call timed
     out, so the agent records each kubelet checkpoint request in
     `/var/lib/pod-migrate/checkpoint-requests/` before sending it, and keeps
     the record when the call timed out, got no usable reply, or failed in the
     runtime (a 5xx, which can leave a partial tar). At startup and
     every 5 minutes it removes the tar such a request left: a file directly in
     `/var/lib/kubelet/checkpoints` whose name matches the record's pod,
     namespace, container and start time (within 10 s), once the request is
     more than 210 s old (the 150 s client timeout plus a minute) and the tar
     hasn't changed for a minute. It then drops the record, and drops a record
     whose tar never appears after an hour. It never removes a tar it handed to
     an upload that is still running. Other users of the kubelet checkpoint API
     share that directory, and their tars match no record, with one exception:
     the kubelet joins namespace and container with a dash, so another
     container whose names join the same way, checkpointed within those 10 s,
     matches too. A tar that fails validation is removed at once, again only if
     it is directly in that directory. On any failure or cancel path, the agent thaws
     (unfreezes) the source container task via containerd using a fresh bounded
     context before reporting terminal `Failed` or `Cancelled`. If thawing
     succeeds, it clears `SourceFrozen` so the workload continues serving. If thawing
     fails, `SourceFrozen=True` remains recorded and the agent retries thawing
     without re-running the checkpoint, ensuring the controller keeps the fence until
     the source is verifiably thawed or cold-evicted. An agent restart mid-checkpoint
     now thaws the source and settles that migration as `Failed` rather than re-running it.
     On startup, the agent sweeps `PodSnapshot`s on its node with `SourceFrozen=True`
     and reconciles any that are not `Ready` or `CheckpointTimedOut` (resuming tasks left paused
     if an agent crashed or restarted, while guarding against racing in-flight work orders).
     If the `PodSnapshotManualTrigger` is deleted first, the engine controller
     sets `Checkpoint=Unknown` with the reason `CancelRequested` (on a work
     order without a bucket, which no agent acts on, it records `Cancelled`
     itself), and the agent
     also reads the trigger itself before the checkpoint and right before
     committing. A cancelled agent starts nothing new. It waits for an in-flight
     kubelet checkpoint to return, because cancelling the call doesn't end the
     freeze. It aborts uploads and thaws the source container. It then
     marks `Checkpoint` and `Ready` `False` with the reason `Cancelled`
     (contract clause C9, #106). The agent needs `get` on
     `podsnapshotmanualtriggers` for this. If the dump outlasts the
     orchestrator's 30 s settle wait, the orchestrator keeps the source fenced
     and cold-evicts it. The agent waits up to 150 s for the kubelet
     checkpoint call, past the kubelet's default 2 min CRI deadline. A call
     that still times out is recorded as `Checkpoint=Unknown` with the reason
     `CheckpointTimedOut`, never `Failed` or `Cancelled`, because the dump may
     still be running, and past the CRI deadline containerd can leave the
     source frozen until it is resumed by hand. The snapshot then never
     settles, so the orchestrator keeps the source fenced and cold-evicts it
     instead of unfencing it. The agent never overwrites
     an outcome already recorded on the `PodSnapshot`. The engine controller
     labels each `PodSnapshot` `gke-pod-snapshot-triggered-by: <trigger>` (when
     the trigger name fits in a label value), so the orchestrator finds
     unfinished snapshots after the trigger is deleted.
   - Records the source node's facts with each checkpoint, so that the
     orchestrator places the restore only on a compatible node ([#257](https://github.com/gke-labs/pod-migration/issues/257),
     see [Restore placement](#restore-placement)).
     The agent gathers them just before it freezes the source and writes
     them twice: as `sourceNode` in `manifest.json`, next to the archive, and
     as `status.sourceNode` on the `PodSnapshot`, in the same status write
     that marks it `Ready=True`. The orchestrator can read the `PodSnapshot`
     without access to the bucket. The fields are `arch` (the agent's
     architecture as Go names it, `amd64` or `arm64`, matching the node's
     `kubernetes.io/arch` label), `cpuVendor` (the
     `vendor_id` line of `/proc/cpuinfo`, absent on arm64), `cpuModel` (the
     `model name` line of `/proc/cpuinfo`, absent on arm64, which has no such
     line), `cpuFeatures` (the `flags` (x86) or `Features` (arm64) lines, the
     union across processors, sorted, raw: on x86 they include kernel and
     mitigation flags), `kernelVersion` (`/proc/sys/kernel/osrelease`),
     `criuVersion` (the CRIU bundle's `VERSION` file), `runcVersion`
     (`runc --version` in the host mount namespace, on the `PATH` the agent's
     restores use, which may not be the runc containerd is configured with)
     and `containerdVersion` (containerd's version API, without the leading
     `v`), plus `placementLabels`, the node label format the agent publishes
     (`v1`). Every probe is best effort and bounded: a fact the agent can't read
     is left out, and never fails the checkpoint. A failed checkpoint records
     nothing on the `PodSnapshot`; one that fails at the commit point has
     already uploaded its manifest, facts included. The restore node itself
     still checks only `cpuFamily`.
   - Publishes its own node's facts on the `Node`, as labels for restore
     placement and annotations for people (see [Restore placement](#restore-placement)).
   - Reconciles replacement pods on its node carrying the restore order,
     `<group>/ps-name` (`psengine.NodeRestoreReconciler`): downloads the
     archive's `manifest.json` from GCS and verifies its signature and
     bindings before anything else (see [Archive signing](#archive-signing)),
     then downloads and SHA-256 verifies the rest of the archive, checks CPU family compatibility,
     prepares an overlayfs rootfs with `rootfs-diff.tar`, rewrites the OCI spec
     (`node.AdaptSpec`), restores the process tree as a sibling `runc` container
     joining the holder's network/IPC/UTS namespaces, and stamps
     `pod-migrate.io/psengine-restore: restored` (or `failed`, with why in
     `pod-migrate.io/psengine-restore-reason`, in the same update).
     On an existing pod in a managed namespace (`pod-migration.gke.io/managed: "true"`),
     only the agent may write these annotations, and only
     once: the `pod-migrate-psengine-restore-status`
     `ValidatingAdmissionPolicy` in `deploy/deploy.yaml` denies every other
     write, change or removal (#233), and a reason next to anything but
     `failed` (#244). To edit them by hand, set the
     `validationActions` of the `ValidatingAdmissionPolicyBinding` of the
     same name to `["Audit"]`, and back to `["Deny"]` afterwards; while it
     is `Audit`, no pod in the cluster is protected. Don't apply
     `deploy/deploy.yaml` again for this, which would also re-apply the
     agent DaemonSet and the engine Deployment. See
     [Changing a Restore Order by Hand](../../README.md#changing-a-restore-order-by-hand).
     The policy names the agent's identity as a literal
     (`system:serviceaccount:pod-migration-criu-system:pod-migrate-agent`):
     an install with another namespace or service account name must change
     it in the policy too, or the agent's own write is denied.
     A pod binding copies its annotations onto the pod without a pod
     update, so another policy, `pod-migrate-psengine-restore-status-on-bind`,
     denies a Binding (`pods/binding` or the older `bindings` resource) that
     carries either annotation, for everyone: the agent never creates a
     Binding. Its binding has the same `Audit` override.
   - **Pod immutability (`pod-migrate-psengine-pod-immutability`):** Another
     `ValidatingAdmissionPolicy` in `deploy/deploy.yaml` denies in-place
     container or init container image changes and new ephemeral containers
     (`pods/ephemeralcontainers`) on running pods in
     `pod-migration-criu-system`. There is no exemption for any user, service
     account or controller: DaemonSet and Deployment rollouts replace pods
     rather than updating their images in place, and label, annotation and
     status updates are unaffected. An install that renames the namespace must
     update the policy's `namespaceSelector` to match. To debug an engine or
     agent pod without attaching an ephemeral container, use
     `kubectl debug node/<node>` on the host or run a separate diagnostic pod
     outside `pod-migration-criu-system`. For an emergency override, set the
     `validationActions` of the `pod-migrate-psengine-pod-immutability`
     `ValidatingAdmissionPolicyBinding` to `["Audit"]`, and back to `["Deny"]`
     afterwards without re-applying `deploy/deploy.yaml`.
3. **`cmd/holder` (static scratch binary):**
   - Seeded into replacement pods via an `initContainer` (`/holder seed`).
   - Wraps the replacement container's entrypoint (`/holder wrap`): reads
     the restore order and `pod-migrate.io/psengine-restore` from a
     downward-API volume, holding the pod sandbox alive when `restored` or
     falling through to `exec` the original command on restore failure/timeout.

## API group

The engine serves its four contract CRs (`PodSnapshotStorageConfig`,
`PodSnapshotPolicy`, `PodSnapshotManualTrigger`, `PodSnapshot`) in one API
group, set with `--api-group` on both `cmd/engine` and `cmd/agent`; the two
must match. The restore order follows the group: the agent restores pods
annotated with `<group>/ps-name`, and the restore webhook passes that key to
`holder wrap` as `--ps-name-annotation` whenever it isn't the holder's
built-in default (`podsnapshot.gke.io/ps-name`). Because the default group is
now `criu.podmigration.gke.io`, `--ps-name-annotation=criu.podmigration.gke.io/ps-name`
is passed by default — use a `holder` image from [#221](https://github.com/gke-labs/pod-migration/pull/221) or later (older holder
images reject `--ps-name-annotation`).

The default group is `criu.podmigration.gke.io` ([#135](https://github.com/gke-labs/pod-migration/issues/135)), separate from the
managed GKE Pod Snapshots addon's `podsnapshot.gke.io` group so both engines run
side by side in the same cluster. When `--runtime-class-engines` routes a
runtime class to `criu` (for example `--migratable-runtime-classes=gvisor,@default`
and `--runtime-class-engines=gvisor=gke-pod-snapshots,@default=criu`) or
`--criu-api-group` is set on `pod-migration-controller`, the controller
registers the `criu` engine (defaulting `--criu-api-group` to
`criu.podmigration.gke.io`) and reconciles CRIU storage configs, policies,
triggers, snapshots, and `criu.podmigration.gke.io/ps-name` restore orders in
that group while keeping `gVisor` workloads on `podsnapshot.gke.io`.
`RestoreInjector` checks literal `""` (`@default`) or `"runc"`
`runtimeClassName` (plus single-container / non-sidecar / non-`hostNetwork`
pod shape) in memory before performing a single `get` on the assigned
`PodMigrationJob` to confirm `pod-migration.gke.io/engine: criu`, and
`deploy/deploy.yaml` restricts `pod-migrate-agent` to Linux, non-`gVisor`
nodes opted in with `pod-migrate.io.node-restriction.kubernetes.io/criu-node=true`.

#### Upgrading an existing CRIU install from `podsnapshot.gke.io`

Read this before upgrading: one wrong order makes every migration cold-start
silently.

- **Silent cold starts.** Before [#135](https://github.com/gke-labs/pod-migration/issues/135),
  a CRIU install ran the controller with stock flags, so its jobs are annotated
  with the `gke-pod-snapshots` engine. The restore webhook now wraps a
  replacement pod only when its job's engine is `criu`. If you keep
  `--api-group=podsnapshot.gke.io` without adding a `criu` route to the
  controller, preflight passes and checkpoints are still taken, but no
  replacement pod is wrapped and every migration cold-starts.
- **Crashlooping replacements.** A `holder` image older than
  [#221](https://github.com/gke-labs/pod-migration/pull/221) rejects
  `--ps-name-annotation`, which every wrapped pod now gets. Rolling the engine
  without its matching holder crashloops replacement pods instead of
  cold-starting them.

Upgrade in this order:

1. Let in-flight migrations finish (no `PodMigrationJob` in `Snapshotting`,
   `Evicting` or `Restoring`).
2. Label every node that should run the CRIU agent with
   `pod-migrate.io.node-restriction.kubernetes.io/criu-node=true`. Cordon
   every node that you leave unlabeled, then drain them now, while their
   agents still run (see **Upgrading an existing install** under
   [Installing on a Test Cluster](#installing-on-a-test-cluster)): the new
   `deploy/deploy.yaml` runs the agent only on labeled nodes, and this
   release's controller starts CRIU migrations only from labeled nodes. Keep
   those nodes cordoned until step 5 is done, and let the migrations that the
   drains start finish, as in step 1, before step 3.
3. Apply the new `deploy/crds.yaml` (`criu.podmigration.gke.io`).
4. Pause node drains and evictions of CRIU workloads until step 5 finishes.
   From step 4 on, the controller sends new CRIU work to the new group while
   the old engine still serves the old one, so a migration that starts in
   between cold-starts.
5. Add a CRIU route to `pod-migration-controller`, for example
   `--runtime-class-engines=@default=criu` (or `<class>=criu` for each class
   CRIU should handle), and keep `--criu-api-group` at its default. Then roll
   `cmd/engine`, `cmd/agent` and the `holder` image together from the same
   release, using the new `deploy/deploy.yaml`. Resume evictions afterwards.
6. Once no migrations are in flight, delete the old CRIU CRDs in
   `podsnapshot.gke.io` (this also removes their objects), then restart
   `pod-migration-controller`. Deleting only the objects isn't enough: the
   controller recreates policy and storage objects in every registered engine's
   group, and once the CRDs are gone its watches on them error until it
   restarts. Only do this on clusters where the GKE Pod Snapshots add-on is
   off: with the add-on on, those CRDs belong to it.

If replacement pods still cold-start after the upgrade, check the engine's
logs: the restore webhook logs each pod it skips because its job isn't routed
to `criu`. It logs at debug level, which is on by default; if you lowered it,
pass `--zap-log-level=debug` to `cmd/engine`.

To stay on `podsnapshot.gke.io` instead (add-on-off clusters only), keep that
group in `deploy/crds.yaml` and `deploy/deploy.yaml`, pass
`--api-group=podsnapshot.gke.io` to `cmd/engine` and `cmd/agent` and
`--criu-api-group=podsnapshot.gke.io` to the controller, and still add the
controller's `criu` route and roll the holder as in step 5.

To run on another custom API group, change the group in
`deploy/crds.yaml` (each CRD's name and `spec.group`) and in the
`deploy/deploy.yaml` RBAC rules of both the engine and the agent (and in
`pod-migration-controller-role` in `controller/deploy.yaml`, which pre-grants
both `criu.podmigration.gke.io` and `podsnapshot.gke.io`), and pass the same
group to `cmd/engine` (`--api-group`), `cmd/agent` (`--api-group`), and
`pod-migration-controller` (`--criu-api-group`). Change the group only when no
migrations are in flight, and roll the controller, the engine, and the agent
together: each wrapped replacement pod has its restore key built into its
command. With `--enable-webhooks=false`, replacement pods aren't wrapped, so
they start cold instead of being restored; also delete the
`pod-migrate-psengine-restore-inject` MutatingWebhookConfiguration then.

## Node & Cluster Requirements

- **Non-production test clusters only (v1):** Coexists with the managed GKE Pod
  Snapshots addon when using the default `criu.podmigration.gke.io` group
  (startup preflight still refuses if `--api-group=podsnapshot.gke.io` is used
  on an addon-enabled cluster, or if CRDs are missing/foreign-owned). Never
  deploy to production clusters until the remaining security requirements
  R1 and R3 (C10 in `docs/design/engine-contract.md`) are met.
- **Workload Identity and a CRIU-only bucket (bucket access):** Workload
  Identity enabled on the cluster, the GKE metadata server
  (`--workload-metadata=GKE_METADATA`) on the node pool that runs the engine
  controller, and a checkpoint bucket that only the CRIU engine uses. The
  node agent and the engine controller use the bucket as their own
  Kubernetes service accounts, never as the nodes' VM service account (see
  [Storage credentials](#storage-credentials)).
- **Node opt-in label:** label every node that should run the CRIU agent with
  `pod-migrate.io.node-restriction.kubernetes.io/criu-node=true` (see
  [Installing on a Test Cluster](#installing-on-a-test-cluster)). The label
  narrows which nodes run `pod-migrate-agent` and hold the archive signing
  keys it mounts, and both the orchestrator and the engine refuse migrations
  from nodes without it. A node can't label itself, but anyone who can update
  `Node` objects can (see section 2 of the
  [threat model](../../docs/threat-model-criu.md#2-privileged-node-agent-analysis--blast-radius)).
- **Node images:** see [Node images](#node-images): Ubuntu and COS
  (`COS_CONTAINERD`) are supported.
- **Linux kernel & runtime:** Nodes running `containerd` 2.x + `runc` with
  kubelet `ContainerCheckpoint` enabled and a kernel passing `criu check`.
- **runc location:** the agent runs the node's own `runc` for restores, looked
  up on `/usr/sbin:/usr/bin:/sbin:/bin:/home/kubernetes/bin:/usr/local/sbin:/usr/local/bin`
  in that order. A node whose `runc` is elsewhere is still marked CRIU-ready,
  but its restores fail and the replacements start cold. Nodes need no CRIU of
  their own: the agent installs its bundled CRIU.
- **CRIU on containerd's path:** if a node has its own CRIU and containerd
  finds it before the agent's `/usr/local/sbin/criu` (earlier on containerd's
  `PATH`, or on the shim `PATH` when one is set), it must be 4.2.1 or newer.
  Otherwise the agent marks the node `pod-migrate.io/criu-ready: false`, and
  its `pod-migrate.io/criu-reason` ends in "older than minimum supported
  version 4.2.1".

  **Upgrading.** An agent from before this requirement accepted any CRIU from
  3.16 on. After the upgrade, a node where containerd finds its own CRIU 3.16
  to 4.2.0 first turns `criu-ready: false`, with a `criu-reason` like this:

  ```text
  criu version 4.1.1 on containerd PATH is older than minimum supported version 4.2.1
  ```

  The controller then stops migrating that node's pods with CRIU, so a drain
  evicts them cold; checkpoints already running and restores aren't affected.
  To list such nodes:

  ```bash
  kubectl get nodes -o custom-columns='NODE:.metadata.name,REASON:.metadata.annotations.pod-migrate\.io/criu-reason' \
    | grep 'older than minimum supported version 4.2.1'
  ```

  To fix a node, make containerd find the agent's `/usr/local/sbin/criu`
  first (put `/usr/local/sbin` earlier on containerd's `PATH`, or on the shim
  `PATH` if one is set) or remove the node's own CRIU, then restart
  containerd. The agent notices the restart and checks the node again.

  Note: `pod-migrate.io/criu-reason` can also appear on ready nodes (`pod-migrate.io/criu-ready: true`)
  when optional kernel features are missing (e.g. `missing optional CRIU features: pagemap_scan_guard_pages, timer_cr_ids`).
  When querying specifically for unready nodes, check `pod-migrate.io/criu-ready: "false"` rather than
  relying solely on the presence of the reason annotation.

- **containerd without a known unsafe restore path (Security Requirement, C10 R4):**
  containerd 2.0.x, 2.2.7 or later 2.2, 2.3.4 or later 2.3, or 2.4 or later,
  with `enable_experimental_restore_via_create` unset or `false`. containerd
  `>= 2.1.0, < 2.2.7` and `>= 2.3.0, < 2.3.4` restore a checkpoint image
  through `CreateContainer` with no way to turn it off, and 2.2.7 and 2.3.4
  do when that option is `true`: CRIU then restores the checkpoint's own
  credentials, capabilities and seccomp state instead of the pod's security
  context
  ([GHSA-p7v4-vr35-mj6f](https://github.com/containerd/containerd/security/advisories/GHSA-p7v4-vr35-mj6f),
  CVE-2026-95837). On a node without a CRIU of its own, containerd runs CRIU
  only because the agent puts its wrapper on containerd's `PATH`, so before it
  installs anything, the agent asks the running containerd for its version
  (its version API, not the kubelet's report on the `Node`) and for the CRI
  configuration it runs with (CRI `Status`, what `crictl info` shows; a file
  edited since containerd started doesn't count until containerd restarts).
  It refuses a version in those ranges, a pre-release (such as `2.2.7-rc.0`),
  a version it can't parse, 1.x, the option set to `true` on any version, a
  release that has the option but doesn't report it, and a CRI configuration
  it can't read. A refused node gets no CRIU from the agent and is marked
  `pod-migrate.io/criu-ready: false`, for example:

  ```text
  pod-migrate.io/criu-reason: containerd 2.2.5 has a known unsafe restore path (GHSA-p7v4-vr35-mj6f: restore through CreateContainer, which this version can't turn off)
  pod-migrate.io/criu-remediation: run containerd 2.0, 2.2.7 or later 2.2, 2.3.4 or later 2.3, or 2.4 or later, and restart it; the agent checks the node again when containerd restarts
  ```

  or, for the option, `containerd 2.3.4 runs with
enable_experimental_restore_via_create = true, ...` and a remediation to
  remove it and restart containerd. The agent checks again whenever
  containerd restarts, the only time its version or configuration changes.
  When a node turns unsafe, or a check at startup or after a containerd
  restart can't reach containerd, the agent deletes its own wrapper from
  containerd's `PATH`, and tries again on each probe if that fails. A `criu`
  it didn't install stays: the reason names one
  at the wrapper's path (`/usr/local/sbin/criu`, or on COS the file behind the
  `/usr/local` bind mount), but a node's own CRIU elsewhere on containerd's
  `PATH` is neither removed nor named, so remove it yourself on such a node.
  The agent then marks the node not ready and stops CRIU work there: a work
  order on the node is `Refused` before its source is frozen, and a
  replacement restored there starts cold, with
  `pod-migrate.io/psengine-restore-reason: NodePostureUnsafe`. These gates
  follow this check only, not the node's other readiness checks: the
  orchestrator checkpoints only on nodes marked CRIU-ready, and a restore has
  the agent run the node's `runc` itself, with its bundled CRIU first on
  `runc`'s `PATH`, so it doesn't depend on containerd finding CRIU. A node
  that fails the kernel check (`criu check --all`) still gets restores, which
  then fail and start cold. Until the agent has found containerd safe and
  installed CRIU (right after it starts, while a check after a containerd
  restart can't reach containerd, or while the install fails), work orders
  and restores on the node wait; a restore waits at most 30 s from when its replacement's holder
  started, then starts cold the same way, and a work order at most 30 s from
  when its PodSnapshot was created, then is `Refused`. Between a containerd
  restart and the agent's next probe (normally within about 10 s), it still goes by its
  last verdict. A vendor build is judged by the upstream version it reports.
  To list refused nodes:

  ```bash
  kubectl get nodes -o custom-columns='NODE:.metadata.name,REASON:.metadata.annotations.pod-migrate\.io/criu-reason' \
    | grep -e 'unsafe restore path' -e 'older than 2.0'
  ```

  **Upgrading.** Before this check, the agent compared only the kubelet's
  version on the `Node` with the ranges, took a pre-release such as
  `2.2.7-rc.0` for its release, and didn't look at
  `enable_experimental_restore_via_create`. After the upgrade, a node can turn
  `criu-ready: false` though containerd didn't change: its version API
  reports a version in those ranges or a pre-release, or containerd runs with
  that option on, or doesn't report it where it exists. Drains then evict
  that node's pods cold. List such nodes with the command above.

- **Workload scope (v1):**
  - Single-container `runc` pods (`len(pod.Spec.Containers) == 1`,
    `runtimeClassName` unset/`""` or literal `"runc"`, and no native sidecar
    `initContainers` with `restartPolicy: Always`).
  - Explicit `command` in the pod spec (required so the `holder` wrapper can
    fall through to a cold start if restore fails). Most Deployments rely on
    the image's entrypoint and set no `command`: with the CRIU engine, such a
    pod is not migrated. It is evicted cold, with a Warning
    `MigrationSkippedIneligible` event on the pod that says why (#273, #275).
  - Non-host-network pods (`hostNetwork: false`); pods declaring
    `hostNetwork: true` are refused across `PSMTReconciler`, `RestoreInjector`,
    and `NodeRestoreReconciler`.
  - Homogeneous CPU family between source and target nodes.
  - Single migration per pod instance: migrating an already-restored CRIU pod
    or holder-injected replacement is refused so the orchestrator falls back
    to a clean cold start without checkpointing the holder wrapper ([#121](https://github.com/gke-labs/pod-migration/issues/121)).
  - The orchestrator checks the pod-level limits above itself before it starts
    a migration (`CRIU.Eligible` in `controller/internal/engine/criu.go`):
    a pod outside them is evicted without a migration, instead of going
    through a `429` and a refused trigger first (#233). The eviction webhook
    and the preemption controller record a Warning `MigrationSkippedIneligible`
    event on such a pod, with the engine's reason (#275).

## Node images

The agent runs on GKE's Ubuntu (`UBUNTU_CONTAINERD`) and Container-Optimized
OS (`COS_CONTAINERD`) node images, and on kind. It installs CRIU through the
host's root, `/proc/1/root` (its DaemonSet has `hostPID`), and picks where
from the host's `/etc/os-release` when it starts:

- **Ubuntu, kind, any other node:** the bundle in
  `/var/lib/pod-migrate/criu-bundle`, the `criu` wrapper in `/usr/local/sbin`.
- **COS (`ID=cos`):** COS mounts its root (`/usr`, `/opt`) read-only and
  `/var` and `/home` `noexec`, and containerd's `PATH` there is
  `/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin` (the shims
  put `/opt/containerd/bin` first), so no directory on it is writable, and
  `/home/kubernetes/bin`, the one writable host path that allows exec, isn't
  on it. containerd 2.x has no option to point runc at another `criu`. So the
  agent installs the bundle in `/home/kubernetes/bin/pod-migrate/criu-bundle`,
  writes the wrapper to `/home/kubernetes/bin/pod-migrate/usr-local/sbin`, and
  bind-mounts `/home/kubernetes/bin/pod-migrate/usr-local` over `/usr/local`,
  which COS ships empty. containerd then finds `/usr/local/sbin/criu`, as on
  Ubuntu.

On COS:

- If the host's `/usr/local` isn't empty and isn't the agent's bind already,
  the agent doesn't cover it: the node is marked
  `pod-migrate.io/criu-ready: false` with a `criu-reason` that starts with
  `criu bundle install failed: host /usr/local isn't empty`. Empty it (or
  unmount what covers it), then restart that node's `pod-migrate-agent` pod.
- The bind mount lasts until the node reboots, and the agent makes it again
  when it starts. Removing the agent leaves it in place; `umount /usr/local`
  on the node removes it.
- `/etc/criu`, on COS's writable `/etc` overlay, is lost at reboot too, and
  rewritten by the agent at startup.

**Upgrading.** Earlier `deploy/deploy.yaml` kept the agent off COS nodes.
With the current `deploy/deploy.yaml`, the agent runs on COS nodes that carry
`pod-migrate.io.node-restriction.kubernetes.io/criu-node=true`, makes the bind
mount there, and marks each labeled node `criu-ready` once it passes its
checks: drains of eligible pods on those nodes then migrate with CRIU instead
of evicting cold.

## What Installing the Engine Changes on a Node

When `pod-migrate-agent` starts on a node, it applies the following modifications:

| Modification                           | Host Location                                                                              | Description                                                                                                                                                                                                                                                                                                                                                                                                           |
| -------------------------------------- | ------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **CRIU Bundle**                        | `/var/lib/pod-migrate/criu-bundle/` (COS: `/home/kubernetes/bin/pod-migrate/criu-bundle/`) | Directory containing self-contained `criu.bin`, bundled shared libraries, dynamic linker, and `VERSION` file.                                                                                                                                                                                                                                                                                                         |
| **CRIU System Wrapper**                | `/usr/local/sbin/criu`                                                                     | Executable wrapper script that launches CRIU via the bundled dynamic linker. On COS it is `/home/kubernetes/bin/pod-migrate/usr-local/sbin/criu`, behind the bind mount below. Deleted where containerd is unsafe or can't be checked (R4).                                                                                                                                                                           |
| **`/usr/local` bind mount (COS only)** | `/usr/local`                                                                               | `/home/kubernetes/bin/pod-migrate/usr-local` bind-mounted over COS's empty, read-only `/usr/local`, until the node reboots (see [Node images](#node-images)).                                                                                                                                                                                                                                                         |
| **Runc Configuration**                 | `/etc/criu/runc.conf`                                                                      | CRIU global configuration specifying `tcp-close`, `skip-in-flight`, `file-validation buildid`, and `file-locks`.                                                                                                                                                                                                                                                                                                      |
| **Checkpoint Request Records**         | `/var/lib/pod-migrate/checkpoint-requests/`                                                | One small JSON file per kubelet checkpoint request that timed out, got no usable reply, or failed in the runtime, so the agent can remove the tar the kubelet writes for it later. Each goes with its tar, or after an hour. If the agent is removed from the node first (uninstall, or the opt-in label removed), the records stay, and so does any tar they would have removed from `/var/lib/kubelet/checkpoints`. |
| **Node Annotations**                   | Kubernetes `Node` metadata                                                                 | Annotated with `pod-migrate.io/criu-ready` (`true` or `false`) and `pod-migrate.io/criu-version`. Stale reason/remediation annotations are cleared on promotion.                                                                                                                                                                                                                                                      |
| **Node Placement Facts**               | Kubernetes `Node` metadata                                                                 | Labelled with `criu.pod-migrate.io/*` and `missing-cpu.criu.pod-migrate.io/*` placement labels, and annotated with `pod-migrate.io/criu-node-facts` and `pod-migrate.io/criu-node-cpu-features` (see [Restore placement](#restore-placement)).                                                                                                                                                                        |
| **Socket Watching**                    | `/run/containerd/containerd.sock`                                                          | Monitored for inode changes to detect containerd daemon restarts and check the node again, ready or not, containerd's restore paths first (C10 R4).                                                                                                                                                                                                                                                                   |

Uninstalling the engine doesn't remove the `Node` labels and annotations: they
stay on each `Node` until you remove them, for example with
`kubectl label node <node> criu.pod-migrate.io/cpu-vendor-` for each label, or
until the node is replaced.

## Storage Security & Bucket IAM Guidance

Because CRIU checkpoint archives contain complete, unencrypted process address spaces (including in-memory tokens, TLS keys, and credentials), storage backends must be secured with the same rigor as Kubernetes Secrets:

1. **A Bucket for the CRIU Engine Alone:** Use a checkpoint bucket that only the CRIU engine uses, and that grants object access to the engine's two Kubernetes service accounts, by UID, and to nobody else, not to the nodes' VM service account either (see [Storage credentials](#storage-credentials); `patches/setup-criu-storage.sh` sets one up). Don't share GKE Pod Snapshots' bucket, which grants its workloads' service accounts. The engine controller needs object create, get and delete for its storage probe and archive garbage collection (#107); without delete, archives are left behind, reported only by events.
2. **Avoid the Default Compute Engine SA:** Do **not** run nodes as the default Compute Engine service account (`<project-number>-compute@developer.gserviceaccount.com`), which often carries broad Project Editor permissions, and don't grant it, or any other node service account, on the bucket.
3. **CMEK Encryption:** Configure Cloud KMS Customer-Managed Encryption Keys (CMEK) on the checkpoint bucket.
4. **Lifecycle Retention:** Apply GCS Object Lifecycle Management rules to automatically delete checkpoint archives after **1 to 7 days**, preventing cold archives from lingering. The engine deletes a job's archive when its `PodSnapshot` is deleted (see Archive garbage collection below); keep the rule as a backstop for archives it leaves behind (including temporary composite upload parts matching `checkpoint.tar.part-*`).

For full threat analysis, blast radius documentation, and restore path verification details, see [Threat Model and Security Guidance for the CRIU Engine](../../docs/threat-model-criu.md) and [SECURITY.md](../../SECURITY.md).

## Storage credentials

The node agent runs with `hostNetwork: true`, where the GKE metadata server
can't tell its requests from the node's and answers as the node's VM service
account, which every workload on the node can use too. So the agent doesn't
get its bucket credentials from the metadata server (contract clause C10 R5,
#244):

- Its DaemonSet projects a token of its own service account,
  `pod-migration-criu-system/pod-migrate-agent`, with the cluster's Workload
  Identity pool as its audience, at
  `/var/run/secrets/pod-migrate/gcs-token/token`. The token lives an hour,
  and the kubelet rotates it.
- When it needs an access token, the agent reads that file again and
  exchanges the token at Google's Security Token Service
  (`https://sts.googleapis.com/v1/token`) for an access token of that service
  account's Workload Identity principal, scoped to
  `https://www.googleapis.com/auth/devstorage.read_write`. It reuses the
  access token until 5 minutes before it expires: a request authenticates
  once, when it starts, so 5 minutes covers clock skew and the request's
  trip with room to spare, for about one exchange an hour. There's no Google
  service account and no impersonation: the bucket grants the principal
  itself.
- The engine controller doesn't run with `hostNetwork`, so it keeps getting
  its token from the metadata server, where GKE Workload Identity serves it
  a token of its own service account,
  `pod-migration-criu-system/pod-migrate-psengine-controller`.

**Requirements.** Workload Identity enabled on the cluster, the GKE metadata
server (`--workload-metadata=GKE_METADATA`) on the node pool that runs the
engine controller, and a bucket for the CRIU engine alone (below). On a node
pool without the GKE metadata server, the controller gets its node's
credentials instead, which the bucket shouldn't grant.

**Install substitutions.** Replace these in `deploy/deploy.yaml`, along with
the images (see [Installing on a Test Cluster](#installing-on-a-test-cluster)):

| Placeholder                | Value                                                                                                                                |
| -------------------------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| `<YOUR_WORKLOAD_POOL>`     | The cluster's Workload Identity pool: `<PROJECT_ID>.svc.id.goog`                                                                     |
| `<YOUR_IDENTITY_PROVIDER>` | The cluster's identity provider: `https://container.googleapis.com/v1/projects/<PROJECT_ID>/locations/<LOCATION>/clusters/<CLUSTER>` |

`<YOUR_WORKLOAD_POOL>` appears twice, as the agent's `WORKLOAD_POOL` and as
the audience of its projected token, which must be the same.

**A bucket for the CRIU engine alone.** Each archive is a full memory dump of
the migrated container, so the bucket must give object access to the
engine's two service accounts and to nobody else. Signing stops a tampered
archive from being restored (see [Archive signing](#archive-signing)), but
not anyone from reading one. That rules out:

- GKE Pod Snapshots' bucket, as `patches/setup-storage.sh` sets it up: it
  grants every service account in the `default` namespace, and the GKE
  service agent.
- A new bucket's default policy, which grants the project's Owners and
  Editors (`roles/storage.legacyBucketOwner` and
  `roles/storage.legacyObjectOwner`) and its Viewers
  (`roles/storage.legacyBucketReader` and `roles/storage.legacyObjectReader`)
  through the project convenience values.

`CRIU_KUBE_CONTEXT=<CONTEXT> patches/setup-criu-storage.sh [PROJECT_ID] [BUCKET_NAME] [REGION]`
sets one up, with `<CONTEXT>` the kubectl context of the cluster that runs the
engine. It grants the bucket to the engine's two service accounts by UID (see
**Bucket principals** below), so it reads their UIDs in that cluster first:
apply `deploy/deploy.yaml`, which creates them, before you run it. It prints
the cluster and the two UIDs, and exits without changing anything if the
service accounts don't exist or the context's cluster is in another project
(if it can't read the cluster's service account issuer, it warns and goes on).
It creates the bucket (by default `<PROJECT_ID>-criu-snapshots`, with
uniform bucket-level access and no soft delete), or checks an existing one
first: if that bucket doesn't use uniform bucket-level access (object ACLs
could still grant access), or grants anyone but the two service accounts (by
UID, or by namespace and name as earlier versions of the script granted them)
and the legacy convenience bindings, such as a namespace's service accounts,
the GKE service agent, the nodes' service account or a service account UID
that is no longer the engine's, the script says why, prints what would fix
it, and exits without changing anything. It never strips a shared bucket.
Otherwise it grants the two service accounts by UID, removes the grants by
name of earlier versions and the four legacy convenience bindings after
printing them (leaving for last the one through which project Editors may
change the bucket's IAM policy), checks that the bucket grants nobody else,
and warns about what the bucket's own policy can't keep out (below). Run it
as a project Owner or Storage Admin who can also read the engine's service
accounts in the cluster. Give each cluster a bucket of its own: a bucket
grants one cluster's service accounts. Then point the PodMigration of each
namespace that only CRIU serves at the bucket (`spec.storage.location: gs://<BUCKET_NAME>/<namespace>/snapshots`
or another path starting with `<namespace>/`, as required by the controller's multi-tenant scoping guardrails).

A namespace that both engines serve (its runtime classes routed partly to
`gke-pod-snapshots` and partly to `criu`) has one storage location for both
engines, on a bucket that has to grant GKE Pod Snapshots' workloads too. So
its CRIU archives can't meet R5 today: anyone that bucket grants can read
them. Serve such a namespace with one engine, or accept that risk until each
engine can have a storage location of its own (a follow-up).

**Bucket principals.** Grant each of the engine's two service accounts
`roles/storage.objectUser` and `roles/storage.bucketViewer` on the CRIU bucket,
by its UID (`patches/setup-criu-storage.sh` does this), with
`<PROJECT_NUMBER>` the number of the project that hosts the cluster:

- `principal://iam.googleapis.com/projects/<PROJECT_NUMBER>/locations/global/workloadIdentityPools/<PROJECT_ID>.svc.id.goog/kubernetes.serviceaccount.uid/<SERVICE_ACCOUNT_UID>`,
  with `<SERVICE_ACCOUNT_UID>` from `kubectl --context=<CONTEXT> -n pod-migration-criu-system get serviceaccount pod-migrate-agent -o jsonpath='{.metadata.uid}'`,
  and the same for `pod-migrate-psengine-controller`.

The script grants principals of the project's own pool,
`<PROJECT_ID>.svc.id.goog`, the `WORKLOAD_POOL` of the install steps. For a
cluster that uses its fleet host project's pool instead, grant them yourself,
with that project's number and pool.

Not by namespace and name
(`.../subject/ns/pod-migration-criu-system/sa/pod-migrate-agent`): every GKE
cluster of the project shares the project's Workload Identity pool (with fleet
Workload Identity Federation, every cluster of the fleet shares the fleet host
project's), and a principal by name matches the same-named service account in
each of them
([identity sameness](https://cloud.google.com/kubernetes-engine/docs/concepts/workload-identity#identity_sameness)).
Any cluster in the pool that has a `pod-migration-criu-system/pod-migrate-agent`,
such as another install of this engine with the default names, could then use
the bucket. A UID belongs to one service account in one cluster. In turn,
deleting and creating either service account again, as reinstalling the
engine, recreating its namespace or `kubectl replace --force` does, gives it a
new UID: the engine can't use the bucket until you run the script again (see
**Upgrading from grants by name** below for what it asks you to remove first).
Until then, checkpoints fail when they upload, the engine controller can't
delete archives, and once it reconciles a PodSnapshotPolicy, as it does when it
starts, the policy turns `Ready=False` with reason `StorageUnwritable` and
evictions go ahead cold.

An install in another namespace, or with other service account names, grants
those instead (the script takes `CRIU_NAMESPACE`, `CRIU_AGENT_SA` and
`CRIU_CONTROLLER_SA`). The nodes' VM service account needs no access to the
bucket.

**What the bucket's own policy can't keep out.** Roles granted on the
project, or above it, that carry `storage.objects` permissions (Storage
Admin, the other `roles/storage.*` roles, custom roles) reach the archives
whatever the bucket's policy says. Once the convenience bindings are gone,
project Owners and Editors have no object access of their own, but they still
have ways in: an Owner can grant itself such a role, and Owners and Editors
can create pods in `pod-migration-criu-system` through GKE IAM, and a pod can
run as either of the engine's service accounts and get its token. The same
goes for anyone with Kubernetes RBAC to create pods, or workloads that create
them, in that namespace, and for the nodes' service account if it has such a
role: the default Compute Engine service account often has Editor. Run CRIU
nodes as a service account without one. The grants by UID keep out the
project's other clusters as long as each of them issues service account
tokens only through a control plane that GKE runs (see section 4 of the
[threat model](../../docs/threat-model-criu.md#4-archive-storage-iam-and-data-protection)).

**Flags.** Each falls back to the environment variable in parentheses:

- `--gcs-credentials` (`GCS_CREDENTIALS`): `workload-identity`, the default,
  or `node`. With `node`, the agent uses the node's VM service account from
  the metadata server, as it did before, and logs a warning at startup.
- `--workload-pool` (`WORKLOAD_POOL`) and `--identity-provider`
  (`IDENTITY_PROVIDER`): the values above. The DaemonSet sets both.
- `--gcs-token-file` (`GCS_TOKEN_FILE`): the projected token, by default
  `/var/run/secrets/pod-migrate/gcs-token/token`.

With `workload-identity`, an agent whose workload pool or identity provider
is empty or still a placeholder, or that can't read its token file, logs why
and exits at startup: it never falls back to the node's service account. It
then gets a first access token in the background, and logs
`checkpoint bucket credentials work: got an access token`, or why not; a
failure doesn't stop it, so an STS outage doesn't crash-loop every agent.
That line means STS accepted the agent's token, not that the bucket grants
the agent: with a bucket that doesn't (one granted to an earlier UID, say),
checkpoints fail when they upload.
Before each checkpoint freezes its source, the agent makes sure it holds a
token that stays usable for 15 minutes, longer than the orchestrator waits
for a checkpoint (`--migration-timeout`, 10 minutes by default), so no
token is fetched while the source is frozen. If it can't get one, the
checkpoint fails with STS's HTTP status and error in its message, never a
token, and `the source container was not touched`.

`STORAGE_EMULATOR_HOST` is for tests only (the kind E2E runs
`fake-gcs-server`). It names a GCS emulator: `host:port`, as Google's client
libraries take it, or a URL such as `http://host:port`. With it set, the
agent sends its bucket requests to that emulator's GCS JSON API
(`<endpoint>/upload/storage/v1` and `<endpoint>/storage/v1`, over plain HTTP
for a bare `host:port`) instead of GCS, with no credentials at all: no
`Authorization` header, and no request to the metadata server or STS. It
skips the `workload-identity` checks, since a test cluster has no Workload
Identity pool, and logs a `WARNING` at startup. Whoever runs that endpoint
controls the archives, so never set it on a real cluster.

**Upgrading.** On a cluster where the agent used the node's VM service
account, move the CRIU engine to a new bucket. The current
`deploy/deploy.yaml` runs the agent only on nodes labeled
`pod-migrate.io.node-restriction.kubernetes.io/criu-node=true`, so first label
the nodes that keep the agent, and drain the ones you leave unlabeled, as in
**Upgrading an existing install** under
[Installing on a Test Cluster](#installing-on-a-test-cluster)
(`rollout status` reports success even when no node runs the agent).

1. Let in-flight CRIU migrations finish.
2. Set up a bucket for the CRIU engine alone with
   `CRIU_KUBE_CONTEXT=<CONTEXT> patches/setup-criu-storage.sh <PROJECT_ID> <BUCKET_NAME> <REGION>`.
   The engine's two service accounts exist from the earlier install, so the
   script can read their UIDs before you apply the new `deploy/deploy.yaml` in
   step 4. For a bucket that only the CRIU engine already uses, you can grant
   the two service accounts yourself instead, by UID, and remove its legacy
   convenience bindings, and any grants to them by name, as the script does:
   ```bash
   for sa in pod-migrate-agent pod-migrate-psengine-controller; do
     uid=$(kubectl --context=<CONTEXT> -n pod-migration-criu-system get serviceaccount "${sa}" -o jsonpath='{.metadata.uid}')
     [ -n "${uid}" ] || { echo "can't read the UID of ${sa}" >&2; break; }
     for role in roles/storage.objectUser roles/storage.bucketViewer; do
       gcloud storage buckets add-iam-policy-binding gs://<BUCKET_NAME> --role="${role}" --condition=None \
         --member="principal://iam.googleapis.com/projects/<PROJECT_NUMBER>/locations/global/workloadIdentityPools/<PROJECT_ID>.svc.id.goog/kubernetes.serviceaccount.uid/${uid}"
     done
   done
   ```
   Make sure the engine controller's node pool runs the GKE metadata server.
3. Point the PodMigration of each namespace that only CRIU serves at the
   bucket (`spec.storage.location`).
4. Apply the new `deploy/deploy.yaml` with both substitutions, and wait for
   `kubectl -n pod-migration-criu-system rollout status ds/pod-migrate-agent`.
5. Check that the new bucket works. It grants neither the nodes nor anyone
   else, so only the engine's own identities can use it:
   - each agent logs `checkpoint bucket credentials work: got an access token`
     at startup, so STS accepted its token;
   - a test migration in a namespace that only CRIU serves checkpoints and
     restores, so the agents read and write the new bucket;
   - once that migration's PodSnapshot is deleted (after the controller's
     `--snapshot-retention`), no `ArchiveDeleteFailed` event follows, so the
     engine controller deletes from the new bucket too.
6. Delete the CRIU archives left in the old bucket by hand. Before the
   switch, list the CRIU PodSnapshots and delete only their prefixes,
   `gs://<OLD_BUCKET>/<OLD_PATH>/<SNAPSHOT>/`: GKE Pod Snapshots' archives
   can share `<OLD_PATH>`. The
   engine deletes an archive from the bucket that its work order recorded,
   as the engine controller, which the old bucket may not grant: the
   archives of PodSnapshots from before the switch can stay behind, and each
   is a memory dump.
7. Only then remove the nodes' access to the bucket the agent used before:
   for each role that `gcloud storage buckets get-iam-policy gs://<OLD_BUCKET>`
   shows for the nodes' service account, run
   `gcloud storage buckets remove-iam-policy-binding gs://<OLD_BUCKET> --member=serviceAccount:<NODE_SERVICE_ACCOUNT> --role=<ROLE> --all`.

**Upgrading from grants by name.** Earlier versions of
`patches/setup-criu-storage.sh`, and the manual steps in earlier versions of
this README, granted the engine's service accounts by namespace and name,
which same-named service accounts in the project's other clusters match too
(see **Bucket principals** above). Run the current script on such a bucket,
with `CRIU_KUBE_CONTEXT` set to the engine's cluster: it grants the two
service accounts by UID first and then removes the grants by name, so the
engine shouldn't lose access in between. Any other cluster of the project
that used the bucket through those grants, such as a second install with the
default names, does lose it: give each such cluster a bucket of its own
first. If the script refuses because the bucket grants others too, it isn't
a bucket for the CRIU engine alone: move the engine to one, as in
**Upgrading** above, or at least grant the two service accounts by UID as in
its step 2, then remove each grant by name with
`gcloud storage buckets remove-iam-policy-binding gs://<BUCKET_NAME> --member=principal://iam.googleapis.com/projects/<PROJECT_NUMBER>/locations/global/workloadIdentityPools/<PROJECT_ID>.svc.id.goog/subject/ns/pod-migration-criu-system/sa/<SERVICE_ACCOUNT> --role=<ROLE> --all`.

IAM takes up to a few minutes to apply a change everywhere
([access change propagation](https://cloud.google.com/iam/docs/access-change-propagation)).
The engine controller probes the bucket only when it reconciles a
PodSnapshotPolicy, so once the change has applied and no CRIU migration is in
flight, restart it to see its access right away:
`kubectl --context=<CONTEXT> -n pod-migration-criu-system rollout restart deploy/pod-migrate-psengine`.
Then check the bucket with the test migration and garbage collection checks
of step 5 above.

Run the script the same way whenever either service account is deleted and
created again: it lists the grants to the old UID, with the commands that
remove them, and exits without changing anything. Run it again once they're
gone, and it grants the new UID. Then check that the policies are Ready again
(`kubectl --context=<CONTEXT> get podsnapshotpolicies.criu.podmigration.gke.io -A`);
if one still shows `StorageUnwritable` once the grants apply, restart the
engine controller as above.

## Archive signing

Anyone who can write to the checkpoint bucket could otherwise replace an
archive and its manifest together, or copy a genuine archive into another
snapshot's prefix, and have it restored as root on a node. So the node agent
signs each archive's manifest with a key that workloads can't read, and binds
the archive to the restore it belongs to (contract clause C10 R2, #244):

- `manifest.json` is a [DSSE](https://github.com/secure-systems-lab/dsse)
  envelope (payload type
  `application/vnd.gke-labs.pod-migration.criu-manifest.v1+json`). Its payload
  is the manifest, and its signature is an HMAC-SHA256 over DSSE's
  pre-authentication encoding of the payload, with the key that `keyid` names.
- The manifest carries the SHA-256 and size of `checkpoint.tar` and the
  SHA-256 of `spec.json`, and binds the archive to the snapshot, its
  namespace, the source pod's name and UID, the container, the bucket and
  path, the UID of the PodMigrationJob that controls the work order's
  trigger, and the cluster (the UID of its `kube-system` Namespace, which the
  agent reads at startup; it exits if it can't). It also records the trigger
  (name and UID), which the restore doesn't check: the job UID ties the
  archive to its job, and a job that creates its trigger again takes its own
  work order over (#262).
- An agent that can't sign fails a work order before it freezes the source:
  `Checkpoint=False`, reason `Failed`, with a message that says why
  (`archive signing key not configured on the node agent`, or that the agent
  doesn't know the cluster UID) and ends `the source container was not
touched`. The migration then falls back as for any failed checkpoint.
- The agent never commits an archive that no restore would accept. Right
  before it signs the manifest, it reads the work order and its trigger past
  the cache, and takes the job from the trigger's controller reference. A
  trigger or work order that was deleted, or is being deleted, cancels the
  checkpoint (`Cancelled`). A trigger created again under the same name that
  hasn't taken the work order over yet is read again for a few seconds,
  while the take-over lands (#262). If no job can be bound (the trigger has
  no PodMigrationJob controller, or the take-over never lands), the
  checkpoint fails before `manifest.json` is uploaded. At the commit point,
  the agent reads the trigger again by name: if another PodMigrationJob
  controls it by then, the checkpoint fails rather than commit. A trigger
  that the same job created again commits, taken over or not. Each failure
  or cancel thaws the source.
- The restoring agent downloads `manifest.json` first and verifies its
  signature with its keys. It then compares every binding with its own work
  order, with the PodMigrationJob that the replacement is assigned to
  (`pod-migration.gke.io/assigned-pmj`), and with its own cluster. Only then
  does it download `spec.json` and `checkpoint.tar`, which must match the
  signed digests. An envelope with more than 8 signatures is refused as
  malformed, before any signature is checked.

**Creating the key.** Create it when you install the engine (see
[Installing on a Test Cluster](#installing-on-a-test-cluster)), and before
you apply a `deploy/deploy.yaml` with archive signing to an existing install
(see Upgrading below):

```bash
kubectl create secret generic pod-migrate-archive-signing-keys \
  -n pod-migration-criu-system \
  --from-literal=k1="$(openssl rand -base64 48)"
```

Each entry of the Secret is one key. Its name is the key ID (letters, digits,
`.`, `_` and `-`, up to 63 characters, starting with a letter or digit), and
its value, without surrounding whitespace, is the key: at least 32 bytes. The
DaemonSet mounts the Secret read-only at `/etc/pod-migrate/archive-signing`
(`--archive-signing-keys-dir`), and the agent's pods don't start without it.
The agent signs with the key that `--archive-signing-key-id` names, or with
the only key when the flag is empty (the default), and verifies with every
key. It reads the keys once, at startup: restart the agents after you change
the Secret. Every agent of the cluster shares the keys, so any node can
restore a checkpoint from any other. Only the agent mounts the Secret; keep
`get` on Secrets in `pod-migration-criu-system` away from workloads and
tenants.

**Setting the signing key ID.** The agent's container in `deploy/deploy.yaml`
has no `command` or `args`, and the agent image's entrypoint is the agent
binary (`ENTRYPOINT ["/agent"]`), so arguments you add go to the agent. Set
the flag with a JSON patch, which rolls the DaemonSet (the `add` operation
replaces `args` if there are any, so include any other flags you pass), then
wait for the rollout:

```bash
kubectl -n pod-migration-criu-system patch daemonset pod-migrate-agent --type=json \
  -p='[{"op":"add","path":"/spec/template/spec/containers/0/args","value":["--archive-signing-key-id=k1"]}]'
kubectl -n pod-migration-criu-system rollout status ds/pod-migrate-agent
```

If the flag names a key that isn't in the Secret, the agent still verifies
archives with the keys it has, but it has none to sign with: it logs
`NO ACTIVE ARCHIVE SIGNING KEY` and fails every checkpoint before it freezes
the source (`archive signing key not configured on the node agent`). So does
an agent that starts with several keys and no `--archive-signing-key-id`.

**Rotating the key.** Since the agent reads the keys only at startup, do these
steps in order, and wait for
`kubectl -n pod-migration-criu-system rollout status ds/pod-migrate-agent` to
finish after each one. For an immediate replacement when a key may have been
exposed (which removes the old key at once and lets in-flight migrations fall
back to a cold start), see
[docs/runbooks/criu-archive-signing-key-replacement.md](../../docs/runbooks/criu-archive-signing-key-replacement.md).

1. Pin the current key: set `--archive-signing-key-id=k1` as above, which rolls
   the agents.
2. Add the new key and restart the agents. Each then holds both keys, and
   still signs with `k1`:
   ```bash
   kubectl -n pod-migration-criu-system patch secret pod-migrate-archive-signing-keys \
     --type=merge -p "{\"stringData\":{\"k2\":\"$(openssl rand -base64 48)\"}}"
   kubectl -n pod-migration-criu-system rollout restart ds/pod-migrate-agent
   ```
3. Switch the flag to the new key, which rolls the agents. Every agent already
   holds both keys, so restores keep working while it rolls. The `replace`
   operation overwrites the whole `args` list, so add any other flags you pass
   to the agent (such as `--api-group`) to `value`:
   ```bash
   kubectl -n pod-migration-criu-system patch daemonset pod-migrate-agent --type=json \
     -p='[{"op":"replace","path":"/spec/template/spec/containers/0/args","value":["--archive-signing-key-id=k2"]}]'
   ```
4. Once archives signed with `k1` have expired (their migrations have
   finished, or the bucket's lifecycle rule has deleted them), remove `k1`
   and restart the agents:
   ```bash
   kubectl -n pod-migration-criu-system patch secret pod-migrate-archive-signing-keys \
     --type=json -p='[{"op":"remove","path":"/data/k1"}]'
   kubectl -n pod-migration-criu-system rollout restart ds/pod-migrate-agent
   ```

**What a refused archive looks like.** The replacement starts cold. The agent
stamps `pod-migrate.io/psengine-restore: failed` and, in the same update,
`pod-migrate.io/psengine-restore-reason`, records a Warning `RestoreFailed`
event on the pod with the reason and the details (`kubectl describe pod`), and
the PodMigrationJob concludes `SucceededWithoutRestore` with the reason
`FallbackToColdStart` and a message such as
`CRIU snapshot restore failed; replacement fell back to cold start (annotation pod-migrate.io/psengine-restore=failed (reason ArchiveSignatureInvalid))`.
Neither the event nor the annotation names key IDs or cluster UIDs; the
agent's log does. The reasons:

| Reason                         | Meaning                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| ------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ArchiveSigningKeyUnavailable` | The restoring agent has no archive signing keys (see its log).                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `ArchiveSignatureInvalid`      | `manifest.json` is malformed, unsigned (for example written by an agent from before archive signing), signed with a key the agent doesn't hold, or its signature doesn't match.                                                                                                                                                                                                                                                                                                                                                 |
| `ArchiveBindingMismatch`       | A genuine archive, bound to another snapshot, pod, location, job or cluster.                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `ArchiveDigestMismatch`        | `spec.json` or `checkpoint.tar` doesn't match the digests in the signed manifest.                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `ArchiveRejected`              | The archive exceeded a download, unpack or `rootfs-diff.tar` byte, entry, name-length or header-metadata limit, contained a disallowed entry (`..` traversal, absolute path, symlink, hardlink, device node, FIFO, or sparse entry), or `checkpoint.tar` was unreadable or missing required checkpoint files. The `rootfs-diff.tar` limits are checked only here, at restore, not when the checkpoint is taken. Truncated or corrupt `rootfs-diff.tar` streams and other malformed-archive errors still report `RestoreFailed`. |
| `NodePostureUnsafe`            | The node's containerd has a known unsafe restore path, or wasn't confirmed safe with CRIU installed within 30 s (C10 R4); see the node's `pod-migrate.io/criu-reason`.                                                                                                                                                                                                                                                                                                                                                          |
| `RestoreFailed`                | Any other failure.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |

**Upgrading.** An agent from before archive signing can't read a signed
manifest, and an agent with it refuses an unsigned one, so a migration whose
checkpoint and restore run on agents of different versions starts cold, and
so does every restore from an archive written before the upgrade. The
current `deploy/deploy.yaml` runs the agent only on nodes labeled
`pod-migrate.io.node-restriction.kubernetes.io/criu-node=true`, so first label
the nodes that keep the agent, and drain the ones you leave unlabeled, as in
**Upgrading an existing install** under
[Installing on a Test Cluster](#installing-on-a-test-cluster)
(`rollout status` reports success even when no node runs the agent). On an
existing install:

1. Let in-flight migrations finish, and don't drain CRIU nodes or start CRIU
   migrations until step 4 is done.
2. Create the `pod-migrate-archive-signing-keys` Secret (see Creating the key)
   before you apply the new `deploy/deploy.yaml`. The agent's pods don't start
   without it, so otherwise the rolling update replaces the agent on the first
   node with a pod that waits for the Secret, and stops there, leaving that
   node without an agent.
3. Apply the new `deploy/deploy.yaml`.
4. Wait for `kubectl -n pod-migration-criu-system rollout status ds/pod-migrate-agent`.

**What it doesn't cover.** Anyone who can read Secrets in
`pod-migration-criu-system`, or who compromises a node agent (each agent holds
the keys), can sign an archive. Signing doesn't stop anyone from reading an
archive, either: that takes a bucket that only the CRIU engine uses and that
grants object access to its two service accounts alone (see
[Storage credentials](#storage-credentials)). Even then, anyone who can get a
token for either of them (create pods, or workloads that create them, in
`pod-migration-criu-system`, exec into the agent's pods, or create
`serviceaccounts/token` for them), who has storage access through the
project, or who compromises a node, can still read archives, and delete or
corrupt them, which forces cold starts.

## Archive garbage collection

The orchestrator deletes a job's `PodSnapshot` once it's done with the
checkpoint: once the job is `Succeeded` (restore verified or inferred) or
`Failed`, after the controller's `--snapshot-retention` (#107, contract clause C9). The engine owns the
archive, so `cmd/engine` deletes it. The controller's orphan sweep also deletes
labelled `PodSnapshot`s whose job is gone (`--orphan-snapshot-sweep-interval`,
`--orphan-snapshot-min-age`), and the engine handles those the same way:

- Every CRIU `PodSnapshot` carries the `pod-migrate.io/archive-cleanup`
  finalizer. The engine controller adds it when it creates the work order,
  and adds it to `PodSnapshot`s created before the upgrade, so their archives
  are deleted with them too.
- When a `PodSnapshot` is deleted, the engine deletes `manifest.json` (first,
  since it marks an archive complete), `checkpoint.tar` and `spec.json` under
  `gs://<bucket>/<path>/<snapshot>/`, then removes the finalizer. The bucket
  and path come from the work order itself, so a deleted
  `PodSnapshotStorageConfig` doesn't matter. A missing object or bucket is
  success. A work order without a bucket (refused, or no storage) has no
  archive and is released right away.
- A work order without an outcome may still be uploading. Deleting it cancels
  it (the node agent treats a `PodSnapshot` being deleted as a cancel), and
  the engine waits up to 5 minutes (the agent's 150 s kubelet checkpoint wait
  plus the upload) for the agent to record the outcome before
  it deletes the archive, so an upload in flight can't write objects after
  the delete.
- A delete that fails (for example a missing bucket permission) is retried
  with backoff, from 1 s up to 1 min, with an `ArchiveDeleteFailed` Warning
  event on the `PodSnapshot`. After `--archive-gc-give-up` (default `10m`)
  from the first failed attempt (kept in memory, so an engine restart starts
  it over), the engine removes the finalizer anyway and records an
  `ArchiveDeleteAbandoned` Warning event naming the archive left in the
  bucket. So deleting a namespace never wedges on the finalizer while the
  engine controller runs. Metric: `pm_psengine_archive_gc_total{result}`
  (`deleted`, `no_archive`, `failed`, `abandoned`).
- A trigger re-created for the same pod instance never gets a `PodSnapshot`
  that's being deleted; it waits until it's gone and gets a new work order.
  It also never gets one that an earlier instance of the trigger left with an
  outcome: the engine controller deletes that one first (#262). So a bucket
  delete that keeps failing holds up the next migration of the same pod until
  the give-up bound, and that job may time out and fall back to a cold
  eviction. While it waits, the trigger has a `WaitingForWorkOrderDeletion`
  Normal event naming the work order.
- Each of these waits is recorded once per trigger, not on every 2 s or
  30 s look, and again every 10 min while it goes on, so it outlives the
  apiserver's event TTL (`--event-ttl`, 1 h by default). A different work
  order or user, or a trigger created again, records it again at once. The
  engine remembers what it recorded in memory, so a restart records a wait
  once more.
- The engine controller needs `update`, `patch` and `delete` on `podsnapshots`,
  and `list` on `podmigrationjobs` for the in-use check (in
  `deploy/deploy.yaml`), and `storage.objects.delete` on the bucket, which
  its storage probe already uses.

**Uninstalling the engine:** nothing removes the finalizer once the engine
controller is gone, so once no migration is in flight, delete the CRIU
`PodSnapshot`s while it still runs:

```bash
kubectl delete podsnapshots.criu.podmigration.gke.io -A -l pod-migrate.io/engine=criu --timeout=20m
```

Raise `--timeout` if you raised `--archive-gc-give-up` above 10m; the worst case is the settle wait plus the give-up bound. If the
engine is already gone, remove the finalizers by hand. This removes every
finalizer on each object, and the archives stay in the bucket:

```bash
kubectl get podsnapshots.criu.podmigration.gke.io -A -o jsonpath='{range .items[*]}{.metadata.namespace}{" "}{.metadata.name}{"\n"}{end}' |
  while read -r ns name; do
    kubectl patch podsnapshots.criu.podmigration.gke.io -n "$ns" "$name" --type=json \
      -p='[{"op":"remove","path":"/metadata/finalizers"}]' || true
  done
```

The controller's `make -C controller undeploy` doesn't touch CRIU
`PodSnapshot`s, so it isn't affected.

## Restore placement

A CRIU checkpoint only restores on a node that is compatible with the one it
was taken on ([#257](https://github.com/gke-labs/pod-migration/issues/257)).
With the controller's `--restore-placement` (on by default), a replacement
that its ReplicaSet or StatefulSet would recreate is released with required
node affinity that only compatible nodes meet, and the controller's usual
placement deadline and cold-start fallback apply when none can take it (engine
contract C8, as for GKE Pod Snapshots). The controller reads the source node's
facts from the `PodSnapshot`'s `status.sourceNode`, and every node's facts
from labels that the node agent publishes on its own `Node`.

**The rule.** A node can restore the checkpoint when, for each fact known on
both nodes:

- the architecture is the same (the node's `kubernetes.io/arch` label, which
  the kubelet sets, against the agent's architecture recorded as `arch`);
- the CPU vendor (`vendor_id`) is the same;
- the CPU model name is the same. The agent's restore refuses a checkpoint
  from another model name (its `cpuFamily` guard), so placement does too;
- on x86, the node has every instruction flag of the source that CRIU itself
  compares, and exactly the source's XSAVE state flags (`avx`, `avx512f`,
  `ospke`, `amx_tile`);
- the kernel, CRIU, runc and containerd versions are the same or newer. The
  leading `major.minor.patch` is compared, so `6.6.72+` and `6.6.72-gke.1`
  are the same version.

A fact that is unknown on either node, or a version that doesn't parse, never
excludes a node: the source then adds no constraint for it, and a node
publishes it as `unknown` (versions as `1000000000`, newer than any real one).
The controller logs the source facts it couldn't use, at verbosity 1. A checkpoint taken by an
agent from before #257 carries no `placementLabels` in its facts, and
gets no constraints, not even the opt-in label below, so a controller upgraded
before the agents doesn't send restores waiting for labels that no node has
yet.

**Which CPU flags count.** The instruction flags are CRIU's own `ins` CPU
capability set (`x86_ins_capability_mask` in `criu/arch/x86/cpu.c`: the
user-visible instruction set extensions, such as `sse4_2`, `avx2`,
`avx512f`, `sha_ni` and `rtm`), under their `/proc/cpuinfo` names, plus
`xsaves` from CRIU's `fpu` check. `osxsave` is in CRIU's set too, but Linux
doesn't show it. CRIU's set predates some user-visible extensions, so these
are compared too: `fma`, `avx512ifma`, `avx512_bf16`, `avx512_fp16`,
`avx_vnni`, `amx_bf16`, `amx_int8`, `movdiri`, `movdir64b`, `serialize`,
`cldemote` and `waitpkg`. Everything else in the `flags` line isn't compared, as in
CRIU: the kernel's mitigation and bug flags (`pti`, `md_clear`, `ibrs`,
`ssbd`, ...), virtualization flags (`hypervisor`, `vmx`, ...), and timer and
power management flags (`constant_tsc`, `arat`, ...), which vary between
hosts and kernels without changing what the application can run. CRIU's `fpu`
check also requires the same XSAVE area size on both nodes, because glibc
caches it at startup, so the XSAVE state flags must match exactly rather than
as a superset. CRIU only applies these checks itself with `--cpu-cap`, which
runc doesn't pass, so placement is the only CPU check before the restore.
The list is in `internal/psengine/contract/node_placement.go`, with a copy in
the controller's `internal/criuplacement`; tests keep them equal. Off x86,
CPU features aren't compared (CRIU doesn't either).

**What the agent publishes.** The agent reads its node's facts once its
bootstrap has run (even a failed one), then every 10 minutes, and patches only what changed; a failed publish is retried after 30 seconds. So is a
publish with a fact still unknown (a version, the CPU features, or on x86 the
vendor or model), for example a containerd version read while containerd
restarts, until the facts are complete or 10 minutes of such retries have
passed. For
its own node, `cpuFeatures` is the intersection across processors. Labels
(all are always present, except the missing-flag ones):

| Label                                                                                                          | Value                                                                                                                        |
| -------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| `criu.pod-migrate.io/cpu-vendor`                                                                               | `vendor_id`, or `unknown`                                                                                                    |
| `criu.pod-migrate.io/cpu-model`                                                                                | the first 16 hex digits of the SHA-256 of the model name, or `unknown`                                                       |
| `criu.pod-migrate.io/xstate`                                                                                   | the XSAVE state flags the node has, dot-separated (`avx.avx512f.ospke`), `none`, or `unknown` (features unknown, or not x86) |
| `criu.pod-migrate.io/kernel-version-code`, `criu-version-code`, `runc-version-code`, `containerd-version-code` | `major*1000000 + minor*1000 + patch`, or `1000000000` if unknown                                                             |
| `missing-cpu.criu.pod-migrate.io/<flag>`                                                                       | `true`, for each compared x86 instruction flag the node lacks; none when its features are unknown                            |

The controller requires `pod-migrate.io.node-restriction.kubernetes.io/criu-node In [true]`,
`kubernetes.io/arch In [<source arch>]`,
`In [<source value>, unknown]` on the vendor, model
and XSAVE labels, `Gt <source code - 1>` on the version labels (none for a code of 0), and
`DoesNotExist` on the missing-flag label of each compared flag the source
had. Annotations `pod-migrate.io/criu-node-facts` (the facts as JSON, without
the CPU features) and `pod-migrate.io/criu-node-cpu-features` (the features,
space-separated) show the same facts to people. The agent removes
`criu.pod-migrate.io/*` and `missing-cpu.criu.pod-migrate.io/*` labels that
it no longer publishes, so don't put your own labels under those prefixes.
The first requirement is the opt-in label that the agent's DaemonSet selects
nodes by, so a restore is only placed on a node opted into CRIU. It's what
keeps restores off a node taken out of CRIU: the labels its agent published
stay on the `Node` (see
[Removing a node from CRIU](#removing-a-node-from-criu)), but no agent is
left there to restore the checkpoint. The opt-in label is set by you, not
read by the agent, so it has no `unknown` value. A node whose agent hasn't
published its labels yet, such as one you labeled for the first time,
carries no version labels, so a restore with known source versions isn't
placed there either.
The engine's readiness on the target (`pod-migrate.io/criu-ready`) isn't a
constraint yet: a node whose agent reports `criu-ready=false`, or a labeled
node whose agent stopped and left its labels, still meets them, and its
restore falls back to a cold start as before.

**Limits.** Node labels only exist once the agent has published them, so:

- During a rolling upgrade of the agent DaemonSet, a checkpoint taken by an
  upgraded agent excludes nodes whose agent hasn't published the labels yet,
  even if they could restore it. If no node fits within
  `--restore-placement-deadline`, the replacement starts cold, as for any
  placement timeout. Upgrade the agents before the window in which you
  drain nodes.
- A new node is `Ready` briefly before its agent has bootstrapped and
  published the labels. If `--restore-placement-deadline` expires in that
  window, the controller counts that unlabelled `Ready` node as a way out,
  a node the replacement could run on without the constraints, so it
  concludes `PlacementTimeout` and the recreated replacement starts cold.
- The cluster autoscaler builds a new node from its node pool's template,
  which doesn't carry these labels, so it doesn't scale a pool up for a
  replacement with these constraints. This changes today's behaviour: in a
  full pool, a replacement with these constraints now waits until the
  restore ceiling (the restore timeout, 5m30s with the default
  `--restore-stabilization-window`) and then starts cold, where without them
  it could be scheduled as soon as the autoscaler added a node. In a pool
  scaled to zero it waits the same way. The workaround is the controller's
  `--restore-placement=false`, which turns restore placement off for every
  engine, GKE Pod Snapshots included. The autoscaler may copy the labels
  from an existing node in a non-empty pool, in which case only pools scaled
  to zero are affected; the #257 live end-to-end run is to settle that, and
  should include a non-empty autoscaled pool.

**Not tested live yet.** The rule and the label format are unit-tested, and
the constraints are checked against a real API server (envtest); an
end-to-end run with an incompatible node, and with a non-empty autoscaled
pool (see Limits), is still to do.

## Rolling Node-Pool Upgrades & Kernel Compatibility

Rolling node-pool upgrades in GKE cordon and drain nodes one by one, triggering the `EvictionGate` to initiate live migrations for opted-in stateful pods (`pod-migration.gke.io/enabled: "true"`). During a rolling upgrade, pods checkpointed on an older node are restored onto an upgraded node that may run a newer Linux kernel, containerd, runc, or CRIU version.

### Version Compatibility Matrix & Guidelines

| Upgrade Type                   | Example Jump                               | Compatibility Status            | Operational Guidance & Behavior                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| ------------------------------ | ------------------------------------------ | ------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **GKE Patch Upgrade**          | `1.34.1-gke.1000` &rarr; `1.34.2-gke.1100` | **Expected (untested)**         | Identical kernel major.minor, identical glibc/ABI. In-memory state and socket structures expected to restore with zero degradation.                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| **GKE Minor Upgrade**          | `1.34.x` &rarr; `1.35.x`                   | **Expected (untested)**         | Newer kernel on destination node. Linux user-space ABI stability ensures task memory, threads, and file descriptors restore cleanly provided CPU features match.                                                                                                                                                                                                                                                                                                                                                                                                                               |
| **Minor Downgrade / Rollback** | `1.35.x` &rarr; `1.34.x`                   | **Placed away (untested live)** | With `--restore-placement` (on by default), a node with an older kernel, CRIU, runc or containerd than the source doesn't meet the restore's constraints ([Restore placement](#restore-placement)), so a ReplicaSet or StatefulSet replacement isn't restored there. With placement off, or for a replacement that placement doesn't constrain (a Job's or a bare pod), a failed restore falls back to a cold start with `RestoreCrashFallback`.                                                                                                                                               |
| **CPU Architecture Mismatch**  | Intel &rarr; AMD / mixed microarch         | **Placed (untested live)**      | Heterogeneous CPU instruction sets (e.g. missing AVX/AVX-512 flags) cause SIGILL on restore. With `--restore-placement` (on by default), the replacement only goes to a node with the same vendor and model and the source's instruction set ([Restore placement](#restore-placement), [#257](https://github.com/gke-labs/pod-migration/issues/257)); this applies to ReplicaSet and StatefulSet replacements only. If no node meets it, the replacement is recreated to start cold after `--restore-placement-deadline` when another node could take it, or at the restore timeout otherwise. |

### Prerequisites for Clean Upgrades

1. **Homogeneous Node Pools:** Node pools participating in rolling upgrades should share CPU model and instruction sets, and upgrade forward only. Otherwise placement finds no compatible node and the replacement starts cold ([Restore placement](#restore-placement)).
2. **Workload Opt-In & CRIU Routing:** Workloads must carry `pod-migration.gke.io/enabled: "true"`, the namespace must carry `pod-migration.gke.io/managed: "true"` (#303), and the namespace must configure a `PodMigration` routing workloads to CRIU (e.g. `pod-migration.gke.io/runtime-class-engines: "@default=criu"`).

### Running the Live Upgrade Verification Suite

The repository includes an automated verification script in `verification-suite/run_criu_nodepool_upgrade.sh` that deploys an in-memory stateful workload (Redis or monotonic counter), seeds unpersisted in-memory state, drives/monitors the node pool upgrade, and verifies zero restarts, verified restore outcomes, and data survival:

```bash
# Offline self-test (validates manifests, verifiers, and failure paths):
./verification-suite/run_criu_nodepool_upgrade.sh --self-test

# Live cluster rolling upgrade test:
./verification-suite/run_criu_nodepool_upgrade.sh \
  --cluster <CLUSTER> \
  --location <LOCATION> \
  --node-pool <NODE_POOL> \
  --target-version <TARGET_VERSION> \
  --workload redis

# Drain verification across nodes (use --allow-same-version if testing on identical node versions):
./verification-suite/run_criu_nodepool_upgrade.sh \
  --namespace pm-upgrade-test \
  --drain-node \
  --skip-upgrade \
  --allow-same-version
```

## Building & Testing

```bash
cd engines/criu
go vet ./...
go build ./...
go test -race ./...
```

To build the three container images:

```bash
cd engines/criu
docker build -f build/engine/Dockerfile -t <YOUR_CRIU_ENGINE_IMAGE> .
docker build -f build/agent/Dockerfile  -t <YOUR_CRIU_AGENT_IMAGE> .
docker build -f build/holder/Dockerfile -t <YOUR_CRIU_HOLDER_IMAGE> .
```

### End-to-end test on kind

CI runs real migrations on a local kind cluster
(`.github/workflows/criu-e2e.yaml`,
[#230](https://github.com/gke-labs/pod-migration/issues/230)). The job runs for
every pull request to `main`, so that it can be a required check, but it brings
up the cluster only when the pull request touches `engines/criu/`,
`controller/`, `verification-suite/` or `.github/workflows/`; otherwise it
passes within seconds. Pushes to `main` that touch those paths run it too, and
so does a manual run. The kind
workers run real containerd, runc and CRIU, and `fake-gcs-server` stands in
for the bucket. Two stateful pods, each in its own namespace, are drained to
the other worker: the first must be restored warm; the second holds a file on
an emptyDir, which doesn't move, so its restore must fail and its replacement
must start cold and serve.

A failed run isn't retried. Whether to rerun it is a maintainer's decision:
the job checks correctness, and a pass on a second try can hide a real race.
A failed run uploads the `criu-kind-e2e-logs` artifact (node journals, every
pod's log, the migration objects and events) and keeps it for 7 days.

To run it locally you need an x86-64 Linux host whose kernel passes
`criu check`, with Docker, kind v0.33.0 (the version CI pins), kubectl, make,
curl, jq and openssl. `up.sh` first deletes any kind cluster named `pm-e2e`,
labels the two workers with the opt-in label (see
[Installing on a Test Cluster](#installing-on-a-test-cluster)), and
creates the archive signing key Secret with a random key before it applies
the engine's manifest (see [Archive signing](#archive-signing)). It pins the
kind node image, `fake-gcs-server`, the counter's busybox image and
cert-manager's manifest by digest or checksum (see the top of `up.sh` to change
one). It doesn't pin cert-manager's own images, which that manifest names by
tag, or most of what goes into the four images it builds (base images by tag,
packages from live archives), and CI runs on GitHub's `ubuntu-24.04` runner
image, kernel included, so a run can also fail on a tree that didn't change.
`run_criu_kind_e2e.sh` reads `BUCKET`, `CLUSTER` and `WORKLOAD_IMAGE` too:
export them for both scripts.

```bash
verification-suite/kind/up.sh
verification-suite/run_criu_kind_e2e.sh    # or name scenarios: warm-restore restore-failure
kind delete cluster --name pm-e2e && docker rm -f pm-e2e-gcs    # tear down
```

The engine and the agent use the GCS emulator named by
`STORAGE_EMULATOR_HOST` instead of GCS when it is set: `host:port`, as
Google's client libraries take it (plain HTTP), or a URL such as
`http://host:port`. They then send no credentials and log a `WARNING` line at
startup. `up.sh` sets it; the shipped manifests never do. It is for tests
only: never set it on a real cluster, where whoever runs the emulator could
read, delete or corrupt the checkpoint archives.

## Installing on a Test Cluster

To install or upgrade from a release, follow Track B or C of the root
README's [Installation & Upgrade Guide](../../README.md#installation--upgrade-guide):
it applies the release's `criu-engine-install.yaml`, which bundles the CRIU
CRDs and deployment with release-pinned images. The steps below install from
source instead: they apply `deploy/crds.yaml` and `deploy/deploy.yaml` with
images that you build and push yourself (see
[Building & Testing](#building--testing)). The node labeling below applies
to both.

Label the nodes that should run CRIU migrations with
`pod-migrate.io.node-restriction.kubernetes.io/criu-node=true`. The
`pod-migrate-agent` DaemonSet schedules only onto Linux, non-`gVisor` nodes
carrying that label (so the privileged agent and the
`pod-migrate-archive-signing-keys` Secret it mounts are absent from unlabeled
nodes), and both the orchestrator and the CRIU engine refuse to start
migrations from unlabeled nodes. The label is under
`node-restriction.kubernetes.io`, which a node's own kubelet can't set: the
NodeRestriction admission plugin (on in GKE and kubeadm clusters) refuses it,
and a kubelet that has it in `--node-labels` doesn't start. So set it from
outside the node.

On GKE, set it on the node pool. GKE applies it to every node in the pool,
including nodes created later (upgrades, auto-repair, autoscaling):

```bash
gcloud container node-pools create <CRIU_NODE_POOL> \
  --cluster=<CLUSTER> --location=<LOCATION> \
  --node-labels=pod-migrate.io.node-restriction.kubernetes.io/criu-node=true
```

On an existing node pool, `--node-labels` replaces the labels already set on
the pool, so pass its current ones too. GKE applies the change to the pool's
nodes in place, without re-creating them:

```bash
gcloud container node-pools describe <CRIU_NODE_POOL> \
  --cluster=<CLUSTER> --location=<LOCATION> --format='value(config.labels)'
# <CURRENT_LABELS>: the key=value pairs printed above, with ';' replaced by ','
gcloud container node-pools update <CRIU_NODE_POOL> \
  --cluster=<CLUSTER> --location=<LOCATION> \
  --node-labels=<CURRENT_LABELS>,pod-migrate.io.node-restriction.kubernetes.io/criu-node=true
```

On other clusters, label each node with `kubectl`, as the kind E2E's `up.sh`
does. A node added later has no label, and so no agent, until you label it:

```bash
kubectl label node <node> pod-migrate.io.node-restriction.kubernetes.io/criu-node=true
```

**Upgrading an existing install.** Label every node that should keep running
the CRIU agent _before_ upgrading the controller or applying the new
`deploy/deploy.yaml`. The upgraded controller starts a CRIU migration only
from a labeled node, so until the nodes are labeled, CRIU migrations fall
back to cold evictions, even while the old agent still runs; restore
placement also keeps a ReplicaSet or StatefulSet replacement off unlabeled
nodes (see [Restore placement](#restore-placement)).
The new `deploy/deploy.yaml` removes `pod-migrate-agent` from every unlabeled
node as soon as you apply it. So cordon every node that you leave unlabeled,
even for a while, then drain them before you upgrade the controller: until
then their pods can still migrate, and their agents can still clean up after
the pods that CRIU restored there (see
[Removing a node from CRIU](#removing-a-node-from-criu)). Cordoning them all
first keeps a pod migrated off one from landing on another. Keep them
cordoned until the new `deploy/deploy.yaml` has removed their agents, then
uncordon them.

**Upgrading from `pod-migrate.io/criu-node`.** Earlier builds of `main` used
`pod-migrate.io/criu-node=true`; it's no longer read. On nodes that carry it:

1. Add the new label next to the old one. On GKE, pass both, with the pool's
   other labels, to `--node-labels`.
2. Once no `PodMigrationJob` is `Snapshotting`, `Evicting` or `Restoring`,
   upgrade the controller and apply the new `deploy/deploy.yaml`.
3. Delete any Pending Pod whose node affinity still requires the old label
   (its owner recreates it), then remove the old label (on GKE, from the
   pool's `--node-labels`).

A node without the new label runs no agent (`rollout status` still succeeds),
and CRIU migrations from it are refused: its pods are evicted cold, with a
Warning `MigrationSkippedIneligible` event. To roll back, put the old label
back first.

Apply the `criu.podmigration.gke.io` CRDs, create the archive signing key
(see [Archive signing](#archive-signing)), then deploy the engine, agent, and
webhook. On a fresh install, the order of the last two doesn't matter, since
the agent's pods wait for the key. On an existing install, create the key
first (see Upgrading under [Archive signing](#archive-signing)). Generate a
webhook path secret (see below). Set `WORKLOAD_POOL` and `IDENTITY_PROVIDER`
to your cluster's values, and once `deploy/deploy.yaml` has created the
engine's service accounts, set up a bucket for the CRIU engine alone, which
grants those two service accounts, by UID, and nobody else (see
[Storage credentials](#storage-credentials)):

**Webhook path secret.** Like the controller, the engine serves `/psengine-restore-inject` only at its path followed by `/<secret>` and answers `404` to any other path. Put a generated secret (`openssl rand -hex 32`) in `pod-migrate-psengine-webhook-path` and the webhook configuration (`<YOUR_WEBHOOK_PATH_SECRET>`). Where your cluster enforces NetworkPolicy, allow only the control plane to reach the engine's webhook port, 9443.

```bash
WORKLOAD_POOL="<PROJECT_ID>.svc.id.goog"
IDENTITY_PROVIDER="https://container.googleapis.com/v1/projects/<PROJECT_ID>/locations/<LOCATION>/clusters/<CLUSTER>"
WEBHOOK_PATH_SECRET="$(openssl rand -hex 32)"
kubectl apply -f engines/criu/deploy/crds.yaml
kubectl create namespace pod-migration-criu-system --dry-run=client -o yaml | kubectl apply -f -
kubectl create secret generic pod-migrate-archive-signing-keys \
  -n pod-migration-criu-system \
  --from-literal=k1="$(openssl rand -base64 48)"
sed -e "s|<YOUR_CRIU_ENGINE_IMAGE>|${ENGINE_IMG}|g" \
    -e "s|<YOUR_CRIU_AGENT_IMAGE>|${AGENT_IMG}|g" \
    -e "s|<YOUR_CRIU_HOLDER_IMAGE>|${HOLDER_IMG}|g" \
    -e "s|<YOUR_WORKLOAD_POOL>|${WORKLOAD_POOL}|g" \
    -e "s|<YOUR_IDENTITY_PROVIDER>|${IDENTITY_PROVIDER}|g" \
    -e "s|<YOUR_WEBHOOK_PATH_SECRET>|${WEBHOOK_PATH_SECRET}|g" \
    engines/criu/deploy/deploy.yaml | kubectl apply -f -
# The cluster you just applied deploy.yaml to:
CRIU_KUBE_CONTEXT="$(kubectl config current-context)" ./patches/setup-criu-storage.sh <PROJECT_ID> <BUCKET_NAME> <REGION>
kubectl -n pod-migration-criu-system rollout status ds/pod-migrate-agent
```

If the controller started before the CRIU CRDs existed, restart it: it
watches only the snapshot CRDs that existed when it started, and otherwise
notices a finished CRIU checkpoint only on its 30-second recheck (see
[Step 4](../../README.md#step-4-deploy-the-criu-engine-tracks-b-and-c) of the
root README):

```bash
kubectl -n pod-migration-system rollout restart deployment/pod-migration-controller
kubectl -n pod-migration-system rollout status deployment/pod-migration-controller
```

IAM can take a few minutes to apply the new grants. The engine controller
probes the bucket when it reconciles a namespace's PodSnapshotPolicy: if a
policy still shows `Ready=False` with reason `StorageUnwritable` once the
grants apply, restart the engine controller
(`kubectl -n pod-migration-criu-system rollout restart deploy/pod-migrate-psengine`).

Then point the PodMigration of each namespace that only CRIU serves at that
bucket (`spec.storage.location: gs://<BUCKET_NAME>/<namespace>/snapshots`
or another path starting with `<namespace>/`), and ensure the workload namespace
is labeled for migration:

```bash
kubectl label namespace <namespace> pod-migration.gke.io/managed="true"
```

When creating `PodSnapshotStorageConfig` and `PodSnapshotPolicy` resources for
this engine, label them with `pod-migrate.io/engine: criu` so `cmd/engine`
reconciles them.

### Removing a node from CRIU

The node agent is the only component that cleans up after a pod that CRIU
restored on its node. When such a pod is deleted, the agent stops the
restored container, within the pod's grace period, and removes it with its
mounts and snapshot; a sweep every 5 minutes removes whatever a deletion
missed. Removing the opt-in label deletes the agent on that node right away,
so remove it last:

1. Drain the node while the agent still runs:

   ```bash
   kubectl drain <node> --ignore-daemonsets --delete-emptydir-data
   ```

   This cordons the node, so no replacement is placed on it, migrates the
   pods that CRIU can migrate, and deletes the pods that CRIU restored there
   while the agent can still clean up after them. It also waits for a restore
   in progress on the node: the eviction of a replacement is refused until
   its job concludes.

2. Wait until no migration from the node is in progress, that is, no
   `PodMigrationJob` whose source pod was on the node (`ORIGIN`) is still
   `Pending`, `Snapshotting`, `Evicting` or `Restoring`, and give the agent
   5 minutes, one sweep, to remove anything that a deletion missed (10
   minutes, two sweeps, if a checkpoint on the node timed out: the agent
   removes the tar the kubelet writes for it only once the request is more
   than 210 s old and the tar hasn't changed for a minute):

   ```bash
   kubectl get podmigrationjobs -A \
     -o custom-columns=NAMESPACE:.metadata.namespace,NAME:.metadata.name,PHASE:.status.phase,ORIGIN:.status.originNodeName
   ```

3. Remove the opt-in label, and uncordon the node if it should keep running
   other workloads:

   ```bash
   kubectl label node <node> pod-migrate.io.node-restriction.kubernetes.io/criu-node-
   kubectl uncordon <node>
   ```

To take several nodes out of CRIU, cordon them all first, so that a pod
migrated off one isn't restored on another, then follow the steps for each,
and uncordon them only once all are done.
If the label comes from the node pool's `--node-labels`, GKE puts it back on a
re-created node, and on every node of the pool whenever the pool's labels are
updated: to take a whole pool out of CRIU, cordon and drain its nodes as
above, then update the pool's `--node-labels` without the label (GKE removes
it from the pool's nodes in place), and uncordon the nodes.

If you remove the label first, a pod that CRIU restored on the node and that
is deleted later doesn't get that graceful stop, and its restored container
can stay on the host, with its mounts and snapshot, until the agent runs there
again or the node is replaced. A checkpoint or restore in progress on the node
loses its agent partway through. The same goes for a node that you leave
unlabeled, even for a while, when you upgrade an existing install: cordon
all such nodes, drain them before you upgrade the controller, and keep them
cordoned until the new `deploy/deploy.yaml` has removed their agents (see
**Upgrading an existing install** under
[Installing on a Test Cluster](#installing-on-a-test-cluster)).

Once the label is gone, the DaemonSet terminates `pod-migrate-agent` on the
node so it no longer holds the archive signing keys. Even while stale
`pod-migrate.io/criu-ready=true` annotations remain on the `Node`, both the
orchestrator and the CRIU engine check the opt-in label before starting a
migration: pods evicted or preempted on that node are evicted without a CRIU
migration and get a Warning `MigrationSkippedIneligible` event explaining that
the label is missing. Restore placement requires the label too, so a
replacement released with the restore's node constraints (see
[Restore placement](#restore-placement)) isn't placed on that node.

The agent's `criu` wrapper stays on containerd's `PATH`, and with no agent on
the node, nothing checks containerd for a known unsafe restore path there any
more (C10 R4). Delete it on the node before you downgrade containerd or set
`enable_experimental_restore_via_create`: `rm /usr/local/sbin/criu`, or on COS,
`umount /usr/local` (which also removes the bind mount).

The agent's `Node` annotations (`pod-migrate.io/criu-ready`,
`pod-migrate.io/criu-version`, `pod-migrate.io/criu-reason`,
`pod-migrate.io/criu-remediation`, `pod-migrate.io/criu-node-facts`,
`pod-migrate.io/criu-node-cpu-features`) and placement labels
(`criu.pod-migrate.io/*`, `missing-cpu.criu.pod-migrate.io/*`) stay on the
`Node` until removed by hand or until the node is replaced. Restore placement
doesn't count them on a node without the opt-in label, so clearing them is
only tidying up, unless you may opt the node back in later: then clear them,
so that their old values don't count before its new agent publishes its own:

```bash
kubectl annotate node <node> \
  pod-migrate.io/criu-ready- \
  pod-migrate.io/criu-version- \
  pod-migrate.io/criu-reason- \
  pod-migrate.io/criu-remediation- \
  pod-migrate.io/criu-node-facts- \
  pod-migrate.io/criu-node-cpu-features-
kubectl label node <node> \
  criu.pod-migrate.io/cpu-vendor- \
  criu.pod-migrate.io/cpu-model- \
  criu.pod-migrate.io/xstate- \
  criu.pod-migrate.io/kernel-version-code- \
  criu.pod-migrate.io/criu-version-code- \
  criu.pod-migrate.io/runc-version-code- \
  criu.pod-migrate.io/containerd-version-code-
# Remove any missing-cpu.criu.pod-migrate.io/* labels present on the node:
kubectl get node <node> -o go-template='{{range $k, $_ := .metadata.labels}}{{printf "%s\n" $k}}{{end}}' \
  | awk '/^missing-cpu\.criu\.pod-migrate\.io\// {print $0 "-"}' \
  | xargs -r kubectl label node <node>
```

## Licensing and Source Code Availability

The CRIU snapshot engine is licensed under Apache-2.0. The bundled CRIU binary (`/opt/criu-bundle/criu.bin`) and certain shared libraries are licensed under GPL-2.0 and LGPL-2.1 and invoked strictly as an external subprocess.

- **Image Inventory & Third-Party Notices**: See [docs/third-party-licenses.md](../../docs/third-party-licenses.md).
- **GPL Source Packaging & Release Process**: See [docs/release-process.md](../../docs/release-process.md) and `tools/release/package_gpl_sources.sh`.
