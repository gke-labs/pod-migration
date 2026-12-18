# Pod Migration Controller

This controller provides **Pod Migration**—the ability to "move" a running Pod from one node to another while preserving its internal runtime state (including memory, CPU registers, and system sockets). A snapshot engine captures the state of the pod and restores it:

- **[GKE Pod Snapshots](https://docs.cloud.google.com/kubernetes-engine/docs/concepts/pod-snapshots)**, for Pods that run in [GKE Sandbox](https://docs.cloud.google.com/kubernetes-engine/docs/concepts/sandbox-pods), which is based on the [gVisor](https://gvisor.dev/) container runtime.
- **The experimental [CRIU engine](engines/criu/README.md)**, for regular `runc` Pods. It is for non-production test clusters only: see its [known limitations (v0.1.0-alpha)](docs/threat-model-criu.md#7-known-limitations-v010-alpha).

Both engines can run in one cluster, on separate node pools (see [Installation & Upgrade Guide](#installation--upgrade-guide)).

This controller implements Pod Migration by intercepting eviction requests (e.g. during node drains), triggering manual snapshots with container termination (`postCheckpoint: stop`), and managing the scheduling of replacement pods. This reduces downtime and prevents progress loss from evictions caused by:

- **Node upgrades:** When a node is cordoned and drained, the controller captures the state of the pod, preserving in-progress state for Jobs or reducing warm-restore time for stateful database engines.
- **VPA evictions:** When Vertical Pod Autoscaler evicts pods for resizing, the controller skips live migration so the pod restarts cold with its newly recommended container sizes (#332). This avoids restoring in-flight state into incompatible or downscaled memory limits, or bypassing container restart policies.
- **Other causes:** Responds to manual evictions and third-party controllers triggering Pod evictions.

While this controller mitigates the effects of eviction, the migration is not completely transparent and the application will experience:

- A change in Pod identity (different Pod name suffix and IP address).
- Closed network connections that must be re-established by client-side retry logic.

---

## How it Works

The controller is implemented as a custom Operator consisting of the following core components:

### 1. Webhooks

The controller serves each webhook below only at its path followed by `/<secret>`, and answers `404` to any other path. The secrets are generated at install time (see [Step 3](#step-3-deploy-the-pod-migration-controller)): the eviction webhook, the only one that creates objects, has one of its own, and the mutating webhooks share the other.

- **Eviction Interception Webhook (`/validate-v1-pod-eviction`)**: Handled by `EvictionGate`. Intercepts Pod eviction API calls in namespaces labeled `pod-migration.gke.io/managed: "true"`. If the Pod is opted-in (`pod-migration.gke.io/enabled: "true"`), it denies the eviction request with `429 (Too Many Requests)` to block immediate destruction, and spawns a `PodMigrationJob` (PMJ) CR to orchestrate the migration flow. A Pod without a resolved parent workload (a bare Pod with no `controller: true` owner reference, or an orphaned Pod whose controller is missing, UID-mismatched, invalid, or no longer selects it) has nothing to recreate it, so the webhook migrates it only when its node is cordoned or the cluster autoscaler is draining it (`ToBeDeletedByClusterAutoscaler` taint); on any other node, it allows the eviction without a migration (`pod_migration_skipped_total{reason="bare_pod_not_draining"}`). When eviction is requested by a Vertical Pod Autoscaler updater (callers configured via `--vpa-updater-callers`, default `system:serviceaccount:kube-system:vpa-updater,system:serviceaccount:vpa:vpa-updater,system:vpa-updater`), the webhook skips live migration and allows the eviction cold immediately (`metrics.RecordMigrationSkipped("vpa_resize_eviction", ...)`), emitting a `MigrationSkippedVPAResize` warning event on the Pod so the workload can restart cold with its newly recommended container sizes (#332). GKE managed VPA authenticates as user `system:vpa-updater`. Additional updater identities can be specified via `--vpa-updater-callers`. A replacement Pod that its own migration is still restoring isn't migrated again until that migration concludes: if its new node is also being drained (or for a non-drain eviction), the webhook answers `429` so the evictor retries once restore concludes (#162); if it is a same-name replacement (`StatefulSet`) already off the cordoned origin node and onto an uncordoned node, the webhook answers `404 (Not Found)` so `kubectl drain` on the origin node sees the original Pod is gone and exits cleanly without re-migrating the replacement.
- **Replacement Webhook (`/mutate-v1-pod-scheduling-gate`)**: Handled by `PodGateInjector`. Intercepts Pod creation requests. For replacement pods matched to an active `PodMigrationJob`, it injects the `gke.io/pod-migration-gate` scheduling gate (and scrubs untrusted `<group>/ps-name` restore annotations across registered engines) to hold the pod in a pending state until checkpoint readiness and volume detachment complete, preventing replica collisions; by default (`--shorten-restored-readiness-delay=true`), it also sets `readinessProbe.initialDelaySeconds` to `0` on the replacement's containers and restartable sidecar init containers unless the pod sets `pod-migration.gke.io/preserve-readiness-delay: "true"`, leaving liveness and startup probes untouched (#141). On warm replacement pods matched to a job in `Evicting` or `Restoring` with origin container resources recorded at fence time, it preserves those container resource allocations across warm moves against VPA admission recommendations (#332). On scale-up pods, it stamps per-engine cold-start bypasses (each gVisor scale-up may evaluate the webhook up to four times across reinvocations). The webhook is split across two entries matching namespaces labeled `pod-migration.gke.io/managed: "true"` with `reinvocationPolicy: IfNeeded` (#303):
  - `mpodgate.podmigration.gke.io` (gVisor `runtimeClassName: gvisor`, `failurePolicy: Fail`): guarantees that gVisor scale-ups receive the cold-start bypass annotation (`podsnapshot.gke.io/ps-name: ""`) at creation (#151). The cost of `failurePolicy: Fail` is that during a controller outage, ALL gVisor pod creations in managed namespaces are blocked.
  - `mpodgate-runc.podmigration.gke.io` (all pods in managed namespaces, `failurePolicy: Ignore`): non-gVisor pods fail open during controller outages, meaning pods start cold without migration and cluster workloads do not wedge during an outage.
  - **Custom gVisor runtime classes**: If your cluster runs gVisor workloads under custom runtime class names (configured via `--runtime-class-engines` or `--migratable-runtime-classes`, #83), during a controller outage those pods match only the fail-open entry and do not receive the #151 cold-start bypass (`podsnapshot.gke.io/ps-name: ""`). Similarly, a pod whose `runtimeClassName: gvisor` is stamped dynamically by a downstream webhook matches only `mpodgate-runc` (`failurePolicy: Ignore`) during a controller outage (because Kubernetes `IfNeeded` does not reinvoke a webhook whose `matchConditions` were false in Round 1). Without this bypass, a custom gVisor pod scale-up during an outage can inadvertently come back from a leftover snapshot rather than starting cold (#151). To enforce fail-closed protection for custom gVisor classes, update `mpodgate.podmigration.gke.io`'s `matchConditions` in `controller/deploy.yaml` to match your custom runtime class:
    ```cel
    has(object.spec.runtimeClassName) && object.spec.runtimeClassName in ['gvisor', 'my-custom-gvisor']
    ```
    _Note_: This customization must be re-applied on every upgrade of `controller/deploy.yaml`.
- **Status Mutating Webhook (`/mutate-v1-pod-status`)**: Handled by `PodStatusMutator`. Intercepts Pod status updates. For migrating Job-owned Pods, it overrides the final exit code to `137` and status to `Failed`. This allows the Kubernetes Job controller to reschedule the Pod without depleting its `backoffLimit` retry budget (see Job Rescheduling section).
- **Fence Webhook (`/mutate-v1-pod-fence`)**: Handled by `PodFenceMutator`. Intercepts status updates of Pods labeled `pod-migration.gke.io/fenced: "true"` and holds their `Ready` condition at `False` (reason `PodMigrationFenced`), so a fenced migration source stays out of its Services' endpoints (#131). The other conditions, including `ContainersReady`, keep the kubelet's view. It uses `failurePolicy: Fail`: while the webhook is down, a fenced Pod's status writes are rejected, so it stays NotReady, and it can't finish deleting either, because the kubelet writes a Pod's final status before the Pod is removed. That heals when the webhook is back. Pods without the label never reach it. See [Source fence](#3-source-fence).
- **Restore Order Policy (`pod-migration-restore-order`)**: A `ValidatingAdmissionPolicy` in `controller/deploy.yaml`, not a webhook: the API server evaluates it itself, so it doesn't depend on the controller being up. On `CREATE` in managed namespaces, it denies any request carrying non-empty non-GKE restore annotations (`<group>/ps-name` != `podsnapshot.gke.io/ps-name`), guarding against malicious restores while runc webhook fails open, without blocking Kubeflow's pre-existing `podsnapshot.gke.io/ps-name` resume flow (#303). On `UPDATE` in managed namespaces, on any opted-in Pod or any Pod carrying a non-GKE restore order, only the controller may set, change or remove a restore order (`<group>/ps-name`, for any engine) (#233). Only the controller may opt in a Pod (`pod-migration.gke.io/enabled` becomes `"true"`) that carries a non-empty `podsnapshot.gke.io/ps-name`, so an order set while the Pod was opted out can't stay on it. It covers updates of the Pod and of its `status` subresource, which can change annotations too. The policy is skipped for every other update that leaves the restore orders as they are, so other label changes (including removing `pod-migration.gke.io/enabled` to opt out), other annotations, the spec and the kubelet's status writes aren't affected. See [Changing a Restore Order by Hand](#changing-a-restore-order-by-hand).
- **Restore Order on Bind Policy (`pod-migration-restore-order-on-bind`)**: A second `ValidatingAdmissionPolicy` in `controller/deploy.yaml`. When a Pod is bound to a node, the API server copies the Binding's annotations (and, on recent Kubernetes versions, its labels) onto the Pod without a Pod update, which the policy above doesn't see. In managed namespaces, this policy denies a Binding (through `pods/binding` or the older `bindings` resource) that carries a restore order (`<group>/ps-name`, any value) or the opt-in label `pod-migration.gke.io/enabled`, for everyone: the controller never creates a Binding. Bindings without them, such as the default scheduler's, aren't affected.
- **Fenced Resize Policy (`pod-migration-reject-fenced-resize`)**: A `ValidatingAdmissionPolicy` in `controller/deploy.yaml`. Denies in-place resize updates (`pods/resize`) on pods while they are fenced (`pod-migration.gke.io/fenced: "true"`), preventing Vertical Pod Autoscaler (VPA) or other clients from applying in-place container resizes during checkpointing (#332). Resizes before fencing (while the job waits in `Pending` for disruption budget) are permitted. Normal pod updates, status writes, and the controller's unfence patches (`fence.go`) do not touch the resize subresource and remain unaffected.

### 2. Reconcilers

- **`PodMigration` (Config) Reconciler**: Watches `PodMigration` resources. It automatically provisions the required GKE `PodSnapshotStorageConfig` (PSSC) and manual `PodSnapshotPolicy` (PSP) resources with `postCheckpoint: stop` in the target namespace. It also watches those two objects. If someone edits their spec, it changes it back right away. If someone deletes one, it recreates it right away. If one is stuck being deleted, for example because another component's finalizer holds it, the controller doesn't touch it and sets the PodMigration's `Ready` condition to `False` with reason `ManagedObjectTerminating`. Once the object is gone, the controller recreates it (#144).
  - **Storage Isolation & Scoping**: Automatically enforces cross-namespace storage location isolation. The controller always requires storage paths to be scoped to the namespace (`gs://<bucket>/<namespace>/...`); un-scoped locations or bucket root paths are refused (`Ready=False`, `UnscopedStorageLocation`), unless the operator binds the namespace to that bucket with `--allow-bucket-root-storage-namespaces=<namespace>=<bucket>` (empty by default). That opt-in is only appropriate when exactly one namespace can create PodMigrations on that bucket, and the controller enforces it: a bound bucket is reserved for its namespace, so PodMigrations in every other namespace are refused any location on it (`Ready=False`, `BucketReservedForRootStorage`), and a bucket bound to two namespaces is refused at startup. Other buckets keep the `<namespace>/` prefix requirement, and the `pod-migration-storage-location` admission policy rejects the bucket root regardless. PodMigrations that pass these checks can't have overlapping locations across namespaces, so `--storage-isolation-mode` is deprecated and has no effect (setting it logs a deprecation warning). The cross-namespace conflict check remains as an internal safeguard.
- **`PodMigrationJob` (Execution) Reconciler**: Coordinates the active migration loop:
  1. Records the source Pod's node on the job (`status.originNodeName`). While the job is `Pending`, before the budget check and the fence, it also records that node's machine type (its `node.kubernetes.io/instance-type` label) in `status.originNodeInstanceType`, and its kubelet version, which on GKE is the node's GKE version, in `status.originNodeKubeletVersion`. A snapshot only restores on a compatible node, and the source node can be gone by the time the replacement is released, so these are captured first. They're written with the rest of the job's status, which by default only the controller can write. This is best effort: if the node can't be read or doesn't carry a value, that field stays empty and the migration goes ahead. A recorded value is never replaced. With `--restore-placement` (on by default), the Pod Gate Reconciler places a replacement that its ReplicaSet or StatefulSet would recreate by the machine type (see below, #14).
  2. Fences the source Pod (see [Source fence](#3-source-fence)), then creates a `PodSnapshotManualTrigger` (PSMT) targeting it to initiate snapshotting and container termination.
  3. Monitors the resulting `PodSnapshot` until it becomes `Ready` (uploaded to GCS). A `PodSnapshot` that's being deleted never counts as `Ready` (#265): the job fails with reason `SnapshotDeleting` instead (see [Source fence](#3-source-fence)). Nor does one that's gone (#269). The trigger can name a snapshot before it's created, so a snapshot that isn't found only counts as gone once the job has recorded seeing it (`SnapshotObserved=True`) and the API server confirms it's missing. The job then fails with reason `SnapshotGone`. A snapshot never seen is waited for, as before, until the migration timeout. A job that times out while its trigger is still unanswered says so in its `Ready` message and points at the trigger's events. If the source Pod is deleted outright while the job is `Snapshotting`, for example force-deleted by a drain past its timeout (bypassing the eviction webhook), or replaced under its name, before its checkpoint completed, the job fails with reason `PodNotFound` and deletes its trigger, so its replacement is released cold instead of waiting out the migration timeout (#295). Deleting the trigger cancels a CRIU checkpoint; GKE Pod Snapshots may still finish one already under way, and its `PodSnapshot` is then garbage-collected. A checkpoint that completed is waited for as before: once its `PodSnapshot` is `Ready`, the job goes on to `Evicting` and restores it.
  4. Transitions the job to `Evicting` phase, which signals the Eviction Webhook that it is safe to allow the source Pod deletion.
  5. Waits for the source Pod to be deleted and its volumes to fully detach from the GCE node.
  6. Transitions the job to `Restoring`, signaling the Pod Gate Reconciler that it is safe to release the replacement Pod.
  7. Watches the restore and concludes the job: `Succeeded` once the restore is verified or inferred; `SucceededWithoutRestore` if the replacement runs without its restored state, if the restore isn't confirmed in time (for example after a cold start or the restore timeout), or if no node takes the restore (`PlacementTimeout`, with `--restore-placement`, or `NoCompatibleNode` for a replacement that an earlier version held), or if its `PodSnapshot` is being deleted or is gone before the replacement is released (`SnapshotDeleting`, #265, or `SnapshotGone`, #269); or `Failed` (for example after a restore crash).
  8. Deletes the job's `PodSnapshot` once the job is `Succeeded` or `Failed` and nothing can still restore from it (#107). See [Checkpoint garbage collection](#checkpoint-garbage-collection).
  - **Migration Deadlines & Disruption Leases (`status.deadline`, #304)**: External controllers that coordinate with live migration (such as disruption-policy coordinators like [gke-labs/workload-class](https://github.com/gke-labs/workload-class)) need to know how long a `PodMigrationJob` may legitimately run to cap disruption leases accurately without cutting off valid migrations or leaving workloads unprotected if a migration wedges. `status.deadline` (`metav1.Time`) publishes the timestamp at which the reconciler will time out the job's current phase:
    - `Pending`: Job creation timestamp plus the effective migration timeout (`--migration-timeout`, Spot 2m override, or pod override plus memory scaling), clamped to the 2-hour hard cap (`MaxMigrationTimeout`). The job records that timeout in its `pod-migration.gke.io/timeout` annotation, between 1 minute and 2 hours as the reconciler reads it (a pod override of `10s` is recorded as `1m0s`), also when it is `--migration-timeout` (#330). The controller writes it when it creates the job, or on the first `Pending` pass of a job created without it, so a job keeps the timeout it started with if the controller restarts with another `--migration-timeout`.
    - `Snapshotting`: Start of snapshotting (`status.snapshottingStartTime`) plus the 2-hour hard cap (`MaxMigrationTimeout`). This reflects the maximum time an actively progressing snapshot is allowed to run without premature disruption lease cancellation. (If snapshot progress stalls, the reconciler times out sooner, failing the job).
    - `Evicting`: Start of origin pod eviction (`status.evictingStartTime`) plus the effective migration timeout, strictly capped by `MaxMigrationTimeout` measured from `status.snapshottingStartTime`.
    - `Restoring`: Start of replacement pod restore (`status.restoringStartTime`) plus the restore safety ceiling (`restoreTimeout` of 5 minutes plus any configured `--restore-stabilization-window`). When the replacement pod claims the job at the scheduling gate, `status.restoringStartTime` resets to that consumption time and `status.deadline` advances to match the fresh restore ceiling. Before consumption, a job past the ceiling whose claimant is still gated stays `Restoring` with no limit (`WaitingOnGateRelease`).
    - Terminal phases (`Succeeded`, `SucceededWithoutRestore`, `Failed`): The field is retained as a historical record. External consumers observing a terminal phase should release any held leases or locks immediately.
    - Missing field (older controllers): External consumers should fall back to their own local ceiling (such as `MaxMigrationTimeout` plus a margin).
      Consumers should cap their leases or waiting timeouts at `status.deadline` plus a small margin and re-read `status.deadline` on subsequent job status transitions or whenever the job changes.
- **Pod Gate Reconciler**: Monitors replacement Pods injected with the `gke.io/pod-migration-gate` scheduling gate. It holds them in a pending state and releases the gate once the matched `PodMigrationJob` reaches `Restoring` (confirming snapshot readiness and volume detachment), then injects the GKE snapshot name annotation to force restore, and removes the scheduling gate to allow startup. It doesn't release a replacement for a restore while the job's `PodSnapshot` is being deleted, or once it's gone. It holds the replacement until the job concludes `SucceededWithoutRestore` (reason `SnapshotDeleting` or `SnapshotGone`), then releases it cold (#265, #269). It bypasses gate injection for normal scale-up pods.
  - **Placement (controller flag `--restore-placement`, on by default, #14; `--restore-placement=false` turns it off):** in the update that removes the gate, it also adds the snapshot engine's node constraints to the Pod's required node affinity, if a ReplicaSet or StatefulSet would recreate the Pod (see below). Kubernetes accepts that change only while the Pod is gated, so the constraints can't be dropped after the release.
    - For GKE Pod Snapshots the constraint is the source node's machine type, `node.kubernetes.io/instance-type In [<type>]`, because a snapshot restored on another machine type can fail and crash-loop. The machine type is the one the job recorded in `status.originNodeInstanceType` while it was `Pending` (step 1 above). If that's empty, because the source node couldn't be read then, had no such label, or the job was past `Pending` when the controller was upgraded, the machine type is unknown, and the replacement gets no constraint and no check, as with the flag off. So does a replacement whose own node selector, or every term of its own required node affinity, already requires the constraint: a Pod recreated in its place would have it too. Its `MigrationRestoreReleased` event then ends with "without adding node constraints". The node's GKE version must match too, but no node label carries it, so it isn't a constraint: a replacement on a node of another GKE version, for example during a node pool upgrade, can still start cold. Nodes of one machine type can also run on different CPU platforms, for example E2 on Intel or AMD hosts, or N1 on several Intel generations, so a restore on a node of the right type can still fail.
    - Only a Pod that its ReplicaSet or StatefulSet would recreate (a Deployment's Pods belong to a ReplicaSet) gets the constraints, because if it can't be scheduled with them, the controller deletes it for its owner to recreate without them (below). Any other Pod, such as a Job's Pod, an operator's Pod or a Pod without a controller, is released without them, as with the flag off: nothing would recreate it without them if it got stuck, and a Job would count a deleted Pod as failed toward its `backoffLimit`. Such a Pod can land on a node of another machine type, where its restore can fail. That's handled as with the flag off: the restore-crash fallback deletes it, so that a Job recreates it cold (see [Job Rescheduling Configuration](#3-job-rescheduling-configuration) for its `backoffLimit`), and a Pod without a controller isn't recreated.
    - At the release, the controller checks whether some node is Ready and not being deleted, isn't cordoned (unless the Pod tolerates `node.kubernetes.io/unschedulable`), matches the Pod's node selector and required node affinity with the constraints added, and has no `NoSchedule` or `NoExecute` taint that the Pod doesn't tolerate. The Ready check is stricter than the scheduler, which leaves not-ready nodes to their taints. If no node passes, the Pod is released with the constraints anyway, so that a node can still come up: one that isn't Ready yet, one being replaced, or one that the cluster autoscaler adds once it sees the Pod, which it doesn't while the Pod is gated. Its `MigrationRestoreReleased` event then says that no node meets the constraints yet. A retry of a release that was already under way, for example because an earlier attempt failed partway through, adds the constraints again without a new check, or none if `--restore-placement` was turned off in between; the job's record follows what it adds.
    - An earlier version of the controller held a replacement to start cold when no node met the constraints, and recorded `RestorePlacement=False` (reason `NoCompatibleNode`) on the job. Such a job still concludes `SucceededWithoutRestore` with that reason, and its Pod is released without the constraints and starts cold, even if a node fits by then or `--restore-placement` is turned off meanwhile.
    - The job records every release with constraints as `RestorePlacement=True` (reason `NodeConstraintsAdded`). Suppose the scheduler still can't place that Pod after `--restore-placement-deadline` (3 minutes by default; it must be more than 0 and at least 1 minute shorter than the restore timeout, which is 5 minutes plus `--restore-stabilization-window`, so at most 4m30s with the default window, or the controller doesn't start). If a node that doesn't meet the constraints could take the Pod without them, judged as its owner would recreate the Pod, with only the constraints the release added taken out (the Pod's `pod-migrate.io/restore-placement-added` annotation records how many went into each term, so a requirement the Pod's own template has, such as `kubernetes.io/arch In [amd64]`, still counts), the job concludes `SucceededWithoutRestore` with reason `PlacementTimeout`, with Warning events on the job and the Pod, and the Pod is deleted so that its owner recreates it. The new Pod starts cold, without the constraints, and can land on that node. If no such node exists, for example in a pool of one machine type that is full until the cluster autoscaler adds a node, the recreated Pod would wait for the same node, so the Pod keeps waiting and can still restore. At the restore timeout, when the job gives up on the restore, a Pod that still can't be scheduled is deleted anyway, also with reason `PlacementTimeout`, because no node of the type may ever come back, and without the constraints the cluster autoscaler can add any node for it, for example in a fallback pool that scales from zero. A Pod that a slower scale-up would have placed later starts cold instead of restoring late. The job concludes first, and the delete only goes ahead while the Pod is the one the job recorded and the scheduler still reports it unschedulable. If the scheduler places the Pod just before the delete, the Pod is kept and may still restore the checkpoint, and a Warning event on the job says so. Since the job has concluded, nothing marks such a late restore as complete: the Pod keeps its restore order, so a sandbox restart later can restore the checkpoint again (#152). If the scheduler nominates a node for it just before the delete, to make room there by preempting other Pods, the Pod is kept for now, also with a Warning event on the job, and looked at again every 15 seconds: it's deleted if it becomes unschedulable again. A delete that fails is retried every 15 seconds too, until the job is garbage collected, 30 minutes after it concluded; it doesn't hold the job's other cleanup.
    - The deadline also covers what the check doesn't look at: resources, the zone of a bound volume, host ports, and pod affinity and topology spread. Like the check, it doesn't look at those when it looks for a node without the constraints, so the recreated Pod may still have to wait. It only acts on a Pod that the scheduler tried and couldn't place (`PodScheduled=False` with reason `Unschedulable`): not on one that another scheduling gate holds, or one with a nominated node, which the scheduler places once it has preempted Pods for it. If such a Pod is still in that state at the restore timeout, it stays `Pending`: the job concludes `SucceededWithoutRestore` with reason `RestoreTimeout`, but the Pod keeps the constraints and the restore order, and can still restore once it's scheduled. Until the job is deleted, 30 minutes after it concluded, the controller keeps checking such a Pod, and deletes it once the scheduler reports that no node can take it, for example after a nominated node fell through. The job keeps reason `RestoreTimeout`, and `PlacementTimeout` Warning events on the job and the Pod say why the Pod was deleted. After the job is deleted, nothing deletes such a Pod. If it still waits with the constraints then, or you delete the job earlier, delete the Pod yourself if a ReplicaSet or StatefulSet owns it, so that the owner recreates it without them. A Pod that an earlier version released with the constraints has no record on its job, so none of this applies to it: if it stays `Pending`, delete it yourself.

### 3. Source Fence

After GKE Pod Snapshots checkpoints the source Pod, it stops it, and the kubelet restarts it in a new sandbox. That instance starts cold, so if its Services still sent it traffic, it would serve without the checkpointed state, and the writes it acknowledged would be lost (#131). So right before the checkpoint trigger, after the [budget check](#poddisruptionbudgets-and-single-replica-minavailable1-workloads), the controller fences the source:

1. It records condition `SourceFenced=True` (reason `Fenced`) on the job.
2. It labels the Pod `pod-migration.gke.io/fenced: "true"`, then sets its `Ready` condition to `False` (reason `PodMigrationFenced`) through `pods/status`. From then on the fence webhook holds `Ready` at `False`, so the Pod leaves its Services' endpoints and doesn't come back, even after the restart.
3. It records the Pod's container IDs and restart counts on the job (annotation `pod-migration.gke.io/fence-baseline`), and emits a `SourceFenced` event. Only then does it create the trigger.

A successful migration deletes the source, and the label goes with it. When a migration fails, the controller decides what happens to the fenced source:

| Situation                                                                                                     | What the controller does                                                                                                                                                                                                                                                                                                                                                                                                            |
| ------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| The budget check refused the disruption                                                                       | Nothing: the source was never fenced.                                                                                                                                                                                                                                                                                                                                                                                               |
| The source was deleted or replaced during the migration (reason `PodNotFound`, #295)                          | Nothing to settle: the label went with the Pod, and the job drops its `pod-migration.gke.io/source-fence` finalizer.                                                                                                                                                                                                                                                                                                                |
| The trigger was rejected (forbidden, invalid, denied by admission)                                            | The job fails with reason `TriggerCreateFailed`. Nothing was checkpointed, so the source is unfenced (next row).                                                                                                                                                                                                                                                                                                                    |
| Creating the trigger fails with retryable errors                                                              | Retried for up to `--fence-pre-checkpoint-cap` (default 30 s); then the job fails with reason `FenceCapExceeded`, and the next row applies.                                                                                                                                                                                                                                                                                         |
| The job's `PodSnapshot` is being deleted after its checkpoint completed (reason `SnapshotDeleting`, #265)     | The source stays fenced (next row but one), recorded in the same status write that fails the job, so the record outlives the snapshot. A snapshot being deleted whose checkpoint hasn't completed is handled as any other failure (next row).                                                                                                                                                                                       |
| The job's `PodSnapshot`, seen before, is gone (reason `SnapshotGone`, #269)                                   | A fenced source stays fenced (next row but one), recorded in the same status write that fails the job. Whether the checkpoint completed can't be read any more, so the fence is kept either way.                                                                                                                                                                                                                                    |
| Any other failure (snapshot failure, timeout, strict-mode invariant failure)                                  | The trigger is deleted, and the controller waits up to 30 s for the snapshot to finish or go away. If the snapshot never completed its checkpoint, and the source still runs the containers it was fenced with, the source can't have stopped: the controller sets `SourceFenced=False` (reason `Unfenced`), removes the label, and emits `SourceUnfenced`. The kubelet's next status write, within about 10 s, sets `Ready` again. |
| Otherwise (the checkpoint completed, a container changed or restarted, or the snapshot didn't finish in time) | The source stays fenced (`SourceFenced=True`, reason `FenceKept`, Warning event `SourceKeptFenced`), and the controller evicts it, honouring its PodDisruptionBudgets and its grace period, so that its workload controller replaces it. A Pod without a controller isn't evicted, because nothing would replace it: delete it to release it.                                                                                       |
| A source returned to service stops anyway                                                                     | For `--fence-late-stop-watch` (default 5 min) after an unfence, the controller checks the source's containers. If they change, it fences the source again (Warning event `SourceRefencedLateStop`) and evicts it.                                                                                                                                                                                                                   |

Notes:

- The webhook must be installed: the controller only sets `Ready` to `False` once, and without the webhook the kubelet's next status write sets it back.
- A fenced source counts as unhealthy for its PodDisruptionBudgets, so the budget checks of its siblings see the smaller budget.
- The fence covers Service endpoints only. Services with `publishNotReadyAddresses: true`, clients that connect to the Pod IP directly, and the restarted instance's own outbound work and volume writes aren't fenced.
- Deleting an active job settles its source fence before removing the `pod-migration.gke.io/source-fence` finalizer (unfencing if the checkpoint never ran, or keeping the fence and evicting if it did). If eviction remains blocked past the unwedge timeout (default 2 minutes), the finalizer is removed to avoid wedging deletion, leaving the source fenced (Warning event `SourceFenceDeleteTimedOut`): release the source by deleting the Pod (so its controller replaces it), or remove the `pod-migration.gke.io/fenced` label if you know its checkpoint never ran. If the controller is down or rolling back to a version without the finalizer handler, unwedge a deleting job with: `kubectl patch podmigrationjob <name> --type=merge -p '{"metadata":{"finalizers":null}}'`.
- The fence needs RBAC on `pods/status` (`get`, `patch`), which `deploy.yaml` grants.

### 4. Design Docs & Security

- [Snapshot engine contract](docs/design/engine-contract.md): what the controller requires from a snapshot engine (GKE Pod Snapshots today; CRIU and upstream pod checkpoint/restore next).
- [Safety invariants](docs/invariants.md): the invariants the controller can check after each reconcile (off by default; see `--invariant-mode`).
- [Threat model & security guidance (CRIU engine)](docs/threat-model-criu.md): threat model, node agent privileges, restore path authorization, containerd posture, GCS storage guidance, and [known limitations (v0.1.0-alpha)](docs/threat-model-criu.md#7-known-limitations-v010-alpha).
- [Restricting the webhook port](docs/webhook-network-policy.md): an optional NetworkPolicy that lets only the API server reach the controller's admission webhooks, where the cluster enforces NetworkPolicy.
- [Security policy](SECURITY.md): vulnerability reporting and disclosure guidelines.

---

## Prerequisites

Before deploying the Pod Migration Controller, ensure your cluster meets the following requirements. Every installation needs a GKE Standard cluster (1) and cert-manager (3). Add a gVisor node pool (2) for GKE Pod Snapshots, CRIU nodes (4) for the experimental CRIU engine, or both.

### 1. GKE Standard Cluster

A GKE Standard cluster with Workload Identity enabled (`--workload-pool`). For GKE Pod Snapshots, enable the GKE Pod Snapshots addon (`--enable-pod-snapshots`); a cluster that runs only the CRIU engine doesn't need it.

- **Minimum GKE Version (GKE Pod Snapshots)**: `1.36.0-gke.2253000` or later (required to support GKE Pod Snapshots with VPA and manual triggers).
- **Release Channel**: Depending on availability in your region, you may need to use the `Rapid` release channel to obtain a compatible version.

Example cluster creation command (using Rapid channel):

```bash
gcloud container clusters create pod-migration-cluster \
  --release-channel=rapid \
  --workload-pool=<YOUR_PROJECT>.svc.id.goog \
  --enable-pod-snapshots \
  --zone=<YOUR_ZONE> \
  --project=<YOUR_PROJECT>
```

### 2. gVisor Node Pool (GKE Pod Snapshots)

For GKE Pod Snapshots, at least one node pool must have gVisor sandboxing enabled (`--sandbox=type=gvisor`) to run the sandboxed workloads:

```bash
gcloud container node-pools create gvisor-pool \
  --cluster=pod-migration-cluster \
  --sandbox=type=gvisor \
  --machine-type=n2-standard-4 \
  --num-nodes=2 \
  --zone=<YOUR_ZONE> \
  --project=<YOUR_PROJECT>
```

### 3. cert-manager

`cert-manager` must be installed to manage TLS certificates for the admission webhooks:

```bash
kubectl apply -f https://github.com/cert-manager/cert-manager/releases/download/v1.15.0/cert-manager.yaml
kubectl wait --for=condition=Available --timeout=5m -n cert-manager deployment/cert-manager-webhook
```

### 4. CRIU Nodes (Experimental)

The CRIU engine is for non-production test clusters only (see [known limitations (v0.1.0-alpha)](docs/threat-model-criu.md#7-known-limitations-v010-alpha)). Its node agent runs on nodes that meet the [Node & Cluster Requirements](engines/criu/README.md#node--cluster-requirements). In short:

- **Node image**: Ubuntu (`UBUNTU_CONTAINERD`) or Container-Optimized OS (`COS_CONTAINERD`) nodes without gVisor (see [Node images](engines/criu/README.md#node-images)).
- **Runtime**: containerd 2.x and runc, with the kubelet's `ContainerCheckpoint` feature enabled and a kernel that passes `criu check`. containerd must be 2.0.x, 2.2.7 or later 2.2, 2.3.4 or later 2.3, or 2.4 or later, with `enable_experimental_restore_via_create` unset or `false`. The node agent checks this itself, and marks a node it refuses `pod-migrate.io/criu-ready: "false"`.
- **Bucket access**: Workload Identity on the cluster (above), and the GKE metadata server (`--workload-metadata=GKE_METADATA`) on the node pool that runs the engine controller. The engine uses a bucket of its own (configured by ServiceAccount UID in [Step 4](#step-4-deploy-the-criu-engine-tracks-b-and-c)) as its own Kubernetes service accounts, never as the nodes' service account.
- **Opt-in label**: every node that should run CRIU migrations carries `pod-migrate.io.node-restriction.kubernetes.io/criu-node=true` (see [Step 4](#step-4-deploy-the-criu-engine-tracks-b-and-c)).
- **Workloads**: single-container `runc` Pods with an explicit `command`, migrated between nodes of the same CPU family (see [How to Use Pod Migration](#step-1-opt-in-your-workload)).

Example CRIU node pool (or `--image-type=COS_CONTAINERD`). GKE sets the opt-in label on every node of the pool, including nodes it creates later:

```bash
gcloud container node-pools create criu-pool \
  --cluster=pod-migration-cluster \
  --image-type=UBUNTU_CONTAINERD \
  --workload-metadata=GKE_METADATA \
  --node-labels=pod-migrate.io.node-restriction.kubernetes.io/criu-node=true \
  --machine-type=n2-standard-4 \
  --num-nodes=2 \
  --zone=<YOUR_ZONE> \
  --project=<YOUR_PROJECT>
```

---

## Installation & Upgrade Guide

> [!WARNING]
> **Upgrade Action Required: Mandatory Namespace Labeling (`pod-migration.gke.io/managed="true"`)**:
> Admission webhooks (`veviction`, `mpodgate`, `mpodgate-runc`, and CRIU `restore-inject`) and admission policies (`pod-migration-restore-order`, `pod-migration-restore-order-on-bind`, `pod-migrate-psengine-restore-status` and `pod-migrate-psengine-restore-status-on-bind`) are scoped strictly to namespaces labeled `pod-migration.gke.io/managed: "true"`. The status webhook (`mpodstatus`) and fence webhook (`mpodfence`) remain cluster-scoped.
>
> - **What changes**: In an unlabelled namespace, `veviction` does not intercept voluntary evictions, allowing them to proceed cold without migration; `mpodgate` does not intercept pod creations, so replacement pods (including those created during voluntary eviction or spot node preemption) are never gated and start cold without live migration (and gVisor replacements do not receive the cold-start bypass annotation).
> - **Failure policy change during outages**:
>   - **Fail-open for runc**: Non-gVisor pods and custom gVisor runtime classes now fail open (`failurePolicy: Ignore`), allowing scale-ups and normal workloads to proceed cold without wedging cluster availability during a controller outage.
>   - **Fail-closed for gVisor**: Conversely, under `mpodgate.podmigration.gke.io` (`failurePolicy: Fail`), _all_ gVisor pod creations in managed namespaces (even those that are _not_ opted into live migration with `pod-migration.gke.io/enabled: "true"`) now fail closed during controller outages to prevent scale-ups from inadvertently restoring from leftover snapshots (#151).
> - **How to tell**: Check your workload namespaces with `kubectl get namespaces --show-labels` (look for `pod-migration.gke.io/managed=true`).
> - **How to fix**: Label all workload namespaces using live migration:
>   ```bash
>   kubectl label namespace <target-namespace> pod-migration.gke.io/managed="true"
>   ```

> [!WARNING]
> **Upgrade Action Required: Mandatory Storage Namespace Scoping**:
> The controller strictly enforces cross-namespace storage isolation in all modes. Storage locations (`spec.storage.location`) must be scoped to the namespace (`gs://<bucket>/<namespace>/...`).
>
> - **What breaks**: Existing single-namespace clusters configured with legacy un-scoped paths like `gs://<bucket>/snapshots` (or an empty root path `gs://<bucket>`) fail scoping validation on upgrade. The `PodMigration` transitions to `Ready=False` with reason `UnscopedStorageLocation`. In-flight migrations drain, after which the controller deletes the managed `PodSnapshotStorageConfig` (PSSC) and `PodSnapshotPolicy` (PSP). The eviction webhook then finds no `Ready` policy and allows cold evictions (`eviction_webhook.go:380`), causing live migration to quietly stop.
> - **How to tell**: Check each `PodMigration`'s `Ready` condition with the `kubectl get podmigrations` query in step 8 of the upgrade below (look for `False`, reason `UnscopedStorageLocation`) or inspect events with `kubectl get events -A --field-selector reason=UnscopedStorageLocation` (and `reason=BucketReservedForRootStorage` if you use `--allow-bucket-root-storage-namespaces`).
> - **How to fix**: Update `spec.storage.location` in each `PodMigration` to begin with its namespace: e.g. `gs://<bucket>/default/snapshots`. The controller immediately reconciles, recreates storage objects, and restores `Ready=True`. (Alternatively, `--allow-bucket-root-storage-namespaces=<namespace>=<bucket>` lets a namespace keep the root of the bucket bound to it, and reserves that bucket for the namespace. It is only appropriate when exactly one namespace can create PodMigrations on that bucket, and the `pod-migration-storage-location` admission policy rejects the bucket root regardless. `--allow-bucket-root-storage=true` on its own no longer allows any namespace: the controller refuses to start unless `--allow-bucket-root-storage-namespaces` binds at least one.)

### Upgrading an Existing Installation (Pre-Alpha Builds of `main`)

Follow these ordered steps when upgrading a cluster that runs a pre-alpha build of `main` to a release. Download and verify the release first (see [Step 1](#step-1-download-and-verify-the-release)), and skip the steps marked CRIU if you don't run the CRIU engine. A CRIU install that still serves `podsnapshot.gke.io` first follows [Upgrading an existing CRIU install from `podsnapshot.gke.io`](engines/criu/README.md#upgrading-an-existing-criu-install-from-podsnapshotgkeio).

> [!IMPORTANT]
> **Upgrading from Single-Replica to Multi-Replica HA**:
> The controller runs in High Availability (2 replicas) with active/standby Leader Election enabled by default. When upgrading an existing cluster from the legacy un-elected single-replica deployment, scale down and wait for the old pod to fully terminate before applying the HA manifests in step 5:
>
> ```bash
> kubectl scale deployment/pod-migration-controller -n pod-migration-system --replicas=0
> kubectl wait --for=delete pod -l app=pod-migration-controller -n pod-migration-system --timeout=60s
> ```

1. **Let In-Flight Migrations Finish**:
   Wait until no `PodMigrationJob` is `Snapshotting`, `Evicting` or `Restoring`:
   ```bash
   kubectl get podmigrationjobs -A
   ```
2. **Label Workload Namespaces**:
   Label every namespace hosting workloads that use live migration:
   ```bash
   kubectl label namespace <target-namespace> pod-migration.gke.io/managed="true"
   ```
3. **Label CRIU Nodes (CRIU)**:
   If running the CRIU engine, label every node that should run CRIU migrations with `pod-migrate.io.node-restriction.kubernetes.io/criu-node=true` before applying the controller manifests in step 5. The upgraded controller starts a CRIU migration only from a node with this label: if the controller is upgraded first, every CRIU migration is ineligible until the nodes are labeled, and the Pod is evicted cold with a Warning `MigrationSkippedIneligible` event, even while the old CRIU agent still runs on its node. Restore placement also keeps a ReplicaSet or StatefulSet replacement off unlabeled nodes (see [Restore placement](engines/criu/README.md#restore-placement)). On GKE, label the node pool, so that the label survives node re-creation (upgrades, auto-repair, autoscaling); on other clusters, label each node (see [Step 4](#step-4-deploy-the-criu-engine-tracks-b-and-c)):
   ```bash
   gcloud container node-pools update <YOUR_CRIU_NODE_POOL> --cluster=<YOUR_CLUSTER> --location=<YOUR_LOCATION> \
     --node-labels=<CURRENT_LABELS>,pod-migrate.io.node-restriction.kubernetes.io/criu-node=true
   # Or, for an individual node:
   kubectl label node <node> pod-migrate.io.node-restriction.kubernetes.io/criu-node=true
   ```
   _Note_: `--node-labels` replaces the node pool's existing user-managed labels, so `<CURRENT_LABELS>` must list the ones to keep (see [Installing on a Test Cluster](engines/criu/README.md#installing-on-a-test-cluster)). That includes `pod-migrate.io/criu-node=true` if the nodes have it from an earlier build of `main`: keep it until step 6 is done, then remove it (see **Upgrading from `pod-migrate.io/criu-node`** there). The CRIU manifests in step 6 run the agent only on labeled nodes. So cordon every node that you leave unlabeled, then drain them now, before step 5, while their pods can still migrate and their agents can still clean up after the pods that CRIU restored there; cordoning them all first keeps a pod migrated off one from landing on another. Let the migrations that the drains start finish, as in step 1. Keep those nodes cordoned until step 6 has removed their agents, then uncordon them (see [Removing a node from CRIU](engines/criu/README.md#removing-a-node-from-criu)).
4. **Create the Archive Signing Key (CRIU)**:
   If running the CRIU engine, create the `pod-migrate-archive-signing-keys` Secret before step 6 if it doesn't exist yet: the agent's pods don't start without it (see [Archive signing](engines/criu/README.md#archive-signing)):
   ```bash
   kubectl -n pod-migration-criu-system get secret pod-migrate-archive-signing-keys \
     || kubectl -n pod-migration-criu-system create secret generic pod-migrate-archive-signing-keys \
          --from-literal=k1="$(openssl rand -base64 48)"
   ```
5. **Apply Controller Manifests (CRDs + Controller)**:
   Apply the release's `controller-install.yaml`, which bundles the controller CRDs, deployment, RBAC, and webhook manifests. If running the CRIU engine, apply it through the kustomization with your CRIU flags (see [Step 3](#step-3-deploy-the-pod-migration-controller)): applying `controller-install.yaml` on its own drops them, and CRIU Pods are then evicted without a migration. Fill in the webhook path secrets with `patches/fill-webhook-path-secrets.sh` (see [Step 3](#step-3-deploy-the-pod-migration-controller)): it keeps the ones in the cluster if an earlier release installed them, and generates them otherwise.
   ```bash
   patches/fill-webhook-path-secrets.sh < controller-install.yaml | kubectl apply -f -
   # CRIU, instead: write the output to controller-overlay/controller-install.yaml (under umask 077), then kubectl apply -k controller-overlay/
   ```
   _Note_: The first upgrade to a release with the webhook path secrets moves every webhook to its new path. Until the rollout finishes, a replica of the previous build still serves the old paths, so for a minute or two some webhook calls get a `404`: an eviction goes ahead without a migration, gVisor Pod creation in managed namespaces is refused, and a fenced Pod's status updates wait. Upgrade while nothing is being drained and no migration is in flight (step 1).
   _Note_: Webhook configuration names (`mutating-webhook-configuration` and `validating-webhook-configuration`) are preserved in place, so nothing needs deleting and `kubectl apply` cleanly updates them without orphaned configurations. (During a rolling upgrade, a `reinvocationPolicy: IfNeeded` config can briefly reach an older controller replica before rollout completes; this is transient).
6. **Apply Engine Manifests and Storage Grants (CRIU)**:
   If running the CRIU engine, apply the release's `criu-engine-install.yaml` (which bundles the CRIU CRDs, engine, and agent) with your Workload Identity values (see [Step 4](#step-4-deploy-the-criu-engine-tracks-b-and-c)), so that the engine, the agent and the holder all come from the same release. Fill in the webhook path secret with `patches/fill-webhook-path-secrets.sh`: it keeps the one in the cluster if an earlier release installed it, and generates one otherwise. If the agent used the nodes' service account for its bucket before, first move the engine to a bucket of its own (see **Upgrading** under [Storage credentials](engines/criu/README.md#storage-credentials)). Drain CRIU nodes only after the agent rollout finishes: a migration whose checkpoint and restore run on agents of different versions can start cold (see **Upgrading** under [Archive signing](engines/criu/README.md#archive-signing)).

   ```bash
   WORKLOAD_POOL="<PROJECT_ID>.svc.id.goog"
   IDENTITY_PROVIDER="https://container.googleapis.com/v1/projects/<PROJECT_ID>/locations/<LOCATION>/clusters/<CLUSTER>"
   sed -e "s|<YOUR_WORKLOAD_POOL>|${WORKLOAD_POOL}|g" \
       -e "s|<YOUR_IDENTITY_PROVIDER>|${IDENTITY_PROVIDER}|g" \
       criu-engine-install.yaml | patches/fill-webhook-path-secrets.sh | kubectl apply -f -
   kubectl -n pod-migration-criu-system rollout status deployment/pod-migrate-psengine
   kubectl -n pod-migration-criu-system rollout status ds/pod-migrate-agent
   ```

   _Note_: The first upgrade to a release with the webhook path secrets moves the restore webhook to its new path. Until the rollout finishes, an engine replica of the previous build still serves the plain path, so during the rollout replacements start cold (`failurePolicy: Ignore`). Upgrade while nothing is being drained and no migration is in flight (step 1).

   _Important_: The agent exits at startup while a Workload Identity placeholder is left in place. Without applying the CRIU manifest, `restore-inject` retains its legacy `objectSelector` and will miss replacement pods whose opt-in label is stamped by downstream webhooks.

   If this step created the CRIU CRDs (the cluster's first CRIU install), restart the controller as in [Step 4](#step-4-deploy-the-criu-engine-tracks-b-and-c): it watches only the snapshot CRDs that existed when it started.

   Then, if your CRIU bucket grants the engine's service accounts by namespace and name (as an earlier `patches/setup-criu-storage.sh` did, and as the manual steps in earlier versions of `engines/criu/README.md` had you do), run the current script on it. A grant by name also matches same-named service accounts in the project's other clusters. The script grants the two service accounts by UID and removes the grants by name, so another cluster that used the same bucket loses access to it: give that cluster a bucket of its own first (see **Upgrading from grants by name** under [Storage credentials](engines/criu/README.md#storage-credentials), and **Upgrading** there if the agent still used the nodes' VM service account):

   ```bash
   CRIU_KUBE_CONTEXT=<CONTEXT> ./patches/setup-criu-storage.sh <PROJECT_ID> <BUCKET_NAME>
   ```

7. **Rerun the Storage Script (GKE Pod Snapshots)**:
   If your GKE Pod Snapshots bucket came from an earlier `patches/setup-storage.sh`, which granted it to every KSA in the `default` namespace of every cluster in the project, run the current script on it with the arguments you used before. Set `GKE_KUBE_CONTEXT`, which it now requires, to the context of the cluster that uses the bucket, and `GKE_SERVICE_ACCOUNTS` to every KSA of the `default` namespace whose Pods migrate (`default,pm-test-ksa` unless you set it). Check that `<CONTEXT>` is that cluster first (`kubectl config get-contexts <CONTEXT>`): the script prints the cluster, but doesn't stop to ask. It replaces the grant to the namespace with grants by UID, so Pods in another cluster that used the bucket lose access. **Every cluster of a project gets the same default bucket name, `<PROJECT_ID>-podsnapshots`, so if more than one cluster used it, the first one you rerun the script for keeps the bucket and cuts the others off: give each of the others a bucket of its own first.** It changes nothing, says why, and exits 1 if the `default` namespace has other KSAs, if it can't read the cluster's service account issuer, or if no PodMigration in the cluster's `default` namespace uses the bucket: add the KSAs that need the bucket to `GKE_SERVICE_ACCOUNTS` and run it again, or remove the grant yourself with the commands it prints (Pods of this cluster lose access too until the rerun grants their KSAs). IAM can take a few minutes to apply the change, so do it while no migration is in flight (see [Step 2](#step-2-configure-gke-pod-snapshots-storage-tracks-a-and-c)):

   ```bash
   GKE_KUBE_CONTEXT=<CONTEXT> GKE_SERVICE_ACCOUNTS=default,pm-test-ksa ./patches/setup-storage.sh <PROJECT_ID> <BUCKET_NAME> [REGION] [MODE] [TENANT_NAMESPACES]
   ```

8. **Verify Upgrade**:
   Verify that the live webhook configurations require `pod-migration.gke.io/managed: "true"`:
   ```bash
   kubectl get mutatingwebhookconfiguration mutating-webhook-configuration pod-migrate-psengine-restore-inject \
     -o jsonpath='{range .items[*].webhooks[*]}{.name}{"\t"}{.namespaceSelector.matchLabels}{"\n"}{end}'
   kubectl get validatingwebhookconfiguration validating-webhook-configuration \
     -o jsonpath='{range .webhooks[*]}{.name}{"\t"}{.namespaceSelector.matchLabels}{"\n"}{end}'
   ```
   The output should confirm `map[pod-migration.gke.io/managed:true]` on `veviction.podmigration.gke.io`, `mpodgate.podmigration.gke.io`, `mpodgate-runc.podmigration.gke.io`, and `restore-inject.psengine.pod-migrate.io` (while status and fence webhooks remain cluster-scoped without `matchLabels`). If running the CRIU engine, check that every labeled node is CRIU-ready (see [Step 4](#step-4-deploy-the-criu-engine-tracks-b-and-c)). Then check that every `PodMigration` is `Ready=True`:
   ```bash
   kubectl get podmigrations -A \
     -o custom-columns='NAMESPACE:.metadata.namespace,NAME:.metadata.name,READY:.status.conditions[?(@.type=="Ready")].status,REASON:.status.conditions[?(@.type=="Ready")].reason'
   ```

### Fresh Installation

Follow these steps to deploy the Pod Migration Controller for a new installation once the prerequisites are met. You install from the assets of a [GitHub Release](https://github.com/gke-labs/pod-migration/releases), whose manifests pin the release's images to the release version (and immutable `@sha256` digest when published by the release workflow). Pick the track for the engines you run:

| Track | Cluster (see [Prerequisites](#prerequisites)) | Snapshot storage | Controller flags (Step 3) | CRIU steps (Step 4) |
| :--- | :--- | :--- | :--- | :--- |
| **A: GKE Pod Snapshots (gVisor)** | GKE Standard `1.36.0-gke.2253000` or later, with `--enable-pod-snapshots` and a gVisor node pool | `patches/setup-storage.sh` (Step 2) | None (defaults) | None |
| **B: CRIU (test clusters)** | GKE Standard with CRIU nodes (Ubuntu or COS), Workload Identity and the GKE metadata server. On kind, use the [End-to-end test on kind](engines/criu/README.md#end-to-end-test-on-kind) | `patches/setup-criu-storage.sh` (Step 4, after deploying the engine) | `--migratable-runtime-classes=@default`<br>`--runtime-class-engines=@default=criu` | Opt-in label, signing key, filled `criu-engine-install.yaml`, controller restart, CRIU bucket, `criu-ready` check |
| **C: Both (test clusters)** | Separate gVisor and CRIU node pools; one engine per namespace | Both scripts, two buckets (Steps 2 and 4) | `--migratable-runtime-classes=gvisor,@default`<br>`--runtime-class-engines=gvisor=gke-pod-snapshots,@default=criu` | As Track B |

> [!WARNING]
> Tracks B and C install the experimental CRIU engine: use them only on non-production test clusters. See [Known Limitations (v0.1.0-alpha)](docs/threat-model-criu.md#7-known-limitations-v010-alpha).

- Take every component from one release: don't mix its assets with manifests from `main`, and run the setup scripts from the same release tag (Step 1 checks it out).
- Keep the CRIU flags in the kustomization of Step 3: applying `controller-install.yaml` on its own drops them.
- The release's images, for example to mirror them, are `ghcr.io/gke-labs/pod-migration-controller`, `ghcr.io/gke-labs/pod-migration-criu-engine`, `ghcr.io/gke-labs/pod-migration-criu-agent` and `ghcr.io/gke-labs/pod-migration-criu-holder`, tagged with the release version (for example `v0.1.0-alpha`).

#### Step 1: Download and Verify the Release

Check out the release tag, which provides the setup scripts, verification helper, and sample `PodMigration`, then download the release manifests and verify their `.sha256` checksums. Track A needs only `controller-install.yaml` (and its `.sha256`); Tracks B and C also download `criu-engine-install.yaml` (the release also publishes a combined `install.yaml`). Run the following steps from this directory.

```bash
VERSION=v0.1.0-alpha
git clone --depth 1 --branch "${VERSION}" https://github.com/gke-labs/pod-migration.git
cd pod-migration
BASE="https://github.com/gke-labs/pod-migration/releases/download/${VERSION}"
for f in controller-install.yaml controller-install.yaml.sha256; do
  curl -fsSLO "${BASE}/${f}"
done
# Tracks B and C also download the CRIU engine manifest:
for f in criu-engine-install.yaml criu-engine-install.yaml.sha256; do
  curl -fsSLO "${BASE}/${f}"
done

# Verify SHA-256 checksums (Linux):
sha256sum -c controller-install.yaml.sha256
sha256sum -c criu-engine-install.yaml.sha256   # Tracks B and C
# On macOS, replace `sha256sum -c` with `shasum -a 256 -c`.
```

**Optional — verify Cosign image signatures (requires `cosign`).** All tracks can verify the keyless GitHub OIDC signatures for the full 4-image release set using the release's `digests.txt` asset before applying:

```bash
for f in digests.txt digests.txt.sha256; do
  curl -fsSLO "${BASE}/${f}"
done
sha256sum -c digests.txt.sha256   # On macOS: shasum -a 256 -c digests.txt.sha256
tools/release/sign_images.sh --mode verify \
  --digests-file digests.txt \
  --cert-identity-regexp "^https://github\\.com/gke-labs/pod-migration/\\.github/workflows/release\\.yaml@refs/tags/${VERSION//./\\.}$" \
  --cert-oidc-issuer 'https://token.actions.githubusercontent.com'
```

#### Step 2: Configure GKE Pod Snapshots Storage (Tracks A and C)

**GKE Pod Snapshots (Tracks A and C).** Run the provided setup script to automatically create the GCS bucket, configure IAM permissions for Workload Identity, and create the test Kubernetes Service Account (KSA), with `<CONTEXT>` set to the kubectl context of the cluster whose workloads use the bucket (Track B skips straight to Step 3; CRIU's bucket is configured in Step 4 after deploying the CRIU engine so `patches/setup-criu-storage.sh` can bind its ServiceAccount UIDs):

```bash
chmod +x patches/setup-storage.sh
GKE_KUBE_CONTEXT=<CONTEXT> ./patches/setup-storage.sh [PROJECT_ID] [BUCKET_NAME] [REGION] [MODE] [TENANT_NAMESPACES]
```

_This script performs the following:_

- Checks that the cluster of `<CONTEXT>` is in `PROJECT_ID` and prints its name. It stops without changing anything if the cluster is in another project. If it can't read the cluster's service account issuer, it warns and goes on, but single-tenant mode then won't replace the old grant to the whole `default` namespace (see below).
- Creates a GCS bucket `gs://<BUCKET_NAME>` with uniform bucket-level access, hierarchical namespaces enabled, and soft-delete disabled. An existing bucket of that name must belong to `PROJECT_ID`: bucket names are shared by all Cloud Storage users, so if the bucket is another project's, or the script can't read its project (that needs gcloud 439.0.0 or later), the script stops without changing anything. Pass another bucket name then.
- Stops without changing anything if an existing bucket grants Workload Identity principals of the project that the script doesn't manage, and lists them with the commands that remove them: KSAs by name or by UID (in single-tenant mode, UIDs other than those of the listed KSAs), other namespaces, the `default` namespace on roles that earlier versions didn't grant, whole clusters, and in single-tenant mode the GKE node service agent that multi-tenant mode grants.
- **Single-Tenant Mode (`MODE=single-tenant`, default)**: Configures dedicated bucket storage (`tokenSource: podKSA`) for the `default` namespace. Creates KSA `pm-test-ksa` there, and binds `roles/storage.objectUser` and `roles/storage.bucketViewer` to the GKE container engine robot service account and, by UID, to the KSAs of the `default` namespace listed in `GKE_SERVICE_ACCOUNTS` (comma-separated; `default,pm-test-ksa` unless you set it). Each listed KSA other than `pm-test-ksa` must exist. All clusters of a project share one Workload Identity pool, so a grant to a namespace or to a KSA by name would also reach the same namespace in the project's other clusters; a UID belongs to one KSA in one cluster.
  - On a bucket that an earlier version set up, the script replaces the grant to the whole `default` namespace with grants by UID, so Pods of other clusters that used the bucket lose access to it. It does that only if it can verify the cluster, no other KSA of the `default` namespace would lose access (add the ones that need the bucket to `GKE_SERVICE_ACCOUNTS`), and a PodMigration in the cluster's `default` namespace stores its snapshots in the bucket, which a new cluster that picked the same bucket name doesn't have yet. Otherwise it changes nothing, says why, and prints the commands that remove the grant.
  - When Pods that run as another KSA need the bucket, add it to `GKE_SERVICE_ACCOUNTS` and run the script again. When a granted KSA is deleted and created again, or you leave one out of the list, the bucket still grants its old UID: the script lists that grant with the command that removes it, and stops. Remove it, then run the script again.
- **Multi-Tenant Mode (`MODE=multi-tenant`)**: Configures shared-bucket storage with path-restricted tokens (`tokenSource: federatedP4SA`). Binds `roles/storage.admin` to the GKE node service account (`service-${PROJECT_NUMBER}@gcp-sa-gkenode.iam.gserviceaccount.com`), creates per-namespace managed folders, and grants workload KSAs zero bucket-wide permissions: it removes the grant to the whole `default` namespace that earlier versions made, and stops on grants to KSAs by UID, such as single-tenant mode makes, with the commands that remove them. Pass a comma-separated list of namespaces as the 5th argument (e.g. `"tenant-a,tenant-b"`). See [Multi-Tenant Snapshot Storage Architecture & Guidance](docs/storage-multitenancy.md).
- **The project is still the boundary.** The GKE service agents, which all clusters of the project share, the project's Owners, Editors and Viewers (through the bucket's legacy convenience bindings), and storage roles granted on the project reach the bucket whatever it grants to KSAs. Keep clusters and people that you don't trust in another project (see [What the bucket's policy can't keep out](docs/storage-multitenancy.md#what-the-buckets-policy-cant-keep-out)).

#### Step 3: Deploy the Pod Migration Controller

The controller manager orchestrates the migration lifecycle and hosts the admission webhooks. `controller-install.yaml` includes both the controller CRDs and the controller Deployment, RBAC, and webhook configurations.

**Webhook path secrets.** The controller serves each admission webhook only at its path followed by `/<secret>` and answers `404` to any other path. The path secret keeps out callers that only have network access, so a Pod that can reach the webhook port can't call the webhooks. There are two secrets: one for the eviction webhook, the only one that creates objects, and one shared by the mutating webhooks. Each sits in a key (`eviction`, `mutating`) of the `pod-migration-webhook-path` Secret, which the controller reads at startup through `--eviction-webhook-path-secret-file` and `--mutating-webhook-path-secret-file`, and in the webhook paths, which `controller-install.yaml` marks with `<YOUR_EVICTION_WEBHOOK_PATH_SECRET>` and `<YOUR_MUTATING_WEBHOOK_PATH_SECRET>`. Fill them in with `patches/fill-webhook-path-secrets.sh` from the checkout of Step 1: it generates both on a new cluster, keeps the cluster's when it has them, and never puts a secret on a command line. The controller dynamically reloads the mounted Secret (checked every 5s by default) and accepts both the active and previous secrets for a configurable grace period (default 10m, `--webhook-path-secret-grace-period`), enabling secret rotation without controller restarts. Only cluster administrators can read the secrets by default, but when the API server can't reach the controller—including during short blips such as a controller rollout or a node drain—the error of a `failurePolicy: Fail` webhook includes its full URL and goes back to the caller and into Events such as `FailedCreate`: rotate the mutating webhooks' secret after such an outage or blip. The eviction webhook fails open, so its URL stays out of those errors. The API server's own log still records the URL of every failed call, the eviction webhook's included: where people other than cluster administrators can read control plane logs, rotate both. Where your cluster enforces NetworkPolicy, also allow only the control plane to reach the controller's webhook port, 9443 (see [Restricting the webhook port](docs/webhook-network-policy.md)). To change a secret, see [Rotating the webhook path secrets](docs/runbooks/webhook-path-secret-rotation.md).

**Track A** uses the controller's default flags:

```bash
patches/fill-webhook-path-secrets.sh < controller-install.yaml | kubectl apply -f -
kubectl rollout status deployment/pod-migration-controller -n pod-migration-system
```

**Tracks B and C** add the CRIU flags with a kustomize patch, as `verification-suite/kind/up.sh` does. These are Track B's flags; for Track C, use `--migratable-runtime-classes=gvisor,@default` and `--runtime-class-engines=gvisor=gke-pod-snapshots,@default=criu` instead (see [How to Use Pod Migration](#step-1-opt-in-your-workload)):

```bash
mkdir -p controller-overlay
(umask 077 && patches/fill-webhook-path-secrets.sh < controller-install.yaml > controller-overlay/controller-install.yaml)
cat > controller-overlay/kustomization.yaml <<'EOF'
resources: [controller-install.yaml]
patches:
- target: {kind: Deployment, name: pod-migration-controller}
  patch: |-
    - {op: add, path: /spec/template/spec/containers/0/args/-, value: "--migratable-runtime-classes=@default"}
    - {op: add, path: /spec/template/spec/containers/0/args/-, value: "--runtime-class-engines=@default=criu"}
sortOptions:
  order: fifo
EOF
kubectl apply -k controller-overlay/
kubectl rollout status deployment/pod-migration-controller -n pod-migration-system
```

`controller-overlay/controller-install.yaml` now holds the secrets, readable only by you: keep it out of version control and shared storage.

Keep `sortOptions` (kubectl 1.27 or later): it applies the resources in `controller-install.yaml`'s order. Kustomize's default order puts the controller's FlowSchema before the PriorityLevelConfiguration it uses, and on GKE an admission webhook rejects a FlowSchema whose priority level doesn't exist yet. The first `kubectl apply -k` then fails after applying everything else, so the FlowSchema is easy to miss, and without it the eviction webhook's API calls can queue behind other evictions during a drain. If an earlier apply failed this way, run `kubectl apply -k controller-overlay/` again. Check that both exist:

```bash
kubectl get prioritylevelconfiguration,flowschema pod-migration-controller
```

#### Step 4: Deploy the CRIU Engine (Tracks B and C)

**Label the CRIU nodes.** Label every node that should run CRIU migrations with `pod-migrate.io.node-restriction.kubernetes.io/criu-node=true`. The node agent runs only on labeled Linux nodes without gVisor, and the controller and the engine migrate Pods only from labeled nodes (see [Installing on a Test Cluster](engines/criu/README.md#installing-on-a-test-cluster)):

- **GKE**: set the label on the node pool with `--node-labels` (see [4. CRIU Nodes](#4-criu-nodes-experimental)), so that GKE puts it on every node of the pool, including the nodes it re-creates or adds later. On an existing pool, `gcloud container node-pools update` replaces the pool's existing user labels with `--node-labels`, so list the ones to keep too.
- **Other clusters**: label each node with `kubectl` once it has joined the cluster. Label every node added later too, including the nodes an autoscaler adds: until it's labeled, a node runs no agent.
- **kind**: `verification-suite/kind/up.sh` labels its two workers after it creates the cluster (see [End-to-end test on kind](engines/criu/README.md#end-to-end-test-on-kind)).

```bash
# GKE, existing node pool: print its labels, then pass them along with the opt-in label.
gcloud container node-pools describe <CRIU_NODE_POOL> \
  --cluster=<CLUSTER> --location=<LOCATION> --format='value(config.labels)'
# <CURRENT_LABELS>: the key=value pairs printed above, with ';' replaced by ','
gcloud container node-pools update <CRIU_NODE_POOL> \
  --cluster=<CLUSTER> --location=<LOCATION> \
  --node-labels=<CURRENT_LABELS>,pod-migrate.io.node-restriction.kubernetes.io/criu-node=true

# Other clusters, for each node:
kubectl label node <node> pod-migrate.io.node-restriction.kubernetes.io/criu-node=true
```

**Deploy the engine.** `criu-engine-install.yaml` bundles the CRIU CRDs, engine controller, and node agent. Set `WORKLOAD_POOL` and `IDENTITY_PROVIDER` to your cluster's values (see [Storage credentials](engines/criu/README.md#storage-credentials)). Create the archive signing key before applying the manifest: the agent's pods don't start without it (see [Archive signing](engines/criu/README.md#archive-signing)).

**Webhook path secret.** Like the controller, the engine serves `/psengine-restore-inject` only at its path followed by `/<secret>` and answers `404` to any other path, so a Pod that can reach the webhook port can't call the webhook without the secret. Fill in the webhook path secret with `patches/fill-webhook-path-secrets.sh`: it keeps the one in the cluster if an earlier release installed it, and generates one otherwise (`<YOUR_WEBHOOK_PATH_SECRET>`). The engine reads it at startup from the `pod-migrate-psengine-webhook-path` Secret through `--webhook-path-secret-file`. Where your cluster enforces NetworkPolicy, also allow only the control plane to reach the engine's webhook port, 9443.

```bash
WORKLOAD_POOL="<PROJECT_ID>.svc.id.goog"
IDENTITY_PROVIDER="https://container.googleapis.com/v1/projects/<PROJECT_ID>/locations/<LOCATION>/clusters/<CLUSTER>"
kubectl create namespace pod-migration-criu-system --dry-run=client -o yaml | kubectl apply -f -
kubectl -n pod-migration-criu-system create secret generic pod-migrate-archive-signing-keys \
  --from-literal=k1="$(openssl rand -base64 48)"
sed -e "s|<YOUR_WORKLOAD_POOL>|${WORKLOAD_POOL}|g" \
    -e "s|<YOUR_IDENTITY_PROVIDER>|${IDENTITY_PROVIDER}|g" \
    criu-engine-install.yaml | patches/fill-webhook-path-secrets.sh | kubectl apply -f -
kubectl -n pod-migration-criu-system rollout status deployment/pod-migrate-psengine
kubectl -n pod-migration-criu-system rollout status ds/pod-migrate-agent
```

**Restart the controller.** The controller picks the snapshot CRDs it watches when it starts, and it started in Step 3, before the CRIU CRDs existed: at startup it logged `PodSnapshot CRD not registered; skipping watch and falling back to polling` for `criu.podmigration.gke.io`. Until it restarts, it notices a finished CRIU checkpoint only on its 30-second recheck, which adds up to 30 seconds to the application pause of every CRIU migration, and it doesn't put back a CRIU storage object that it manages if someone deletes or edits it:

```bash
kubectl -n pod-migration-system rollout restart deployment/pod-migration-controller
kubectl -n pod-migration-system rollout status deployment/pod-migration-controller
```

**Configure the CRIU bucket.** The experimental CRIU engine needs a bucket of its own that grants object access to its two service accounts by UID, and to nobody else: an archive is a full memory dump. Run the script with `<CONTEXT>` set to the kubectl context of the engine's cluster (the script reads the UIDs of the engine's service accounts there), and point only `PodMigration`s of namespaces served by CRIU at this bucket (see [Storage credentials](engines/criu/README.md#storage-credentials)):

```bash
CRIU_KUBE_CONTEXT=<CONTEXT> ./patches/setup-criu-storage.sh [PROJECT_ID] [BUCKET_NAME] [REGION]
```

**Check that the labeled nodes are CRIU-ready.** `rollout status` succeeds even when no node runs the agent. Each agent marks its node `pod-migrate.io/criu-ready: "true"` once the node passes its checks, or `"false"` with the reason in `pod-migrate.io/criu-reason`, and the controller migrates Pods with CRIU only from ready nodes:

```bash
kubectl get nodes -l pod-migrate.io.node-restriction.kubernetes.io/criu-node=true \
  -o custom-columns='NODE:.metadata.name,CRIU-READY:.metadata.annotations.pod-migrate\.io/criu-ready,REASON:.metadata.annotations.pod-migrate\.io/criu-reason'
```

#### Step 5: Configure Workload Namespaces

Label each namespace that uses live migration, and create its `PodMigration`, whose storage location must begin with the namespace (see **Mandatory Storage Namespace Scoping** above). Point it at the GKE Pod Snapshots bucket for gVisor workloads, or at the CRIU bucket for a namespace that only CRIU serves; in Track C, serve each namespace with one engine (see [Storage credentials](engines/criu/README.md#storage-credentials)). A single-tenant bucket from `patches/setup-storage.sh` grants only KSAs of the `default` namespace: for other namespaces, use multi-tenant mode, or give each a bucket of its own granted by UID (Layout A in [docs/storage-multitenancy.md](docs/storage-multitenancy.md)). Edit `controller/podmigration-config.yaml`, which configures the `default` namespace:

```yaml
spec:
  storage:
    location: gs://<YOUR_BUCKET_NAME>/default/snapshots
```

```bash
kubectl label namespace default pod-migration.gke.io/managed="true"
kubectl apply -f controller/podmigration-config.yaml
```

#### Step 6: Deploy Validating Policies (Optional)

To reject incompatible workloads (e.g. BEAM/fsnotify) at admission time:

```bash
kubectl apply -f patches/gke-pod-snapshot-admission-webhook.yaml
```

#### Step 7: Restrict the Webhook Port (Optional)

Where your cluster enforces NetworkPolicy, `patches/webhook-network-policy.yaml` lets only the API server reach the controller's webhook port (9443), apart from the cases listed in [Restricting the webhook port](docs/webhook-network-policy.md#6-what-it-doesnt-cover), and leaves the metrics port open. Read that page first: on GKE, the API server's webhook calls arrive through the Konnectivity agents in `kube-system`, private clusters with VPC peering need the control plane range added too, and a policy that blocks the API server turns migrations into cold evictions and refuses gVisor Pods in managed namespaces. After applying it, restart the controller and check the webhooks, as that page describes.

```bash
kubectl apply -f patches/webhook-network-policy.yaml
```

### Build from Source

To run a build of `main` instead of a release, build and push the images yourself, and apply the source manifests from your checkout in place of the release assets, replacing their `<YOUR_*_IMAGE>` placeholders. Fill in the controller's webhook path secrets with `patches/fill-webhook-path-secrets.sh` (see Step 3), which keeps the cluster's. For the controller (Step 3; `make -C controller deploy IMG=...` does the same):

```bash
make -C controller docker-build IMG=<YOUR_REGISTRY>/pod-migration-controller:<YOUR_TAG>
docker push <YOUR_REGISTRY>/pod-migration-controller:<YOUR_TAG>
kubectl apply -f controller/config/crd/bases/
sed 's|<YOUR_CONTROLLER_IMAGE>|<YOUR_REGISTRY>/pod-migration-controller:<YOUR_TAG>|' controller/deploy.yaml |
  patches/fill-webhook-path-secrets.sh | kubectl apply -f -
```

To add the CRIU flags, write the output of `patches/fill-webhook-path-secrets.sh` to `controller-overlay/controller-install.yaml` and apply the kustomization of Step 3 instead. For the CRIU engine, build its three images and apply `engines/criu/deploy/` as described in [Building & Testing](engines/criu/README.md#building--testing) and [Installing on a Test Cluster](engines/criu/README.md#installing-on-a-test-cluster), then restart the controller as in [Step 4](#step-4-deploy-the-criu-engine-tracks-b-and-c).

---

## 1. Migration Compatibility Matrix

This section compares the two snapshot engines ([1.1](#11-engine-support-table)), lists the runtime constraints seen with CRIU ([1.2](#12-criu-runtime-constraints)), and gives each workload a verdict per engine ([1.3](#13-application-matrix)). Most workloads aren't verified on CRIU yet; that sweep is tracked in [#115](https://github.com/gke-labs/pod-migration/issues/115).

### 1.1 Engine Support Table

> [!WARNING]
> **The CRIU engine is experimental: use it only on non-production test clusters.** See [Known Limitations (v0.1.0-alpha)](docs/threat-model-criu.md#7-known-limitations-v010-alpha).

|                       | GKE Pod Snapshots (gVisor)                                                                                                                                                           | CRIU (experimental)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| :-------------------- | :----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | :------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Production use**    | No engine-specific restriction (the controller is `v0.1.0-alpha`).                                                                                                                   | Non-production test clusters only (see [Known Limitations](docs/threat-model-criu.md#7-known-limitations-v010-alpha)).                                                                                                                                                                                                                                                                                                                                                                                                           |
| **Runtime classes**   | `runtimeClassName: gvisor`. By default (`--migratable-runtime-classes=gvisor`, no `--runtime-class-engines`), GKE Pod Snapshots (`gke-pod-snapshots`) serves every migratable class. | No `runtimeClassName` (`@default`) or `runtimeClassName: runc`, routed to `criu`: for example `--migratable-runtime-classes=gvisor,@default` and `--runtime-class-engines=gvisor=gke-pod-snapshots,@default=criu` (see [How to Use Pod Migration](#4-how-to-use-pod-migration)).                                                                                                                                                                                                                                                 |
| **Cluster**           | GKE Standard `1.36.0-gke.2253000` or later with `--enable-pod-snapshots` (see [Prerequisites](#prerequisites)).                                                                      | GKE Standard with Workload Identity, and the GKE metadata server on the node pool that runs the engine controller; or kind, for the [E2E test](engines/criu/README.md#end-to-end-test-on-kind).                                                                                                                                                                                                                                                                                                                                  |
| **Nodes**             | A gVisor node pool (`--sandbox=type=gvisor`).                                                                                                                                        | Ubuntu (`UBUNTU_CONTAINERD`) or COS (`COS_CONTAINERD`) nodes without gVisor (see [Node images](engines/criu/README.md#node-images)), labeled `pod-migrate.io.node-restriction.kubernetes.io/criu-node=true`. The node agent marks a labeled node `pod-migrate.io/criu-ready=true` once it passes its checks.                                                                                                                                                                                                                     |
| **Node runtime**      | gVisor, set up by GKE Sandbox.                                                                                                                                                       | containerd 2.x and `runc`, with kubelet `ContainerCheckpoint` enabled and a kernel that passes `criu check`. containerd must be 2.0.x, 2.2.7 or later 2.2, 2.3.4 or later 2.3, or 2.4 or later, with `enable_experimental_restore_via_create` unset or `false` (see [Node & Cluster Requirements](engines/criu/README.md#node--cluster-requirements)).                                                                                                                                                                           |
| **Pod shape**         | The engine refuses no Pod. Multi-container Pods aren't verified end to end yet (see [1.3](#13-application-matrix)).                                                                  | One container: init containers are fine, sidecar init containers aren't (`multi_container`). An explicit `command`, not just the image entrypoint (`missing_command`). No `hostNetwork` (`host_network`). A Pod that CRIU restored, or any replacement it wrapped for a restore (even one that then started cold), isn't migrated again (`already_restored`). The source node must be labeled and CRIU-ready (`node_not_ready`). Any other Pod is evicted cold, with a `MigrationSkippedIneligible` event that gives the reason. |
| **Snapshot storage**  | A bucket from `patches/setup-storage.sh`.                                                                                                                                            | A separate bucket that only the CRIU engine uses, from `patches/setup-criu-storage.sh`, never the GKE Pod Snapshots bucket. Point only the `PodMigration`s of namespaces that only CRIU serves at it.                                                                                                                                                                                                                                                                                                                            |
| **Restore placement** | With `--restore-placement` (on by default), a ReplicaSet or StatefulSet replacement must land on a node of the source node's machine type.                                           | With `--restore-placement` (on by default), a ReplicaSet or StatefulSet replacement must land on a labeled node with the source node's architecture, CPU vendor, model and instruction set, and the same or newer kernel, CRIU, runc and containerd (see [Restore placement](engines/criu/README.md#restore-placement)).                                                                                                                                                                                                         |

### 1.2 CRIU runtime constraints

These come from CRIU runs on GKE 1.36 with CRIU 4.1.1, runc 1.4.2 and containerd 2.2.7, posted on [#115](https://github.com/gke-labs/pod-migration/issues/115#issuecomment-6148080689); the node agent now bundles CRIU 4.2.1. They apply to CRIU only.

| Feature                                                        | Effect on CRIU                                                                                                                                              | Workaround                                                                                                                                                                                                                                                                                                  | Evidence                                                                                                                                                                                                  |
| :------------------------------------------------------------- | :---------------------------------------------------------------------------------------------------------------------------------------------------------- | :---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | :-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| MPTCP sockets (Go 1.24 and later listen with MPTCP by default) | ❌ Can't checkpoint: the dump fails (`Unsupported proto 262`). Ubuntu nodes only: COS kernels have no MPTCP.                                                | Set `GODEBUG=multipathtcp=0`.                                                                                                                                                                                                                                                                               | [#115 comment](https://github.com/gke-labs/pod-migration/issues/115#issuecomment-6148080689) (metrics-server)                                                                                             |
| io_uring                                                       | ❌ Can't checkpoint: the dump fails.                                                                                                                        | Turn io_uring off in the app (libuv: `UV_USE_IO_URING=0`).                                                                                                                                                                                                                                                  | [#115 comment](https://github.com/gke-labs/pod-migration/issues/115#issuecomment-6148080689) (Ray)                                                                                                        |
| Listeners bound to the Pod IP                                  | ❌ Can't restore: the replacement has a new Pod IP, so the restored listener can't bind.                                                                    | Bind to `0.0.0.0` or another stable address.                                                                                                                                                                                                                                                                | [#115 comment](https://github.com/gke-labs/pod-migration/issues/115#issuecomment-6148080689) (Ray)                                                                                                        |
| Files or inotify watches on an `emptyDir`                      | ❌ Can't restore if the app holds files or inotify watches there, and the replacement starts cold. Either way, `emptyDir` contents don't move with the Pod. | An init container that seeds the files.                                                                                                                                                                                                                                                                     | [#115 comment](https://github.com/gke-labs/pod-migration/issues/115#issuecomment-6148080689) (metrics-server); CI: `restore-failure` in [`run_criu_kind_e2e.sh`](verification-suite/run_criu_kind_e2e.sh) |
| Sockets without `SOCK_CLOEXEC` inherited by child processes    | ⚠️ Stale epoll entries can make the dump fail.                                                                                                              | An `LD_PRELOAD` shim that forces `SOCK_CLOEXEC`.                                                                                                                                                                                                                                                            | [#115 comment](https://github.com/gke-labs/pod-migration/issues/115#issuecomment-6148080689) (Ray)                                                                                                        |
| Long `readinessProbe.initialDelaySeconds`                      | ⚠️ In that run, restored warm but Ready no sooner than a cold start: the kubelet applied the delay to the restored container.                               | Handled by default since [#141](https://github.com/gke-labs/pod-migration/issues/141): the controller sets the delay to `0` on replacement Pods (see [Readiness Probe Initial Delay](#readiness-probe-initial-delay-141)); not yet re-run on CRIU. If you opt out, use a `startupProbe` or a shorter delay. | [#115 comment](https://github.com/gke-labs/pod-migration/issues/115#issuecomment-6148080689) (metrics-server)                                                                                             |
| Restoring on another node image (Ubuntu ↔ COS)                 | ❌ Ubuntu → COS can't restore. COS → Ubuntu restores, but the restored container's setup differs from a new container's, so it isn't supported.             | Keep all CRIU nodes on one node image. Restore placement compares CPU and versions, not the node image (see [1.1](#11-engine-support-table)).                                                                                                                                                               | [#115 comment](https://github.com/gke-labs/pod-migration/issues/115#issuecomment-6148080689) (metrics-server)                                                                                             |

### 1.3 Application matrix

> [!NOTE]
>
> - [gVisor] **Job Rescheduling**: Workloads of type `Job` (e.g., `go`, `node`) are supported for resilient rescheduling using the Status Mutating Webhook.
> - [gVisor] **NATS Caveat**: `nats` is marked as flaky due to a transient runtime-level deadlock during checkpointing; see troubleshooting notes below.

- **gVisor**: verdicts from real E2E eviction migrations on a GKE Standard node pool. ⬜ Not yet verified · n/a: doesn't apply (kind has no GKE Pod Snapshots).
- **CRIU (v0.1.0-alpha)**: ✅ Works · ⚠️ Works with caveats · ❌ Can't checkpoint · ❌ Can't restore · ❌ Refused · ⬜ Not yet verified.
- **Evidence**: the app's E2E manifest, where the repository has one, and the source of every CRIU verdict other than ⬜: a CI run, a run posted on an issue, or, for a refusal, the controller's `CRIU.Eligible` check.
- **Notes** apply only to the engine they name (`[gVisor]` or `[CRIU]`).

| Application                                        | Category     | gVisor                  | CRIU (v0.1.0-alpha) | Evidence                                                                                                                                               | Notes                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| :------------------------------------------------- | :----------- | :---------------------- | :------------------ | :----------------------------------------------------------------------------------------------------------------------------------------------------- | :------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **node**                                           | app / Job    | ✅ **SURVIVED**         | ⬜                  | [manifest](verification-suite/manifests/pm-node-job.yaml)                                                                                              | [gVisor] Verified both as StatefulSet and Job (rescheduled via webhook). Out-of-the-box support.                                                                                                                                                                                                                                                                                                                                       |
| **go**                                             | app / Job    | ✅ **SURVIVED**         | ⬜                  | [manifest](verification-suite/manifests/pm-go-job.yaml)                                                                                                | [gVisor] Verified both as StatefulSet and Job (rescheduled via webhook). Out-of-the-box support.                                                                                                                                                                                                                                                                                                                                       |
| **redis**                                          | datastore    | ✅ **SURVIVED**         | ⬜                  | [manifest](verification-suite/manifests/pm-redis-statefulset.yaml)                                                                                     | [gVisor] Pure in-memory key-value store. Very fast migration.                                                                                                                                                                                                                                                                                                                                                                          |
| **valkey**                                         | datastore    | ✅ **SURVIVED**         | ⬜                  | [manifest](verification-suite/manifests/pm-valkey-statefulset.yaml)                                                                                    | [gVisor] Pure in-memory key-value store. Very fast migration.                                                                                                                                                                                                                                                                                                                                                                          |
| **mysql**                                          | datastore    | ✅ **SURVIVED**         | ⬜                  | [manifest](verification-suite/manifests/pm-mysql-statefulset.yaml)                                                                                     | [gVisor] **InnoDB AIO Bypass**: Disable native async I/O (`--innodb_use_native_aio=OFF`) to avoid seccomp blocks on host `io_uring`.                                                                                                                                                                                                                                                                                                   |
| **mariadb**                                        | datastore    | ✅ **SURVIVED**         | ⬜                  | [manifest](verification-suite/manifests/pm-mariadb-statefulset.yaml)                                                                                   | [gVisor] **InnoDB AIO Bypass**: Disable native async I/O (`--innodb_use_native_aio=OFF`) to avoid seccomp blocks on host `io_uring`.                                                                                                                                                                                                                                                                                                   |
| **memcached**                                      | datastore    | ✅ **SURVIVED**         | ⬜                  | [manifest](verification-suite/manifests/pm-memcached-statefulset.yaml)                                                                                 | [gVisor] Pure in-memory cache blocks restored.                                                                                                                                                                                                                                                                                                                                                                                         |
| **dragonfly**                                      | datastore    | ✅ **SURVIVED**         | ⬜                  | [manifest](verification-suite/manifests/pm-dragonfly-statefulset.yaml)                                                                                 | [gVisor] **epoll Bypass**: Requires epoll forcing flag (`--force_epoll`). Verified with redis-client.                                                                                                                                                                                                                                                                                                                                  |
| **vault**                                          | secrets      | ✅ **SURVIVED**         | ⬜                  | [manifest](verification-suite/manifests/pm-vault-statefulset.yaml)                                                                                     | [gVisor] Dev-mode secrets state restored.                                                                                                                                                                                                                                                                                                                                                                                              |
| **consul**                                         | coordination | ✅ **SURVIVED**         | ⬜                  | [manifest](verification-suite/manifests/pm-consul-statefulset.yaml)                                                                                    | [gVisor] Dev-mode memory key-value databases survive.                                                                                                                                                                                                                                                                                                                                                                                  |
| **etcd**                                           | coordination | ✅ **SURVIVED**         | ⬜                  | [manifest](verification-suite/manifests/pm-etcd-statefulset.yaml)                                                                                      | [gVisor] BoltDB storage writes successfully restored.                                                                                                                                                                                                                                                                                                                                                                                  |
| **nats**                                           | streaming    | ⚠️ **SURVIVED (FLAKY)** | ⬜                  | [manifest](verification-suite/manifests/pm-nats-statefulset.yaml)                                                                                      | [gVisor] **Deadlock Flake / Retry Caveat**: Memory jetstream offsets restored. Encountered runtime-level deadlock on 1st run. Succeeded on retry.                                                                                                                                                                                                                                                                                      |
| **zookeeper**                                      | coordination | ✅ **SURVIVED**         | ⬜                  | [manifest](verification-suite/manifests/pm-zookeeper-statefulset.yaml)                                                                                 | [gVisor] **emptyDir Path Redirect**: Redirect `ZOO_DATA_DIR` away from Kubelet `emptyDir` mounts (e.g. to `/tmp/zookeeper`) to prevent walk errors.                                                                                                                                                                                                                                                                                    |
| **kafka** (KRaft)                                  | streaming    | ✅ **SURVIVED**         | ⬜                  | [manifest](verification-suite/manifests/pm-kafka-statefulset.yaml)                                                                                     | [gVisor] **JVM Metrics Bypass**: Inject environment variable `KAFKA_OPTS="-XX:-UseContainerSupport"` to avoid cgroups mismatch crashes on target nodes.                                                                                                                                                                                                                                                                                |
| **postgres**                                       | datastore    | ✅ **SURVIVED**         | ⬜                  | [manifest](verification-suite/manifests/pm-postgres-statefulset.yaml)                                                                                  | [gVisor] Works out-of-the-box (uses guest POSIX shared memory). Requires setting `PGDATA` to container local directories.                                                                                                                                                                                                                                                                                                              |
| **minio**                                          | datastore    | ✅ **SURVIVED**         | ⬜                  | [manifest](verification-suite/manifests/pm-minio-statefulset.yaml)                                                                                     | [gVisor] Redirect storage paths to container writable layers to avoid emptyDir mount walk failures.                                                                                                                                                                                                                                                                                                                                    |
| **nginx**                                          | proxy        | ✅ **SERVED**           | ⬜                  | [manifest](verification-suite/manifests/pm-nginx-statefulset.yaml)                                                                                     | [gVisor] Stateless proxies restore and handle reconnected traffic.                                                                                                                                                                                                                                                                                                                                                                     |
| **haproxy**                                        | proxy        | ✅ **SERVED**           | ⬜                  | [manifest](verification-suite/manifests/pm-haproxy-statefulset.yaml)                                                                                   | [gVisor] Stateless proxies restore and handle reconnected traffic.                                                                                                                                                                                                                                                                                                                                                                     |
| **traefik**                                        | proxy        | ✅ **SERVED**           | ⬜                  | [manifest](verification-suite/manifests/pm-traefik-statefulset.yaml)                                                                                   | [gVisor] Stateless routers restore and handle reconnected traffic.                                                                                                                                                                                                                                                                                                                                                                     |
| **caddy**                                          | proxy        | ✅ **SERVED**           | ⬜                  | [manifest](verification-suite/manifests/pm-caddy-statefulset.yaml)                                                                                     | [gVisor] Stateless routers restore and handle reconnected traffic.                                                                                                                                                                                                                                                                                                                                                                     |
| **python** (HTTP)                                  | app          | ✅ **SERVED**           | ⬜                  | [manifest](verification-suite/manifests/pm-python-statefulset.yaml)                                                                                    | [gVisor] Stateless python workers survive.                                                                                                                                                                                                                                                                                                                                                                                             |
| **mongodb**                                        | datastore    | ❌ **FAILED**           | ⬜                  | —                                                                                                                                                      | [gVisor] WiredTiger storage engine locks and blocks on sandboxed `io_uring` seccomp.                                                                                                                                                                                                                                                                                                                                                   |
| **cassandra**                                      | datastore    | ❌ **FAILED**           | ⬜                  | —                                                                                                                                                      | [gVisor] Large JVM heaps mismatch host cgroups descriptors post-restore.                                                                                                                                                                                                                                                                                                                                                               |
| **cockroachdb**                                    | datastore    | ❌ **FAILED**           | ⬜                  | —                                                                                                                                                      | [gVisor] Raft synchronization timeouts and socket reset crashes post-restore.                                                                                                                                                                                                                                                                                                                                                          |
| **clickhouse**                                     | datastore    | ❌ **FAILED**           | ⬜                  | —                                                                                                                                                      | [gVisor] Columnar block datastore sync locks and file descriptor leaks.                                                                                                                                                                                                                                                                                                                                                                |
| **rabbitmq / couchdb**                             | streaming    | ❌ **FAILED**           | ⬜                  | —                                                                                                                                                      | [gVisor] Erlang BEAM runtime epoll and green thread scheduler structures cannot be serialized.                                                                                                                                                                                                                                                                                                                                         |
| **prometheus**                                     | monitoring   | ❌ **REFUSED**          | ⬜                  | —                                                                                                                                                      | [gVisor] Active WAL memory mappings exceed serialization limits under both runtimes.                                                                                                                                                                                                                                                                                                                                                   |
| **elasticsearch**                                  | search       | ❌ **REFUSED**          | ⬜                  | —                                                                                                                                                      | [gVisor] Heavy `fsnotify` directory watches cannot be serialized.                                                                                                                                                                                                                                                                                                                                                                      |
| **Multi-container**                                | pod shape    | ⬜                      | ❌ Refused          | [manifest](verification-suite/manifests/pm-multicontainer-statefulset.yaml); [`CRIU.Eligible`](controller/internal/engine/criu.go) (`multi_container`) | [gVisor] An init container, an app and a sidecar (`run_app_validation.sh multicontainer`); not yet verified end to end (see [verification-suite/README.md](verification-suite/README.md#supported-application-target-names)). [CRIU] Refused: the Pod has two containers, so it's evicted cold, with a `MigrationSkippedIneligible` event. Sidecar support is tracked in [#114](https://github.com/gke-labs/pod-migration/issues/114). |
| **counter** (kind)                                 | app          | n/a                     | ✅ Works            | [`criu-e2e.yaml`](.github/workflows/criu-e2e.yaml): `warm-restore` in [`run_criu_kind_e2e.sh`](verification-suite/run_criu_kind_e2e.sh)                | [CRIU] An in-memory counter StatefulSet on two kind workers is restored warm (`RestoreVerified`) and keeps counting in the same process. CI runs it for pull requests that change the code it covers (see [End-to-end test on kind](engines/criu/README.md#end-to-end-test-on-kind)).                                                                                                                                                  |
| **counter** with an open file on `emptyDir` (kind) | pod shape    | n/a                     | ❌ Can't restore    | [`criu-e2e.yaml`](.github/workflows/criu-e2e.yaml): `restore-failure` in [`run_criu_kind_e2e.sh`](verification-suite/run_criu_kind_e2e.sh)             | [CRIU] The file doesn't move with the Pod, so CRIU fails the restore, and the replacement starts cold and serves (`FallbackToColdStart`). See [1.2](#12-criu-runtime-constraints).                                                                                                                                                                                                                                                     |

---

## 2. Operator Workload Support & RBAC Requirements

To prevent cross-workload replica collisions during live migration (#326), `pod-migration` verifies the parent controller lineage of replacement pods via live Kubernetes API queries before releasing them from the scheduling gate. For custom operator-managed workloads (e.g. Kubeflow, Ray), the controller must have RBAC `get` permissions on the parent custom resource to read the live owner and verify its label selector.

### Default Supported Operators

Out of the box, the controller includes RBAC permissions and replica identity resolution for:

- **KubeRay**: `RayCluster` (`ray.io`) — resolves workers via `ray.io/group` and `ray.io/node-type`.
- **Kubeflow Training Operator**: `PyTorchJob` (`kubeflow.org`) — resolves replicas via `job-name` and `replica-type` / `replica-index`.
- **Kubeflow Notebooks**: `Notebook` (`kubeflow.org`) — NOTE: Notebook pods are typically owned by a child StatefulSet, which resolves via built-in StatefulSet lineage.

### Failing Closed on Unreadable Owners

If a pod is owned by a custom operator CRD that the controller does not have RBAC to read (or if the CRD is not registered in the cluster, returning `403 Forbidden`, `NoMatchError`, or `IsNotRegisteredError`):

- **Eviction Webhook**: Emits a `MigrationSkippedOwnerUnreadable` warning event on the pod, increments `pod_migration_skipped_total{reason="owner_unreadable"}`, and allows cold eviction immediately without creating a `PodMigrationJob` (failing closed rather than degrading to an unverified bare pod).
- **Spot Preemption Controller**: Emits a `MigrationSkippedOwnerUnreadable` warning event on the pod, increments `pod_migration_spot_preemption_skipped_total{reason="owner_unreadable"}` and `pod_migration_skipped_total{reason="owner_unreadable"}`, and skips migration.
- **Replacement Webhook**: Treats the replacement as having no matching PMJ, scrubs untrusted restore annotations across all engines, stamps the cold-start bypass (`podsnapshot.gke.io/ps-name: ""`), and bypasses scheduling gate injection so the pod starts cold cleanly.
- **Collision Resolution**: Any contender whose parent owner cannot be read is treated as an ineligible contender and rejected (`return "", true, nil`).

### Granting RBAC for Custom Operators

To enable live migration for pods managed by other custom operators, grant the controller ServiceAccount (`pod-migration-controller` in the installation namespace) `get` access on the custom resource:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: pod-migration-custom-operators
rules:
  - apiGroups: ["myoperator.example.com"]
    resources: ["myworkloads"]
    verbs: ["get"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: pod-migration-custom-operators
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: pod-migration-custom-operators
subjects:
  - kind: ServiceAccount
    name: pod-migration-controller
    namespace: pod-migration-system
```

---

## 3. Job Rescheduling Configuration

To support resilient rescheduling of Jobs during migration, the system uses a **Status Mutating Webhook** combined with Kubernetes **Job Pod Failure Policy**.

A migrating Job Pod can terminate for two distinct reasons, and **each needs its own `podFailurePolicy` match**. Cover both, or the Job will burn `backoffLimit` retries on events that are not application failures.

### 3.1 Migration eviction — exit code `137`

1. When a migrating Job Pod is terminated, the `pod-migration-controller`'s status mutating webhook (`/mutate-v1-pod-status`) intercepts the status update.
2. It mutates the Pod phase to `Failed` and sets the container exit code to `137`.
3. The Job controller interprets this exit code according to the Job's `podFailurePolicy`.
4. If configured correctly, the Job controller ignores this failure and recreates the Pod (which then restores from the snapshot) without counting it against the Job's `backoffLimit` retry budget.

### 3.2 Restore-crash cold-start fallback — exit code `128`

When a replacement Pod fails to restore from its snapshot, the controller fails the migration and **deletes the Pod** so its Job recreates it cold. This is a recovery action, not an application failure, but it is **not** covered by the rule above:

- The status webhook only rewrites exit codes on Pods transitioning to `Succeeded` during an active `Snapshotting`/`Evicting` migration. The crashed replacement Pod is in neither state, so it is never touched and never receives the synthetic `137`.
- A container the runtime failed to start terminates with `reason: StartError` and **exit code `128`**.

Without a match for `128`, every cold-start fallback silently consumes one of the Job's `backoffLimit` retries.

> [!IMPORTANT]
> **Precondition:** `onExitCodes` matches the exit code alone — it cannot additionally require `reason: StartError`. An `Ignore` match on `128` therefore assumes **your application never exits `128` itself**. If it can, leave `128` out and treat these as application failures; you will spend one retry per fallback instead.

<details>
<summary>Why not a <code>DisruptionTarget</code> condition rule?</summary>

Kubernetes only adds the `DisruptionTarget` Pod condition for evictions via the Eviction API, kubelet node-pressure and graceful shutdown, the taint manager, PodGC, and scheduler preemption. The fallback issues a direct `DELETE`, so the condition is never set and such a rule would never fire.

Routing the fallback through the Eviction API to obtain the condition would make it PDB-aware — and the crashed Pod is not Ready, so under the default `unhealthyPodEvictionPolicy: IfHealthyBudget` the eviction can be **refused**, wedging the exact Pod the fallback exists to remove. Separately, `onPodConditions` matches on type and status but not `reason`, so the rule would also swallow preemptions and node-pressure evictions. The exit code is both narrower and more reliable here.
</details>

### Job Configuration Example:

To enable this, your Job manifest must:

1. Enable migration via labels.
2. Configure `podFailurePolicy` to `Ignore` exit codes `137` (migration eviction) and `128` (restore-crash fallback).

Here is an example snippet (from `verification-suite/manifests/pm-go-job.yaml`):

```yaml
apiVersion: batch/v1
kind: Job
metadata:
  name: pm-go-job
spec:
  backoffLimit: 4
  podFailurePolicy:
    rules:
      - action: Ignore
        onExitCodes:
          operator: In
          # 137: pod evicted by migration (synthesized by the status webhook)
          # 128: container start failure -> restore-crash cold-start fallback
          values: [137, 128]
  template:
    metadata:
      labels:
        pod-migration.gke.io/enabled: "true"
    spec:
      runtimeClassName: gvisor
      restartPolicy: Never
      # ... rest of the spec
```

---

## 4. How to Use Pod Migration

To migrate your workload using this controller:

### Step 1: Opt-in your Workload

Workload namespaces must carry the label `pod-migration.gke.io/managed: "true"`:

```bash
kubectl label namespace <target-namespace> pod-migration.gke.io/managed="true"
```

This namespace label scopes mutating admission webhooks (`mpodgate` and CRIU `restore-inject`) and admission policies to target pods at `CREATE` without cluster-wide blast radius, and ensures reinvocation runs if another webhook (such as `workload-class`) injects `pod-migration.gke.io/enabled: "true"` at creation (#303).

Add the label `pod-migration.gke.io/enabled: "true"` to your workload Pod template. With GKE Pod Snapshots, ensure the Pod uses the `gvisor` runtime. With the experimental CRIU engine, the Pod is a `runc` Pod with a single container and an explicit `command` (see the CRIU example below).

The eviction webhook only migrates Pods whose runtime class is listed in the controller flag `--migratable-runtime-classes` (default `gvisor`; the token `@default` matches Pods that set no `runtimeClassName`). Only list a class that your installed snapshot engine supports: GKE Pod Snapshots supports `gvisor`, and the CRIU engine supports `@default` and `runc`.

A snapshot engine serves each migratable runtime class. By default, the controller registers only GKE Pod Snapshots (`gke-pod-snapshots`, using `podsnapshot.gke.io`), which serves every class in `--migratable-runtime-classes`. When `--runtime-class-engines` routes a class to `criu` (for example `--migratable-runtime-classes=gvisor,@default` and `--runtime-class-engines=gvisor=gke-pod-snapshots,@default=criu`) or `--criu-api-group` is set, the controller also registers the experimental CRIU engine (`criu`), defaulting to `criu.podmigration.gke.io` (`criu.podmigration.gke.io/ps-name`) so both engines coexist in the same cluster without CRD collisions. A `PodMigration` overrides routes for its namespace with the `pod-migration.gke.io/runtime-class-engines` annotation, in the same syntax; its `EngineRoutesValid` condition reports whether the annotation is valid. A Pod whose class no engine serves is evicted without a migration. So is a Pod that its engine can't migrate, for example a Pod the CRIU engine refuses because its container has no explicit `command`: the eviction webhook and preemption controller record a `Warning MigrationSkippedIneligible` event on the Pod that names the engine and its reason (#275). The engine picked for a Pod is recorded on its `PodMigrationJob` (annotation `pod-migration.gke.io/engine`) and serves the job to the end; a job that names an engine the controller doesn't have fails with reason `EngineNotRegistered`.

An engine that does not fence the source Pod after checkpointing (`FencingNone` or unset) leaves the source running alongside the replacement until evicted. To migrate a Pod using an unfenced engine, the Pod must explicitly opt in with the annotation `pod-migration.gke.io/allow-unfenced: "true"`. Without this annotation, the eviction webhook and preemption controller refuse live migration, record a `Warning MigrationSkippedUnfencedEngine` event on the Pod, and fall back to cold eviction.

Example (Deployment, GKE Pod Snapshots):

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: my-app
spec:
  replicas: 1
  selector:
    matchLabels:
      app: my-app
  template:
    metadata:
      labels:
        app: my-app
        pod-migration.gke.io/enabled: "true" # Enables migration orchestration
    spec:
      runtimeClassName: gvisor # Required for GKE Pod Snapshots
      containers:
        - name: app
          image: <YOUR_APP_IMAGE>
```

Example (Deployment, CRIU engine with `--runtime-class-engines=@default=criu`): the Pod sets no `runtimeClassName`, has exactly one container (no sidecar init containers, no `hostNetwork`), and sets an explicit `command`, which the engine needs so that a replacement whose restore fails can still start cold. It runs on nodes that carry the CRIU opt-in label. A Pod outside this scope is evicted without a migration, with a Warning `MigrationSkippedIneligible` event (see the workload scope in [Node & Cluster Requirements](engines/criu/README.md#node--cluster-requirements)).

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: my-runc-app
spec:
  replicas: 1
  selector:
    matchLabels:
      app: my-runc-app
  template:
    metadata:
      labels:
        app: my-runc-app
        pod-migration.gke.io/enabled: "true" # Enables migration orchestration
    spec:
      # No runtimeClassName: a runc Pod, which @default routes to CRIU
      nodeSelector:
        pod-migrate.io.node-restriction.kubernetes.io/criu-node: "true" # CRIU nodes only
      containers: # Exactly one container
        - name: app
          image: <YOUR_APP_IMAGE>
          command: ["/app/server"] # Explicit command, required by the CRIU engine
          args: ["--port=8080"]
```

#### Readiness Probe Initial Delay (#141)

The kubelet treats a restored container as a new container, so a long `readinessProbe.initialDelaySeconds` would delay `Ready` for the full initial delay even when the restored process is serving within seconds. By default (`--shorten-restored-readiness-delay=true`), the replacement webhook sets `readinessProbe.initialDelaySeconds` to `0` on containers and restartable sidecar init containers of gated replacement Pods, while leaving `livenessProbe`, `startupProbe`, and `periodSeconds` untouched so slow cold starts are not restarted.

Because Pod probe specs are immutable after creation, any gated Pod that starts cold keeps `initialDelaySeconds: 0` and joins its Service endpoints as soon as its readiness probe passes (the endpoint fence covers only the source Pod). That applies to Pod gate cold releases (a deleted, failed, snapshot-less, `NoCompatibleNode`, `SnapshotDeleting` or `SnapshotGone` `PodMigrationJob`, or a concurrent-creation tie-break loser released as a normal scale-up Pod), runtime cold fallbacks (`FallbackToColdStart`, `RestoreIncompatibleNode`), and later in-place container restarts after a migration (`#152`). Restore-crash fallbacks delete and recreate the Pod after the job concludes, so the recreated Pod keeps its configured delay.

- **Opt-out:** If a workload's readiness endpoint answers healthy before initialization completes and relies on `initialDelaySeconds` to hold traffic back during a cold start, set the Pod annotation `pod-migration.gke.io/preserve-readiness-delay: "true"` (exact `"true"`) or pass `--shorten-restored-readiness-delay=false` on the controller.
- **Manifest recommendation:** Where you control the Pod manifest, prefer a short-period `startupProbe` with `readinessProbe.initialDelaySeconds: 0` instead of a long `initialDelaySeconds`, which speeds up both warm restores and cold starts without waiting on a long `periodSeconds` interval.

#### Vertical Pod Autoscaler (VPA) & Rightsizing Guidance (#332, #349)

When running workloads under the Kubernetes **Vertical Pod Autoscaler (VPA)** alongside Live Pod Migration:

1. **VPA Evictions & Rightsizing**:
   When VPA's updater evicts a pod to apply new resource recommendations, the eviction webhook matches the caller identity (`--vpa-updater-callers`). On GKE Pod Snapshots, when an in-place resize was `Infeasible` on a capacity-constrained node and container sizes grow without `resizePolicy: RestartContainer`, the controller orchestrates a warm live migration to a larger node that satisfies the expanded allocations (`pod_migration_vpa_resize_triggered_total`, normal event `MigrationInitiatedVPAResize`) (#349). Otherwise (for scale-downs, `Deferred` resizes, container restart policies, or non-GKE engines), the pod restarts cold under its owner controller (`metrics.RecordMigrationSkipped("vpa_resize_eviction", ...)`, warning event `MigrationSkippedVPAResize`) to pick up downscaled allocations and reinitialize runtimes cleanly.

2. **Warm Moves & VPA Recreate Coordination**:
   During infrastructure-driven warm moves (e.g. node drain or upgrade), the controller records origin container CPU and memory allocations at fence time. On GKE Pod Snapshots, replacement pods whose container resource limits or requests increased under VPA mutating admission (e.g. in VPA `Recreate` mode or under `controlledValues: RequestsOnly`) preserve those expanded allocations and restore warm into the new sizes without double disruptions (#349). If limits shrank, limits were newly added to an unlimited container, or containers specify `resizePolicy: RestartContainer`, origin allocations are restored onto the replacement to prevent guest OOM kills. In-place resizes (`pods/resize`) attempted while a pod is fenced are rejected by the `pod-migration-reject-fenced-resize` admission policy until the migration concludes.

3. **Checkpoint Memory Headroom (#332 item 4)**:
   Taking a memory snapshot spikes container memory usage beyond quiescent working sets (flushing dirty pages, dumping execution buffers). If VPA rightsizing decays container memory limits down to resting working sets, subsequent live migration checkpoints risk hitting container memory limits and triggering an OOM kill. For workloads opted into live migration:
   - **Recommended**: Set a memory floor via VPA container policies that accounts for checkpointing spikes:
     ```yaml
     apiVersion: autoscaling.k8s.io/v1
     kind: VerticalPodAutoscaler
     metadata:
       name: my-app-vpa
     spec:
       targetRef:
         apiVersion: apps/v1
         kind: Deployment
         name: my-app
       resourcePolicy:
         containerPolicies:
           - containerName: app
             minAllowed:
               memory: 512Mi # Reserve headroom for checkpoint memory dumps
     ```
   - **Alternative**: Configure VPA `controlledValues: RequestsOnly` in `resourcePolicy.containerPolicies[]` (next to `minAllowed`), allowing VPA to adjust container requests for cluster scheduling and bin-packing while leaving memory and CPU limits fixed to the provisioned container spec.

### Step 2: Trigger Migration via Eviction

The controller automatically intercepts standard Kubernetes evictions and orchestrates the stateful migration. You can trigger this manually (e.g. for testing node upgrades) by draining the node the Pod is running on:

1. **Find the node the Pod is running on:**
   ```bash
   kubectl get pod -l app=my-app -o wide
   ```
2. **Drain the node to trigger eviction:**
   ```bash
   kubectl drain <node-name> --ignore-daemonsets --delete-emptydir-data --force --grace-period=30
   ```
3. **Uncordon the node** once the migration starts to make it available again for rescheduling:
   ```bash
   kubectl uncordon <node-name>
   ```

### Step 3: Check the Restore Verdict

The `PodMigrationJob`'s `Restored` condition records how the replacement Pod came up, and its message names the snapshot engine and the evidence:

```bash
kubectl get podmigrationjob <job-name> -o jsonpath='{.status.conditions[?(@.type=="Restored")]}'
```

| Phase                     | `Restored` reason                      | Meaning                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| ------------------------- | -------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `Succeeded`               | `RestoreVerified`                      | The snapshot engine confirmed the restore with positive evidence.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `Succeeded`               | `RestoreInferred`                      | The engine has no positive restore signal and saw no sign of a failed restore, and the replacement stayed Ready without a container restart for the stabilization window (controller flag `--restore-stabilization-window`, default `30s`). GKE Pod Snapshots reports this verdict.                                                                                                                                                                                                                                                                          |
| `SucceededWithoutRestore` | `RestoreLost`                          | A container of the replacement restarted before the verdict, so it runs without its restored state. A `RestoreLost` Warning event is recorded on the job and on the Pod.                                                                                                                                                                                                                                                                                                                                                                                     |
| `SucceededWithoutRestore` | `FallbackToColdStart`, `RestoreFailed` | The engine reported a cold start, or a failed restore.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `SucceededWithoutRestore` | `RestoreIncompatibleNode` | The engine refused the restore because the replacement's node isn't compatible with the checkpoint's source node (CRIU: a different CPU model), so the replacement started cold and keeps running. `RestoreIncompatibleNode` Warning events are recorded on the job and on the Pod. See [Signals for external controllers](#signals-for-external-controllers). |
| `SucceededWithoutRestore` | `RestoreTimeout`                       | No verdict within 5 minutes plus the stabilization window. With `--restore-placement`, a replacement released with the node constraints that isn't scheduled yet can still be deleted afterwards, once the scheduler reports that no node can take it, for its ReplicaSet or StatefulSet to recreate. Then `PlacementTimeout` Warning events are recorded on the job and the Pod, and the job keeps this reason.                                                                                                                                             |
| `SucceededWithoutRestore` | `NoCompatibleNode`                     | Only for a job that an earlier version of the controller held, with `--restore-placement`, because no node met the snapshot engine's node constraints when its replacement was due for release: the replacement started cold, without them. A `NoCompatibleNode` Warning event is recorded on the job.                                                                                                                                                                                                                                                       |
| `SucceededWithoutRestore` | `PlacementTimeout`                     | With `--restore-placement`, the replacement released with the snapshot engine's node constraints wasn't scheduled within `--restore-placement-deadline` while a node without them could take it, or by the restore timeout, so it's deleted for its owner to recreate, and the new Pod starts cold. A `PlacementTimeout` Warning event is recorded on the job and on the Pod. If the scheduler placed or nominated the Pod just before the delete, the Pod is kept (and may still restore), and another `PlacementTimeout` Warning event on the job says so. |
| `SucceededWithoutRestore` | `SnapshotDeleting`                     | The job was `Restoring`, and its replacement wasn't released yet, when its `PodSnapshot` was found being deleted, so nothing can restore from it (#265). The Pod Gate Reconciler holds the replacement rather than order a restore from that snapshot, and records `SnapshotRestorable=False` (reason `SnapshotDeleting`) on the job. The job then concludes, and the gate releases the replacement cold. A `SnapshotDeleting` Warning event is recorded on the job.                                                                                         |
| `SucceededWithoutRestore` | `SnapshotGone`                         | As `SnapshotDeleting`, for a `PodSnapshot` that was already gone (#269). A `Restoring` job got there on a `Ready` snapshot, so one the API server doesn't have is gone. The hold is recorded as `SnapshotRestorable=False` with reason `SnapshotGone`, and a `SnapshotGone` Warning event is recorded on the job.                                                                                                                                                                                                                                            |

### Signals for External Controllers

Controllers that place workloads, such as `gke-labs/workload-class`, don't know which snapshot engine serves a Pod, but can tell from these reasons and Warning events when a warm restore wasn't possible on the capacity the Pod got, and why (#294). They're stable: a reason isn't renamed, and the fields below keep their names and order (new fields, if any, are added at the end).

Some messages start with machine-readable fields, then `: ` and the human text. Fields are `key=value`, separated by single spaces. A value never contains a space or a colon, and is empty when it isn't known. A message written by an earlier version of the controller has no fields.

| Reason | Where | When | Message |
|---|---|---|---|
| `PlacementTimeout` | `PodMigrationJob` `Restored` (`False`) and `Ready` conditions; Warning events on the job and on the replacement Pod | With `--restore-placement`, the replacement released with the snapshot engine's node constraints wasn't scheduled in time, so it's deleted for its owner to recreate cold (see the verdict table above). The job concludes `SucceededWithoutRestore`. | `engine=<engine> requirements=<key>[,<key>...]: <text>` |
| `PlacementTimeout` (events only) | Warning events on the job and the Pod | A job that concluded `RestoreTimeout` deletes its unschedulable replacement later; the job keeps `RestoreTimeout`. Also on the job when a placement-timed-out Pod was scheduled or nominated just before the delete and is kept. | Same fields. The kept-Pod events repeat the ones the job's condition recorded. |
| `RestoreIncompatibleNode` | `Restored` (`False`) and `Ready` conditions; Warning events on the job and on the Pod | The engine refused the restore on the replacement's node, which isn't compatible with the checkpoint's source node. The Pod started cold and keeps running. Only the CRIU engine reports it today, for a different CPU model. The job concludes `SucceededWithoutRestore`. | `engine=<engine> fact=<fact> node=<node> sourceNode=<node>: <text>` |
| `MigrationSkippedIneligible` | Warning event on the Pod | The engine can't migrate the Pod at all (for example CRIU and a container without an explicit `command`), so it's evicted, or skipped on a preempted node, without a migration (#275). No job is created. | `Snapshot engine <engine> can't migrate the pod: <reason>; ...` (no fields) |
| `FallbackToColdStart`, `RestoreFailed`, `RestoreLost`, `RestoreTimeout`, `NoCompatibleNode`, `SnapshotDeleting`, `SnapshotGone` | `Restored` and `Ready` conditions (and Warning events where the verdict table above says so) | The other ways a job concludes `SucceededWithoutRestore`, as in the verdict table above. | Human text, no fields |
| `RestoreCrashFallback` | `RestoreCrashed`, `Restored` and `Ready` conditions of a `Failed` job; Warning event on the job | A replacement that crashed restoring was deleted to start cold (see [3.2](#32-restore-crash-cold-start-fallback--exit-code-128)). | Human text, no fields |

The fields:

- `engine`: the snapshot engine that serves the job: `gke-pod-snapshots` or `criu`.
- `requirements`: comma-separated node label keys of the constraints that failed, in the engine's order. These are the constraints the Pod Gate Reconciler added to the replacement (recorded in its `pod-migrate.io/restore-placement-added` annotation) that no node meets among the nodes that don't meet the constraints as a whole yet would take the Pod without them, checked as the placement deadline checks them (Ready, not cordoned, the Pod's node selector, affinity and tolerations; not resources). A node that meets them all, such as a full node in the source node's pool, was already turned down by the scheduler with them in place, so it doesn't count. When that singles out none (no such node exists, or each constraint is met by some node and only their combination isn't), it lists all the added constraints. For GKE Pod Snapshots that's `node.kubernetes.io/instance-type`. For CRIU, it can be the opt-in label `pod-migrate.io.node-restriction.kubernetes.io/criu-node` (alone for a node taken out of CRIU, or first in the list for a node pool that never ran the agent), `kubernetes.io/arch` and `criu.pod-migrate.io/*` keys (CPU vendor, model, XSAVE state, kernel, CRIU, runc and containerd versions), and `missing-cpu.criu.pod-migrate.io/<flag>` for instruction flags the node lacks; more than 8 flag keys are listed as one `missing-cpu.criu.pod-migrate.io/*` (see [engines/criu/README.md](engines/criu/README.md) for the labels).
- `fact`: the node fact that didn't match. CRIU: `cpu-model` (the `model name` in `/proc/cpuinfo`, which the node agent compares with the archive's).
- `node`: the replacement's node. `sourceNode`: the node the checkpoint was taken on (`status.originNodeName`).

For example:

```text
Warning  PlacementTimeout  engine=gke-pod-snapshots requirements=node.kubernetes.io/instance-type: Replacement pod web-0, released with the restore's node constraints, wasn't scheduled within 3m0s, and a node without them could take it, so it's deleted for its owner to recreate, and the new pod starts cold
Warning  RestoreIncompatibleNode  engine=criu fact=cpu-model node=pool-b-1 sourceNode=pool-a-3: The replacement's node isn't compatible with the checkpoint's source node (cpu-model differs), so it started cold: ...
```

A controller can match the reason, then the fields with `^engine=([^ :]+) requirements=([^ :]*)(?: [^ :=]+=[^ :]*)*: ` or `^engine=([^ :]+) fact=([^ :]+) node=([^ :]*) sourceNode=([^ :]*)(?: [^ :=]+=[^ :]*)*: `. These also match fields that a later version adds at the end, and never reach into the human text, which can contain `: `. Equivalently, split the message at the first `: ` and read the space-separated `key=value` fields before it.

---

## 5. Automated Verification (E2E Suite)

This repository contains production-ready YAML templates for trying out pod migration on your workloads under the `verification-suite/manifests/` directory.

### Running E2E Verification

You can run automated E2E pod migration verification on GKE Pod Snapshots (gVisor) for any of the 21 pre-configured applications, or for `multicontainer` (an init container, an app and a sidecar), using the driver script `verification-suite/run_app_validation.sh`:

```bash
# Run validation on Valkey
./verification-suite/run_app_validation.sh valkey

# Run validation on MySQL
./verification-suite/run_app_validation.sh mysql
```

The CRIU engine has its own E2E on kind, which needs no GKE cluster or cloud credentials and runs in CI on pull requests: see [End-to-end test on kind](engines/criu/README.md#end-to-end-test-on-kind).

---

## 6. Expected Verification Output

### Expected Log Output from `run_app_validation.sh`

#### Valkey Verification

When running `./verification-suite/run_app_validation.sh valkey`, you should expect logs similar to:

```
[*] Deploying Valkey StatefulSet...
statefulset.apps/pm-valkey created
service/pm-valkey-service created
[*] Waiting for Valkey pod to be Ready...
pod/pm-valkey-0 condition met
[*] Seeding state in Valkey: migkey -> valkey-nonce-1718900000
OK
[*] Pod is running on node: gke-pod-migration-cluster-gvisor-pool-abcdef-1234
[*] Draining node gke-pod-migration-cluster-gvisor-pool-abcdef-1234...
node/gke-pod-migration-cluster-gvisor-pool-abcdef-1234 cordoned
evicting pod pm-system/pm-controller-manager-...
evicting pod default/pm-valkey-0
node/gke-pod-migration-cluster-gvisor-pool-abcdef-1234 drained
[*] Restoring node gke-pod-migration-cluster-gvisor-pool-abcdef-1234 (uncordon)...
node/gke-pod-migration-cluster-gvisor-pool-abcdef-1234 uncordoned
[*] Waiting for restored Valkey pod to be Ready...
pod/pm-valkey-0 condition met
[*] Verifying state...
[+] Retrieved value: valkey-nonce-1718900000
[SUCCESS] Valkey E2E Live Migration Succeeded. State survived!
```

---

## 7. Troubleshooting & Cleanup

### PodMigration Storage Cleanup Finalizer & Clean Undeploy

`PodMigration` resources use the `podmigration.gke.io/storage-cleanup` finalizer to ensure that cluster-scoped `PodSnapshotStorageConfig` (PSSC) and namespaced `PodSnapshotPolicy` (PSP) resources are cleanly deleted when a `PodMigration` CR is deleted. The finalizer also verifies whether any active migrations (`PodMigrationJob` resources in non-terminal phases) are running in the namespace, postponing deletion until in-flight jobs reach a terminal state (`Succeeded`, `SucceededWithoutRestore`, or `Failed`).

When undeploying the controller, `PodMigration` custom resources must be deleted while the controller is still running so it can process the finalizer:

```bash
# make undeploy handles this automatically by deleting PodMigration CRs first:
make -C controller undeploy
```

If the controller is deleted before the custom resources, `PodMigration` objects will wedge in `Terminating` and block CRD deletion. Similarly, if the controller is downgraded or rolled back to a pre-#35 image that does not support the finalizer, any `PodMigration` deleted during that time will wedge in `Terminating`. To manually unwedge:

```bash
kubectl patch podmigration <name> -n <namespace> --type=json -p='[{"op": "remove", "path": "/metadata/finalizers"}]'
```

### Bypassing GKE Validating Admission Policy for Snapshot Cleanup

GKE enforces a ValidatingAdmissionPolicy (`gke-pod-snapshot-validating-admission-policy`) that prevents manual edits to `podsnapshots.podsnapshot.gke.io` by anyone other than the GKE snapshot controller and agent. This blocks users from manually removing finalizers from stuck `podsnapshots.podsnapshot.gke.io` (e.g. when GCS upload fails or during test resets).

To override this check and perform cleanup (qualifying the `podsnapshot.gke.io` group explicitly so dual-engine clusters do not hit `podsnapshots.criu.podmigration.gke.io`):

1. **Disable the validation actions temporarily by patching the binding to "Audit" instead of "Deny":**
   ```bash
   kubectl patch validatingadmissionpolicybinding gke-pod-snapshot-vap-binding \
     --type=json -p='[{"op": "replace", "path": "/spec/validationActions", "value": ["Audit"]}]'
   ```
2. **Remove finalizers and delete the stuck snapshots:**
   ```bash
   kubectl get podsnapshots.podsnapshot.gke.io -o json | jq -r '.items[].metadata.name' | xargs -I {} kubectl patch podsnapshots.podsnapshot.gke.io {} --type=json -p='[{"op": "remove", "path": "/metadata/finalizers"}]' || true
   kubectl delete podsnapshots.podsnapshot.gke.io --all --timeout=15s
   ```
3. **Restore the validation actions back to "Deny, Audit":**
   ```bash
   kubectl patch validatingadmissionpolicybinding gke-pod-snapshot-vap-binding \
     --type=json -p='[{"op": "replace", "path": "/spec/validationActions", "value": ["Deny", "Audit"]}]'
   ```

### Checkpoint Garbage Collection

A checkpoint holds the application's memory, so it shouldn't outlive the migration (#107, contract clause C9). The controller deletes the `PodSnapshot` that a job's own trigger created, once the job is `Succeeded` (restore verified or inferred) or `Failed`. Deleting the `PodSnapshot` is the signal to the snapshot engine to delete the archive.

- **Retention:** `--snapshot-retention` (default `0`) keeps the snapshot for that long after the job concluded, for debugging. It must be between `0` and `20m`: concluded jobs are garbage collected 30 minutes after they concluded, the job is the only record of which snapshot is its own, and the deletion needs room to retry before that. Deleting a concluded job by hand within its retention leaves its snapshot to the orphan sweep.
- **Only its own snapshot:** the controller deletes only the snapshot in the job's `status.snapshotRef`, in the job's engine API group. The controller takes that name only from its own trigger's status. If the snapshot carries the `gke-pod-snapshot-triggered-by` label, the label must name the job's trigger (`psmt-<pod>-<uid>`). A snapshot from a Kubeflow pause/resume on the shared policy (#60) is never deleted.
- **Never while a restore may need it.** The controller waits while any of these hold:
  - the source fence is still undecided, because that decision reads the checkpoint's state;
  - the checkpoint hasn't finished and its source Pod still exists;
  - a live Pod carries a restore order (`<group>/ps-name`) naming the snapshot. A restore that concludes `Succeeded` (verified or inferred) replaces the replacement's order with the cold-start bypass before `Succeeded` is recorded (#152), so it doesn't hold the snapshot;
  - a Pod assigned to the job is still gated;
  - another job that names the snapshot isn't `Succeeded` or `Failed`;
  - the job's own trigger still exists (the controller retries deleting it). Otherwise the CRIU engine would answer the trigger with a new work order and checkpoint the source again;
  - another live trigger was answered with the snapshot (the CRIU engine names snapshots after the pod).
- **Engine not registered:** a job whose engine isn't registered any more doesn't know its API group, so its snapshot is left alone.
- **Not deleted:** jobs that concluded `SucceededWithoutRestore` keep their snapshot while the job exists, as before: an unconsumed one can still be claimed, and it stays for recovery. A snapshot that a job failed before recording, and a snapshot still held when the job is garbage collected, are left to the orphan sweep.
- **Orphan sweep:** every `--orphan-snapshot-sweep-interval` (default `10m`; `0` turns it off, otherwise at least `1m`), the leader deletes `PodSnapshot`s whose job is gone. That covers a job deleted by hand, a job that failed before recording its snapshot, a snapshot still held when its job was garbage collected (including `SucceededWithoutRestore` jobs), and jobs garbage collected before this feature. It's on by default, like the release: it only deletes our own objects. It only looks at the API groups of the registered engines. It deletes at most 50 snapshots and makes at most 200 live checks per pass; the rest wait for the next pass. The first pass runs one interval after a replica becomes the leader.
  - **Ownership:** the snapshot's `gke-pod-snapshot-triggered-by` label must have the form of our trigger names, `psmt-<pod>-<first 8 hex characters of the pod UID>`. A snapshot without the label is never deleted, since nothing else records that our trigger made it: older CRIU snapshots, and CRIU snapshots of pods with names over 49 characters, stay for the bucket's lifecycle rule. A Kubeflow pause/resume snapshot carries its own trigger's name, so it's never deleted.
  - **Age:** the snapshot must be older than `--orphan-snapshot-min-age` (default `1h`), counted from its creation. When the sweep is on, it must be at least `--snapshot-retention` plus `10m`.
  - **Kept while any of these hold:** a job in any phase has the snapshot's trigger, has the job name that goes with it (`pmj-<pod>-<uid>`), or names the snapshot in `status.snapshotRef`; a trigger with the label's name exists in any engine group, or any trigger was answered with the snapshot; a Pod that isn't `Succeeded` or `Failed` (terminating Pods count) carries a restore order naming it (any `<group>/ps-name`), `pod-migration.gke.io/restore-completed`, or the CRIU engine's `pod-migrate.io/psengine-snapshot`, or is assigned to the job and still gated; or the snapshot records `SourceFrozen=True` and its source Pod still exists, since the CRIU node agent may still need it to thaw the source. A warm-restored replacement keeps `restore-completed` (and, with CRIU, `psengine-snapshot`) for its lifetime, so the sweep keeps its snapshot until the Pod is gone. A frozen source whose snapshot is kept stays frozen until it's evicted or resumed by hand, as before.
  - **Races:** the checks run against the cache, then again live once per namespace, reading jobs last, since a job is created before its trigger. Right before each delete, the snapshot, its job (`pmj-<pod>-<uid>`) and its trigger in every engine group are read again live. The delete has a UID precondition, and a snapshot that's gone or recreated is skipped.
  - Each deletion is logged and recorded as a Normal `OrphanSnapshotDeleted` event on the `PodSnapshot`.
- **Status:** the job records `SnapshotReleased=True` (reason `SnapshotDeleted`) once its snapshot is deleted or gone, with a Normal `SnapshotDeleted` event when the controller deleted it, or `SnapshotReleased=False` (reason `SnapshotNotOwned`, with a Warning event) when the snapshot belongs to another trigger.
- **GKE Pod Snapshots:** the controller only deletes the `PodSnapshot` CR. GKE's own node agent holds it with the `podsnapshot.gke.io/podsnapshot-finalizer` finalizer and deletes the archive in Cloud Storage before removing the finalizer (verified on GKE 1.37, `pod-snapshot-addon` 1.37.2); still keep a GCS Object Lifecycle Management rule on the bucket as a backstop (for example when `--orphan-snapshot-sweep-interval=0` or for unlabelled archives). On GKE 1.36, the add-on's admission policy `gke-pod-snapshot-validating-admission-policy` only covers `UPDATE` of `podsnapshots.podsnapshot.gke.io` (checked with `kubectl get validatingadmissionpolicy gke-pod-snapshot-validating-admission-policy -o yaml`), so the controller's `delete` is allowed.
- **CRIU engine:** the engine puts a finalizer on its `PodSnapshot`s and deletes the archive from the bucket before it lets one go. See [the engine's README](engines/criu/README.md#archive-garbage-collection).

### PodDisruptionBudgets and Single-Replica (`minAvailable=1`) Workloads

When migrating single-replica workloads (such as a `StatefulSet` with `replicas: 1` or a bare Pod) configured with a strict `PodDisruptionBudget` (`minAvailable: 1` or `maxUnavailable: 0`), Kubernetes PDB admission will prevent eviction of the origin pod because disruptions are not allowed while the single replica is running:

- **Budget Check Before the Checkpoint (#42):** In `Pending`, before anything is checkpointed, the controller sends a dry-run eviction of the origin pod.
  - **Budget exhausted** (a `429` that carries the budget's cause): the job stays `Pending` with condition `DisruptionBudgetChecked=False` (reason `BudgetExhausted`, with a message that names the budget) and emits a `MigrationDeferredByPDB` event on the pod. It checks again after 5 s, backing off to every 30 s (with jitter) the longer it waits, and the eviction webhook keeps answering the drain with `429`. While it waits, the job checks the origin pod on every pass, and fails if the pod is deleted, replaced, or finishes.
  - **Budget allows the eviction:** the job moves on to `Snapshotting`, and its migration timeout starts over there, so the wait doesn't eat into the migration.
  - **Timeout while the budget still refuses:** the job fails with reason `DisruptionBudgetTimeout` (outcome `budget_timeout`) without having checkpointed anything, and the next eviction of the pod starts a fresh job (event `MigrationRestartedAfterBudgetWait`) instead of a cold eviction. So the wait lasts as long as the evictor keeps retrying. With `kubectl drain`'s default of no `--timeout` and a budget that never allows a disruption, it lasts forever, one migration timeout per job: give the drain a `--timeout`, or relax the budget.
  - **Check error** (`DisruptionBudgetChecked=Unknown`, reason `CheckError`, for example a throttled request): the job waits the same way, but its timeout falls back to a cold eviction, like any other failed job.
  - Spot preemption skips the check, because budgets don't cover involuntary disruptions. The result of each check is counted in `pod_migration_budget_checks_total{result}`.
- **Several Replicas Under One Budget (#42):** A dry run doesn't reserve the budget, so when the dry run passes, the controller also counts the other migrations in flight under each PDB that covers the pod. A migration counts from when it passes this check until its source is gone. The job goes ahead only if the PDB still keeps its `desiredHealthy` pods once those sources and this one are counted as disrupted. Otherwise it waits with reason `MigrationsInFlight`, and times out like a job the budget refused. For a source that isn't Ready, the count follows the eviction API: under `unhealthyPodEvictionPolicy: AlwaysAllow` it's skipped, and under `IfHealthyBudget` the other pods must cover `desiredHealthy`. Waiting jobs are let through as each one checks again.
  - **Fewer dry runs:** a Ready pod covered by one PDB whose status in the controller's cache allows no disruption waits without sending a dry run, until the cache shows the budget freed.
  - **Faster wake-up:** a waiting job checks again right away when a PDB in its namespace gains healthy pods or allowed disruptions, or is deleted, instead of waiting out its backed-off recheck.
- **PDB-Safe Eviction Fallback:** The controller respects Kubernetes PDB constraints by issuing eviction requests through the official Kubernetes eviction subresource (`policy/v1 Eviction`) and retrying on `429 Too Many Requests` / `409 Conflict`. This covers the window between the budget check and the eviction.
  - Spot preemption (any job the node preemption controller starts, which includes GKE host maintenance signalled by the `cloud.google.com/impending-node-termination` taint or `cloud.google.com/active-node-maintenance=ONGOING`) removes the checkpointed source with a direct `DELETE` instead (1 s grace period, with the source's UID as a precondition so a pod that reused the name, such as a StatefulSet replacement, is never deleted). An admission webhook or `ValidatingAdmissionPolicy` on `pods/eviction`, such as a disruption window, would otherwise deny the eviction even after node shutdown terminated the pod, and the job could time out on its 2-minute Spot deadline and start the replacement cold despite a saved checkpoint (#305). Every other trigger still goes through the eviction subresource, so budgets and admission on evictions apply.
- **Timeout & Churn Protection:** If the PDB budget does not recover within the 10-minute active migration timeout, the PMJ concludes with status `SucceededWithoutRestore` (Reason: `PDBEvictionTimeout`), and the controller marks the pod with `pod-migration.gke.io/pdb-eviction-timeout: "true"` to prevent repeated snapshot loops during ongoing drain retries.
- **Operator Intervention & Re-arming Migration:** Draining nodes hosting `minAvailable=1` single-replica workloads requires operator intervention (e.g. temporarily updating or relaxing the PDB budget, scaling up the workload, or deleting the pod). Once the PDB is relaxed, to re-arm live migration on the existing pod instance without recreating it, remove the timeout annotation:
  ```bash
  kubectl annotate pod <pod-name> pod-migration.gke.io/pdb-eviction-timeout-
  ```

### Restarts After a Migration

The pod gate sets `podsnapshot.gke.io/ps-name` on the replacement to the migration snapshot, so that GKE Pod Snapshots restores the replacement from it. The agent reads that annotation whenever it creates the pod's sandbox, so a later sandbox restart (a sandbox crash, a containerd restart) would restore the migration snapshot again and roll the app back to its state at migration time (#152). So once the restore is verified, the controller sets the annotation to `""`, the cold-start bypass: later restarts start cold, like any other pod's, and GKE Pod Snapshots emits a `falling back to a cold start` Warning event for each of them.

### Safe RWO PersistentVolume Detachment

Stateful workloads with `ReadWriteOnce` (`RWO`) or `ReadWriteOncePod` (`RWOP`) PersistentVolumes require detachment sequencing to avoid Kubernetes volume attachment conflicts across nodes (#249):

- **Evicting Phase Volume Detachment Wait:** During the `Evicting` phase, after the source Pod is deleted, the controller monitors `VolumeAttachment` resources for all RWO/RWOP volumes (`job.status.pvsToDetach`) and verifies detachment from the origin node before transitioning the job to `Restoring`. Non-RWO volumes (such as `ReadWriteMany` or `ReadOnlyMany`) do not block migration.
- **Volume Detach Timeout & Snapshot Preservation:** If volume detachment from the origin node exceeds the migration timeout, the PMJ concludes as `SucceededWithoutRestore` with reason `VolumeDetachTimeout`. This preserves the durable snapshot reference for inspection and manual recovery while releasing the replacement Pod for a cold start.

### Changing a Restore Order by Hand

On a Pod that is opted into migration, only the controller may set, change or remove a restore order (`<group>/ps-name`). Anyone else, a cluster admin included, gets:

```
ValidatingAdmissionPolicy 'pod-migration-restore-order' with binding 'pod-migration-restore-order' denied request: only the Pod Migration controller may set, change or remove a restore order (<group>/ps-name) on an existing pod that is opted into migration, and non-GKE restore annotations may not be set on pod creation
```

Only the controller may opt in a Pod that carries a non-empty `podsnapshot.gke.io/ps-name` either. This is rare: it affects a Pod that carries a GKE restore order while it isn't opted in, for example one restored outside a migration by a Kubeflow workspace restore. To opt such a Pod in, set the annotation to `""` first, then add the label in a second update (both in one update are denied as above). Otherwise you get:

```
ValidatingAdmissionPolicy 'pod-migration-restore-order' with binding 'pod-migration-restore-order' denied request: only the Pod Migration controller may opt a pod into migration (pod-migration.gke.io/enabled: "true") while it carries a restore order (podsnapshot.gke.io/ps-name); if the pod was restored outside a migration, for example by a Kubeflow workspace restore, set podsnapshot.gke.io/ps-name to "" first, then add the label
```

Other updates of the Pod aren't affected, and a Pod without the `pod-migration.gke.io/enabled: "true"` label isn't either, apart from being opted in as above (unless it carries non-GKE `<group>/ps-name` restore annotations, which are denied on `CREATE` and `UPDATE` in `pod-migration.gke.io/managed: "true"` namespaces regardless of `pod-migration.gke.io/enabled`). If you must edit a restore order by hand, for example in a test reset, switch the policy's binding from denying to only auditing, and back. Don't delete the binding and don't apply `controller/deploy.yaml` again for this: applying the whole manifest can also roll the controller onto another image and restart it.

> [!WARNING]
> While the binding is set to `Audit`, no opted-in Pod in the cluster is protected: anyone who may update Pods can set a restore order. Keep the window short.

1. **Set the binding to audit only.** The API server stops denying within a few seconds:
   ```bash
   kubectl patch validatingadmissionpolicybinding pod-migration-restore-order \
     --type=json -p='[{"op": "replace", "path": "/spec/validationActions", "value": ["Audit"]}]'
   ```
2. **Edit the annotation.**
3. **Set the binding back to deny**, and check it:
   ```bash
   kubectl patch validatingadmissionpolicybinding pod-migration-restore-order \
     --type=json -p='[{"op": "replace", "path": "/spec/validationActions", "value": ["Deny"]}]'
   kubectl get validatingadmissionpolicybinding pod-migration-restore-order -o jsonpath='{.spec.validationActions}'
   ```

The CRIU engine protects its restore outcome (`pod-migrate.io/psengine-restore`, and a failure's reason in `pod-migrate.io/psengine-restore-reason`) the same way, with the `pod-migrate-psengine-restore-status` policy and binding in `engines/criu/deploy/deploy.yaml`. The same steps apply to that binding.

A Pod binding can't carry these annotations, or the opt-in label, either: the `pod-migration-restore-order-on-bind` and `pod-migrate-psengine-restore-status-on-bind` policies deny it, for everyone. In an emergency, the same steps apply to their bindings.

**Custom namespace or service account:** each policy on pod updates names the one identity it allows, as a literal (the binding policies name none): `system:serviceaccount:pod-migration-system:pod-migration-controller` in `controller/deploy.yaml`, and `system:serviceaccount:pod-migration-criu-system:pod-migrate-agent` in `engines/criu/deploy/deploy.yaml`. If you install into another namespace or rename a service account, change that line in the policy too. Otherwise the controller is denied whenever it orders a restore, and the node agent whenever it records an outcome. The CRIU engine's bucket setup names its namespace and service accounts too: `patches/setup-criu-storage.sh` grants the bucket to the node agent's and the engine controller's service accounts (`pod-migration-criu-system`, `pod-migrate-agent` and `pod-migrate-psengine-controller` by default) by UID, `principal://iam.googleapis.com/projects/<PROJECT_NUMBER>/locations/global/workloadIdentityPools/<PROJECT_ID>.svc.id.goog/kubernetes.serviceaccount.uid/<SERVICE_ACCOUNT_UID>`, and reads the UIDs of the ones named in `CRIU_NAMESPACE`, `CRIU_AGENT_SA` and `CRIU_CONTROLLER_SA`. Set those to the ones your install uses.

## 8. Monitoring & Prometheus Metrics

The controller registers Prometheus metrics on the standard controller-runtime metrics endpoint (`:8080/metrics` by default):

| Metric                                          | Type      | Labels                                                                                                                                                                    | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| ----------------------------------------------- | --------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `pod_migration_active`                          | Gauge     | None                                                                                                                                                                      | Number of currently active pod migrations in flight.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `pod_migration_outcomes_total`                  | Counter   | `outcome` (`succeeded`, `failed`, `timeout`, `budget_timeout`, `fallback`, `succeeded_without_restore`, `engine_not_registered`, `restore_lost`, `deleted`)               | Total completed migrations by outcome. `timeout` counts jobs that timed out, for example with reason `RestoreTimeout`. `NoCompatibleNode` and `PlacementTimeout` count as `succeeded_without_restore`: they're about placement, not a restore that ran out of time. `RestoreIncompatibleNode` counts as `fallback`, like `FallbackToColdStart` (#294). |
| `pod_migration_restore_verdicts_total`          | Counter   | `engine`, `verdict` (`confirmed`, `inferred`, `cold_start`, `failed`, `lost`, `timeout`, `no_compatible_node`, `placement_timeout`, `snapshot_deleting`, `snapshot_gone`) | Restore verdicts on replacement Pods, so a restore the engine confirmed can be told apart from one it inferred. A `RestoreIncompatibleNode` conclusion is a `cold_start` verdict. |
| `pod_migration_phase_duration_seconds`          | Histogram | `phase` (`pending`, `snapshotting`, `evicting`, `restoring`)                                                                                                              | Latency distribution of individual migration phases.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `pod_migration_restore_crash_fallback_total`    | Counter   | None                                                                                                                                                                      | Total cold-start fallbacks triggered by matched gVisor/OCI restore crashes.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `pod_migration_restore_crash_unmatched_total`   | Counter   | None                                                                                                                                                                      | Total unrecognised StartError restore-pod crashes with no known signature.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `pod_migration_source_fence_total`              | Counter   | `action` (`fenced`, `unfenced`, `kept`, `refenced`)                                                                                                                       | Fence actions on migration sources (see [Source fence](#3-source-fence)).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `pod_migration_spot_preemption_triggered_total` | Counter   | None                                                                                                                                                                      | Migrations started for Pods on a node that's being preempted.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `pod_migration_vpa_resize_triggered_total`      | Counter   | None                                                                                                                                                                      | Total warm live migrations initiated for pods evicted by VPA updater with an infeasible in-place upsize (#349).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `pod_migration_spot_preemption_skipped_total`   | Counter   | `reason` (`ineligible`, `unfenced_engine`, `no_policy`, `unknown_memory`, `owner_unreadable`, `no_replica_key`, `ambiguous_replica_key`, `budget_exceeded`)               | Pods on a node that's being preempted that were skipped for one of these reasons. Each skip also records a Warning event on the Pod, for example `MigrationSkippedIneligible` when the snapshot engine can't migrate the Pod, or `MigrationSkippedOwnerUnreadable` when the pod's owner cannot be read due to RBAC or missing CRD.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `pod_migration_source_fenced_seconds`           | Histogram | `outcome` (`migrated`, `unfenced`)                                                                                                                                        | Time a source spent fenced: until the migration moved on to restoring, or until a failed migration returned it to service.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `pod_migration_application_downtime_seconds`    | Histogram | `engine`, `outcome` (`RestoreVerified`, `RestoreInferred`, `ColdStart`)                                                                                                   | Application pause duration (traffic stopped on source until replacement became Ready) in seconds (1s resolution, from whole-second RFC3339 timestamps), measuring actual service downtime. `ColdStart` samples are recorded once the replacement pod becomes `Ready` (which can be after job conclusion); cold replacements are observed for up to 5 minutes after job conclusion (checked when the controller reconciles), after which backfill is skipped.                                                                                                                                                                                                                                                                                                                                                                          |
| `pod_migration_skipped_total`                   | Counter   | `reason`, `engine`                                                                                                                                                        | Total number of migration trigger evaluations that skipped live migration (by decision), labeled by canonical reason (`not_opted_in`, `unsupported_runtime`, `multi_container`, `host_network`, `node_not_ready`, `no_ready_policy`, `unfenced_engine`, `readiness_gates_unsatisfied`, `pdb_timed_out`, `vpa_resize_eviction`, `owner_unreadable`, `no_replica_key`, `ambiguous_replica_key`, `budget_exceeded`, `unknown_memory`, `already_restored`, `missing_command`, `ineligible`, `bare_pod_not_draining`) and engine. Counts evaluations per trigger event (decisions): repeated drain attempts retried every 5s on a PDB block or spot preemptions are counted on each decision, and non-opted-in pods evicted in user namespaces count under `not_opted_in`. Terminal jobs and unreadable pods fail open or cold-evict without moving this counter. |
| `pod_migration_webhook_rejected_requests_total`        | Counter   | `webhook`                                                                                                                                                                 | Requests to the webhook server answered `404`. A request whose path is a webhook's path followed by another secret, as a webhook configuration with a stale secret sends, counts under that webhook's path; any other path, a webhook's path without a secret included, counts as `unknown`. The label never holds what the caller sent. A rise after you rotate a secret means the API server still calls the old paths (see [Rotating the webhook path secrets](docs/runbooks/webhook-path-secret-rotation.md)).                                                                                                                                                                                                                                                                                                                    |
| `pod_migration_webhook_previous_secret_requests_total` | Counter   | `webhook`                                                                                                                                                                 | Requests to the webhook server served using the previous path secret during the rotation grace period.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `pod_migration_covered_running_pods`            | Gauge     | `namespace`                                                                                                                                                               | Number of running pods in a migratable namespace covered by a Ready migration policy and eligible runtime.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `pod_migration_total_running_pods`              | Gauge     | `namespace`                                                                                                                                                               | Total number of running pods in a migratable namespace.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `pod_migration_coverage_ratio`                  | Gauge     | `namespace`                                                                                                                                                               | Share of running pods in a migratable namespace covered by a Ready migration policy and eligible runtime (0.0 to 1.0). Evaluated periodically (default 30s, flag `--coverage-refresh-interval`; 0 turns refresh off, otherwise at least 5s); "covered" checks workload opt-in, running status, supported runtime class, engine eligibility, and fencing allowance (readiness gates and replica-key ambiguity are evaluated at trigger time).                                                                                                                                                                                                                                                                                                                                                                                          |

### High Availability (HA) Scraping Considerations

When running in multi-replica HA mode with leader election enabled:

- The `/metrics` endpoint is served by all controller replicas.
- Only the **leader replica** reconciles migrations and updates `pod_migration_active` in memory; standby replicas serve `pod_migration_active == 0`.
- Coverage gauges (`pod_migration_covered_running_pods`, `pod_migration_total_running_pods`, and `pod_migration_coverage_ratio`) are evaluated by a leader-elected runner and only exist on the leader replica; alert and query on `max by (namespace) (pod_migration_coverage_ratio)`.
- Prometheus scrape jobs should scrape per-pod endpoints and use `max(pod_migration_active)` when querying or alerting on active in-flight migrations across the cluster.
- For counter and histogram metrics, use `sum(rate(pod_migration_outcomes_total[5m])) by (outcome)` and `sum(rate(pod_migration_phase_duration_seconds_sum[5m])) by (phase) / sum(rate(pod_migration_phase_duration_seconds_count[5m])) by (phase)`.

### Alerting Rules & Operator Runbooks

Reference Prometheus alerting rules are packaged in [`monitoring/prometheus-rules.yaml`](monitoring/prometheus-rules.yaml) and scrape configurations in [`monitoring/prometheus-service.yaml`](monitoring/prometheus-service.yaml). Operator troubleshooting runbooks for each alert are located in [`docs/runbooks/`](docs/runbooks/).

> **Note on Prometheus Operator & GMP Scrape Selectors:** Default Helm installations of `kube-prometheus-stack` restrict ServiceMonitor discovery to resources matching `release: <name>` (unless `serviceMonitorSelectorNilUsesHelmValues: false`). On Google Cloud Managed Service for Prometheus (GMP), scrape targets should be configured using `PodMonitoring` custom resources.

## 9. Releases & Licensing

- **Release Process**: Step-by-step instructions for building, validating, and publishing official releases are documented in [docs/release-process.md](docs/release-process.md).
- **Engine Benchmarks**: The v0.1.0-alpha comparative benchmark of CRIU against GKE Pod Snapshots across counter and stateful workloads is documented in [docs/benchmarks/v0.1.0-alpha.md](docs/benchmarks/v0.1.0-alpha.md).
- **Third-Party Licenses & GPL Source Availability**: The complete software inventory of published container images, license disclosures, and instructions for obtaining matching GPL/LGPL source code are documented in [docs/third-party-licenses.md](docs/third-party-licenses.md).
