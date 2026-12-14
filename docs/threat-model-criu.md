# Threat Model and Security Guidance for the CRIU Engine

This document defines the threat model, security posture, privilege boundaries, and operational guidance for the CRIU snapshot engine (`engines/criu`) within the `pod-migration` framework.

Security teams and cluster administrators should review these specifications prior to deploying the CRIU snapshot engine to ensure appropriate node posture, storage controls, and IAM safeguards are in place.

---

## 1. System Architecture & Trust Boundaries

The CRIU snapshot engine enables live process checkpoint and restore for `runc` workloads on Kubernetes. It is composed of three components with distinct trust boundaries:

```
+---------------------------------------------------------------------------------------+
| Kubernetes Control Plane                                                              |
|                                                                                       |
|   +--------------------------+          +-----------------------------------------+   |
|   | pod-migration controller |          | Mutating Webhook (/psengine-restore)    |   |
|   |  - Orchestrates PMJs     |          |  - Gated replacement pod injection      |   |
|   +--------------------------+          +-----------------------------------------+   |
+---------------------------------------------------------------------------------------+
                                           |
                                           v
+---------------------------------------------------------------------------------------+
| GKE Worker Node                                                                       |
|                                                                                       |
|   +-------------------------------------------------------------------------------+   |
|   | pod-migrate-agent (DaemonSet)                                                 |   |
|   |   - Privileged host daemon: hostPID=true, hostNetwork=true                    |   |
|   |   - Interacts with kubelet ContainerCheckpoint API and local containerd       |   |
|   |   - Installs CRIU bundle: /var/lib/pod-migrate/criu-bundle/ & /usr/local/sbin |   |
|   |     (COS: /home/kubernetes/bin, bound over /usr/local)                        |   |
|   |   - Executes runc restore into replacement pod sandbox namespaces             |   |
|   +-------------------------------------------------------------------------------+   |
|                                           |                                           |
|                                           v                                           |
|   +---------------------------------------+---------------------------------------+   |
| Target Pod Sandbox                    | Cloud Object Storage (GCS)            |
|   - holder container (pause sandbox)  |   - Raw checkpoint archives (unencrypted) |
|   - Sibling restored container (runc) |   - Full process memory & metadata    |
+---------------------------------------+---------------------------------------+
+---------------------------------------------------------------------------------------+
```

### Trust Boundary Definitions

1. **Control Plane / API Server**: The primary authority for scheduling, admission validation, and policy orchestration. All restore orders originate from controller-managed `PodMigrationJob` (PMJ) resources.
2. **Node Agent (`pod-migrate-agent`)**: A highly privileged daemon on each node. It has root-equivalent access to the node host OS to freeze container cgroups, manage network namespaces, and execute `runc` in host namespaces.
3. **Target Pod Sandbox**: Sandboxed user workloads running in unprivileged container environments. Workloads must not be able to forge restore orders or escalate privileges during process restoration.
4. **Archive Storage (GCS)**: External repository storing checkpoint archives. Because checkpoint archives contain complete raw memory dumps of user processes (including tokens, TLS keys, and database credentials), the storage backend is classified as **Secret-equivalent**.

---

## 2. Privileged Node Agent Analysis & Blast Radius

The node agent (`pod-migrate-agent`) runs as a Kubernetes `DaemonSet` in the `pod-migration-criu-system` namespace, scheduled only onto Linux, non-`gVisor` nodes explicitly labeled `pod-migrate.io.node-restriction.kubernetes.io/criu-node=true`. The label narrows which nodes run the agent and so mount the `pod-migrate-archive-signing-keys` Secret and the agent's projected GCS token. A node's kubelet can't set it: the NodeRestriction admission plugin (on in GKE and kubeadm clusters) keeps a kubelet from setting labels under `node-restriction.kubernetes.io` on its own `Node`. On GKE, which sets the label from the node pool's labels, this protection also requires that the node's service account can't modify its own VM's metadata. Anyone who can update `Node` objects or the node pool can still set it, the agent's own service account included (see *Cluster RBAC Scope* below).

### Host Privileges & Justifications

| Configuration                | Setting | Operational Justification                                                                                                                                                                           |
| ---------------------------- | ------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `securityContext.privileged` | `true`  | Required to invoke `runc` across container namespaces via `nsenter`, manage kernel cgroup hierarchies (`/sys/fs/cgroup`), configure network namespace netfilter rules, and manage overlayfs mounts. |
| `hostPID`                    | `true`  | Required to resolve holder container process IDs (`/proc/<pid>/ns/*`) to target container namespaces during sibling restoration, and to inspect containerd process PID for socket reconnection.     |
| `hostNetwork`                | `true`  | Required to communicate with the node-local kubelet checkpoint API (`http://127.0.0.1:10250` or loopback socket) and manipulate netns rules.                                                        |

### Host Mounts Inventory

The agent mounts host filesystem paths to bridge Kubernetes and container runtime operations:

| Host Path                      | Container Mount Path           | Mount Options                     | Purpose                                                                                                                                          |
| ------------------------------ | ------------------------------ | --------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------ |
| `/var/lib/pod-migrate`         | `/var/lib/pod-migrate`         | `mountPropagation: Bidirectional` | Houses the CRIU runtime bundle, bundle rootfs directories, runc state, and overlayfs mounts that must persist across container re-execs, and records of kubelet checkpoint requests whose tars the agent may still have to remove. |
| `/run/containerd`              | `/run/containerd`              | `type: Directory`                 | Access to the `containerd.sock` gRPC socket to pause (`Task.Pause`), resume (`Task.Resume`), and inspect pod sandboxes.                          |
| `/var/lib/containerd`          | `/var/lib/containerd`          | `type: Directory`                 | Access to local containerd content stores and snapshot metadata.                                                                                 |
| `/var/lib/kubelet/checkpoints` | `/var/lib/kubelet/checkpoints` | `type: DirectoryOrCreate`         | Staging directory where the local kubelet writes container checkpoint tarballs. The agent removes the tars it requested: when it is done with one, when one fails validation, and when a request that ended without returning its tar leaves one later; the last two only for files directly in this directory, matched by name and start time. |
| `/var/lib/kubelet/pods`        | `/var/lib/kubelet/pods`        | `readOnly: true`                  | Reads downward-API volume projections and annotations for target pods.                                                                           |
| `/etc/criu`                    | `/etc/criu`                    | `type: DirectoryOrCreate`         | Hosts global CRIU configuration (`runc.conf`) containing default flags (`tcp-close`, `skip-in-flight`, `file-validation buildid`, `file-locks`). |

The agent mounts no directory for the `criu` wrapper: it installs the bundle
and the wrapper through the host's root, `/proc/1/root`, which `hostPID`
gives it, in `/var/lib/pod-migrate/criu-bundle` and `/usr/local/sbin`, or on
COS under `/home/kubernetes/bin` with a bind mount over `/usr/local` that it
makes in the host's mount namespace (#109; `engines/criu/README.md`, Node
images). A compromised agent could write anywhere on the host through
`/proc/1/root`, as it already could through `nsenter -t 1`.

### Blast Radius & Mitigations

- **Compromise Impact**: If the `pod-migrate-agent` container is compromised, the attacker achieves root on the host node and access to local containerd sockets, and to the archive signing keys, so it can sign archives that any node restores (R2). It also gets the agent's projected service account token, and with it bucket access as the agent: it can read, delete or corrupt archives (R5). Because `pod-migrate-agent` runs only on labeled nodes, a node without the label doesn't hold the agent, the archive signing keys or the agent's token, as long as nobody adds the label to it (see above).
- **In-Place Pod Mutation & Ephemeral Containers**: Whoever can update pods in `pod-migration-criu-system` could restart an engine or agent pod with another image, or attach an ephemeral container, and reach its mounted archive signing key and bucket credentials. The `pod-migrate-psengine-pod-immutability` `ValidatingAdmissionPolicy` in `engines/criu/deploy/deploy.yaml` denies both in-place image changes (containers and init containers) and new ephemeral containers on pods in `pod-migration-criu-system`, with no user or service account exemption.
- **Cluster RBAC Scope**: The agent uses a ClusterRole (`pod-migrate-psengine-agent`) granting cluster-wide permissions:
  - `nodes/checkpoint` (`create`): Triggers kubelet container checkpoints (cluster-wide scope in Kubernetes RBAC).
  - `nodes` (`get`, `patch`): Publishes readiness and capability annotations (`pod-migrate.io/criu-ready`, `pod-migrate.io/criu-version`), and the restore placement facts (#257): the `criu.pod-migrate.io/*` and `missing-cpu.criu.pod-migrate.io/*` labels and the `pod-migrate.io/criu-node-facts` and `pod-migrate.io/criu-node-cpu-features` annotations. They stay on the `Node` after the engine is uninstalled.
  - `pods` (`get`, `list`, `watch`, `update`, `patch`): Tracks replacement pod lifecycle and stamps `pod-migrate.io/psengine-restore` (with `pod-migrate.io/psengine-restore-reason` on a failure).
  - `podsnapshots` (`get`, `list`, `watch`) and `podsnapshots/status` (`get`, `update`, `patch`): Read-only work order inspection and status reporting.
  - `podmigrationjobs` (`get`, `list`, `watch`): Validates active migration job bindings.
  - `podsnapshotmanualtriggers` (`get`): Verifies cancellation state, and reads the trigger's controller reference: the PodMigrationJob whose UID the archive manifest binds (#244).
  - `namespaces` (`get`, on `kube-system` only): Reads the cluster UID that archive manifests bind (#244).
  - `events` (`create`, `patch`): Emits node restore and failure warning events.
    _Note on RBAC Breadth_: Because Kubernetes RBAC cannot scope `nodes/checkpoint`, `nodes/patch`, or `pods/update` to the DaemonSet's local node, a compromised agent holds broad cluster-wide write privileges against these resources.
- **Engine Controller RBAC Scope (`pod-migrate-psengine-controller`)**: The cluster-level `cmd/engine` controller and `/psengine-restore-inject` webhook run as non-root (`65532:65532`) with narrower RBAC:
  - `podmigrationjobs` (`get`, `list` in `podmigration.gke.io`): A single live API `GET` in `RestoreInjector.Handle` (after in-memory pod-shape filtering) confirms `pod-migration.gke.io/engine: criu` on the assigned `PodMigrationJob` before injecting the holder wrapper, and a live `LIST` checks that no job still names a work order an earlier trigger left before the engine deletes it (#262). `watch` is not granted.
  - `customresourcedefinitions` (`get` in `apiextensions.k8s.io`): Startup `VerifyCRDOwnership` preflight check for the configured `--api-group`.
  - `podsnapshotstorageconfigs`, `podsnapshotpolicies`, `podsnapshotmanualtriggers`, `podsnapshots` (`get`, `list`, `watch`, `create`) and `*/status` (`get`, `update`, `patch`) in `criu.podmigration.gke.io` (by default, #135).
  - `podsnapshots` (`update`, `patch`, `delete`) in `criu.podmigration.gke.io`: adds and removes the `pod-migrate.io/archive-cleanup` finalizer (#107), and deletes a work order that an earlier trigger left with an outcome, before the trigger, created again for the same pod, gets its own (#262).
  - `pods`, `nodes` (`get`, `list`, `watch`) and `events` (`create`, `patch`).
- **Network Ingress & Health Probes**: The agent listens on host TCP port `:8091` (`hostNetwork: true`) for kubelet liveness (`/healthz`) and readiness (`/readyz`) probes. It does not expose other network services; all other traffic is outbound to the Kubernetes API server, containerd unix sockets, cloud storage APIs, or Google's Security Token Service, where it exchanges its service account token for bucket access (R5).
- **Resource Constraints**: Default resource requests (`100m` CPU, `128Mi` memory) and memory limits (`512Mi`) prevent memory exhaustion from runaway agent operations.

---

## 3. Restore Path Security & Privilege Boundaries

A central risk in process checkpoint and restore is **unauthorized privilege gain**: restoring an unprivileged container into a higher-privileged configuration, or an archive injecting malicious mounts, devices, or capabilities into a destination host. Process restoration is governed by strict boundaries (the security requirements of C10 in `docs/design/engine-contract.md`), and operates strictly within namespaces explicitly labeled `pod-migration.gke.io/managed: "true"`: in unmanaged namespaces, admission webhooks (`veviction`, `mpodgate`, and `restore-inject`) and admission policies are inactive, allowing voluntary evictions and replacement pod creations to proceed cold without live migration interception:

### R1. Authorization & Admission Validation

- **Work Order & PMJ Verification**: At `CREATE`, `/psengine-restore-inject` (`RestoreInjector`) intercepts pods in namespaces labeled `pod-migration.gke.io/managed: "true"` and injects the holder wrapper only into gated single-container `runc`/default pods (outside `kube-system`, `pod-migration-system`, and `pod-migration-criu-system`) whose assigned `PodMigrationJob` (`get` on `podmigrationjobs`) carries `pod-migration.gke.io/engine: criu` (#135). At restore time, the node agent restores a pod only after verifying that the target pod carries a restore order annotation (`<group>/ps-name`) matching an authorized work order whose referenced `PodMigrationJob` is either actively `Restoring` or `Succeeded` (warm-retry fallback window).
- **Admission Boundaries at `CREATE`**: The replacement webhook (`PodGateInjector`) only intercepts `CREATE` requests. For Kubeflow and third-party orchestration interop, it intentionally preserves pre-existing, non-empty `podsnapshot.gke.io/ps-name` annotations when no matching PMJ is found, rather than unconditionally stripping them.
- **Admission Boundaries on `UPDATE` (#233)**: Two `ValidatingAdmissionPolicy` objects block tampering with restore annotations on existing pods in namespaces carrying `pod-migration.gke.io/managed: "true"`. The API server evaluates them itself, so they don't depend on a webhook being up, and their `matchConditions` skip every update that leaves the protected annotations as they are, except opting in a pod that carries a non-empty `podsnapshot.gke.io/ps-name` (below). They cover updates of a pod and of its `status` subresource, since a status write can change annotations too.
  - `pod-migration-restore-order` (in `controller/deploy.yaml`): on a pod opted into migration (`pod-migration.gke.io/enabled: "true"` before or after the update), or on any pod carrying a non-GKE restore order before or after the update, only the controller's service account may set, change or remove a restore order (`<group>/ps-name`, for any engine's group). Only the controller may opt in a pod that carries a non-empty `podsnapshot.gke.io/ps-name`, so a GKE restore order set while a pod was opted out (a restore outside a migration, which stays allowed) can't stay on it once it opts back in. To opt in a pod restored outside a migration, such as by a Kubeflow workspace restore, set that annotation to `""` first, then add the label in a second update. On `CREATE` in managed namespaces (`pod-migration.gke.io/managed: "true"`), requests carrying non-GKE restore annotations (`<group>/ps-name != podsnapshot.gke.io/ps-name`) are forbidden to prevent malicious restore spoofing during fail-open webhook outages (#303).
  - `pod-migrate-psengine-restore-status` (in `engines/criu/deploy/deploy.yaml`): in managed namespaces (`pod-migration.gke.io/managed: "true"`), only the node agent's service account may record a restore outcome (`pod-migrate.io/psengine-restore`), only once, and only as `restored` or `failed`, with a failure's reason (`pod-migrate.io/psengine-restore-reason`, #244) in the same update and only next to `failed`. Nobody may change or remove either afterwards.
- **Admission Boundaries on Pod Binding**: When a pod is bound to a node, the API server copies the Binding's annotations (and, on recent Kubernetes versions, its labels) onto the pod without a pod update, so the policies above don't see them. Two more policies deny such a Binding in the same namespaces, whether it is created through `pods/binding` or the older `bindings` resource, with no exemption for anyone: the controller and the node agent write on the pod itself and never create a Binding.
  - `pod-migration-restore-order-on-bind` (in `controller/deploy.yaml`): no restore order (`<group>/ps-name`, any group, any value) and no opt-in label (`pod-migration.gke.io/enabled`).
  - `pod-migrate-psengine-restore-status-on-bind` (in `engines/criu/deploy/deploy.yaml`): no `pod-migrate.io/psengine-restore` and no `pod-migrate.io/psengine-restore-reason`.
- **Engine Annotations at `CREATE`**: On a pod opted into migration, the replacement webhook (`PodGateInjector`) removes `pod-migrate.io/psengine-restore`, `pod-migrate.io/psengine-restore-reason` and `pod-migrate.io/psengine-injected` that the pod's template carries when the controller is running, so a pod can't be created with an outcome, a reason or a holder marker of its own (during a controller outage, runc pod creation fails open without scrubbing, while gVisor pod creation fails closed).
- **Remaining Gaps**:
  - Opting out stays allowed, and while a pod is opted out anyone who may update it can set or change its `podsnapshot.gke.io/ps-name`; only opting it back in with that order is closed. A replacement that is opted out after its gate is released and given another order can restore from that snapshot instead of its job's. That restore is outside the migration: the controller doesn't mark it complete, since the order isn't the job's snapshot.
  - The binding policies guard only restore orders, the opt-in label and the restore outcome. A Binding can still copy other annotations and labels onto a pod. The built-in `edit` and `admin` roles don't grant `pods/binding` or `bindings`; keep them to schedulers.
  - Whoever may change or delete a `ValidatingAdmissionPolicyBinding` (a cluster admin) can lift a policy. That is also the way to edit these annotations by hand in an emergency: set the binding's `validationActions` to `Audit`, and back to `Deny` afterwards.
  - Each policy on pod updates names the one service account it allows, namespace included. An install that renames either must change the policy too. The binding policies name none.

### R2. Archive Integrity & Provenance (in place for CRIU, #244)

- **Integrity Against Corruption**: Checkpoint archives in GCS (`manifest.json`, `spec.json`, `checkpoint.tar`) are validated against SHA-256 and MD5 hashes before unpacking.
- **Signed, Bound Manifests**: The node agent signs each archive's manifest with an HMAC-SHA256 key from the `pod-migrate-archive-signing-keys` Secret in `pod-migration-criu-system`, which only the agent mounts (read-only, mode `0400`). `manifest.json` is a DSSE envelope; its payload carries the SHA-256 of `spec.json` and `checkpoint.tar` and binds the archive to its snapshot, namespace, source pod name and UID, container, bucket and path, the UID of the PodMigrationJob that controls the work order's trigger, and the cluster UID (the `kube-system` Namespace's UID). It also records the trigger's name and UID, which the restore doesn't check: the job UID ties the archive to its job, and a job that creates its trigger again takes its own work order over (#262).
- **Verified Before Anything Else Is Downloaded**: The restoring agent verifies the manifest's signature with its keys, then compares every binding with its own work order, the replacement's assigned PodMigrationJob and its own cluster, before it downloads `spec.json` or `checkpoint.tar`, which must then match the signed digests. A replaced or re-signed archive, a genuine archive copied into another snapshot's prefix, an archive kept from an earlier job and put back, or one from another cluster is refused, and so is an unsigned one. The replacement falls back to a cold start, with the reason in `pod-migrate.io/psengine-restore-reason` and in the PodMigrationJob's message (`engines/criu/README.md`, "Archive signing"). Neither that reason nor the Warning event on the pod names key IDs or cluster UIDs; the agent's log does.
- **Bounded Verification**: A bucket writer can't make verification expensive. An envelope with more than 8 signatures is refused as malformed before any MAC is computed, a signature that isn't 32 bytes never matches, and each key's MAC is computed at most once per envelope.
- **No Key, No Checkpoint**: An agent without a signing key or the cluster UID fails a work order before it freezes the source, and an agent without keys refuses every archive.
- **No Job, No Commit**: An archive that no restore would accept is never committed with its source kept frozen for eviction. Right before signing, the agent reads the work order and its trigger past the cache and takes the job from the trigger's controller reference. It reads again for a few seconds while a trigger that was created again takes the work order over (#262), cancels the checkpoint if the trigger or the work order is gone, and fails it before `manifest.json` is uploaded if no job can be bound. At the commit point it reads the trigger again by name and fails if another PodMigrationJob controls it by then. Each time, the source thaws.
- **Residual Risks**:
  - Anyone who can read Secrets in `pod-migration-criu-system`, or who compromises a node agent, can sign an archive. The opt-in label narrows which nodes run the agent and so hold the archive signing key it mounts (section 2); because signing uses a shared MAC, every labeled CRIU node's agent holds the key, so one compromised CRIU node can forge archives that any other CRIU node restores. If the signing key may have been exposed, replace it immediately using [the CRIU archive signing key replacement runbook](runbooks/criu-archive-signing-key-replacement.md).
  - Signing doesn't stop anyone from reading an archive. Only a bucket that only the CRIU engine uses, granting object access to its two service accounts alone, keeps others out (R5, section 4). Even then, whoever can get a token for either of them, has storage access through the project, or compromises a node, can read archives, and delete or corrupt them (forcing cold starts).
  - Archives written before signing are refused, and their replacements start cold.
  - The commit point reads the trigger once more, after `manifest.json` is uploaded. A trigger that passes to another PodMigrationJob after that read isn't seen: the snapshot goes Ready, and that job's restore refuses the archive (cold start).
- **Archive Size Bounds (R6, in place for CRIU)**: Explicit byte and entry caps prevent denial-of-service via resource exhaustion; any violation fails the restore closed with `ArchiveRejected` so the replacement cold-starts:
  - Metadata files (`manifest.json`, `spec.json`): Capped at 4 MiB on checkpoint upload (`spec.json`) and restore download.
  - Checkpoint archive (`checkpoint.tar`): Capped at 8 GiB on both checkpoint upload and restore download (shared constant `contract.MaxCheckpointTarBytes`), and explicitly counted on validate and unpack at most 4096 entries and 8 GiB total payload bytes summed across entry headers and checked before writing (with a bounded raw stream limit against oversized tar framing/PAX headers). Entry and link names are capped at 4096 bytes, and header metadata (names, link names, and PAX record keys and values) at 1 MiB summed across entries, since the entry names stay in memory until the whole archive has been read. The agent keeps a copy of each name, not a slice of the extended header it was read from.
  - Filesystem diff (`rootfs-diff.tar`): Decompressed stream wrapped in a counting reader that fails closed after 8 GiB decompressed bytes, with an `archive.WithFilter` cap of 100,000 entries and cumulative declared size checked before extraction. The filter also caps entry and link names at 4096 bytes and header metadata at 64 MiB summed across entries, because `archive.Apply` keeps directory headers and every entry's path until it finishes. For this archive the count also includes a second copy of each directory's name (kept in its header and in `archive.Apply`'s list of paths), the copy of extended attributes that Go's tar reader keeps in `Xattrs`, and 128 bytes for each map entry, and the filter replaces the strings of each header it accepts with copies, so the headers `archive.Apply` keeps hold about what was counted. It checks names as `archive.Apply` cleaned them, and the PAX `path` and `linkpath` records as written. These limits are checked only at restore: a checkpoint whose `rootfs-diff.tar` exceeds them is still uploaded, and its restore fails closed with `ArchiveRejected`.
- **Safe Unpacking (R6, in place for CRIU)**: `checkpoint.tar` validation and extraction allow directories and regular files only, rejecting `..` traversal, absolute paths, symlinks, hardlinks, block and character device nodes, FIFOs, and GNU/PAX sparse entries while stripping special permission bits (`mode & 0o777`). The filesystem layer (`rootfs-diff.tar`) is applied strictly via containerd's `archive.Apply` into a mounted, isolated snapshot root, with `archive.WithFilter` rejecting block and character device nodes and GNU/PAX sparse entries. Any violation fails the restore closed with `pod-migrate.io/psengine-restore-reason: ArchiveRejected`.

### R3. OCI Spec Adaptation & Privilege Boundaries (Partial; R3 is still open, see C10 in `docs/design/engine-contract.md`)

When restoring a process, security posture is governed at two layers:

1. **OCI Runtime Spec (`node.AdaptSpec`)**: When `node.AdaptSpec` constructs the OCI runtime bundle (`config.json`) for the restored container, security-relevant fields are copied directly from the kubelet-generated destination container spec:
   - `Capabilities` (`CapEff`, `CapPrm`, `CapBnd`, `CapInh`, `CapAmb`)
   - `User` (`UID`, `GID`, `AdditionalGids`)
   - `NoNewPrivileges`
   - `Seccomp` profile configuration
   - `AppArmor` / `SELinux` process labels
   - `MaskedPaths` and `ReadonlyPaths`
   - Container device rules (`Devices`)
   - Linux namespaces (`IPC`, `Network`, `UTS`, `PID`, `Cgroup`)
   - Volume mounts (restricted to destination pod's declared volumes)
2. **CRIU Process State Inherent Privileges**: While `AdaptSpec` governs the OCI container spec, CRIU restores process credentials, capabilities, and seccomp state directly from the checkpoint image files (`core-*.img`). Nothing currently compares in-image process credentials against destination constraints. Signed manifests (R2, #244) mean that writing to the checkpoint GCS bucket no longer gets an attacker's process image restored. But **anyone who can read the archive signing keys (Secrets in `pod-migration-criu-system`) or compromise a node agent can sign an archive that gets root on a restoring node**. The engine uses the bucket as its own service accounts (R5, #244), not as the node's VM service account; on a bucket that only the CRIU engine uses and that grants object access to those two alone, a workload on a CRIU node doesn't reach the archives, as long as the node's service account has no storage access through the project either. Whoever can get a token for those service accounts, or compromises a node, can still delete, corrupt or read archives.

- **Host Network Refusal ([#229](https://github.com/gke-labs/pod-migration/pull/229))**: Pods declaring `hostNetwork: true` are refused across all CRIU boundaries: eligibility (`CRIU.Eligible`), checkpoint work orders (`PSMTReconciler.refusalReason`), holder injection (`RestoreInjector.Handle`), and node restore (`NodeRestoreReconciler.restore`).

### R4. Node Posture & Containerd CVE Defense (in place for CRIU)

containerd runs CRIU by looking `criu` up on its `PATH`, where a stock node has none: the agent's `criu` wrapper (`/usr/local/sbin/criu`, see section 5) is what puts it there. On a node whose containerd has a known unsafe restore path, that wrapper would turn the path on for every workload on the node.

- **GHSA-p7v4-vr35-mj6f (CVE-2026-95837)**: asked to create a container whose image is a checkpoint archive or an annotated OCI checkpoint image, containerd's CRI plugin restores it through `CreateContainer` with CRIU, which keeps the process credentials, capabilities, `no_new_privs` and seccomp state recorded in the checkpoint instead of the container's security context, while containerd reports the requested one. Anyone who can create a pod on the node with such an image gets a root process with full capabilities. The path is on, with no way to turn it off, in containerd `>=2.1.0, <2.2.7` and `>=2.3.0, <2.3.4`. 2.2.7 and 2.3.4 turn it off unless `enable_experimental_restore_via_create = true`, 2.4.0 removed it, and 2.0 never had it.
- **Checked before CRIU goes on the node**: at startup, before it installs anything, the agent asks the running containerd for its version (its version API, rather than the kubelet's `Node.Status.NodeInfo.ContainerRuntimeVersion`, which lags behind an in-place upgrade or downgrade) and for the CRI configuration it runs with (CRI `Status`, what `crictl info` shows: drop-ins and imports already merged, and a file edited since containerd started doesn't count until it restarts). It installs nothing on the node when:
  - the version is in either range, a pre-release (such as `2.2.7-rc.0`), one it can't parse, or 1.x;
  - containerd runs with `enable_experimental_restore_via_create = true`, on any version;
  - a release that has the option (2.2.7 and later 2.2, 2.3.4 and later 2.3) doesn't report it, or the CRI configuration can't be read.

  The agent then marks the node `pod-migrate.io/criu-ready: false`, with the reason in `pod-migrate.io/criu-reason` and the fix in `pod-migrate.io/criu-remediation` (upgrade containerd, or remove the option and restart containerd). A check at startup or after a containerd restart that can't reach containerd keeps the node unready, installs nothing, takes the agent's wrapper off if it's there, and is tried again every 10 seconds.
- **Checked again**: containerd's version and configuration change only when it restarts, so the agent checks the node again in full whenever containerd restarts (a new socket inode), ready or not. When a node turns unsafe, the agent deletes its own wrapper from containerd's `PATH` (on COS, the file behind the `/usr/local` bind mount), trying again on each probe if that fails, and demotes the node. It removes only its own wrapper: a `criu` it didn't install stays; the node's reason names one at the wrapper's path, but not a node's own CRIU elsewhere on containerd's `PATH`.
- **No checkpoints or restores on an unsafe node**: until the agent has found containerd safe and installed CRIU, its node's work orders and restores wait (a restore at most 30 seconds from when its holder started, then it starts cold, leaving most of the holder's own 90-second wait to the restore itself; a work order at most 30 seconds from when its PodSnapshot was created, then it's `Refused`, since its source is fenced out of its Services meanwhile). On a node it found unsafe, it refuses work orders (`Refused`, before the source is frozen) and restores (the replacement starts cold, with `pod-migrate.io/psengine-restore-reason: NodePostureUnsafe`). These gates follow the containerd check only, not the node's other readiness checks: the orchestrator checkpoints only on nodes marked CRIU-ready, and a restore has the agent run the node's `runc` itself, with its bundled CRIU first on `runc`'s `PATH`, so it doesn't depend on containerd finding CRIU. A node that fails the kernel check (`criu check --all`) still gets restores, which then fail and start cold.
- **Residual Risks**:
  - While the agent isn't running (crashed, or between its old and new pod in an upgrade), nothing checks containerd, and a wrapper it installed stays on containerd's `PATH`.
  - After containerd restarts with an unsafe version or configuration, the agent's wrapper stays on containerd's `PATH` until the agent's next probe, normally within about 10 seconds.
  - The agent goes by what containerd reports about itself. A vendor build is judged by the upstream version it reports: a backported fix isn't recognized (the node is refused), and a build that reports a fixed version without the fix, or misreports its configuration, isn't caught.
  - A node the agent leaves (the engine uninstalled, or the node's CRIU opt-in label removed) keeps the wrapper, and nothing checks containerd there any more: delete it before you downgrade containerd or turn the option on (`engines/criu/README.md`, Removing a node from CRIU).
  - A node with its own CRIU on containerd's `PATH` (`engines/criu/README.md`, CRIU on containerd's path) keeps it when the agent refuses the node, so the unsafe restore path stays on there: the agent removes only its own wrapper, and reports a foreign `criu` only at the wrapper's path. Remove the node's own CRIU or fix containerd.
  - The agent checks containerd only once it has reached the API server at startup: an agent that starts or restarts during an API outage leaves a wrapper from before on a containerd that turned unsafe meanwhile until then.
  - Right after the agent starts, before its first check gets an answer (usually a few seconds), a restore whose holder has already run 30 seconds, or a work order whose PodSnapshot is older than 30 seconds, is refused and starts cold, even on a safe node.
  - A restore that takes longer than the holder's remaining wait still runs next to the cold app (`engines/criu/README.md`, Residual Dual-Start Window); waiting for the agent's verdict takes at most 30 of the holder's 90 seconds.
  - Restore placement doesn't consider the target's `pod-migrate.io/criu-ready` yet (C8), so a replacement can still land on an unsafe node; it starts cold there.

---

## 4. Archive Storage, IAM, and Data Protection

### Checkpoint Data Sensitivity

When CRIU dumps a container, the resulting archive (`checkpoint.tar`) contains a bit-for-bit snapshot of the application's address space. This includes:

- Plaintext database connection strings and credentials.
- Private encryption keys, TLS certificates, and API tokens loaded in heap memory.
- In-flight session data and customer personally identifiable information (PII).

**Security Classification**: All checkpoint archives in GCS must be treated with the **same classification as Kubernetes Secrets and cryptographic keys**.

### Cloud Storage IAM & Storage Credentials (R5 for CRIU, on a CRIU-only bucket, #244)

To prevent unauthorized access or tampering with checkpoint archives, the engine uses the bucket as its own two identities, and R5 holds for a bucket that only the CRIU engine uses and that grants object access to those two alone:

1. **The Node Agent's Own Service Account, Through STS**:
   - The node agent runs with `hostNetwork: true` to communicate with the local kubelet and manage network namespaces. There, the GKE metadata server can't tell its requests from the node's and answers as the node's VM service account, which every workload on the node can use too. So the agent doesn't use it for the bucket.
   - Its DaemonSet projects a token of its service account (`pod-migration-criu-system/pod-migrate-agent`), with the cluster's Workload Identity pool as its audience, read-only into the agent's container (mode `0400`); it lives an hour and the kubelet rotates it. The agent exchanges it at Google's Security Token Service for an access token of that service account's Workload Identity principal, scoped to `devstorage.read_write`, and reuses it until 5 minutes before it expires. No Google service account, no impersonation. The exchange never follows a redirect, which would resend the service account token.
   - With `--gcs-credentials=workload-identity` (the default), an agent without a workload pool, an identity provider or a readable token, or with an install placeholder left in place, exits at startup: it never falls back to the node's service account. Before each checkpoint freezes its source, the agent gets a token that stays usable for 15 minutes; if it can't, the checkpoint fails with the source untouched. Errors carry STS's HTTP status and error, never a token.
2. **The Engine Controller's Own Service Account, Through GKE Workload Identity**: `cmd/engine` doesn't run with `hostNetwork`, so the GKE metadata server serves it a token of its own service account (`pod-migration-criu-system/pod-migrate-psengine-controller`). Its node pool must run the GKE metadata server (`GKE_METADATA`).
3. **A Bucket for the CRIU Engine Alone**:
   - The bucket grants `roles/storage.objectUser` and `roles/storage.bucketViewer` to the two service accounts by UID, `principal://iam.googleapis.com/projects/<PROJECT_NUMBER>/locations/global/workloadIdentityPools/<PROJECT_ID>.svc.id.goog/kubernetes.serviceaccount.uid/<SERVICE_ACCOUNT_UID>`, and object access to nobody else, not to the nodes' VM service account either. The engine controller needs object create, get and delete for its storage probe and archive garbage collection (#107); without delete, archives are left behind, reported only by `ArchiveDeleteFailed` and `ArchiveDeleteAbandoned` events.
   - **By UID, and the project boundary**: every GKE cluster with Workload Identity in a project shares the project's workload identity pool, `<PROJECT_ID>.svc.id.goog`, and IAM treats workloads whose principal identifiers match as one identity ([identity sameness](https://cloud.google.com/kubernetes-engine/docs/concepts/workload-identity#identity_sameness)). A grant to `.../subject/ns/pod-migration-criu-system/sa/<SERVICE_ACCOUNT>` would also reach a same-named service account in any other cluster of the project, whoever runs that cluster, an install of this engine with the default names included. A service account's UID is unique to one object in one cluster, and that cluster's API server assigns it, so a grant by UID reaches only this cluster's two service accounts. It still trusts every cluster in the pool (with fleet Workload Identity Federation, every cluster in the fleet) to issue service account tokens only through a control plane that GKE runs: a cluster whose service account signing keys are customer-managed, or a fleet member whose control plane Google doesn't run, is trusted the same way. Grants on the project are the other side of the boundary (Residual Risks below).
   - It can't be GKE Pod Snapshots' bucket: `patches/setup-storage.sh` grants that one to workload service accounts of the `default` namespace and to the GKE service agent. A new bucket's default policy also grants the project's Owners, Editors and Viewers through the legacy convenience bindings (`projectOwner`/`projectEditor` on `roles/storage.legacyBucketOwner` and `roles/storage.legacyObjectOwner`, `projectViewer` on `roles/storage.legacyBucketReader` and `roles/storage.legacyObjectReader`).
   - `patches/setup-criu-storage.sh` reads the two service accounts' UIDs in the cluster that `CRIU_KUBE_CONTEXT` names, so it runs once `engines/criu/deploy/deploy.yaml` has created them, and prints them with the cluster they belong to. It creates such a bucket, or first checks an existing one: if it belongs to another project, or grants anyone but the two service accounts (by UID, or by namespace and name as earlier versions of the script granted them) and the project's own legacy convenience bindings, the script says so and exits without changing anything, so it never strips a shared bucket or grants on another project's. Otherwise it grants the two service accounts by UID, removes the grants by name of earlier versions and the legacy convenience bindings after printing them (leaving the one through which project Editors may change the bucket's policy for last), checks that nobody else is left, and warns about what the bucket's own policy can't keep out.
   - Avoid Default Compute Engine SA: In GKE, ensure nodes do not use the default Compute Engine service account (`<project-number>-compute@developer.gserviceaccount.com`), which often carries broad Project Editor permissions: an Editor can create pods in `pod-migration-criu-system` through GKE IAM, as either of the engine's service accounts.
   - Enable Uniform Bucket-Level Access (UBLA) on the checkpoint GCS bucket to prevent ACL-based permission leakage.
   - **Multi-Tenancy & Path Scoping**:
     - `tokenSource` in `PodMigration` is GKE Pod Snapshots only; the CRIU engine uses node agent STS credentials (#290) and does not support `tokenSource` in PSSC.
     - Within a shared CRIU bucket, cross-namespace storage separation relies on server-side path scoping enforced by the controller and the `pod-migration-storage-location` ValidatingAdmissionPolicy (`patches/storage-isolation-admission-policy.yaml`), which requires paths to be prefixed with `gs://<bucket>/<namespace>/...`, rejects `.`, `..`, empty segments (`//`), whitespace (space `' '` and tab `'\t'`), and rejects the bucket root even for a namespace bound to its bucket by the controller's `--allow-bucket-root-storage-namespaces` opt-in (only appropriate when exactly one namespace can create PodMigrations on that bucket; the controller reserves a bound bucket for its namespace).
     - Cross-namespace restore isolation is enforced by the `pod-migrate-psengine-restore-status` ValidatingAdmissionPolicy (#287), which blocks unauthorized mutation of restore annotations.
4. **Test-only storage override (`STORAGE_EMULATOR_HOST`)**:
   - When this variable is set on the engine or the node agent, that component sends every archive read and write to the named endpoint instead of GCS, with no credentials (over plain HTTP for a bare `host:port`), and the node agent skips the Workload Identity startup checks. Whoever runs that endpoint can do what a bucket writer can (R2): read, delete or corrupt every archive. Archive signing still keeps it from getting an archive of its own restored.
   - It exists for the kind E2E with `fake-gcs-server` (`verification-suite/kind/up.sh`). The shipped manifests never set it, and setting it takes the same `update` on those workloads that already allows replacing their images. Each component logs a `WARNING` line at startup when it is set. Never set it on a real cluster.
5. **Residual Risks**:
   - A namespace that both engines serve has one storage location for both, on a bucket that also grants GKE Pod Snapshots' workloads, so its CRIU archives can't meet R5 today: anyone that bucket grants can read them. A storage location per engine is a follow-up.
   - Any other principal a bucket grants, such as the workload service accounts and the GKE service agent that `setup-storage.sh` grants, or the project's convenience bindings left in place, reaches the archives in it.
   - Roles granted on the project, or above it, that carry `storage.objects` permissions (Storage Admin, the other `roles/storage.*` roles, custom roles) reach the archives whatever the bucket's own policy says. Without the convenience bindings, project Owners and Editors have no object access of their own, but an Owner can grant itself such a role, and Owners and Editors can create pods in `pod-migration-criu-system` through GKE IAM as either service account (next item). That includes the nodes' service account if it has such a role, which would let every workload on its nodes reach the archives. Run CRIU nodes as a service account without one.
   - Whoever can get a token for either service account can use the bucket as it: anyone who can create pods, or workloads that create them, in `pod-migration-criu-system` (a pod can name either service account and project its token), whether through Kubernetes RBAC or through GKE IAM (project Owners and Editors can), exec into the agent's pods, or create `serviceaccounts/token` for them. Keep all of these away from workloads and tenants.
   - Whoever compromises a node can read the agent's projected token there, and use the bucket until the tokens it took expire: an access token exchanged from it lasts up to an hour.
   - Deleting and creating either service account again (reinstalling the engine, recreating `pod-migration-criu-system`, restoring it from a backup, `kubectl replace --force`) gives it a new UID, which the bucket doesn't grant, and the engine fails closed. When the engine controller starts, as it does right after a reinstall, it reconciles each PodSnapshotPolicy: with its own service account's new UID, the storage probe fails and the policy turns `Ready=False` with reason `StorageUnwritable`, so evictions of the pods it selects go ahead cold, with a Warning `MigrationSkippedNoPolicy` event. It can't delete archives either, and leaves behind those it gives up on (`ArchiveDeleteAbandoned`). With only the agent's new UID, checkpoints fail when they upload, after the source was frozen and dumped. Running `patches/setup-criu-storage.sh` again lists the grant to the old UID for removal, and once it's gone, grants the new one; restart the engine controller if a policy still shows `StorageUnwritable` once the grant applies. A bucket set up before the grants were by UID keeps its grants by name, and their reach into the project's other clusters, until the script runs on it.
   - `--gcs-credentials=node` brings back the node's VM service account, which every workload on the node can use. It is an explicit choice, logged at startup, and needs the node's service account granted on the bucket.

### Encryption & CMEK

- **Default Encryption**: GCS encrypts all data at rest using Google-managed encryption keys.
- **Customer-Managed Encryption Keys (CMEK)**: For enterprise deployments, configure Cloud KMS CMEK on the checkpoint bucket. This allows security teams to:
  - Revoke key access instantly in the event of an incident or node compromise.
  - Audit all cryptographic key operations via Cloud KMS audit logs.

### Lifecycle Management & Retention Policy

Checkpoint archives are transient migration artifacts. They should not persist longer than needed to complete the migration.

The engine deletes a job's archive when the controller deletes its `PodSnapshot` (#107, see "Archive garbage collection" in `engines/criu/README.md`). Keep the lifecycle rule as a backstop for archives it leaves behind (`ArchiveDeleteAbandoned`; unlabelled `PodSnapshot`s and those of engines no longer registered, which the controller's orphan sweep never deletes; and clusters that run with `--orphan-snapshot-sweep-interval=0`).

- Configure GCS Object Lifecycle Management rules on the bucket:
  ```json
  {
    "rule": [
      {
        "action": { "type": "Delete" },
        "condition": { "age": 7 }
      }
    ]
  }
  ```
- A retention window of **1 to 7 days** is recommended. This bounds storage costs and automatically purges old memory dumps.

---

## 5. What Installing the Engine Changes on a Node

When `pod-migrate-agent` starts on a node, it applies the following modifications to the host environment:

| Modification                           | Host Location                                                                              | Rollback / Cleanup                                                                                                                                                                      |
| -------------------------------------- | ------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **CRIU Bundle**                        | `/var/lib/pod-migrate/criu-bundle/` (COS: `/home/kubernetes/bin/pod-migrate/criu-bundle/`) | Directory containing self-contained `criu.bin`, bundled shared libraries, dynamic linker, and `VERSION` file. Manually removable when uninstalling (on COS, `umount /usr/local` first). |
| **CRIU System Wrapper**                | `/usr/local/sbin/criu` (COS: `/home/kubernetes/bin/pod-migrate/usr-local/sbin/criu`)       | Executable wrapper script that launches CRIU via the bundled dynamic linker. Overwritten atomically. Deleted by the agent where containerd is unsafe or can't be checked (R4).          |
| **`/usr/local` bind mount (COS only)** | `/usr/local`                                                                               | `/home/kubernetes/bin/pod-migrate/usr-local` bound over COS's empty `/usr/local` so containerd finds `/usr/local/sbin/criu`. Lasts until reboot; `umount /usr/local` removes it.        |
| **Runc Configuration**                 | `/etc/criu/runc.conf`                                                                      | CRIU global configuration specifying `tcp-close`, `skip-in-flight`, `file-validation buildid`, and `file-locks`.                                                                        |
| **Checkpoint Request Records**         | `/var/lib/pod-migrate/checkpoint-requests/`                                                | One JSON file per kubelet checkpoint request that timed out, got no usable reply, or failed in the runtime. The agent removes each with the tar its request left, or after an hour. If the agent is removed from the node first, the records stay, and so does any such tar in `/var/lib/kubelet/checkpoints`; remove both by hand when uninstalling. |
| **Node Annotations**                   | Kubernetes `Node` metadata                                                                 | Stamped with `pod-migrate.io/criu-ready` (`true` or `false`) and `pod-migrate.io/criu-version`. Stale reason/remediation annotations cleared on promotion.                              |
| **Socket Watching**                    | `/run/containerd/containerd.sock`                                                          | Actively monitored for inode changes to detect containerd daemon restarts and check the node again, ready or not, containerd's restore paths first (R4).                                |

---

## 6. Supply Chain & Build Security

The CRIU snapshot engine follows secure container build practices:

- **Minimal Base Images**:
  - `cmd/engine` (Controller): Built on `gcr.io/distroless/static:nonroot`. Runs as non-root UID `65532:65532`.
  - `cmd/holder` (Sandbox Placeholder): Built `FROM scratch`. Static binary, no shell, no package manager, non-root UID `65532:65532`.
  - `cmd/agent` (Node Agent): Bundles CRIU from Debian forky (trixie's CRIU 4.1.1 is older than the 4.2.1 the build requires) into an Ubuntu 24.04 runtime with `util-linux`, `ca-certificates` and `iptables`. Forky is Debian's testing suite, which the Debian security team doesn't cover. The CRIU stage pins the forky base image by digest and apt to one snapshot.debian.org timestamp (`DEBIAN_SNAPSHOT` in `build/agent/Dockerfile`), and fails unless the bundle matches `build/agent/package-versions.lock`, so two builds of the same commit bundle the same packages, and security fixes reach the bundle only when someone bumps that pin. The lock compares source package versions, so it wouldn't notice a rebuild of the same source version (a binNMU); the snapshot pin is what fixes the exact binaries. `/opt/criu-bundle/licenses/package-versions.txt` records exactly what an image carries. The Ubuntu runtime stage isn't pinned: it installs the current packages at build time, and `/licenses/runtime-package-versions.txt` records them.
- **Reproducible & Trimmed Binaries**: All Go binaries are compiled with:
  ```bash
  CGO_ENABLED=0 go build -trimpath -ldflags="-s -w"
  ```
  This removes file system paths, debug symbols, and external C-library dependencies.
- **License Hygiene**: The codebase is licensed under Apache-2.0. The bundled CRIU binary is GPL-2.0 and invoked strictly as an external, exec-only subprocess.

---

## 7. Known Limitations (v0.1.0-alpha)

The following security limitations remain in the CRIU engine for `v0.1.0-alpha`. R4 (node posture) is in place, with the residual risks listed under R4 in section 3.

### 1. Bucket credentials are not scoped per namespace

- **Limitation:** The node agent exchanges its projected service account token at Google's Security Token Service (STS) for an access token scoped to `devstorage.read_write` (see [section 4](#4-archive-storage-iam-and-data-protection)). That token reaches every archive in the bucket rather than only the namespace prefix of the active migration; namespace separation inside a shared bucket relies on the controller and the `pod-migration-storage-location` admission policy, not on the storage credential.
- **Operator impact:** Anyone who obtains the agent's token or compromises a CRIU node can read, delete, or corrupt archives across all namespaces stored in the bucket.
- **What to do today:** Dedicate one bucket per cluster to the CRIU engine and keep the agent's service account identity isolated from workloads, as described in [section 4](#4-archive-storage-iam-and-data-protection).
- **Planned:** Credentials scoped to the specific prefix being checkpointed or restored (planned after v0.1.0-alpha).

### 2. `cert-manager` can read the archive signing key

- **Limitation:** Installing the controller and CRIU engine requires `cert-manager` (see `README.md`, section "3. cert-manager", which installs the `v1.15.0` manifest). The `cert-manager` controller's ClusterRole RBAC grants read access to `Secrets` in all namespaces, which includes `pod-migrate-archive-signing-keys` in `pod-migration-criu-system` (see [R2](#r2-archive-integrity--provenance-in-place-for-criu-244)).
- **Operator impact:** Anyone who controls the `cert-manager` controller, or can modify its deployment, can read the archive signing key and sign archives that restoring nodes accept.
- **What to do today:** Treat `cert-manager` as part of the trusted computing base on the same footing as the CRIU engine itself, and restrict who can modify its deployment or RBAC.
- **Planned:** Keeping the archive signing key outside Kubernetes Secrets (planned after v0.1.0-alpha).

### 3. R3 (no privilege gain) is still open

- **Limitation:** CRIU restores process credentials, capabilities, and seccomp state directly from the checkpoint image files, and nothing yet compares them against the destination container's security constraints (see [R3](#r3-oci-spec-adaptation--privilege-boundaries-partial-r3-is-still-open-see-c10-in-docsdesignengine-contractmd) and C10 in [`docs/design/engine-contract.md`](design/engine-contract.md#c10-security)).
- **Operator impact:** Signed manifests limit who can produce an archive that restores, but anyone who can sign an archive can gain privileges on a restoring node. This is the main reason the CRIU engine is for non-production test clusters only.
- **What to do today:** Deploy the CRIU engine only on non-production test clusters, and restrict access to the archive signing key and labeled CRIU nodes (see [section 2](#2-privileged-node-agent-analysis--blast-radius) and [R2](#r2-archive-integrity--provenance-in-place-for-criu-244)).
- **Planned:** Implementing the full R3 check (planned after v0.1.0-alpha).
