# Multi-Tenant Snapshot Storage Architecture & Guidance

## Overview

A Kubernetes pod checkpoint taken during live migration contains a full memory dump of application state. Checkpoints frequently hold confidential runtime data, including database passwords, TLS private keys, session tokens, and in-memory caches.

In a multi-tenant or shared-cluster deployment where workloads from different teams or customers share nodes and infrastructure, **snapshot storage must be strictly isolated by access, not merely separated by name or object path prefixes**.

This document defines the supported snapshot storage layouts for multi-tenant clusters, explains the controller's fail-closed collision prevention, and details operator verification procedures (part of issue [#278](https://github.com/gke-labs/pod-migration/issues/278)).

---

## Privileged Fields, Storage Objects & RBAC Governance

`spec.storage.location` on a `PodMigration`, as well as the managed `PodSnapshotStorageConfig` (PSSC) and `PodSnapshotPolicy` (PSP) resources, are **privileged configurations**:

1. **`spec.storage.location` Privilege & Tenant Boundaries**: Because the storage location dictates which Cloud Storage bucket and path prefix the snapshot engines read and write checkpoints to, tenant workload owners should **not** have unconstrained `create` or `update` RBAC permissions on `podmigrations.podmigration.gke.io`. Cluster operators or GitOps automation should provision and manage `PodMigration` objects.
2. **`PodSnapshotStorageConfig` & `PodSnapshotPolicy` Privileged Status**: In both GKE Pod Snapshots and CRIU environments, `PodSnapshotStorageConfig` defines the physical storage backend, bucket name, and path prefix used for checkpoint storage and path-restricted token minting; `PodSnapshotPolicy` binds checkpoint triggers and stop behaviors. **Only the Pod Migration Controller operator and cluster administrators may create, update, or edit `PodSnapshotStorageConfig` and `PodSnapshotPolicy` resources.** Tenant workloads and non-admin users must be denied `create`, `update`, `patch`, or `delete` RBAC permissions on `podsnapshotstorageconfigs.podsnapshot.gke.io` and `podsnapshotpolicies.podsnapshot.gke.io`. If tenant workloads could create or modify PSSCs directly, they could redirect checkpoint storage to target other tenants' bucket prefixes, bypass path restrictions, or manipulate retention and deletion policies.
3. **Admission Enforcement**: When tenants are permitted to self-manage `PodMigration` resources within their namespaces, operators must deploy the `pod-migration-storage-location` ValidatingAdmissionPolicy (`patches/storage-isolation-admission-policy.yaml`). This policy enforces at admission time that any storage path under a bucket begins strictly with the object's `metadata.namespace` (`gs://<bucket>/<namespace>/...`) and contains no `.`, `..`, empty segments (`//`), or whitespace (space `' '` and tab `'\t'`). Note that the admission policy enforces namespace scoping unconditionally and rejects the bucket root even for namespaces the operator binds to a bucket with the controller's `--allow-bucket-root-storage-namespaces`. That controller opt-in is only appropriate when exactly one namespace can create PodMigrations on that bucket, so it doesn't fit clusters where tenants self-manage `PodMigration` resources.

---

## Supported Multi-Tenant Storage Layouts

Two secure storage topologies are supported:

### Layout A: Dedicated Cloud Storage Bucket per Tenant (Strongest Isolation)

In Layout A, every tenant namespace is provisioned with its own distinct Google Cloud Storage (GCS) bucket:

- **Bucket Mapping**: Namespace `tenant-a` uses `gs://cluster-tenant-a-snapshots/`, while `tenant-b` uses `gs://cluster-tenant-b-snapshots/`.
- **Identity & Token Source**: `spec.storage.tokenSource: podKSA` (or omitted).
- **IAM Boundaries**: Bucket IAM bindings (`roles/storage.objectUser` and `roles/storage.bucketViewer`) are granted strictly to that tenant's Kubernetes Service Accounts (`KSA`s), each by its UID:
  ```bash
  principal://iam.googleapis.com/projects/${PROJECT_NUMBER}/locations/global/workloadIdentityPools/${PROJECT_ID}.svc.id.goog/kubernetes.serviceaccount.uid/${KSA_UID}
  ```
  with `${KSA_UID}` from `kubectl --context=<CONTEXT> -n ${TENANT_NAMESPACE} get serviceaccount <KSA> -o jsonpath='{.metadata.uid}'`. Don't grant the namespace (`principalSet://.../namespace/${TENANT_NAMESPACE}`) or a KSA by name (`principal://.../subject/ns/${TENANT_NAMESPACE}/sa/<KSA>`): every cluster of the project shares the Workload Identity pool, so those also match the same namespace in the project's other clusters. A UID belongs to one KSA in one cluster, so when a KSA is deleted and created again, grant its new UID and remove the grant to the old one. `patches/setup-storage.sh` grants KSAs of the `default` namespace this way, and only those: for another tenant, create its bucket and grants yourself (the script would also grant the `default` namespace's KSAs, and it stops on grants that it doesn't manage).
- **Security Guarantee**: Because tenants do not share a storage bucket, a compromised container or tenant in `tenant-b` cannot read, list, or overwrite checkpoints belonging to `tenant-a`, even if they attempt direct GCS API requests (within the limits in [What the Bucket's Policy Can't Keep Out](#what-the-buckets-policy-cant-keep-out)).

---

### Layout B: Shared Bucket with Managed Folders and `federatedP4SA`

When deploying a single shared GCS bucket across multiple tenants, GCS **hierarchical namespaces** and **managed folders** paired with GKE Pod Snapshots path-limited tokens (`federatedP4SA`) must be used:

- **Bucket Configuration**: The bucket is created with `--enable-hierarchical-namespace` and `--uniform-bucket-level-access`.
- **Path Separation**: Each tenant namespace configures a distinct subpath matching its namespace:
  - `tenant-a`: `spec.storage.location: "gs://shared-snapshots-bucket/tenant-a"`
  - `tenant-b`: `spec.storage.location: "gs://shared-snapshots-bucket/tenant-b"`
- **Token Source**: `spec.storage.tokenSource: "federatedP4SA"`. (Note: `tokenSource` is GKE Pod Snapshots only; the CRIU engine uses node agent STS credentials, see below).
- **IAM Setup**:
  1. **Zero Bucket-Wide Workload Grants**: Workload Service Accounts (`KSA`) are **never** granted bucket-level IAM roles (`roles/storage.objectUser` or `roles/storage.bucketViewer`) on the shared bucket. In multi-tenant mode, `patches/setup-storage.sh` removes the grant to the whole `default` namespace that earlier versions made, and stops on grants to KSAs by UID, such as single-tenant mode makes, with the commands that remove them.
  2. **GKE Node Agent Role**: The GKE node service account is granted `roles/storage.admin` on the bucket. Per official GKE Pod Snapshots documentation ("Prepare for Pod snapshots"), GKE node agents (`service-${PROJECT_NUMBER}@gcp-sa-gkenode.iam.gserviceaccount.com`) require `roles/storage.admin` on the bucket to manage bucket metadata and mint path-restricted session tokens for `federatedP4SA`:
     ```bash
     gcloud storage buckets add-iam-policy-binding "gs://${BUCKET_NAME}" \
       --member="serviceAccount:service-${PROJECT_NUMBER}@gcp-sa-gkenode.iam.gserviceaccount.com" \
       --role="roles/storage.admin"
     ```
  3. **Per-Namespace Managed Folders**: Managed folders are created best-effort for each tenant namespace (creation errors are swallowed, and folders receive no folder-level IAM bindings):
     ```bash
     gcloud storage managed-folders create "gs://${BUCKET_NAME}/tenant-a"
     gcloud storage managed-folders create "gs://${BUCKET_NAME}/tenant-b"
     ```
  4. **Path-Restricted Tokens**: At checkpoint/restore time, "token restricted to the managed folder" rests entirely on GKE's `federatedP4SA` scoping to the PSSC path: the GKE node agent mints a short-lived token restricted specifically to the tenant's configured storage location prefix (`gs://${BUCKET_NAME}/${TENANT_NAMESPACE}/`).
  5. Containers running in `tenant-b` cannot read, list, or overwrite checkpoints under `tenant-a`'s prefix because their issued credentials lack permission outside their own path.

---

### What the Bucket's Policy Can't Keep Out

The project is the boundary of both layouts. Whatever a bucket grants to KSAs, these still reach the checkpoints in it:

| Who | How |
|---|---|
| The GKE service agent, `service-${PROJECT_NUMBER}@container-engine-robot.iam.gserviceaccount.com` | Both layouts grant it `roles/storage.objectUser`. A project has one, which all its clusters share. |
| The GKE node service agent, `service-${PROJECT_NUMBER}@gcp-sa-gkenode.iam.gserviceaccount.com` | Layout B grants it `roles/storage.admin`, to mint path-restricted tokens. A project has one too. |
| The project's Owners, Editors and Viewers | A new bucket's legacy convenience bindings (`projectOwner`, `projectEditor` and `projectViewer` on the `roles/storage.legacy*` roles) let Viewers read objects, and Owners and Editors read and write them. `setup-storage.sh` leaves them in place. |
| The nodes' service account, if it is a project Editor (the default Compute Engine service account often is) | Through those bindings, and with it any workload that gets the node's credentials, for example on a node pool without the GKE metadata server. |
| Principals with storage roles on the project | Roles granted on the project, or above it, apply to every bucket in it. |
| Whoever can create Pods in a granted namespace | A Pod can run as any KSA of its namespace, including the granted ones. |

So keep clusters and cluster administrators that you don't trust in another project, run untrusted workloads as tenants of Layout B rather than in the `default` namespace of a single-tenant bucket, and run nodes as a service account without project roles such as Editor. A cluster that uses its fleet host project's Workload Identity pool needs grants with that project's number and pool: `setup-storage.sh` grants principals of the pool of `PROJECT_ID`. With fleet Workload Identity, clusters of other projects that join the fleet share the fleet host project's pool, so keep clusters that you don't trust out of the fleet too.

---

## CRIU Engine Storage Isolation Model

The CRIU snapshot engine (`engines/criu`) operates with dedicated node agent credentials rather than per-pod tokens:

1. **Node Agent STS Identity (#290)**: The CRIU daemonset agent obtains scoped Cloud Storage access via STS credentials bound to the CRIU engine service account.
2. **Namespace Path Scoping**: Storage path isolation within the shared bucket is enforced server-side:
   - `util.ParseStorageLocation` rejects dot-dot (`..`), dot (`.`), and empty (`//`) path segments, as well as whitespace inside path segments.
   - The controller and `pod-migration-storage-location` ValidatingAdmissionPolicy require `spec.storage.location` paths to be scoped to the namespace (`gs://<bucket>/<namespace>/...`).
   - The CRIU agent structures checkpoint archive keys as `<path>/<snapshot-name>/...`, confining objects to the tenant's namespace prefix.
3. **Cross-Namespace Restore Guardrail (#287)**: The `pod-migrate-psengine-restore-status` ValidatingAdmissionPolicy blocks unauthorized mutations to restore annotations (`pod-migrate.io/psengine-restore`), ensuring workloads in namespace B cannot trigger or spoof restores from namespace A checkpoints.

---

## Controller Guardrail: Conflicting & Un-Scoped Storage Locations

The `PodMigrationReconciler` automatically enforces cross-namespace storage location isolation:

1. **Namespace Scoping (Always Enforced)**: The controller always requires the storage location's first path segment to match `metadata.namespace` (`gs://<bucket>/<namespace>/...`) and have a non-empty path. Specifying a path belonging to another namespace, or targeting the root of a bucket that `--allow-bucket-root-storage-namespaces` doesn't bind to the namespace, is refused with condition `Ready=False` and reason `UnscopedStorageLocation` (or `InvalidStorageLocation` for syntax errors).
2. **Buckets Reserved for Bucket-Root Storage**: `--allow-bucket-root-storage-namespaces=<namespace>=<bucket>,...` binds a namespace to a bucket whose root (`gs://<bucket>` or `gs://<bucket>/`) it may use. The opt-in is only appropriate when exactly one namespace can create PodMigrations on that bucket, and the controller enforces that:
   - A bound bucket is reserved for its namespace. A `PodMigration` in any other namespace is refused any location on it, scoped or not, before any precedence comparison: `Ready=False`, reason `BucketReservedForRootStorage`, with a `Warning` event of the same reason. Its own storage objects are cleaned up once its in-flight migrations finish (at most `10m` later, the deletion deferral limit); until then its `PodSnapshotPolicy` is still in place, so new migrations in that namespace can still start and write to the bucket. The bound namespace's objects are untouched.
   - Each bucket can be bound to one namespace and each namespace to one bucket. A bucket bound to two namespaces is refused at startup.
   - A bound namespace may only use the root of its own bucket. On other buckets it keeps the `<namespace>/` prefix requirement, like every other namespace.
   - The admission policy rejects the bucket root regardless.
3. **Cross-Namespace Collision Safeguard**: Two properly scoped paths in different namespaces (e.g. `gs://shared-bucket/tenant-a/snapshots` and `gs://shared-bucket/tenant-b/snapshots`) never conflict because their first segments are disjoint, and a bucket-root location is only accepted on a bucket reserved for its namespace. So two `PodMigration`s in different namespaces that pass the checks above can't have overlapping locations; the collision check below stays purely as a defensive safeguard:
   - Status: `Ready=False` (in `enforce` mode) or `Ready=True` with a `StorageIsolationWarning` event (in `warn` mode).
   - Reason: `ConflictingStorageLocation`
   - Event: A `Warning` event with reason `ConflictingStorageLocation` (or `StorageIsolationWarning` in warn mode) is emitted on the conflicting `PodMigration`.
4. **Deterministic Singleton Precedence & Scoping Protection**: Only active singleton `PodMigration`s (or ones holding `StorageCleanupFinalizer` during teardown) that pass their own namespace check can block another namespace. An un-scoped or invalid PodMigration in namespace A cannot cause denial of service against namespace B. Demoted duplicates without finalizers in other namespaces cannot cause cross-namespace denial of service.
5. **Automatic Re-Evaluation**: When a `PodMigration` is created, deleted, or changes its storage location, `PodMigration`s in other namespaces that share the bucket are re-enqueued and re-evaluated, so a collision refused by the safeguard above clears once the older `PodMigration` is gone. A `BucketReservedForRootStorage` refusal depends only on the controller's flags, and clears only when the controller restarts without the binding.

---

## Upgrade Considerations & Release Note

### Breaking Change: Mandatory Storage Namespace Scoping

When upgrading to this release:

- **What breaks**: Any existing `PodMigration` resource specifying an un-scoped storage location (such as the legacy documentation sample `gs://<bucket>/snapshots` or a bucket root `gs://<bucket>`) fails namespace scoping validation.
  On upgrade, the controller marks `Ready=False` with reason `UnscopedStorageLocation`. Active in-flight migrations are permitted to drain (up to the deletion deferral window). Once drained, the controller cleans up the managed `PodSnapshotStorageConfig` (PSSC) and `PodSnapshotPolicy` (PSP) in that namespace.
  The eviction interception webhook (`eviction_webhook.go:380`) searches for a `Ready` PodMigration policy matching the pod; finding none, it logs a warning and permits standard cold pod evictions without checkpointing. **Live migration quietly stops for un-scoped namespaces.**
- **How to tell**:
  1. Inspect PodMigration status:
     ```bash
     kubectl get podmigrations -A
     ```
     Check for `READY: False` with reason `UnscopedStorageLocation`.
  2. Inspect Warning events:
     ```bash
     kubectl get events -A --field-selector reason=UnscopedStorageLocation
     kubectl get events -A --field-selector reason=BucketReservedForRootStorage
     ```
  3. Inspect controller logs:
     ```bash
     kubectl logs -n pod-migration-system deployment/pod-migration-controller | grep "Refusing un-scoped storage location"
     ```
- **How to update locations**:
  Update each `PodMigration` manifest so `spec.storage.location` begins with the object's namespace:
  ```yaml
  spec:
    storage:
      location: gs://<bucket>/<namespace>/snapshots
  ```
  (For example, in namespace `default`, change `gs://my-bucket/snapshots` to `gs://my-bucket/default/snapshots`).
  Once updated, the controller re-reconciles immediately, provisions the PSSC and PSP, and restores `Ready=True`.
- **Root Storage Opt-In & Deprecation of `--storage-isolation-mode`**:
  If operators intentionally dedicate an entire bucket to one namespace without path prefixes, they can bind that namespace to the bucket with `--allow-bucket-root-storage-namespaces` (comma-separated `<namespace>=<bucket>` entries, for example `--allow-bucket-root-storage-namespaces=team-a=team-a-snapshots`). This is only appropriate when exactly one namespace can create PodMigrations on that bucket, and the controller enforces it: the bucket is reserved for that namespace, and `PodMigration`s in other namespaces are refused any location on it (`Ready=False`, `BucketReservedForRootStorage`). Namespaces that aren't bound to a bucket are refused a bucket-root location (`Ready=False`, `UnscopedStorageLocation`) and keep the `<namespace>/` prefix requirement. The `pod-migration-storage-location` admission policy keeps rejecting the bucket root for every namespace, bound or not, so a bound namespace can only use it where that policy isn't deployed.
  Before binding a bucket, check that no other namespace has a `PodMigration` on it (`kubectl get podmigrations -A -o custom-columns=NS:.metadata.namespace,LOCATION:.spec.storage.location`): those are refused once the controller restarts with the binding, and can keep starting migrations into the bucket for up to `10m` while their in-flight migrations drain. Also check the bucket for objects other namespaces left under their prefixes, and wait for or delete leftover checkpoints: the bound namespace's bucket-root storage covers the whole bucket.
  `--allow-bucket-root-storage` (the earlier boolean) no longer allows any namespace by itself. If it is `true`, `--allow-bucket-root-storage-namespaces` must bind at least one namespace, or the controller refuses to start. A controller upgraded with only `--allow-bucket-root-storage=true` therefore fails at startup rather than either keeping the bucket root open to every namespace or quietly closing it; with the rolling update in `controller/deploy.yaml` (`maxUnavailable: 0`), the previous controller pods keep running until the flags are fixed. Bind the namespace that owns the bucket in `--allow-bucket-root-storage-namespaces` when upgrading.
  `--storage-isolation-mode` is deprecated and has no effect now that root storage buckets are reserved: `PodMigration`s that pass the scoping and reservation checks above cannot produce a cross-namespace collision. The controller logs a deprecation warning when the flag is set, and will remove it in a future release. The defensive conflict check continues to default to `warn` mode. Note that `--storage-isolation-mode` does NOT permit un-scoped paths (`gs://<bucket>/snapshots`); namespace scoping is enforced in all configurations.

---

## Operator Setup & Verification Checklist

Before onboarding multiple tenant namespaces to a shared cluster:

1. **Run `patches/setup-storage.sh`**, with `<CONTEXT>` the kubectl context of the cluster that uses the bucket:
   - For single-tenant dedicated bucket (default):
     ```bash
     GKE_KUBE_CONTEXT=<CONTEXT> ./patches/setup-storage.sh [PROJECT_ID] [BUCKET_NAME] [REGION] single-tenant
     ```
   - For multi-tenant shared bucket:
     ```bash
     GKE_KUBE_CONTEXT=<CONTEXT> ./patches/setup-storage.sh [PROJECT_ID] [BUCKET_NAME] [REGION] multi-tenant "tenant-a,tenant-b"
     ```
2. **Apply Admission Policy**:
   ```bash
   kubectl apply -f patches/storage-isolation-admission-policy.yaml
   ```
3. **Configure Namespace PodMigrations with Scoped Paths**:
   ```yaml
   apiVersion: podmigration.gke.io/v1alpha1
   kind: PodMigration
   metadata:
     name: tenant-a-migration
     namespace: tenant-a
   spec:
     storage:
       location: gs://my-shared-bucket/tenant-a/snapshots
       tokenSource: federatedP4SA
   ```
4. **Automated Verification**:
   Run the test suite to verify storage isolation:
   ```bash
   ./verification-suite/test_storage_multitenancy.sh --self-test
   ```
