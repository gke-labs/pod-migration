# CRIU Archive Signing Key Immediate Replacement

## Alerts Covered

None (operator-initiated incident response procedure; see [the planned key rotation procedure](../../engines/criu/README.md#archive-signing) for routine, zero-disruption rotation).

---

## 1. When to Use This Runbook

Use this runbook when the CRIU engine's archive signing key (`pod-migrate-archive-signing-keys`) may have been exposed—for example, if a node running `pod-migrate-agent` was compromised, or an unauthorized principal gained `get` access to Secrets in `pod-migration-criu-system`.

| Procedure | Old Key Handling | Impact on In-Flight Migrations | Reference |
| --- | --- | --- | --- |
| **Planned rotation** | Kept in the Secret alongside the new key until existing archives expire | None (zero cold starts) | [`engines/criu/README.md` ("Rotating the key")](../../engines/criu/README.md#archive-signing) |
| **Immediate replacement (this runbook)** | Removed from the Secret at once | In-flight checkpoints fail (sources thaw); replacements waiting on old-key archives cold-start with `ArchiveSignatureInvalid` | This document |

Because `(*Keyring).Open` accepts an archive signed with **any** key present in the `pod-migrate-archive-signing-keys` Secret, adding a new key without removing the compromised key does not revoke trust in the old key. Furthermore, `pod-migrate-agent` reads the Secret only at startup (`loadArchiveKeys`), so every agent pod must be restarted for the change to take effect.

---

## 2. Expected Operational Impact

- **Checkpoints in flight:** Checkpoints interrupted by agent restarts or failing to sign fail before committing and their source pods are thawed.
- **Restores waiting on old-key archives:** Restoring agents no longer hold the old key, so `(*Keyring).Open` fails closed with reason `ArchiveSignatureInvalid` (`pod-migrate.io/psengine-restore=failed`, `pod-migrate.io/psengine-restore-reason=ArchiveSignatureInvalid`). Replacement pods fall back to a cold start, and their `PodMigrationJob`s conclude `SucceededWithoutRestore` with condition reason `FallbackToColdStart`.

---

## 3. Immediate Replacement Procedure

### Step 0: Remediate the Cause Before Rolling the New Key

The order of operations is critical: **remediate the exposure path before generating or deploying the new key**. Rolling out a new key while the compromise vector remains active immediately exposes the new key to the same adversary.

1. **If a node running `pod-migrate-agent` was compromised:**
   Permanently remove the compromised VM instance from the cluster before generating the new key.

   > [!WARNING]
   > Do **not** run `kubectl drain` on the node while it still carries `pod-migrate.io.node-restriction.kubernetes.io/criu-node=true`.
   > In routine node removal ([Removing a node from CRIU](../../engines/criu/README.md#removing-a-node-from-criu)), the node is drained first so pods migrate warm and the agent cleans up restored container resources. For a compromised node, this order is dangerous: draining while opted in live-migrates workloads off the compromised host via CRIU checkpoints signed by that node's agent and restores them on healthy nodes, which still trust the old signing key. That risks executing untrusted archives signed by a compromised agent or moving potentially compromised workload memory onto clean nodes. Furthermore, local cleanup does not matter on a host that is about to be destroyed.

   Choose one of the following containment options:

   - **Delete the VM directly without draining (recommended during active compromise):**
     Delete the underlying virtual machine instance from its cloud provider or node pool (e.g. via `gcloud compute instances delete` or by removing the instance from its instance group / node pool).

     > [!IMPORTANT]
     > Deleting the VM is the required containment step. Running only `kubectl delete node` removes only the Kubernetes Node API object while the underlying VM and its credentials continue running, allowing the kubelet to re-register the node (which would regain the opt-in label if the node pool carries `--node-labels=pod-migrate.io.node-restriction.kubernetes.io/criu-node=true`). After the VM is deleted, run `kubectl delete node <compromised-node>` only if needed to clean up any leftover Node object.

   - **Or, if workloads must be rescheduled first:**
     Take this path only if you're sure the node isn't actually under an attacker's control, because steps 2 and 3 trust its kubelet to stop the agent and the pods; otherwise delete the VM directly, as above.
     1. Remove the CRIU opt-in label:
        ```bash
        kubectl label node <compromised-node> pod-migrate.io.node-restriction.kubernetes.io/criu-node-
        ```
     2. Confirm that no `pod-migrate-agent` pod remains running on the node:
        ```bash
        kubectl get pods -n pod-migration-criu-system -l app=pod-migrate-agent --field-selector spec.nodeName=<compromised-node>
        ```
        With the label removed, `pod-migrate-agent` terminates on that node so it stops mounting the signing key Secret. Any evictions from that node skip CRIU migration (`MigrationSkippedIneligible`) and restart cold, and restore placement ceases selecting this node.
     3. Cordon and drain the node:
        ```bash
        kubectl cordon <compromised-node>
        kubectl drain <compromised-node> --ignore-daemonsets --delete-emptydir-data
        ```
     4. Delete the underlying VM instance from its node pool / cloud provider, and clean up any leftover Node object with `kubectl delete node <compromised-node>`.

2. **If an unauthorized principal gained access to Secrets in `pod-migration-criu-system`:**
   - Audit and revoke RBAC `RoleBinding` or `ClusterRoleBinding` resources granting `get`, `list`, or `watch` on `secrets`, `pods/exec`, or pod creation (`pods` create) in `pod-migration-criu-system`, as any of these permissions can be used to read or exfiltrate the mounted Secret.
   - Revoke any excessive cloud IAM or workload identity bindings that allowed unauthorized token generation or pod exec access in `pod-migration-criu-system`.

Only after the access pathway is closed, proceed with generating and deploying the replacement key.

### Step 1: (Optional) Pause Node Drains and CRIU Migrations

To minimize the number of migrations hitting cold-start fallbacks while the DaemonSet rolls:

1. Pause node drains or cordon/drain automation targeting CRIU-enabled nodes.
2. Optionally, let brief in-flight CRIU migrations settle or pause new migration triggers before replacing the key. If the key is actively compromised, proceed directly to Step 2 without waiting.

### Step 2: Generate a New Key and Replace the Whole Secret

Create a new key under a new key ID (letters, digits, `.`, `_`, and `-`, up to 63 characters, starting with a letter or digit; at least 32 bytes) and replace the entire `pod-migrate-archive-signing-keys` Secret so it holds **only** the new key.

> [!CAUTION]
> Do **not** use `kubectl apply` to update the Secret. Three-way merge with `kubectl apply` can retain old `data` keys that are omitted from the new manifest (for example, if the Secret was originally created with `kubectl create secret`). Use `kubectl replace` (or delete and recreate the Secret).

```bash
NEW_KEY_ID="k-$(date -u +%Y%m%d%H%M%S)"

kubectl create secret generic pod-migrate-archive-signing-keys \
  -n pod-migration-criu-system \
  --from-literal="${NEW_KEY_ID}=$(openssl rand -base64 48)" \
  --dry-run=client -o yaml | kubectl replace -f -
```

Check the Secret afterwards to verify that it holds **only** the new key ID and no old keys remain (printing only key IDs to avoid exposing secret data in terminal scrollback or logs):

```bash
kubectl -n pod-migration-criu-system get secret pod-migrate-archive-signing-keys \
  -o go-template='{{range $k, $v := .data}}{{$k}}{{"\n"}}{{end}}'
```

Confirm the output lists only `${NEW_KEY_ID}`. You can also run `kubectl -n pod-migration-criu-system describe secret pod-migrate-archive-signing-keys` to inspect key byte counts without revealing values.

### Step 3: Update `--archive-signing-key-id` and Roll Out `pod-migrate-agent`

`pod-migrate-agent` uses `--archive-signing-key-id` to choose which key signs new archives. If `--archive-signing-key-id` still names the removed key ID, the agent logs `NO ACTIVE ARCHIVE SIGNING KEY` and fails every checkpoint before freezing its source.

Choose one of the following:

- **Point `--archive-signing-key-id` at the new key ID:**
  The shipped `deploy/deploy.yaml` agent container sets no `args` by default. Add the flag with an `"op":"add"` patch:

  ```bash
  kubectl -n pod-migration-criu-system patch daemonset pod-migrate-agent --type=json \
    -p="[{\"op\":\"add\",\"path\":\"/spec/template/spec/containers/0/args\",\"value\":[\"--archive-signing-key-id=${NEW_KEY_ID}\"]}]"
  ```

  *(If the container already defines `args`—for example to pass other flags such as `--api-group`—use `"op":"replace"` instead, and include any existing flags in `value`.)*

- **Or drop `--archive-signing-key-id`** when the Secret holds only one key (if no other `args` are needed, remove `args`; otherwise remove only `--archive-signing-key-id` from `args`):

  ```bash
  kubectl -n pod-migration-criu-system patch daemonset pod-migrate-agent --type=json \
    -p='[{"op":"remove","path":"/spec/template/spec/containers/0/args"}]'
  ```

If you did not modify the `DaemonSet` template (for example, `--archive-signing-key-id` was already unset and only one key is in the Secret), restart the DaemonSet so every agent reloads the Secret from disk:

```bash
kubectl -n pod-migration-criu-system rollout restart ds/pod-migrate-agent
```

Wait for the rollout to complete across all nodes:

```bash
kubectl -n pod-migration-criu-system rollout status ds/pod-migrate-agent
```

> [!NOTE]
> Revocation is complete across the cluster only once `rollout status` finishes. Because the `DaemonSet` defaults to rolling update (`maxUnavailable: 1`), un-rolled agents continue to accept archives signed with the old key until their pod restarts. During the rollout window, migrations between rolled and un-rolled nodes fall back to a cold start in both directions (an un-rolled agent refuses archives signed with the new key, and a rolled agent refuses archives signed with the old key).
>
> **Faster path for active compromise:** To complete revocation immediately across the entire cluster without waiting for sequential rolling updates, delete all `pod-migrate-agent` pods simultaneously after updating the Secret and DaemonSet:
> ```bash
> kubectl -n pod-migration-criu-system delete pod -l app=pod-migrate-agent
> ```
> In-flight migrations are already expected to fall back to a cold start during key replacement, and each restarted agent thaws any source container that an interrupted checkpoint left frozen.

---

## 4. Verification

### Step 1: Confirm Agent Startup Logs List Only the New Key ID

Inspect the logs of each `pod-migrate-agent` pod to ensure every agent reloaded the new key and none encountered errors:

```bash
for p in $(kubectl -n pod-migration-criu-system get pods -l app=pod-migrate-agent -o name); do
  echo "=== $p ==="
  kubectl -n pod-migration-criu-system logs "$p" | grep -E "archive signing keys loaded|NO ACTIVE ARCHIVE SIGNING KEY|ARCHIVE SIGNING KEYS NOT LOADED"
done
```

Verify that each pod outputs `"archive signing keys loaded"` with `keyIDs` containing **only** `[${NEW_KEY_ID}]` and `signingKeyID` equal to `${NEW_KEY_ID}`—and that no pod prints `NO ACTIVE ARCHIVE SIGNING KEY` or `ARCHIVE SIGNING KEYS NOT LOADED`.

### Step 2: Verify a Test Migration Restores Warm

Run a test `PodMigrationJob` for an eligible CRIU workload and inspect its phase and restore condition:

```bash
kubectl get pmj <test-pmj-name> -n <namespace> -o jsonpath='{.status.phase}{"\t"}{.status.conditions[?(@.type=="Restored")].reason}{"\n"}'
```

How to interpret the output:
- **Warm restore (expected):** `.status.phase` is `Succeeded`, and the `Restored` condition reason is `RestoreVerified` (or `RestoreInferred`).
- **Cold start fallback (failure):** `.status.phase` is `SucceededWithoutRestore`, and the `Restored` condition reason is `FallbackToColdStart` (for example when an archive was signed with an unrecognized key).

You can also check the replacement pod's restore annotations directly:

```bash
kubectl get pod <replacement-pod> -n <namespace> -o jsonpath='{.metadata.annotations.pod-migrate\.io/psengine-restore}{"\t"}{.metadata.annotations.pod-migrate\.io/psengine-restore-reason}{"\n"}'
```

On a successful warm restore, `pod-migrate.io/psengine-restore` is `restored` and `pod-migrate.io/psengine-restore-reason` is empty (if restore failed due to signature verification, `pod-migrate.io/psengine-restore` is `failed` with reason `ArchiveSignatureInvalid`).

*(If you paused node drains in Step 1, resume them after verification succeeds.)*

---

## 5. Post-Replacement Cleanup & Incident Follow-Up

1. **Delete old-key archives from storage:**
   Archives signed with the old key can no longer be restored, but they still hold process memory contents (including credentials, keys, and session data). Delete them:
   - **Via Kubernetes `PodSnapshot` objects:** Deleting the CRIU `PodSnapshot` objects created before the key replacement lets the engine controller's `pod-migrate.io/archive-cleanup` finalizer delete `manifest.json`, `checkpoint.tar`, and `spec.json` from the bucket:
     ```bash
     kubectl get podsnapshots.criu.podmigration.gke.io -A
     kubectl delete podsnapshots.criu.podmigration.gke.io <snapshot-name> -n <namespace>
     ```
   - **Directly in the GCS bucket:** For any archives whose `PodSnapshot` was already deleted (or abandoned with `ArchiveDeleteAbandoned`), delete the objects directly in the bucket under `gs://<bucket>/<path>/<snapshot>/`.

2. **If a node running `pod-migrate-agent` was compromised:**
   - **Treat the agent's bucket credentials from that node as exposed:** The agent's projected service account token (`pod-migration-criu-system/pod-migrate-agent`) and any STS access token exchanged from it last up to **1 hour each** (`expirationSeconds: 3600`). Consequently, tokens exfiltrated from the node remain valid past the time the node is removed from the cluster.
   - **Review bucket access logs:** Audit Cloud Storage access logs and Cloud Audit Logs for unauthorized object reads, writes, or deletes during the exposure window, extending the audit window by at least 1 hour beyond when the compromised node was removed or deleted.
   - **Do not bring the compromised node back into the cluster** until it has been completely reprovisioned or reimaged.
