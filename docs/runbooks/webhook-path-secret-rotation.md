# Rotating the Webhook Path Secrets

The controller serves each admission webhook only at its path followed by `/<secret>`, and answers `404` to any other path. There are two secrets:

- the **eviction** secret, for the eviction webhook (`veviction` in `validating-webhook-configuration`), the only webhook that creates objects, and
- the **mutating** secret, shared by the four webhooks in `mutating-webhook-configuration`.

Each secret lives in two places, which must match:

- its key (`eviction` or `mutating`) in the `pod-migration-webhook-path` Secret in `pod-migration-system`, which each controller replica reads at startup and reloads dynamically when it changes, and
- the paths of its webhooks, which the API server calls.

The controller dynamically reloads the mounted Secret (checked every 5s by default) and accepts both the active and previous secrets for a 10-minute grace period (`--webhook-path-secret-grace-period`). Rotating a secret means updating the Secret first, waiting until controller replicas reload it, and then updating the webhook configurations: webhook calls succeed continuously during the transition without controller restarts, provided configurations are updated before the grace period expires. Each secret can be rotated on its own.

## Alerts Covered

- **`PodMigrationWebhookRequestsRejected`**: see [If Webhook Requests Are Rejected](#7-if-webhook-requests-are-rejected).
- **`PodMigrationWebhookUnexpectedRequests`**: see [If Unexpected Requests Reach the Webhooks](#8-if-unexpected-requests-reach-the-webhooks).

## 1. When to Use This Runbook

- Someone who shouldn't have it may have seen a secret, for example in a copy of the filled-in install manifest, the Secret, or the webhook configurations. Rotate that secret, or both if you're not sure which.
- Webhook calls failed during a controller outage. When the API server can't reach a webhook, its error message includes the full webhook URL, and for the `failurePolicy: Fail` webhooks (`mpodgate` and `mpodfence`) that error goes back to the caller and into Events such as `FailedCreate`. Rotate the mutating secret. The eviction webhook fails open, so its URL stays out of those errors. The API server's own log still records the URL of every failed call, the eviction webhook's included: where people other than cluster administrators can read control plane logs, rotate both.
- Your policy requires changing them periodically. Rotate both.

## 2. Expected Operational Impact

With dynamic secret reloading and the dual-secret grace period, secret rotation avoids controller restarts and dropped requests during normal operations:

1. The Secret is updated first from the rendered manifest (`patches/fill-webhook-path-secrets.sh --rotate <which>`).
2. Controller replicas reload the new secret from the projected volume, while continuing to honor the previous secret for a grace period (default 10m, `--webhook-path-secret-grace-period`).
3. Once all replicas have logged the reload, the webhook configurations are updated to point to the new secret path.

Because the controller accepts both the active and previous secret during the grace period, webhook calls using the old path or the new path succeed with `200 OK`. However, two operational limits apply:

- **The grace timer starts when each replica reloads, not when the webhook configurations change.** Taking longer than `--webhook-path-secret-grace-period` (default 10m) between applying the Secret and applying the webhook configurations causes the old secret to expire on reloaded replicas. Any subsequent call to the old path answers `404`, which breaks `failurePolicy: Fail` webhooks (`mpodgate` and `mpodfence`).
- **A replica that restarts mid-rotation has no previous secret.** A replica starting up reads only the newly mounted secret from its volume; it does not inherit the previous in-memory secret. Any call routed to that restarted replica on the old path will answer `404` until webhook configurations are updated.

If the webhook configurations are updated before the controller replicas have reloaded the Secret, calls to un-reloaded replicas will get a `404` until the Secret is reloaded:

| Webhook                       | Secret   | `failurePolicy` | Effect if paths change before controller reloads                                                                               |
| ----------------------------- | -------- | --------------- | ------------------------------------------------------------------------------------------------------------------------------ |
| `veviction` (eviction)        | eviction | `Ignore`        | The eviction goes ahead without a migration (a cold eviction).                                                                 |
| `mpodgate` (gVisor Pods)      | mutating | `Fail`          | Creating a gVisor Pod in a managed namespace is refused. Workload controllers retry.                                           |
| `mpodgate-runc` (other Pods)  | mutating | `Ignore`        | The Pod is created without the scheduling gate; a replacement starts cold.                                                     |
| `mpodstatus` (Job Pod status) | mutating | `Ignore`        | A migrating Job Pod's exit code isn't rewritten: the Job counts the Pod as succeeded and doesn't recreate it.                  |
| `mpodfence` (fenced Pods)     | mutating | `Fail`          | A fenced source Pod's status updates are refused: it stays NotReady and can't finish deleting until the webhook answers again. |

Only the webhooks of the rotated secret are affected. Updating the Secret first and confirming that all replicas have reloaded avoids this window, subject to the two operational limits above (applying the webhook configurations before the grace period expires, and avoiding replica restarts mid-rotation).

Because the controller accepts both the active and previous secret during the grace period, webhook calls using the old path or the new path succeed with `200 OK`. However, two operational limits apply:

- **The grace timer starts when each replica reloads, not when the webhook configurations change.** Taking longer than `--webhook-path-secret-grace-period` (default 10m) between applying the Secret and applying the webhook configurations causes the old secret to expire on reloaded replicas. Any subsequent call to the old path answers `404`, which breaks `failurePolicy: Fail` webhooks (`mpodgate` and `mpodfence`).
- **A replica that restarts mid-rotation has no previous secret.** A replica starting up reads only the newly mounted secret from its volume; it does not inherit the previous in-memory secret. Any call routed to that restarted replica on the old path will answer `404` until webhook configurations are updated.

If the webhook configurations are updated before the controller replicas have reloaded the Secret, calls to un-reloaded replicas will get a `404` until the Secret is reloaded:

| Webhook                       | Secret   | `failurePolicy` | Effect if paths change before controller reloads                                                                               |
| ----------------------------- | -------- | --------------- | ------------------------------------------------------------------------------------------------------------------------------ |
| `veviction` (eviction)        | eviction | `Ignore`        | The eviction goes ahead without a migration (a cold eviction).                                                                 |
| `mpodgate` (gVisor Pods)      | mutating | `Fail`          | Creating a gVisor Pod in a managed namespace is refused. Workload controllers retry.                                           |
| `mpodgate-runc` (other Pods)  | mutating | `Ignore`        | The Pod is created without the scheduling gate; a replacement starts cold.                                                     |
| `mpodstatus` (Job Pod status) | mutating | `Ignore`        | A migrating Job Pod's exit code isn't rewritten, so it counts toward `backoffLimit`.                                           |
| `mpodfence` (fenced Pods)     | mutating | `Fail`          | A fenced source Pod's status updates are refused: it stays NotReady and can't finish deleting until the webhook answers again. |

Only the webhooks of the rotated secret are affected. Updating the Secret first and confirming that all replicas have reloaded avoids this window, subject to the two operational limits above (applying the webhook configurations before the grace period expires, and avoiding replica restarts mid-rotation).

## 3. Procedure

### Step 1: Pick a Quiet Moment

- No node is being drained or upgraded, so no eviction is turned cold.
- No migration is in flight:
  ```bash
  kubectl get podmigrationjobs -A
  ```
  Wait until none is `Pending`, `Snapshotting`, `Evicting` or `Restoring`.
- When rotating the mutating secret, avoid planned gVisor scale-ups in managed namespaces for the next few minutes.

### Step 2: Fill In the New Secret

Run these steps from a checkout of the release tag that the cluster runs, with the same `controller-install.yaml` (and, for the CRIU engine, the same `controller-overlay/` kustomization), so that only the secret changes. Keep the current secrets in your shell for a rollback:

```bash
OLD_EVICTION="$(kubectl -n pod-migration-system get secret pod-migration-webhook-path -o jsonpath='{.data.eviction}' | base64 --decode)"
OLD_MUTATING="$(kubectl -n pod-migration-system get secret pod-migration-webhook-path -o jsonpath='{.data.mutating}' | base64 --decode)"
(umask 077 && patches/fill-webhook-path-secrets.sh --rotate mutating < controller-install.yaml > controller-install.rendered.yaml)
# Or --rotate eviction, or --rotate both.
# CRIU: write the output to controller-overlay/controller-install.yaml instead, also under umask 077.
```

The script gives the secret that `--rotate` names a new value from `openssl rand -hex 32`, or the exported `EVICTION_WEBHOOK_PATH_SECRET` or `MUTATING_WEBHOOK_PATH_SECRET` (unset them first), and keeps the other one. The rendered file holds both secrets: keep it out of version control and shared storage, and delete it when you're done.

### Step 3: Apply the New Secret and Update Webhook Configurations

Apply the Secret first so controller replicas can reload it from the mounted volume without putting secrets on the command line:

> **Timeout and retry note:** If the wait loop below times out, re-run _only_ the wait loop with the original `APPLY_TIME`. Do not re-run Step 3 from the beginning (which resets `APPLY_TIME` and re-applies an unchanged Secret, so replicas that already reloaded won't log again) and do not re-run Step 2 with `--rotate` (which generates a second new secret, immediately evicting the original in-use secret from the controller's single previous-secret slot before the webhook configurations carry the first new value).
>
> **Compromise and leak note:** The previous secret remains accepted on each replica until its grace timer expires. If rotating because a secret was compromised or leaked, apply the webhook configurations below and then immediately restart the controller deployment (`kubectl -n pod-migration-system rollout restart deployment/pod-migration-controller`) so replicas discard the previous secret without waiting for grace expiry.

```bash
# Record apply timestamp in UTC ISO-8601 for log inspection:
APPLY_TIME="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"

# Extract and apply only the Secret from the rendered manifest:
awk '
  function flush() {
    if (doc ~ /(^|\n)kind:[ \t]*Secret(\n|$)/ && doc ~ /(^|\n)[ \t]*name:[ \t]*pod-migration-webhook-path(\n|$)/) printf "---\n%s", doc
    doc = ""
  }
  /^---[ \t]*$/ { flush(); next }
  { doc = doc $0 "\n" }
  END { flush() }
' controller-install.rendered.yaml | kubectl apply -f -
# CRIU: replace controller-install.rendered.yaml with controller-overlay/controller-install.yaml

# Kubelet typically projects Secret volume updates within 1-2 minutes.
# Wait until every controller replica logs the reload before updating webhook configurations:
(
  TIMEOUT_SECONDS=180
  pods="$(kubectl -n pod-migration-system get pods -l app=pod-migration-controller --field-selector=status.phase=Running -o jsonpath='{.items[*].metadata.name}')"
  if [ -z "${pods}" ]; then
    echo "ERROR: no running pod-migration-controller pods found" >&2
    exit 1
  fi
  for pod in $(printf '%s' "${pods}"); do
    echo "Waiting for ${pod} to reload secrets..."
    start_time="$(date +%s)"
    while true; do
      pod_start="$(kubectl -n pod-migration-system get pod "${pod}" -o jsonpath='{.status.startTime}' 2>/dev/null)" || true
      if [[ -n "${pod_start}" && "${pod_start}" > "${APPLY_TIME}" ]]; then
        echo "${pod} started after APPLY_TIME (loaded new secret at startup)."
        break
      fi
      logs="$(kubectl -n pod-migration-system logs "${pod}" -c manager --since-time="${APPLY_TIME}" 2>/dev/null)" || true
      if printf '%s\n' "${logs}" | grep -q "reloaded webhook path secrets"; then
        echo "${pod} reloaded."
        break
      fi
      if printf '%s\n' "${logs}" | grep -q "failed to reload webhook path secrets"; then
        echo "ERROR: ${pod} failed to reload webhook path secrets. Check replica logs: kubectl -n pod-migration-system logs ${pod} -c manager" >&2
        exit 1
      fi
      if (( $(date +%s) - start_time >= TIMEOUT_SECONDS )); then
        echo "ERROR: timed out waiting for ${pod} to reload webhook path secrets (if this pod restarted after ${APPLY_TIME}, check that it loaded the new secret at startup)" >&2
        exit 1
      fi
      sleep 5
    done
  done
)
```

Once all controller replicas have reloaded the secret, update the webhook configurations:

```bash
kubectl apply -f controller-install.rendered.yaml   # CRIU: kubectl apply -k controller-overlay/
```

Because each controller replica keeps accepting the previous secret for the grace period (`--webhook-path-secret-grace-period`), all webhook calls succeed continuously during the transition without controller restarts, as long as configurations are updated before the grace period expires and replicas do not restart mid-rotation (restarted replicas only load active secrets).

## 4. Verification

These checks never print a secret.

1. Every webhook path ends with its secret. The first `grep` prints `4`, the second `1`:
   ```bash
   EVICTION="$(kubectl -n pod-migration-system get secret pod-migration-webhook-path -o jsonpath='{.data.eviction}' | base64 --decode)"
   MUTATING="$(kubectl -n pod-migration-system get secret pod-migration-webhook-path -o jsonpath='{.data.mutating}' | base64 --decode)"
   : "${EVICTION:?is empty}" "${MUTATING:?is empty}"
   kubectl get mutatingwebhookconfiguration mutating-webhook-configuration \
     -o jsonpath='{.webhooks[*].clientConfig.service.path}' | tr ' ' '\n' | grep -cFf <(printf '/%s\n' "${MUTATING}")
   kubectl get validatingwebhookconfiguration validating-webhook-configuration \
     -o jsonpath='{.webhooks[*].clientConfig.service.path}' | tr ' ' '\n' | grep -cFf <(printf '/%s\n' "${EVICTION}")
   ```
   The rotated secret is new: `[ "${MUTATING}" != "${OLD_MUTATING}" ] && echo rotated` prints `rotated` (for the eviction secret, compare `EVICTION` and `OLD_EVICTION`).
2. The API server reaches the mutating webhooks: create a Pod labeled `pod-migration.gke.io/enabled: "true"` in a managed namespace (a gVisor Pod on Tracks A and C). It's admitted, and a gVisor Pod carries the cold-start bypass annotation `podsnapshot.gke.io/ps-name: ""`; an unlabeled Pod is left alone, so it shows nothing. Delete it afterwards.
3. On the controller's metrics endpoint, `controller_runtime_webhook_requests_total{webhook="/mutate-v1-pod-scheduling-gate"}` keeps rising, and so does `controller_runtime_webhook_requests_total{webhook="/validate-v1-pod-eviction"}` at the next eviction. `pod_migration_webhook_previous_secret_requests_total` tracks requests served using the previous secret during the grace period; once callers transition to the new paths, its increase drops to 0. `pod_migration_webhook_rejected_requests_total` stops rising once all replicas have reloaded and the webhook configurations are updated. A counter that keeps rising for a webhook means a caller still uses an old path: check that both webhook configurations were applied.

## 5. If the Controller Doesn't Start or Fails to Reload

The controller exits at startup when a secret is empty, still a placeholder, or not 32 to 128 lowercase letters, digits and `-`, starting and ending with a letter or digit, or when both secrets are the same. The log names the problem and the secret but never the value.

During dynamic reloads, `Reload()` similarly refuses invalid, empty, or overlapping secrets, or candidate secrets that collide with active or grace-period secrets of the other webhook. If a reload is refused, the replica logs an error (`failed to reload webhook path secrets: ...`) and retains the existing active secrets intact. Note that because the active secrets remain candidates, a refused swap continues to be refused on every periodic reloader tick until fresh, non-overlapping values are picked or the controller is restarted.

A new replica that exits doesn't replace a running one, so read the logs of every replica:

```bash
kubectl -n pod-migration-system logs -l app=pod-migration-controller -c manager --prefix --tail=-1 | grep "webhook path secret"
```

Fill in the manifest again as in Step 2, with `--rotate` naming the secret that the log names (picking fresh values if a swap was refused), apply the Secret and webhook configurations, and ensure running or crashed replicas restart with the valid secret (`kubectl -n pod-migration-system rollout restart deployment/pod-migration-controller`). Until a replica that knows the secrets in the webhook paths is ready, the webhooks fail as in the table in section 2.

## 6. Rollback

Fill in the manifest with the old secrets, then apply the Secret first, wait for replicas to reload it, and apply the webhook configurations as in Step 3:

```bash
(umask 077 && EVICTION_WEBHOOK_PATH_SECRET="${OLD_EVICTION}" MUTATING_WEBHOOK_PATH_SECRET="${OLD_MUTATING}" \
  patches/fill-webhook-path-secrets.sh --rotate both < controller-install.yaml > controller-install.rendered.yaml)
# CRIU: write the output to controller-overlay/controller-install.yaml instead, also under umask 077.

APPLY_TIME="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"
awk '
  function flush() {
    if (doc ~ /(^|\n)kind:[ \t]*Secret(\n|$)/ && doc ~ /(^|\n)[ \t]*name:[ \t]*pod-migration-webhook-path(\n|$)/) printf "---\n%s", doc
    doc = ""
  }
  /^---[ \t]*$/ { flush(); next }
  { doc = doc $0 "\n" }
  END { flush() }
' controller-install.rendered.yaml | kubectl apply -f -
# CRIU: replace controller-install.rendered.yaml with controller-overlay/controller-install.yaml

(
  TIMEOUT_SECONDS=180
  pods="$(kubectl -n pod-migration-system get pods -l app=pod-migration-controller --field-selector=status.phase=Running -o jsonpath='{.items[*].metadata.name}')"
  if [ -z "${pods}" ]; then
    echo "ERROR: no running pod-migration-controller pods found" >&2
    exit 1
  fi
  for pod in $(printf '%s' "${pods}"); do
    echo "Waiting for ${pod} to reload secrets..."
    start_time="$(date +%s)"
    while true; do
      pod_start="$(kubectl -n pod-migration-system get pod "${pod}" -o jsonpath='{.status.startTime}' 2>/dev/null)" || true
      if [[ -n "${pod_start}" && "${pod_start}" > "${APPLY_TIME}" ]]; then
        echo "${pod} started after APPLY_TIME (loaded new secret at startup)."
        break
      fi
      logs="$(kubectl -n pod-migration-system logs "${pod}" -c manager --since-time="${APPLY_TIME}" 2>/dev/null)" || true
      if printf '%s\n' "${logs}" | grep -q "reloaded webhook path secrets"; then
        echo "${pod} reloaded."
        break
      fi
      if printf '%s\n' "${logs}" | grep -q "failed to reload webhook path secrets"; then
        echo "ERROR: ${pod} failed to reload webhook path secrets. Check replica logs: kubectl -n pod-migration-system logs ${pod} -c manager" >&2
        exit 1
      fi
      if (( $(date +%s) - start_time >= TIMEOUT_SECONDS )); then
        echo "ERROR: timed out waiting for ${pod} to reload webhook path secrets (if this pod restarted after ${APPLY_TIME}, check that it loaded the new secret at startup)" >&2
        exit 1
      fi
      sleep 5
    done
  done
)
```

Once all controller replicas have reloaded the secret, update the webhook configurations:

```bash
kubectl apply -f controller-install.rendered.yaml   # CRIU: kubectl apply -k controller-overlay/
```

## 7. If Webhook Requests Are Rejected

`pod_migration_webhook_rejected_requests_total` counts rejected requests. A request whose path is a webhook's path followed by another secret, which is what a webhook configuration with a stale secret sends, counts under that webhook; any other path, a webhook's path without a secret included, counts as `unknown`. The `PodMigrationWebhookRequestsRejected` alert fires for a webhook on a controller replica (the `instance` label) when, over 15 minutes, the replica rejected some of that webhook's requests for carrying another secret and served none of them: the replica and the webhook configuration disagree on the secret.

During a rotation, replicas reload within minutes and accept previous secrets during grace, so it stays quiet. It can't see a controller build without the counter, such as the old replicas during the first upgrade to a release with the webhook path secrets: check that upgrade's rollout by hand.

1. Check that the webhook configurations and the Secret agree, as in [Verification](#4-verification) step 1.
2. If they agree, a replica may have failed to reload the Secret (check replica logs for `failed to reload webhook path secrets: ...`). A reload that was refused due to secret overlap continues to be refused on every tick until the Secret is updated with fresh values or the controller is restarted. If the Secret contains invalid or overlapping secrets, generate fresh secrets as in Step 2, apply the Secret, and wait for reload. Otherwise restart the controller deployment:
   ```bash
   kubectl -n pod-migration-system rollout restart deployment/pod-migration-controller
   ```
3. If they don't agree, a manifest was applied with other values, or without its placeholders filled in. Fill it in again with `patches/fill-webhook-path-secrets.sh` without `--rotate`, which keeps the Secret's values. If it reports that the Secret has no valid key, pass `--rotate` with the key it names, or `both`. Apply the Secret, wait for reload, and apply the configurations as in Step 3.
4. If they agree and every replica has reloaded the secret, the requests don't come from the API server. Where your cluster enforces NetworkPolicy, allow only the control plane to reach the controller's webhook port, 9443 (see [Restricting webhook access with NetworkPolicy](../webhook-network-policy.md)).

## 8. If Unexpected Requests Reach the Webhooks

The `PodMigrationWebhookUnexpectedRequests` alert (`info`) fires when, for 30 minutes, requests for a webhook that carry another secret keep getting a `404` while other calls to the same webhook succeed, or requests keep arriving on other paths (`webhook="unknown"`), a webhook's path without a secret included. A rotation's minute or two of rejected calls doesn't reach the alert.

1. Check that the webhook configurations and the Secret agree, as in [Verification](#4-verification) step 1. If the webhook configurations were reverted to plain paths without secrets, requests to those bare paths are rejected with `webhook="unknown"` (and never match `PodMigrationWebhookRequestsRejected`). Re-apply the configurations with `patches/fill-webhook-path-secrets.sh` as in Step 2 and Step 3.
2. A controller replica may have failed to reload the Secret. Check replica logs for reload errors (`failed to reload webhook path secrets`), or restart the deployment to force a clean reload:
   ```bash
   kubectl -n pod-migration-system rollout restart deployment/pod-migration-controller
   ```
3. Otherwise something other than the API server calls the webhook port. Look for another webhook configuration that still calls the controller, with paths it no longer serves, for example from an earlier install or under another name:
   ```bash
   kubectl get mutatingwebhookconfigurations,validatingwebhookconfigurations \
     -o jsonpath='{range .items[*]}{.kind}/{.metadata.name}{"\t"}{.webhooks[*].clientConfig.service.namespace}{"\n"}{end}' | grep pod-migration-system
   ```
   Only `mutating-webhook-configuration` and `validating-webhook-configuration` should be listed. Remove any other, or fill it in as in Step 2.
4. Where your cluster enforces NetworkPolicy, allow only the control plane to reach the controller's webhook port, 9443 (see [Restricting webhook access with NetworkPolicy](../webhook-network-policy.md)). With network policy logging, for example on GKE Dataplane V2, the denied connections then show where the requests come from.
5. If whatever sends the requests may have seen a secret (a compromise or leak), rotate it as in [Procedure](#3-procedure). **Important:** When rotating after a compromise, the previous secret must not remain valid during the grace period. Immediately after applying the new webhook configurations in Step 3, restart the controller deployment:
   ```bash
   kubectl -n pod-migration-system rollout restart deployment/pod-migration-controller
   ```
   Restarting the controller clears previous secrets from memory, immediately closing the exposure window.
