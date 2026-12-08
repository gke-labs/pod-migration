# Rotating the Webhook Path Secrets

The controller serves each admission webhook only at its path followed by `/<secret>`, and answers `404` to any other path. There are two secrets:

- the **eviction** secret, for the eviction webhook (`veviction` in `validating-webhook-configuration`), the only webhook that creates objects, and
- the **mutating** secret, shared by the four webhooks in `mutating-webhook-configuration`.

Each secret lives in two places, which must match:

- its key (`eviction` or `mutating`) in the `pod-migration-webhook-path` Secret in `pod-migration-system`, which each controller replica reads at startup and reloads dynamically when it changes, and
- the paths of its webhooks, which the API server calls.

The controller dynamically reloads the mounted Secret (checked every 5s by default) and accepts both the active and previous secrets for a 10-minute grace period (`--webhook-path-secret-grace-period`). Rotating a secret means updating the Secret first, waiting until controller replicas reload it, and then updating the webhook configurations: no controller restart and zero failed calls. Each secret can be rotated on its own.

## Alerts Covered

- **`PodMigrationWebhookRequestsRejected`**: see [If Webhook Requests Are Rejected](#7-if-webhook-requests-are-rejected).
- **`PodMigrationWebhookUnexpectedRequests`**: see [If Unexpected Requests Reach the Webhooks](#8-if-unexpected-requests-reach-the-webhooks).

## 1. When to Use This Runbook

- Someone who shouldn't have it may have seen a secret, for example in a copy of the filled-in install manifest, the Secret, or the webhook configurations. Rotate that secret, or both if you're not sure which.
- Webhook calls failed during a controller outage. When the API server can't reach a webhook, its error message includes the full webhook URL, and for the `failurePolicy: Fail` webhooks (`mpodgate` and `mpodfence`) that error goes back to the caller and into Events such as `FailedCreate`. Rotate the mutating secret. The eviction webhook fails open, so its URL stays out of those errors. The API server's own log still records the URL of every failed call, the eviction webhook's included: where people other than cluster administrators can read control plane logs, rotate both.
- Your policy requires changing them periodically. Rotate both.

## 2. Expected Operational Impact

With dynamic secret reloading and the dual-secret grace period, rotation is completely zero-downtime:

1. The Secret is updated first (or with `patches/fill-webhook-path-secrets.sh --rotate <which>`).
2. Controller replicas reload the new secret within seconds, while continuing to honor the previous secret for 10 minutes (`--webhook-path-secret-grace-period`).
3. The webhook configurations are updated to point to the new secret path.

Because the controller accepts both the active and previous secret during the grace period, webhook calls using the old path or the new path succeed with `200 OK`. No rollout restart is needed, evictions are not disrupted, and pod creations are not blocked.

If the webhook configurations are updated before the controller replicas have reloaded the Secret, calls to un-reloaded replicas will get a `404` until the Secret is reloaded:

| Webhook | Secret | `failurePolicy` | Effect if paths change before controller reloads |
| --- | --- | --- | --- |
| `veviction` (eviction) | eviction | `Ignore` | The eviction goes ahead without a migration (a cold eviction). |
| `mpodgate` (gVisor Pods) | mutating | `Fail` | Creating a gVisor Pod in a managed namespace is refused. Workload controllers retry. |
| `mpodgate-runc` (other Pods) | mutating | `Ignore` | The Pod is created without the scheduling gate; a replacement starts cold. |
| `mpodstatus` (Job Pod status) | mutating | `Ignore` | A migrating Job Pod's exit code isn't rewritten, so it counts toward `backoffLimit`. |
| `mpodfence` (fenced Pods) | mutating | `Fail` | A fenced source Pod's status updates are refused: it stays NotReady and can't finish deleting until the webhook answers again. |

Only the webhooks of the rotated secret are affected. Updating the Secret first and confirming reload eliminates this window entirely.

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

Update the Secret first so controller replicas can reload it:

```bash
# Update the Secret
kubectl -n pod-migration-system patch secret pod-migration-webhook-path --type=merge \
  -p "{\"data\":{\"secret\":\"$(echo -n "${NEW_SECRET}" | base64)\"}}"

# Wait a few seconds for controller replicas to reload it
sleep 10
kubectl -n pod-migration-system logs -l app=pod-migration-controller -c manager --prefix --tail=20 | grep "reloaded webhook path secret"
```

Once the controller replicas have reloaded the secret, update the webhook configurations:

```bash
kubectl apply -f controller-install.rendered.yaml   # CRIU: kubectl apply -k controller-overlay/
```

Because each controller replica keeps accepting the previous secret for a 10-minute grace period (`--webhook-path-secret-grace-period`), all webhook calls succeed continuously during the rotation without dropped requests or controller restarts.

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
3. On the controller's metrics endpoint, `controller_runtime_webhook_requests_total{webhook="/mutate-v1-pod-scheduling-gate"}` keeps rising, and so does `controller_runtime_webhook_requests_total{webhook="/validate-v1-pod-eviction"}` at the next eviction. `pod_migration_webhook_rejected_requests_total` stops rising once the rollout has finished. A counter that keeps rising for a webhook means a caller still uses its old path: check that both webhook configurations were applied.

## 5. If the Controller Doesn't Start

The controller exits at startup when a secret is empty, still a placeholder, or not 32 to 128 lowercase letters, digits and `-`, starting and ending with a letter or digit, or when both secrets are the same. The log names the problem and the secret but never the value. A new replica that exits doesn't replace a running one, so read the logs of every replica:

```bash
kubectl -n pod-migration-system logs -l app=pod-migration-controller -c manager --prefix --tail=-1 | grep "webhook path secret"
```

Fill in the manifest again as in Step 2, with `--rotate` naming the secret that the log names, apply it, then restart the controller as in Step 3. Until a replica that knows the secrets in the webhook paths is ready, the webhooks fail as in the table in section 2.

## 6. Rollback

Fill in the manifest with the old secrets, then apply it as in Step 3:

```bash
(umask 077 && EVICTION_WEBHOOK_PATH_SECRET="${OLD_EVICTION}" MUTATING_WEBHOOK_PATH_SECRET="${OLD_MUTATING}" \
  patches/fill-webhook-path-secrets.sh --rotate both < controller-install.yaml > controller-install.rendered.yaml)
```

## 7. If Webhook Requests Are Rejected

`pod_migration_webhook_rejected_requests_total` counts rejected requests. A request whose path is a webhook's path followed by another secret, which is what a webhook configuration with a stale secret sends, counts under that webhook; any other path, a webhook's path without a secret included, counts as `unknown`. The `PodMigrationWebhookRequestsRejected` alert fires for a webhook on a controller replica (the `instance` label) when, over 15 minutes, the replica rejected some of that webhook's requests for carrying another secret and served none of them: the replica and the webhook configuration disagree on the secret.

During a rotation, the old replicas are gone within one rollout, so it stays quiet. It can't see a controller build without the counter, such as the old replicas during the first upgrade to a release with the webhook path secrets: check that upgrade's rollout by hand.

1. Check that the webhook configurations and the Secret agree, as in [Verification](#4-verification) step 1.
2. If they agree, the replica started before the Secret last changed, for example when a manifest was applied with a new value and only some replicas restarted since: restart the controller as in Step 3.
3. If they don't agree, a manifest was applied with other values, or without its placeholders filled in. Fill it in again with `patches/fill-webhook-path-secrets.sh` without `--rotate`, which keeps the Secret's values. If it reports that the Secret has no valid key, pass `--rotate` with the key it names, or `both`. Apply it, and restart the controller as in Step 3.
4. If they agree and every replica started after the last change, the requests don't come from the API server. Where your cluster enforces NetworkPolicy, allow only the control plane to reach the controller's webhook port, 9443.

## 8. If Unexpected Requests Reach the Webhooks

The `PodMigrationWebhookUnexpectedRequests` alert (`info`) fires when, for 30 minutes, requests for a webhook that carry another secret keep getting a `404` while other calls to the same webhook succeed, or requests keep arriving on other paths (`webhook="unknown"`), a webhook's path without a secret included. A rotation's minute or two of rejected calls doesn't reach the alert.

1. A controller replica may have started before the Secret last changed, while the others restarted since. `PodMigrationWebhookRequestsRejected` then names the replica in its `instance` label; in Prometheus, `sum by (instance) (increase(pod_migration_webhook_rejected_requests_total[15m]))` shows which replicas reject requests. Restart the controller as in Step 3.
2. Otherwise something other than the API server calls the webhook port. Look for another webhook configuration that still calls the controller, with paths it no longer serves, for example from an earlier install or under another name:
   ```bash
   kubectl get mutatingwebhookconfigurations,validatingwebhookconfigurations \
     -o jsonpath='{range .items[*]}{.kind}/{.metadata.name}{"\t"}{.webhooks[*].clientConfig.service.namespace}{"\n"}{end}' | grep pod-migration-system
   ```
   Only `mutating-webhook-configuration` and `validating-webhook-configuration` should be listed. Remove any other, or fill it in as in Step 2.
3. If they agree, the Secret changed recently: check replica logs to verify that all replicas have reloaded it (`reloaded webhook path secrets`), and ensure the webhook configurations point to the new secret paths.
4. If they don't agree, a manifest was applied with another value or without the placeholder filled in. Re-render it with `patches/fill-webhook-path-secrets.sh` without `--rotate`, which keeps the Secret's values, and apply it as in Step 3.
5. If they agree and every replica started after the last change, the requests don't come from the API server. Where your cluster enforces NetworkPolicy, allow only the control plane to reach the controller's webhook port, 9443. With network policy logging, for example on GKE Dataplane V2, the denied connections then show where the requests come from.
6. If whatever sends the requests may have seen a secret, rotate it as in [Procedure](#3-procedure).
