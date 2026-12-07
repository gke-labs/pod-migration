# Rotating the Webhook Path Secret

The controller serves each admission webhook only at its path followed by `/<secret>`, and answers `404` to any other path. The same secret lives in two places, which must match:

- the `pod-migration-webhook-path` Secret in `pod-migration-system`, which each controller replica reads once at startup, and
- the paths in `mutating-webhook-configuration` (4 webhooks) and `validating-webhook-configuration` (1 webhook), which the API server calls.

Rotating the secret means changing both together and restarting the controller.

## Alerts Covered

- **`PodMigrationWebhookRequestsRejected`**: see [If Webhook Requests Are Rejected](#7-if-webhook-requests-are-rejected).

## 1. When to Use This Runbook

- Someone who shouldn't have it may have seen the secret, for example in a copy of the rendered install manifest, the Secret, or the webhook configurations.
- Webhook calls failed during a controller outage. When the API server can't reach a webhook, its error message includes the full webhook URL, and for `failurePolicy: Fail` webhooks that error goes back to the caller and into Events such as `FailedCreate`.
- Your policy requires changing it periodically.

## 2. Expected Operational Impact

Each controller replica knows only the secret it read at startup. From the moment the new paths are applied until the last old replica is gone (about one rolling restart, a minute or two with the default 2 replicas), some webhook calls reach a replica that doesn't know the new secret and get a `404`:

| Webhook | `failurePolicy` | Effect while it fails |
| --- | --- | --- |
| `veviction` (eviction) | `Ignore` | The eviction goes ahead without a migration (a cold eviction). |
| `mpodgate` (gVisor Pods) | `Fail` | Creating a gVisor Pod in a managed namespace is refused. Workload controllers retry. |
| `mpodgate-runc` (other Pods) | `Ignore` | The Pod is created without the scheduling gate; a replacement starts cold. |
| `mpodstatus` (Job Pod status) | `Ignore` | A migrating Job Pod's exit code isn't rewritten, so it counts toward `backoffLimit`. |
| `mpodfence` (fenced Pods) | `Fail` | A fenced source Pod's status updates are refused: it stays NotReady and can't finish deleting until the webhook answers again. |

Applying the new paths and restarting right away keeps that window to one rollout. Either order has a window, because a replica serves only the secret it started with.

## 3. Procedure

### Step 1: Pick a Quiet Moment

- No node is being drained or upgraded, so no eviction is turned cold.
- No migration is in flight:
  ```bash
  kubectl get podmigrationjobs -A
  ```
  Wait until none is `Pending`, `Snapshotting`, `Evicting` or `Restoring`.
- Avoid planned gVisor scale-ups in managed namespaces for the next few minutes.

### Step 2: Generate the New Secret and Re-Render the Manifest

Use the same `controller-install.yaml` (and, for the CRIU engine, the same `controller-overlay/` kustomization) that the cluster runs now, so that only the secret changes. Keep the current secret in your shell for a rollback:

```bash
OLD_SECRET="$(kubectl -n pod-migration-system get secret pod-migration-webhook-path -o jsonpath='{.data.secret}' | base64 -d)"
NEW_SECRET="$(openssl rand -hex 32)"
sed "s|<YOUR_WEBHOOK_PATH_SECRET>|${NEW_SECRET}|g" controller-install.yaml > controller-install.rendered.yaml
# CRIU: write the sed output to controller-overlay/controller-install.yaml instead.
```

The rendered file holds the secret: keep it out of version control and shared storage, and delete it when you're done.

### Step 3: Apply and Restart Right Away

```bash
kubectl apply -f controller-install.rendered.yaml   # CRIU: kubectl apply -k controller-overlay/
kubectl -n pod-migration-system rollout restart deployment/pod-migration-controller
kubectl -n pod-migration-system rollout status deployment/pod-migration-controller --timeout=5m
```

`kubectl apply` updates the Secret and both webhook configurations in one go. The restart makes every replica read the new secret.

## 4. Verification

These checks never print the secret.

1. Every webhook path ends with the new secret. The first command prints `4`, the second `1`:
   ```bash
   kubectl get mutatingwebhookconfiguration mutating-webhook-configuration \
     -o jsonpath='{.webhooks[*].clientConfig.service.path}' | tr ' ' '\n' | grep -c "/${NEW_SECRET}$"
   kubectl get validatingwebhookconfiguration validating-webhook-configuration \
     -o jsonpath='{.webhooks[*].clientConfig.service.path}' | tr ' ' '\n' | grep -c "/${NEW_SECRET}$"
   ```
2. The Secret holds the same value. This prints `match`:
   ```bash
   [ "$(kubectl -n pod-migration-system get secret pod-migration-webhook-path -o jsonpath='{.data.secret}' | base64 -d)" = "${NEW_SECRET}" ] && echo match || echo MISMATCH
   ```
3. The API server reaches the webhooks: create a Pod labeled `pod-migration.gke.io/enabled: "true"` in a managed namespace (a gVisor Pod on Tracks A and C). It's admitted, and a gVisor Pod carries the cold-start bypass annotation `podsnapshot.gke.io/ps-name: ""`; an unlabeled Pod is left alone, so it shows nothing. Delete it afterwards.
4. On the controller's metrics endpoint, `controller_runtime_webhook_requests_total{webhook="/mutate-v1-pod-scheduling-gate"}` keeps rising, and `pod_migration_webhook_rejected_requests_total` stops rising once the rollout has finished. A counter that keeps rising means a caller still uses an old path: check that both webhook configurations were applied.

## 5. If the Controller Doesn't Start

The controller exits at startup when the Secret's value is empty, still the `<YOUR_WEBHOOK_PATH_SECRET>` placeholder, or not 32 to 128 lowercase letters, digits and `-`, starting and ending with a letter or digit. The log names the problem but never the value. A new replica that exits doesn't replace a running one, so read the logs of every replica:

```bash
kubectl -n pod-migration-system logs -l app=pod-migration-controller -c manager --prefix --tail=-1 | grep "webhook path secret"
```

Re-render from Step 2 with a valid value and apply it again. Until a replica that knows the secret in the webhook paths is ready, the webhooks fail as in the table in section 2.

## 6. Rollback

Re-render the manifest with `${OLD_SECRET}` in place of `${NEW_SECRET}`, apply it, and restart the controller as in Step 3. The same window applies.

## 7. If Webhook Requests Are Rejected

`pod_migration_webhook_rejected_requests_total` counts requests on paths that don't end with the secret a controller replica started with. The `PodMigrationWebhookRequestsRejected` alert fires when, over 15 minutes, some requests were rejected and none succeeded, which is what a mismatch between the webhook configurations and the running controller looks like. During a rotation, the new replicas' requests succeed, so it stays quiet. It can't see a controller build without the counter, such as the old replicas during the first upgrade to a release with the webhook path secret: check that upgrade's rollout by hand.

1. Check that the webhook configurations and the Secret agree, without printing either value. The two counts are `4` and `1`:
   ```bash
   CURRENT="$(kubectl -n pod-migration-system get secret pod-migration-webhook-path -o jsonpath='{.data.secret}' | base64 -d)"
   kubectl get mutatingwebhookconfiguration mutating-webhook-configuration \
     -o jsonpath='{.webhooks[*].clientConfig.service.path}' | tr ' ' '\n' | grep -c "/${CURRENT}$"
   kubectl get validatingwebhookconfiguration validating-webhook-configuration \
     -o jsonpath='{.webhooks[*].clientConfig.service.path}' | tr ' ' '\n' | grep -c "/${CURRENT}$"
   ```
2. If they agree, the Secret changed after the controller started, for example when a manifest was re-applied with a new value: restart the controller as in Step 3.
3. If they don't agree, a manifest was applied with another value or without the placeholder filled in. Re-render it with the value you want to keep, apply it, and restart the controller as in Step 3.
4. If they agree and the controller started after the last change, the requests don't come from the API server. Where your cluster enforces NetworkPolicy, allow only the control plane to reach the controller's webhook port, 9443.
