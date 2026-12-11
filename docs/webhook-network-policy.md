# Restricting the Webhook Port with a NetworkPolicy

The controller's admission webhooks listen on port 9443 of the controller Pods, and only the API server needs to reach them. Where your cluster enforces NetworkPolicy, [`patches/webhook-network-policy.yaml`](../patches/webhook-network-policy.yaml) lets only the API server in on that port, and leaves the metrics port (8080) open as before. It narrows who can reach the port; [section 6](#6-what-it-doesnt-cover) lists what it can't keep out. It isn't part of the default install.

> [!WARNING]
> A policy that blocks the API server breaks the webhooks, and most of them fail quietly: evictions go ahead without a migration, and gVisor Pod creation in managed namespaces is refused. Check right after applying it ([section 4](#4-check-right-away)), and keep the rollback command of [section 5](#5-if-webhook-calls-are-blocked) at hand.

## 1. Before You Start

The cluster must enforce NetworkPolicy, with GKE Dataplane V2 (which always does) or with Calico (`--enable-network-policy`). Otherwise, NetworkPolicies are ignored and this one does nothing. To check:

```bash
gcloud container clusters describe <CLUSTER> --location <LOCATION> \
  --format='value(networkConfig.datapathProvider,networkPolicy.enabled)'
```

`ADVANCED_DATAPATH` in the first field means Dataplane V2; `True` in the second means Calico enforcement is on. See [GKE network policy](https://cloud.google.com/kubernetes-engine/docs/how-to/network-policy).

## 2. Where the API Server's Webhook Calls Come From

On most GKE clusters, the API server doesn't connect to Pods itself. It hands each webhook call to a `konnectivity-agent` Pod in `kube-system`, and that Pod opens the connection to the controller. So the controller sees the agent's Pod IP, not a control plane address, and the policy allows the agents by their labels. GKE's [kubectl troubleshooting guide](https://cloud.google.com/kubernetes-engine/docs/troubleshooting/kubectl) gives the same rule for workloads that the agents must reach. Check that your cluster runs the agents:

```bash
kubectl -n kube-system get deployment konnectivity-agent
```

If it doesn't, the shipped rule alone blocks the API server: allow the control plane range below instead. Running agents don't prove that the calls go through them, though: some private clusters still connect directly.

Private clusters that use VPC peering can still connect directly, from the control plane range (`masterIpv4CidrBlock`, a /28). They do on version 1.26 and earlier, and on clusters created before 2020-09-17 whose control plane IP address hasn't been rotated since that date. GKE moves the others to Konnectivity on version 1.27 and later, gradually for existing clusters (see the [GKE release notes](https://cloud.google.com/kubernetes-engine/docs/release-notes)). So on any cluster that uses VPC peering, allow the range too:

| Cluster | Webhook calls come from | Allow |
| --- | --- | --- |
| Public | `konnectivity-agent` Pods | The shipped rule |
| Private, with Private Service Connect | `konnectivity-agent` Pods | The shipped rule |
| Private, with VPC peering | `konnectivity-agent` Pods, or the control plane range (see above) | The shipped rule and the control plane range |

To tell them apart:

```bash
gcloud container clusters describe <CLUSTER> --location <LOCATION> \
  --format='value(privateClusterConfig.peeringName,privateClusterConfig.masterIpv4CidrBlock)'
```

- If the first field is empty, the cluster doesn't use VPC peering, and the shipped rule is enough.
- If it's set, uncomment the `ipBlock` in `patches/webhook-network-policy.yaml` and set its `cidr` to the range in the second field. When the API server connects directly, GKE's firewall rules also keep it from reaching port 9443 unless you add a rule; see [GKE network isolation](https://cloud.google.com/kubernetes-engine/docs/how-to/latest/network-isolation).
- On other clusters, allow wherever the API server's calls come from. On kind, for example, that's the control plane node's IP.

> [!CAUTION]
> With Calico, an `ipBlock` matches Pod traffic too: never widen the range, for example to `0.0.0.0/0` or the Pod range, or every Pod can reach the webhooks again. With Dataplane V2, an `ipBlock` never matches Pod traffic, which is why the agents are allowed by label.

## 3. Apply

Pick a quiet time: not during a node drain or a cluster upgrade, and when `kubectl get podmigrationjobs -A` shows no job in progress (`Pending`, `Snapshotting`, `Evicting` or `Restoring`). The check in section 4 restarts the controller, and if the policy blocks the API server, the webhooks fail from the moment you apply it (on some dataplanes, from that restart) until you roll back.

First run the probe of [section 4](#4-check-right-away), step 2, once. Without the policy, it prints `404`, which shows that the probe itself works.

Then, from the checkout of the release tag (Step 1 of the install guide):

```bash
kubectl apply -f patches/webhook-network-policy.yaml
```

## 4. Check Right Away

1. The API server still reaches the webhooks. On some dataplanes, such as Calico, connections that were open before the policy keep working even when it blocks new ones, so first restart the controller and wait until its old Pods are gone, which closes those connections:
   ```bash
   OLD="$(kubectl -n pod-migration-system get pods -l app=pod-migration-controller -o name)"
   kubectl -n pod-migration-system rollout restart deployment/pod-migration-controller
   kubectl -n pod-migration-system rollout status deployment/pod-migration-controller
   kubectl -n pod-migration-system wait --for=delete ${OLD} --timeout=90s
   ```
   If the policy blocks the API server, the webhooks fail by now, while you watch, rather than later, for example at the next controller restart. Have the rollback command of [section 5](#5-if-webhook-calls-are-blocked) ready. Then make a server-side dry run of an opted-in Pod in a managed namespace. It comes back with the cold-start bypass annotation, which only the webhook adds; nothing is created:
   ```bash
   kubectl -n <MANAGED_NAMESPACE> run np-check --image=busybox:1.36 --restart=Never \
     --labels=pod-migration.gke.io/enabled=true --dry-run=server -o yaml | grep -F 'podsnapshot.gke.io/ps-name'
   ```
   It prints `podsnapshot.gke.io/ps-name: ""`. If, after 5 seconds or more, it prints nothing (or only `Warning:` lines), the policy blocks the API server: roll back. Of the controller's webhooks, the test Pod only matches `mpodgate-runc`, whose `failurePolicy: Ignore` lets it through without the annotation once its 5-second timeout runs out. An error that names `webhook-service.pod-migration-system.svc` means the same: roll back. It only shows up where a webhook or admission policy that runs earlier gives the Pod `runtimeClassName: gvisor`. Any other error is about the test Pod, for example from Pod Security or a quota: fix it or use another managed namespace, and run the dry run again.
2. Other Pods can't reach the port. From a namespace that isn't managed, this request times out: curl prints `000` and `curl: (28)`, and kubectl reports that the Pod ended with an error, as expected. Without the policy, it prints `404`. The Pod can finish before kubectl attaches to it, so kubectl may also warn that it couldn't attach and print `404` twice; that's harmless. Any other curl error, such as `(6)` for a name that doesn't resolve, means the probe didn't get as far as the policy. If kubectl can't create the Pod because the new namespace has no `default` ServiceAccount yet, run the whole block again:
   ```bash
   NS="np-probe-$(date +%s)"
   kubectl create namespace "${NS}" &&
     kubectl -n "${NS}" run probe --rm -i --restart=Never --image=curlimages/curl:8.17.0 -- \
       curl -sSk -m 5 -o /dev/null -w '%{http_code}\n' https://webhook-service.pod-migration-system.svc/
   kubectl delete namespace "${NS}"
   ```
3. At the next drain, `controller_runtime_webhook_requests_total{webhook="/validate-v1-pod-eviction"}` keeps rising on the controller's metrics, and migrations still restore warm.

## 5. If Webhook Calls Are Blocked

A blocked connection is dropped, so the API server waits for each webhook's timeout. That's worse than a stopped controller, whose refused connections fail at once:

| Webhook | `failurePolicy` | Timeout | While blocked |
| --- | --- | --- | --- |
| `veviction` (eviction) | `Ignore` | 10s | Each eviction waits up to 10 seconds, then goes ahead without a migration. |
| `mpodgate` (gVisor Pods) | `Fail` | 5s | Creating a gVisor Pod in a managed namespace fails. |
| `mpodgate-runc` (all Pods) | `Ignore` | 5s | Every Pod creation in a managed namespace, opted in or not, waits at least 5 seconds, which slows rollouts and scale-ups. The Pods are created without the scheduling gate, so a replacement starts cold, and without the cold-start bypass, so a scale-up of a custom gVisor runtime class can come back from a leftover snapshot (#151). |
| `mpodstatus` (opted-in Pod status) | `Ignore` | 5s | Every status write of an opted-in Pod, in any namespace, waits 5 seconds. A migrating Job Pod's status isn't rewritten to `Failed` (exit code 137), so its Job counts it as succeeded and doesn't recreate it. |
| `mpodfence` (fenced Pods) | `Fail` | 5s | A fenced Pod's status writes are refused, the controller's own included: it keeps the status it had (NotReady if it was fenced before) and can't finish deleting. |

Because the kubelet writes Pod statuses one at a time, `mpodstatus`'s waits also hold up status updates, readiness included, of the other Pods on the same node.

Roll back, then check where the calls come from ([section 2](#2-where-the-api-servers-webhook-calls-come-from)) and apply again:

```bash
kubectl -n pod-migration-system delete networkpolicy pod-migration-controller-ingress
```

While calls were blocked, any request that went through `mpodgate` or `mpodfence` failed with an error that shows the mutating webhooks' URL, path secret included. If that happened, rotate that secret ([Rotating the webhook path secrets](runbooks/webhook-path-secret-rotation.md)).

A NetworkPolicy in `kube-system` that limits the Konnectivity agents' egress blocks webhook calls too; the kubectl troubleshooting guide above covers it.

## 6. What It Doesn't Cover

- Only connections into the controller Pods: the controller's own connections to the API server aren't affected.
- A NetworkPolicy never blocks traffic from a Pod's own node, so processes on a node that runs a controller replica, and Pods there that use the host network, can still reach the port. Host network Pods on other nodes are blocked like any other Pod; with Dataplane V2, no rule can even select them.
- Anyone who can create Pods in `kube-system`, or label them, can match the agents' labels.
- NetworkPolicies add up: if another policy that selects the controller Pods allows port 9443 from more sources, this one doesn't take that back. To see them all: `kubectl -n pod-migration-system get networkpolicy`.
- Anyone allowed to use `pods/proxy` or `services/proxy` in `pod-migration-system` reaches the port through the API server and the agents. `kubectl port-forward` doesn't use the Pod network, so no NetworkPolicy applies to it. In Kubernetes RBAC, the default `edit`, `admin` and `cluster-admin` roles allow both. On GKE, so do IAM roles such as Kubernetes Engine Developer and Kubernetes Engine Admin, in every namespace.
- The metrics port stays open to any source, as without the policy. To narrow it, add a `from` with your Prometheus namespace to the port 8080 rule (for Google Cloud Managed Service for Prometheus, that's `gmp-system`). Keep the agents' peer there too, and the control plane range if you allowed it on port 9443: tools that read metrics through the API server's Pod proxy, such as `tools/pmprofiler`, arrive the same way as webhook calls. `kubectl port-forward` keeps working either way.
- The CRIU engine's own webhook (`/psengine-restore-inject` in `pod-migration-criu-system`) isn't covered; [#387](https://github.com/gke-labs/pod-migration/issues/387) tracks it.
