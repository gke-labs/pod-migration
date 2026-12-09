# Restricting the Webhook Port with a NetworkPolicy

The controller's admission webhooks listen on port 9443 of the controller Pods, and only the API server needs to reach them. Where your cluster enforces NetworkPolicy, [`patches/webhook-network-policy.yaml`](../patches/webhook-network-policy.yaml) lets only the API server's webhook calls in on that port, and leaves the metrics port (8080) open as before. It narrows who can reach the port; [section 6](#6-what-it-doesnt-cover) lists what it can't keep out. It isn't part of the default install.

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

If it doesn't, the shipped rule alone blocks the API server: allow the control plane range below instead.

Private clusters that use VPC peering can still connect directly, from the control plane range (`masterIpv4CidrBlock`, a /28): GKE moves them to Konnectivity on version 1.27 and later, gradually for existing clusters. For those, allow the range too:

| Cluster | Webhook calls come from | Allow |
| --- | --- | --- |
| Public | `konnectivity-agent` Pods | The shipped rule |
| Private, with Private Service Connect | `konnectivity-agent` Pods | The shipped rule |
| Private, with VPC peering | `konnectivity-agent` Pods, or the control plane range until GKE moves the cluster to Konnectivity | The shipped rule and the control plane range |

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

From the checkout of the release tag (Step 1 of the install guide):

```bash
kubectl apply -f patches/webhook-network-policy.yaml
```

## 4. Check Right Away

1. The API server still reaches the webhooks. A server-side dry run of an opted-in Pod in a managed namespace comes back with the cold-start bypass annotation, which only the webhook adds; nothing is created. Run it a few times, since each run reaches one controller replica:
   ```bash
   kubectl -n <MANAGED_NAMESPACE> run np-check --image=busybox:1.36 --restart=Never \
     --labels=pod-migration.gke.io/enabled=true --dry-run=server -o yaml | grep -F 'podsnapshot.gke.io/ps-name'
   ```
   Each run prints `podsnapshot.gke.io/ps-name: ""`. If one prints nothing, the policy blocks the API server: roll back.
2. Other Pods can't reach the port. From a namespace that isn't managed, this request times out and prints `000`; without the policy, it prints `404`:
   ```bash
   NS="np-probe-$(date +%s)"
   kubectl create namespace "${NS}" &&
     kubectl -n "${NS}" run probe --rm -i --restart=Never --image=curlimages/curl:8.17.0 -- \
       curl -sk -m 5 -o /dev/null -w '%{http_code}\n' https://webhook-service.pod-migration-system.svc/
   kubectl delete namespace "${NS}"
   ```
3. At the next drain, `controller_runtime_webhook_requests_total{webhook="/validate-v1-pod-eviction"}` keeps rising on the controller's metrics, and migrations still restore warm.

## 5. If Webhook Calls Are Blocked

A blocked connection is dropped, so the API server waits for each webhook's timeout. That's worse than a stopped controller, whose refused connections fail at once:

| Webhook | `failurePolicy` | Timeout | While blocked |
| --- | --- | --- | --- |
| `veviction` (eviction) | `Ignore` | 10s | Each eviction waits up to 10 seconds, then goes ahead without a migration. |
| `mpodgate` (gVisor Pods) | `Fail` | 5s | Creating a gVisor Pod in a managed namespace fails. |
| `mpodgate-runc` (all Pods) | `Ignore` | 5s | Pods are created without the scheduling gate, so a replacement starts cold, and without the cold-start bypass, so a scale-up of a custom gVisor runtime class can come back from a leftover snapshot (#151). |
| `mpodstatus` (opted-in Pod status) | `Ignore` | 5s | Every status write of an opted-in Pod, in any namespace, waits 5 seconds. A migrating Job Pod's status isn't rewritten to `Failed` (exit code 137), so its Job counts it as succeeded and doesn't recreate it. |
| `mpodfence` (fenced Pods) | `Fail` | 5s | A fenced Pod's status writes are refused, the controller's own included: it keeps the status it had (NotReady if it was fenced before) and can't finish deleting. |

Because the kubelet writes Pod statuses one at a time, `mpodstatus`'s waits also hold up status updates, readiness included, of the other Pods on the same node.

Roll back, then check where the calls come from ([section 2](#2-where-the-api-servers-webhook-calls-come-from)) and apply again:

```bash
kubectl -n pod-migration-system delete networkpolicy pod-migration-controller-ingress
```

A NetworkPolicy in `kube-system` that limits the Konnectivity agents' egress blocks webhook calls too; the kubectl troubleshooting guide above covers it.

## 6. What It Doesn't Cover

- Only connections into the controller Pods: the controller's own connections to the API server aren't affected.
- A NetworkPolicy never blocks traffic from a Pod's own node, so processes on a node that runs a controller replica, and Pods there that use the host network, can still reach the port. With Dataplane V2, host network traffic can't be selected at all.
- Anyone who can create Pods in `kube-system`, or label them, can match the agents' labels.
- The metrics port stays open to any source, as without the policy. To narrow it, add a `from` with your Prometheus namespace to the port 8080 rule (for Google Cloud Managed Service for Prometheus, that's `gmp-system`), and keep the agents' peer there too: tools that read metrics through the API server's Pod proxy, such as `tools/pmprofiler`, arrive through the agents.
- The CRIU engine's own webhook (`/psengine-restore-inject` in `pod-migration-criu-system`) isn't covered; [#387](https://github.com/gke-labs/pod-migration/issues/387) tracks it.
