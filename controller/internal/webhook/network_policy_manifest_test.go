// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package webhook

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

const webhookNetworkPolicyName = "pod-migration-controller-ingress"

func webhookNetworkPolicyPath() string {
	return filepath.Join("..", "..", "..", "patches", "webhook-network-policy.yaml")
}

func monitoringServicePath() string {
	return filepath.Join("..", "..", "..", "monitoring", "prometheus-service.yaml")
}

// The ipBlock that the policy ships commented out, for private clusters that
// use VPC peering, as the docs tell operators to uncomment it.
const (
	commentedControlPlaneRange   = "        # - ipBlock:\n        #     cidr: <YOUR_CONTROL_PLANE_CIDR>\n"
	uncommentedControlPlaneRange = "        - ipBlock:\n            cidr: <YOUR_CONTROL_PLANE_CIDR>\n"
)

// shippedWebhookNetworkPolicy decodes the optional NetworkPolicy as shipped,
// the only object in its file.
func shippedWebhookNetworkPolicy(t *testing.T) *networkingv1.NetworkPolicy {
	t.Helper()
	if objects := manifestObjects(t, webhookNetworkPolicyPath()); len(objects) != 1 {
		t.Fatalf("%s holds %d objects, want only the NetworkPolicy", webhookNetworkPolicyPath(), len(objects))
	}
	np := &networkingv1.NetworkPolicy{}
	manifestObject(t, webhookNetworkPolicyPath(), "NetworkPolicy", webhookNetworkPolicyName, np)
	return np
}

// webhookNetworkPolicyWithControlPlaneRange decodes the optional NetworkPolicy
// with its control plane range uncommented and set to cidr.
func webhookNetworkPolicyWithControlPlaneRange(t *testing.T, cidr string) *networkingv1.NetworkPolicy {
	t.Helper()
	data, err := os.ReadFile(webhookNetworkPolicyPath())
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), commentedControlPlaneRange) {
		t.Fatalf("%s no longer holds the commented control plane range that docs/webhook-network-policy.md tells operators to uncomment:\n%s",
			webhookNetworkPolicyPath(), commentedControlPlaneRange)
	}
	uncommented := strings.Replace(string(data), commentedControlPlaneRange,
		strings.Replace(uncommentedControlPlaneRange, "<YOUR_CONTROL_PLANE_CIDR>", cidr, 1), 1)
	file := filepath.Join(t.TempDir(), "webhook-network-policy.yaml")
	if err := os.WriteFile(file, []byte(uncommented), 0o600); err != nil {
		t.Fatal(err)
	}
	np := &networkingv1.NetworkPolicy{}
	manifestObject(t, file, "NetworkPolicy", webhookNetworkPolicyName, np)
	return np
}

// ingressRuleForPort returns the policy's only ingress rule that allows TCP
// port.
func ingressRuleForPort(t *testing.T, np *networkingv1.NetworkPolicy, port int) networkingv1.NetworkPolicyIngressRule {
	t.Helper()
	var found []networkingv1.NetworkPolicyIngressRule
	for _, rule := range np.Spec.Ingress {
		for _, p := range rule.Ports {
			if p.Port != nil && p.Port.IntValue() == port && (p.Protocol == nil || *p.Protocol == corev1.ProtocolTCP) {
				found = append(found, rule)
			}
		}
	}
	if len(found) != 1 {
		t.Fatalf("NetworkPolicy %s has %d ingress rules for TCP port %d, want 1", np.Name, len(found), port)
	}
	return found[0]
}

// TestWebhookNetworkPolicy_MatchesTheControllerManifest: the optional
// NetworkPolicy selects the controller's Pods in their namespace and only
// restricts ingress. The webhook port that the Deployment and the webhook
// Service use is open only to the Konnectivity agents in kube-system, the
// metrics port that Prometheus scrapes stays open to any source, and no other
// port is listed: health probes come from the Pod's own node, which a
// NetworkPolicy always allows.
func TestWebhookNetworkPolicy_MatchesTheControllerManifest(t *testing.T) {
	np := shippedWebhookNetworkPolicy(t)
	deployment := &appsv1.Deployment{}
	manifestObject(t, controllerManifestPath(), "Deployment", "pod-migration-controller", deployment)
	webhookService := &corev1.Service{}
	manifestObject(t, controllerManifestPath(), "Service", "webhook-service", webhookService)
	metricsService := &corev1.Service{}
	manifestObject(t, monitoringServicePath(), "Service", "pod-migration-controller", metricsService)

	if np.Namespace != deployment.Namespace {
		t.Errorf("NetworkPolicy namespace = %q, want the controller's %q", np.Namespace, deployment.Namespace)
	}
	selector, err := metav1.LabelSelectorAsSelector(&np.Spec.PodSelector)
	if err != nil || selector.Empty() || !selector.Matches(labels.Set(deployment.Spec.Template.Labels)) {
		t.Errorf("NetworkPolicy podSelector %v doesn't select the controller's Pods %v (err %v)", np.Spec.PodSelector, deployment.Spec.Template.Labels, err)
	}
	if len(np.Spec.PolicyTypes) != 1 || np.Spec.PolicyTypes[0] != networkingv1.PolicyTypeIngress {
		t.Errorf("NetworkPolicy policyTypes = %v, want only Ingress, so the controller's own connections aren't affected", np.Spec.PolicyTypes)
	}
	if len(np.Spec.Egress) != 0 {
		t.Errorf("NetworkPolicy has %d egress rules, want none: it only restricts ingress", len(np.Spec.Egress))
	}
	if len(np.Spec.Ingress) != 2 {
		t.Errorf("NetworkPolicy has %d ingress rules, want 2 (webhooks, metrics)", len(np.Spec.Ingress))
	}
	// Each rule names exactly one numeric TCP port and no range, so that no
	// rule can open the webhook port to other sources: a port entry without a
	// port means every port, an endPort a range, and a named port whatever the
	// container calls that name.
	for i, rule := range np.Spec.Ingress {
		if len(rule.Ports) != 1 {
			t.Errorf("ingress rule %d lists %d ports, want exactly 1", i, len(rule.Ports))
			continue
		}
		p := rule.Ports[0]
		if p.Port == nil || p.Port.Type != intstr.Int || p.EndPort != nil || p.Protocol == nil || *p.Protocol != corev1.ProtocolTCP {
			t.Errorf("ingress rule %d port = %+v, want one numeric TCP port without endPort", i, p)
		}
	}

	// The webhook port.
	if len(deployment.Spec.Template.Spec.Containers) != 1 {
		t.Fatalf("controller Deployment has %d containers, want 1", len(deployment.Spec.Template.Spec.Containers))
	}
	container := deployment.Spec.Template.Spec.Containers[0]
	webhookPort := 0
	for _, p := range container.Ports {
		if p.Name == "webhook-server" {
			webhookPort = int(p.ContainerPort)
		}
	}
	if webhookPort == 0 || len(webhookService.Spec.Ports) != 1 || webhookService.Spec.Ports[0].TargetPort.IntValue() != webhookPort {
		t.Fatalf("webhook port: container port %d, webhook-service ports %v; want one target port equal to the container port", webhookPort, webhookService.Spec.Ports)
	}
	rule := ingressRuleForPort(t, np, webhookPort)
	if len(rule.From) != 1 {
		t.Fatalf("webhook rule allows %d peers, want only the Konnectivity agents (the control plane range ships commented out)", len(rule.From))
	}
	peer := rule.From[0]
	if peer.IPBlock != nil || peer.NamespaceSelector == nil || peer.PodSelector == nil ||
		len(peer.NamespaceSelector.MatchExpressions) != 0 || len(peer.PodSelector.MatchExpressions) != 0 {
		t.Fatalf("webhook rule peer = %+v, want a namespaceSelector and a podSelector in one peer", peer)
	}
	if got := peer.NamespaceSelector.MatchLabels; len(got) != 1 || got["kubernetes.io/metadata.name"] != "kube-system" {
		t.Errorf("webhook rule namespaceSelector = %v, want kubernetes.io/metadata.name=kube-system", got)
	}
	if got := peer.PodSelector.MatchLabels; len(got) != 1 || got["k8s-app"] != "konnectivity-agent" {
		t.Errorf("webhook rule podSelector = %v, want k8s-app=konnectivity-agent", got)
	}

	// The metrics port.
	metricsPort := 0
	for _, arg := range container.Args {
		if addr, ok := strings.CutPrefix(arg, "--metrics-bind-address="); ok {
			metricsPort, _ = strconv.Atoi(addr[strings.LastIndexByte(addr, ':')+1:])
		}
	}
	if metricsPort == 0 || len(metricsService.Spec.Ports) != 1 || metricsService.Spec.Ports[0].TargetPort.IntValue() != metricsPort {
		t.Fatalf("metrics port: --metrics-bind-address port %d, metrics Service ports %v; want one target port equal to it", metricsPort, metricsService.Spec.Ports)
	}
	if rule := ingressRuleForPort(t, np, metricsPort); len(rule.From) != 0 {
		t.Errorf("metrics rule allows only %v, want any source, as without the policy", rule.From)
	}
}

// TestWebhookNetworkPolicy_ControlPlaneRangeUncomments: the control plane
// range that ships commented out, for VPC peering clusters, still parses once
// uncommented, and only adds that range to the webhook rule.
func TestWebhookNetworkPolicy_ControlPlaneRangeUncomments(t *testing.T) {
	np := webhookNetworkPolicyWithControlPlaneRange(t, "172.16.0.0/28")
	rule := ingressRuleForPort(t, np, 9443)
	if len(rule.From) != 2 || rule.From[1].IPBlock == nil || rule.From[1].IPBlock.CIDR != "172.16.0.0/28" ||
		rule.From[1].NamespaceSelector != nil || rule.From[1].PodSelector != nil {
		t.Fatalf("webhook rule peers with the control plane range uncommented = %+v, want the agents and then an ipBlock of 172.16.0.0/28 alone", rule.From)
	}
	if rule := ingressRuleForPort(t, np, 8080); len(rule.From) != 0 {
		t.Errorf("uncommenting the control plane range changed the metrics rule: %v", rule.From)
	}
}

// TestWebhookNetworkPolicy_Envtest: a real API server accepts the policy as
// shipped and with the control plane range filled in, and refuses it with the
// placeholder left in, so a half-edited policy is never applied.
func TestWebhookNetworkPolicy_Envtest(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("KUBEBUILDER_ASSETS not set; skipping NetworkPolicy envtest")
	}
	testEnv := &envtest.Environment{}
	cfg, err := testEnv.Start()
	if err != nil {
		t.Fatalf("starting envtest: %v", err)
	}
	t.Cleanup(func() {
		if err := testEnv.Stop(); err != nil {
			t.Errorf("stopping envtest: %v", err)
		}
	})
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = networkingv1.AddToScheme(scheme)
	admin, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("creating admin client: %v", err)
	}
	ctx := context.Background()
	shipped := shippedWebhookNetworkPolicy(t)
	if err := admin.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: shipped.Namespace}}); err != nil {
		t.Fatalf("creating namespace %s: %v", shipped.Namespace, err)
	}

	if err := admin.Create(ctx, shipped); err != nil {
		t.Fatalf("API server refused the shipped NetworkPolicy: %v", err)
	}
	withRange := webhookNetworkPolicyWithControlPlaneRange(t, "172.16.0.0/28")
	withRange.Name += "-with-range"
	if err := admin.Create(ctx, withRange); err != nil {
		t.Fatalf("API server refused the NetworkPolicy with the control plane range filled in: %v", err)
	}
	placeholder := webhookNetworkPolicyWithControlPlaneRange(t, "<YOUR_CONTROL_PLANE_CIDR>")
	placeholder.Name += "-placeholder"
	if err := admin.Create(ctx, placeholder); !apierrors.IsInvalid(err) {
		t.Fatalf("API server answered %v to the NetworkPolicy with its placeholder left in, want it refused as invalid", err)
	}
}
