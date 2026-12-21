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

package controller

import (
	"context"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	pmv1alpha1 "github.com/gke-labs/pod-migration/controller/api/v1alpha1"
)

// TestEvictionBudgetChecker_Envtest checks the dry-run eviction against a real
// API server, with a hand-set PodDisruptionBudget status (envtest runs no
// disruption controller): an exhausted budget refuses it, a free budget allows
// it, and the pod is never deleted.
func TestEvictionBudgetChecker_Envtest(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("KUBEBUILDER_ASSETS not set; skipping envtest budget check test")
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
	scheme := budgetScheme()
	_ = admissionregistrationv1.AddToScheme(scheme)
	c, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("creating client: %v", err)
	}
	ctx := context.Background()
	const ns = "budget-test"
	if err := c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}); err != nil {
		t.Fatalf("creating namespace: %v", err)
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "source", Namespace: ns, Labels: map[string]string{"app": "db"}},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "registry.k8s.io/pause:3.10"}}},
	}
	if err := c.Create(ctx, pod); err != nil {
		t.Fatalf("creating pod: %v", err)
	}
	// The eviction API ignores budgets for pods that aren't running, so make it a running, ready pod.
	pod.Status = corev1.PodStatus{
		Phase:      corev1.PodRunning,
		Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now()}},
	}
	if err := c.Status().Update(ctx, pod); err != nil {
		t.Fatalf("setting pod status: %v", err)
	}

	minAvailable := intstr.FromInt32(1)
	pdb := &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{Name: "db", Namespace: ns},
		Spec: policyv1.PodDisruptionBudgetSpec{
			MinAvailable: &minAvailable,
			Selector:     &metav1.LabelSelector{MatchLabels: map[string]string{"app": "db"}},
		},
	}
	if err := c.Create(ctx, pdb); err != nil {
		t.Fatalf("creating PDB: %v", err)
	}
	setAllowed := func(allowed int32) {
		t.Helper()
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "db"}, pdb); err != nil {
			t.Fatalf("getting PDB: %v", err)
		}
		pdb.Status = policyv1.PodDisruptionBudgetStatus{
			ObservedGeneration: pdb.Generation,
			DisruptionsAllowed: allowed,
			CurrentHealthy:     1 + allowed,
			DesiredHealthy:     1,
			ExpectedPods:       1 + allowed,
		}
		if err := c.Status().Update(ctx, pdb); err != nil {
			t.Fatalf("setting PDB status: %v", err)
		}
	}

	job := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{Name: "job", Namespace: ns},
		Spec:       pmv1alpha1.PodMigrationJobSpec{TargetPodUID: string(pod.UID)},
	}
	checker := EvictionBudgetChecker{Client: c}

	setAllowed(0)
	reason, err := checker.Check(ctx, job, "source")
	if reason != reasonBudgetExhausted {
		t.Fatalf("exhausted budget: Check = (%q, %v), want %q", reason, err, reasonBudgetExhausted)
	}
	// The refusal carries the DisruptionBudget cause, which names the budget.
	if cause, ok := apierrors.StatusCause(err, policyv1.DisruptionBudgetCause); !ok || !strings.Contains(cause.Message, `budget db`) {
		t.Errorf("exhausted budget: refusal %v doesn't carry a DisruptionBudget cause naming the budget", err)
	}
	setAllowed(1)
	if reason, err := checker.Check(ctx, job, "source"); reason != reasonBudgetAllowed || err != nil {
		t.Fatalf("free budget: Check = (%q, %v), want %q", reason, err, reasonBudgetAllowed)
	}
	// Still there: the eviction was a dry run.
	got := &corev1.Pod{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "source"}, got); err != nil || got.DeletionTimestamp != nil {
		t.Fatalf("the dry-run eviction touched the pod: err=%v deletionTimestamp=%v", err, got.DeletionTimestamp)
	}
	// A pod replaced under the same name is refused by the UID precondition (409).
	other := job.DeepCopy()
	other.Spec.TargetPodUID = "00000000-0000-0000-0000-000000000000"
	if reason, err := checker.Check(ctx, other, "source"); reason != reasonBudgetCheckError || !apierrors.IsConflict(err) {
		t.Errorf("UID mismatch: Check = (%q, %v), want %q with a 409", reason, err, reasonBudgetCheckError)
	}
	// But the API server checks the budget before the precondition, so while the
	// budget is exhausted a replaced pod gets the budget's 429. That's why a
	// waiting job checks its source from the cache on every pass.
	setAllowed(0)
	if reason, err := checker.Check(ctx, other, "source"); reason != reasonBudgetExhausted {
		t.Errorf("UID mismatch, exhausted budget: Check = (%q, %v), want %q", reason, err, reasonBudgetExhausted)
	}
	// A source that's gone gets a 404.
	if reason, err := checker.Check(ctx, job, "gone"); reason != reasonBudgetCheckError || !apierrors.IsNotFound(err) {
		t.Errorf("missing pod: Check = (%q, %v), want %q with a 404", reason, err, reasonBudgetCheckError)
	}

	// An admission webhook on evictions with failurePolicy: Fail that can't
	// be called (#292). The API server answers the dry run with its own 500,
	// "failed calling webhook", which defers the job: the evictor's eviction
	// fails on the same webhook. The budget is free, so only the webhook
	// refuses.
	setAllowed(1)
	removeWebhook := unreachableEvictionWebhook(t, ctx, c, ns, pod)
	reason, err = checker.Check(ctx, job, "source")
	if reason != reasonPolicyUnavailable {
		t.Fatalf("webhook down: Check = (%q, %v), want %q", reason, err, reasonPolicyUnavailable)
	}
	if name, ok := webhookCallFailure(err); !ok || name != envtestPolicyWebhook {
		t.Errorf("webhook down: webhookCallFailure(%v) = (%q, %t), want (%q, true)", err, name, ok, envtestPolicyWebhook)
	}
	if msg := policyUnavailable(err); !strings.Contains(msg, envtestPolicyWebhook) || strings.Contains(msg, "127.0.0.1") {
		t.Errorf("webhook down: message %q should name the webhook and leave out its URL", msg)
	}
	// Authorization comes before admission, so a user that may not create
	// pods/eviction gets the authorizer's 403 even while the webhook is down.
	// It stays a CheckError, which still falls back to a cold eviction.
	user, err := testEnv.AddUser(envtest.User{Name: "no-evictions"}, nil)
	if err != nil {
		t.Fatalf("adding user: %v", err)
	}
	userClient, err := client.New(user.Config(), client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("creating client: %v", err)
	}
	reason, err = EvictionBudgetChecker{Client: userClient}.Check(ctx, job, "source")
	if reason != reasonBudgetCheckError || !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), `cannot create resource "pods/eviction"`) {
		t.Errorf("RBAC: Check = (%q, %v), want %q with the authorizer's 403", reason, err, reasonBudgetCheckError)
	}
	removeWebhook()
	if reason, err := checker.Check(ctx, job, "source"); reason != reasonBudgetAllowed {
		t.Errorf("webhook removed: Check = (%q, %v), want %q", reason, err, reasonBudgetAllowed)
	}
}

// envtestPolicyWebhook names the unreachable admission webhook below.
const envtestPolicyWebhook = "vpolicy.example.com"

// unreachableEvictionWebhook registers a validating webhook on pods/eviction
// with failurePolicy: Fail, as a disruption-policy controller does, pointed at
// a local port nothing listens on and scoped to ns. It waits until a dry-run
// eviction of probe fails on it, and returns a func that removes it and waits
// until dry runs no longer do.
func unreachableEvictionWebhook(t *testing.T, ctx context.Context, c client.Client, ns string, probe *corev1.Pod) (remove func()) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	url := "https://" + l.Addr().String() + "/validate-eviction"
	_ = l.Close()
	fail := admissionregistrationv1.Fail
	none := admissionregistrationv1.SideEffectClassNone
	timeout := int32(2)
	vwc := &admissionregistrationv1.ValidatingWebhookConfiguration{
		ObjectMeta: metav1.ObjectMeta{Name: "policy-down-" + ns},
		Webhooks: []admissionregistrationv1.ValidatingWebhook{{
			Name:                    envtestPolicyWebhook,
			AdmissionReviewVersions: []string{"v1"},
			SideEffects:             &none,
			FailurePolicy:           &fail,
			TimeoutSeconds:          &timeout,
			ClientConfig:            admissionregistrationv1.WebhookClientConfig{URL: &url},
			NamespaceSelector:       &metav1.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": ns}},
			Rules: []admissionregistrationv1.RuleWithOperations{{
				Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Create},
				Rule:       admissionregistrationv1.Rule{APIGroups: []string{""}, APIVersions: []string{"v1"}, Resources: []string{"pods/eviction"}},
			}},
		}},
	}
	if err := c.Create(ctx, vwc); err != nil {
		t.Fatalf("creating the unreachable webhook: %v", err)
	}
	dryRun := func() error {
		uid := probe.UID
		return c.SubResource("eviction").Create(ctx, probe, &policyv1.Eviction{
			ObjectMeta:    metav1.ObjectMeta{Name: probe.Name, Namespace: probe.Namespace},
			DeleteOptions: &metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}},
		}, client.DryRunAll)
	}
	failsOnWebhook := func(err error) bool { return err != nil && strings.Contains(err.Error(), "failed calling webhook") }
	waitUntil := func(what string, done func(error) bool) {
		t.Helper()
		deadline := time.Now().Add(60 * time.Second)
		for {
			err := dryRun()
			if done(err) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s; last error: %v", what, err)
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
	waitUntil("the unreachable webhook", failsOnWebhook)
	removed := false
	remove = func() {
		if removed {
			return
		}
		removed = true
		if err := c.Delete(ctx, vwc); err != nil && !apierrors.IsNotFound(err) {
			t.Errorf("deleting the unreachable webhook: %v", err)
			return
		}
		waitUntil("the unreachable webhook to be removed", func(err error) bool { return !failsOnWebhook(err) })
	}
	t.Cleanup(remove)
	return remove
}
