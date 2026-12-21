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
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/prometheus/client_golang/prometheus/testutil"

	pmv1alpha1 "github.com/gke-labs/pod-migration/controller/api/v1alpha1"
	"github.com/gke-labs/pod-migration/controller/internal/metrics"
	"github.com/gke-labs/pod-migration/controller/internal/util"
)

const (
	budgetPod = "budget-pod"
	budgetUID = "budget-uid-1"
)

type stubBudgetChecker struct {
	reason string
	err    error
	calls  int
}

func (s *stubBudgetChecker) Check(context.Context, *pmv1alpha1.PodMigrationJob, string) (string, error) {
	s.calls++
	return s.reason, s.err
}

func budgetScheme() *runtime.Scheme {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = policyv1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)
	return scheme
}

func budgetJob(created time.Time, labels map[string]string, conds ...metav1.Condition) *pmv1alpha1.PodMigrationJob {
	return &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:         "default",
			Name:              util.FormatPMJName(budgetPod, budgetUID),
			CreationTimestamp: metav1.NewTime(created),
			Labels:            labels,
		},
		Spec: pmv1alpha1.PodMigrationJobSpec{
			PodRef:       corev1.LocalObjectReference{Name: budgetPod},
			TargetPodUID: budgetUID,
		},
		Status: pmv1alpha1.PodMigrationJobStatus{Phase: pmv1alpha1.PodMigrationJobPhasePending, Conditions: conds},
	}
}

func budgetSourcePod() *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: budgetPod, UID: types.UID(budgetUID)}}
}

func reconcileBudget(t *testing.T, c client.Client, checker DisruptionBudgetChecker, recorder record.EventRecorder) (ctrl.Result, *pmv1alpha1.PodMigrationJob) {
	t.Helper()
	r := &PodMigrationJobReconciler{Client: c, Scheme: c.Scheme(), Recorder: recorder}
	if checker != nil {
		r.BudgetChecker = checker
	}
	key := types.NamespacedName{Namespace: "default", Name: util.FormatPMJName(budgetPod, budgetUID)}
	res, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key})
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	job := &pmv1alpha1.PodMigrationJob{}
	if err := c.Get(context.Background(), key, job); err != nil {
		t.Fatalf("get job: %v", err)
	}
	return res, job
}

// budgetRefusal is the 429 the eviction API returns when a budget refuses an
// eviction: it carries the DisruptionBudget cause, which names the budget.
func budgetRefusal() error {
	err := apierrors.NewTooManyRequests("Cannot evict pod as it would violate the pod's disruption budget.", 0)
	err.ErrStatus.Details.Causes = append(err.ErrStatus.Details.Causes, metav1.StatusCause{
		Type:    policyv1.DisruptionBudgetCause,
		Message: "The disruption budget db needs 1 healthy pods and has 1 currently",
	})
	return err
}

// The errors below are built the way the API server builds them, so the
// classification is tested against the wording it actually matches.

// policyWebhook names the admission webhook in the tests below.
const policyWebhook = "vpolicy.example.com"

// policyWebhookURL is where the API server tried to call policyWebhook. It's
// in the error, and must stay out of conditions and events.
const policyWebhookURL = "https://policy-webhook.policy-system.svc:443/validate-eviction?timeout=10s"

// webhookCallFailureError is the API server's answer when it can't call an
// admission webhook whose failurePolicy is Fail: the dispatcher wraps its
// ErrCallingWebhook in apierrors.NewInternalError.
func webhookCallFailureError(webhook string) error {
	return apierrors.NewInternalError(fmt.Errorf("failed calling webhook %q: failed to call webhook: Post %q: dial tcp 10.0.0.7:443: connect: connection refused",
		webhook, policyWebhookURL))
}

// webhookAnswer is an admission webhook's own refusal as the API server
// reports it (ToStatusErr): the webhook picks the code and reason.
func webhookAnswer(code int32, reason metav1.StatusReason, message string) error {
	return &apierrors.StatusError{ErrStatus: metav1.Status{
		Status:  metav1.StatusFailure,
		Code:    code,
		Reason:  reason,
		Message: fmt.Sprintf("admission webhook %q denied the request: %s", policyWebhook, message),
	}}
}

// rbacForbidden is the authorizer's 403 when the controller's service
// account may not create pods/eviction.
func rbacForbidden() error {
	return apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, budgetPod,
		errors.New(`User "system:serviceaccount:pod-migration-system:pod-migration-controller" cannot create resource "pods/eviction" in API group "" in the namespace "default"`))
}

// namespaceTerminating is the NamespaceLifecycle plugin's 403 in a namespace
// that's being deleted.
func namespaceTerminating() error {
	err := apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, budgetPod,
		errors.New("unable to create new content in namespace default because it is being terminated"))
	err.ErrStatus.Details.Causes = append(err.ErrStatus.Details.Causes, metav1.StatusCause{
		Type:    corev1.NamespaceTerminatingCause,
		Message: "namespace default is being terminated",
		Field:   "metadata.namespace",
	})
	return err
}

// policyDenial is a ValidatingAdmissionPolicy's refusal with no reason set,
// which the API server answers with 422.
func policyDenial() error {
	return &apierrors.StatusError{ErrStatus: metav1.Status{
		Status:  metav1.StatusFailure,
		Code:    422,
		Reason:  metav1.StatusReasonInvalid,
		Message: `pods "budget-pod" is forbidden: ValidatingAdmissionPolicy 'maintenance-window' with binding 'maintenance-window' denied request: evictions are outside the disruption window`,
	}}
}

// multiplePDBs is the eviction API's 500, with no reason, for a pod that more
// than one PodDisruptionBudget covers.
func multiplePDBs() error {
	return &apierrors.StatusError{ErrStatus: metav1.Status{
		Status:  metav1.StatusFailure,
		Code:    500,
		Message: "This pod has more than one PodDisruptionBudget, which the eviction subresource does not support.",
	}}
}

func TestEvictionBudgetChecker_DryRunEviction(t *testing.T) {
	for name, tc := range map[string]struct {
		err        error
		wantReason string
	}{
		"allowed":          {nil, reasonBudgetAllowed},
		"budget exhausted": {budgetRefusal(), reasonBudgetExhausted},
		// API Priority and Fairness throttling answers 429 too, without the cause.
		"throttled":   {apierrors.NewTooManyRequests("Too many requests, please try again later.", 1), reasonBudgetCheckError},
		"other error": {apierrors.NewInternalError(errors.New("This pod has more than one PodDisruptionBudget")), reasonBudgetCheckError},
		// An admission webhook with failurePolicy: Fail that can't be called
		// fails everyone's evictions, so the job waits for it (#292).
		"admission webhook unavailable": {webhookCallFailureError(policyWebhook), reasonPolicyUnavailable},
		"admission webhook unavailable, no details": {
			apierrors.NewInternalError(fmt.Errorf("failed calling webhook %q; no further details available", policyWebhook)), reasonPolicyUnavailable,
		},
		// Everything else stays a CheckError, which falls back to a cold
		// eviction at the deadline. A webhook's or policy's own refusal may
		// refuse only the controller, so it isn't deferred here.
		"admission webhook denied":         {webhookAnswer(403, metav1.StatusReasonForbidden, "outside the disruption window"), reasonBudgetCheckError},
		"admission webhook answered 500":   {webhookAnswer(500, "", `pods "budget-pod" not found`), reasonBudgetCheckError},
		"ValidatingAdmissionPolicy denied": {policyDenial(), reasonBudgetCheckError},
		"RBAC forbids the controller":      {rbacForbidden(), reasonBudgetCheckError},
		"webhook doesn't support dry runs": {apierrors.NewBadRequest(fmt.Sprintf("admission webhook %q does not support dry run", policyWebhook)), reasonBudgetCheckError},
		"namespace terminating":            {namespaceTerminating(), reasonBudgetCheckError},
		"multiple PDBs":                    {multiplePDBs(), reasonBudgetCheckError},
	} {
		t.Run(name, func(t *testing.T) {
			var gotDryRun []string
			var gotUID types.UID
			c := fake.NewClientBuilder().WithScheme(budgetScheme()).WithObjects(budgetSourcePod()).
				WithInterceptorFuncs(interceptor.Funcs{
					SubResourceCreate: func(ctx context.Context, cl client.Client, subResource string, obj client.Object, sub client.Object, opts ...client.SubResourceCreateOption) error {
						if subResource != "eviction" {
							t.Errorf("subresource = %q, want eviction", subResource)
						}
						o := &client.SubResourceCreateOptions{}
						o.ApplyOptions(opts)
						gotDryRun = o.DryRun
						if ev, ok := sub.(*policyv1.Eviction); ok && ev.DeleteOptions != nil && ev.DeleteOptions.Preconditions != nil {
							gotUID = *ev.DeleteOptions.Preconditions.UID
						}
						return tc.err
					},
				}).Build()
			reason, err := EvictionBudgetChecker{Client: c}.Check(context.Background(), budgetJob(time.Now(), nil), budgetPod)
			if reason != tc.wantReason || (err == nil) != (tc.err == nil) {
				t.Errorf("Check = (%q, %v), want (%q, %v)", reason, err, tc.wantReason, tc.err)
			}
			if len(gotDryRun) != 1 || gotDryRun[0] != metav1.DryRunAll {
				t.Errorf("dry run = %v, want [All]", gotDryRun)
			}
			if gotUID != types.UID(budgetUID) {
				t.Errorf("UID precondition = %q, want %q", gotUID, budgetUID)
			}
		})
	}
}

func TestPodMigrationJobReconciler_BudgetCheckInPending(t *testing.T) {
	tooMany := budgetRefusal()
	for name, tc := range map[string]struct {
		checker    *stubBudgetChecker
		labels     map[string]string
		wantPhase  pmv1alpha1.PodMigrationJobPhase
		wantStatus metav1.ConditionStatus // "" means no condition
		wantReason string
		wantCalls  int
		wantEvent  bool
	}{
		"allowed": {
			checker: &stubBudgetChecker{reason: reasonBudgetAllowed}, wantPhase: pmv1alpha1.PodMigrationJobPhaseSnapshotting,
			wantStatus: metav1.ConditionTrue, wantReason: reasonBudgetAllowed, wantCalls: 1,
		},
		"budget exhausted": {
			checker: &stubBudgetChecker{reason: reasonBudgetExhausted, err: tooMany}, wantPhase: pmv1alpha1.PodMigrationJobPhasePending,
			wantStatus: metav1.ConditionFalse, wantReason: reasonBudgetExhausted, wantCalls: 1, wantEvent: true,
		},
		"check error": {
			checker: &stubBudgetChecker{reason: reasonBudgetCheckError, err: errors.New("boom")}, wantPhase: pmv1alpha1.PodMigrationJobPhasePending,
			wantStatus: metav1.ConditionUnknown, wantReason: reasonBudgetCheckError, wantCalls: 1,
		},
		"migrations in flight": {
			checker: &stubBudgetChecker{reason: reasonMigrationsInFlight, err: errors.New("1 other migration in flight")}, wantPhase: pmv1alpha1.PodMigrationJobPhasePending,
			wantStatus: metav1.ConditionFalse, wantReason: reasonMigrationsInFlight, wantCalls: 1, wantEvent: true,
		},
		"spot preemption skips the check": {
			checker:   &stubBudgetChecker{reason: reasonBudgetExhausted, err: tooMany},
			labels:    map[string]string{util.LabelTriggerSource: util.TriggerSourceSpotPreemption},
			wantPhase: pmv1alpha1.PodMigrationJobPhaseSnapshotting,
		},
	} {
		t.Run(name, func(t *testing.T) {
			c := fake.NewClientBuilder().WithScheme(budgetScheme()).
				WithObjects(budgetSourcePod(), budgetJob(time.Now(), tc.labels)).
				WithStatusSubresource(&pmv1alpha1.PodMigrationJob{}).Build()
			recorder := record.NewFakeRecorder(20)
			res, job := reconcileBudget(t, c, tc.checker, recorder)
			if job.Status.Phase != tc.wantPhase {
				t.Errorf("phase = %q, want %q", job.Status.Phase, tc.wantPhase)
			}
			cond := meta.FindStatusCondition(job.Status.Conditions, ConditionDisruptionBudgetChecked)
			switch {
			case tc.wantStatus == "" && cond != nil:
				t.Errorf("unexpected condition %+v", cond)
			case tc.wantStatus != "" && (cond == nil || cond.Status != tc.wantStatus || cond.Reason != tc.wantReason):
				t.Errorf("condition = %+v, want %s/%s", cond, tc.wantStatus, tc.wantReason)
			}
			if tc.checker.calls != tc.wantCalls {
				t.Errorf("checker calls = %d, want %d", tc.checker.calls, tc.wantCalls)
			}
			if tc.wantPhase == pmv1alpha1.PodMigrationJobPhasePending &&
				(res.RequeueAfter < budgetRecheckInterval || res.RequeueAfter > budgetRecheckInterval*6/5) {
				t.Errorf("RequeueAfter = %v, want %v plus up to 20%% jitter", res.RequeueAfter, budgetRecheckInterval)
			}
			if tc.wantReason == reasonBudgetExhausted && !strings.Contains(cond.Message, "The disruption budget db needs") {
				t.Errorf("condition message %q doesn't name the budget", cond.Message)
			}
			if got := countEvents(recorder, "MigrationDeferredByPDB"); (got == 1) != tc.wantEvent || got > 1 {
				t.Errorf("MigrationDeferredByPDB events = %d, want %t", got, tc.wantEvent)
			}
			if tc.wantEvent {
				// A second blocked check doesn't repeat the event.
				reconcileBudget(t, c, tc.checker, recorder)
				if got := countEvents(recorder, "MigrationDeferredByPDB"); got != 0 {
					t.Errorf("second check emitted %d more MigrationDeferredByPDB events, want 0", got)
				}
			}
		})
	}
}

func TestPodMigrationJobReconciler_BudgetWaitTimesOut(t *testing.T) {
	blocked := metav1.Condition{Type: ConditionDisruptionBudgetChecked, Status: metav1.ConditionFalse, Reason: reasonBudgetExhausted, LastTransitionTime: metav1.Now()}
	failing := metav1.Condition{Type: ConditionDisruptionBudgetChecked, Status: metav1.ConditionUnknown, Reason: reasonBudgetCheckError, LastTransitionTime: metav1.Now()}
	inFlight := metav1.Condition{Type: ConditionDisruptionBudgetChecked, Status: metav1.ConditionFalse, Reason: reasonMigrationsInFlight, LastTransitionTime: metav1.Now()}
	webhookDown := metav1.Condition{Type: ConditionDisruptionBudgetChecked, Status: metav1.ConditionFalse, Reason: reasonPolicyUnavailable, LastTransitionTime: metav1.Now()}
	for name, tc := range map[string]struct {
		conds           []metav1.Condition
		wantReason      string
		wantOutcome     string
		wantReplaceable bool
	}{
		"waiting for the budget":           {[]metav1.Condition{blocked}, util.ReasonDisruptionBudgetTimeout, "budget_timeout", true},
		"waiting for in-flight migrations": {[]metav1.Condition{inFlight}, util.ReasonDisruptionBudgetTimeout, "budget_timeout", true},
		// Nothing was checkpointed, and the evictor can't get past the
		// webhook either, so the next eviction starts a fresh job (#292).
		"waiting for an admission webhook": {[]metav1.Condition{webhookDown}, util.ReasonDisruptionPolicyTimeout, "policy_timeout", true},
		// A check that kept failing for another reason falls back like any timeout.
		"budget check failing": {[]metav1.Condition{failing}, "Timeout", "timeout", false},
		"not waiting":          {nil, "Timeout", "timeout", false},
	} {
		t.Run(name, func(t *testing.T) {
			before := testutil.ToFloat64(metrics.OutcomesTotal.WithLabelValues(tc.wantOutcome))
			// Created past the default 10 minute migration timeout.
			c := fake.NewClientBuilder().WithScheme(budgetScheme()).
				WithObjects(budgetSourcePod(), budgetJob(time.Now().Add(-11*time.Minute), nil, tc.conds...)).
				WithStatusSubresource(&pmv1alpha1.PodMigrationJob{}).Build()
			_, job := reconcileBudget(t, c, &stubBudgetChecker{reason: reasonBudgetExhausted, err: errors.New("429")}, record.NewFakeRecorder(20))
			ready := meta.FindStatusCondition(job.Status.Conditions, "Ready")
			if job.Status.Phase != pmv1alpha1.PodMigrationJobPhaseFailed || ready == nil || ready.Reason != tc.wantReason {
				t.Fatalf("phase %q, Ready %+v; want Failed/%s", job.Status.Phase, ready, tc.wantReason)
			}
			if util.FailedOnDisruptionBudget(job) != tc.wantReplaceable {
				t.Errorf("FailedOnDisruptionBudget = %t, want %t", util.FailedOnDisruptionBudget(job), tc.wantReplaceable)
			}
			if got := testutil.ToFloat64(metrics.OutcomesTotal.WithLabelValues(tc.wantOutcome)) - before; got != 1 {
				t.Errorf("outcome %q counted %v times, want 1", tc.wantOutcome, got)
			}
		})
	}
}

func countEvents(recorder *record.FakeRecorder, reason string) int {
	n := 0
	for {
		select {
		case e := <-recorder.Events:
			if strings.Contains(e, reason) {
				n++
			}
		default:
			return n
		}
	}
}

// TestPodMigrationJobReconciler_DeferredEventOncePerJob: a job that goes back
// and forth between BudgetExhausted and MigrationsInFlight while its siblings
// migrate emits MigrationDeferredByPDB once.
func TestPodMigrationJobReconciler_DeferredEventOncePerJob(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(budgetScheme()).
		WithObjects(budgetSourcePod(), budgetJob(time.Now(), nil)).
		WithStatusSubresource(&pmv1alpha1.PodMigrationJob{}).Build()
	recorder := record.NewFakeRecorder(20)
	for _, reason := range []string{reasonBudgetExhausted, reasonMigrationsInFlight, reasonBudgetExhausted, reasonMigrationsInFlight} {
		reconcileBudget(t, c, &stubBudgetChecker{reason: reason, err: errors.New(reason)}, recorder)
	}
	if got := countEvents(recorder, "MigrationDeferredByPDB"); got != 1 {
		t.Errorf("MigrationDeferredByPDB events = %d, want 1", got)
	}
}

func countIn(events []string, reason string) int {
	n := 0
	for _, e := range events {
		if strings.Contains(e, reason) {
			n++
		}
	}
	return n
}

// TestWebhookCallFailure: only the API server's own 500 for an admission
// webhook it couldn't call is matched, and the webhook's name comes out of it.
func TestWebhookCallFailure(t *testing.T) {
	for name, tc := range map[string]struct {
		err      error
		wantName string
		wantOK   bool
	}{
		"call failure":            {webhookCallFailureError(policyWebhook), policyWebhook, true},
		"call failure, wrapped":   {fmt.Errorf("dry-run eviction: %w", webhookCallFailureError(policyWebhook)), policyWebhook, true},
		"call failure, no detail": {apierrors.NewInternalError(fmt.Errorf("failed calling webhook %q; no further details available", policyWebhook)), policyWebhook, true},
		"no error":                {nil, "", false},
		"multiple PDBs":           {multiplePDBs(), "", false},
		"internal error":          {apierrors.NewInternalError(errors.New("etcdserver: request timed out")), "", false},
		// A webhook that answered isn't a webhook that couldn't be called,
		// even if it answered with a 500 that quotes this wording.
		"webhook answered with the wording": {
			webhookAnswer(500, metav1.StatusReasonInternalError, fmt.Sprintf("failed calling webhook %q: backend down", "other.example.com")), "", false,
		},
		"plain error with the wording": {fmt.Errorf("Internal error occurred: failed calling webhook %q: down", policyWebhook), "", false},
		// The wording alone isn't enough: it has to be the API server's 500.
		"the wording on a 403": {
			&apierrors.StatusError{ErrStatus: metav1.Status{Status: metav1.StatusFailure, Code: 403, Reason: metav1.StatusReasonForbidden,
				Message: fmt.Sprintf("Internal error occurred: failed calling webhook %q: down", policyWebhook)}}, "", false,
		},
		"no webhook name": {apierrors.NewInternalError(errors.New(`failed calling webhook "": down`)), "", false},
	} {
		t.Run(name, func(t *testing.T) {
			got, ok := webhookCallFailure(tc.err)
			if got != tc.wantName || ok != tc.wantOK {
				t.Errorf("webhookCallFailure(%v) = (%q, %t), want (%q, %t)", tc.err, got, ok, tc.wantName, tc.wantOK)
			}
		})
	}
}

// TestPodMigrationJobReconciler_WebhookUnavailableDefers: a dry run that an
// admission webhook with failurePolicy: Fail couldn't be called for leaves
// the job waiting in Pending, unfrozen, as the budget does (#292). The
// condition and the event name the webhook but not its URL, and the event is
// emitted once across rechecks.
func TestPodMigrationJobReconciler_WebhookUnavailableDefers(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(budgetScheme()).
		WithObjects(budgetSourcePod(), budgetJob(time.Now(), nil)).
		WithStatusSubresource(&pmv1alpha1.PodMigrationJob{}).Build()
	recorder := record.NewFakeRecorder(20)
	checker := &stubBudgetChecker{reason: reasonPolicyUnavailable, err: webhookCallFailureError(policyWebhook)}
	before := testutil.ToFloat64(metrics.BudgetChecksTotal.WithLabelValues("policy_unavailable"))

	res, job := reconcileBudget(t, c, checker, recorder)
	if job.Status.Phase != pmv1alpha1.PodMigrationJobPhasePending {
		t.Fatalf("phase = %q, want Pending", job.Status.Phase)
	}
	cond := meta.FindStatusCondition(job.Status.Conditions, ConditionDisruptionBudgetChecked)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != reasonPolicyUnavailable {
		t.Fatalf("condition = %+v, want False/%s", cond, reasonPolicyUnavailable)
	}
	if !strings.Contains(cond.Message, policyWebhook) || strings.Contains(cond.Message, "policy-webhook.policy-system.svc") {
		t.Errorf("condition message %q should name the webhook and leave out its URL", cond.Message)
	}
	if res.RequeueAfter < budgetRecheckInterval || res.RequeueAfter > budgetRecheckInterval*6/5 {
		t.Errorf("RequeueAfter = %v, want %v plus up to 20%% jitter", res.RequeueAfter, budgetRecheckInterval)
	}
	if !waitingForDisruptionBudget(job) || refusedByDisruptionBudget(job) || !deferredByEvictionPolicy(job) {
		t.Errorf("waiting=%t refusedByBudget=%t deferredByPolicy=%t, want true/false/true",
			waitingForDisruptionBudget(job), refusedByDisruptionBudget(job), deferredByEvictionPolicy(job))
	}
	events := drainEvents(recorder.Events)
	if got := countIn(events, "MigrationDeferredByPolicy"); got != 1 {
		t.Errorf("MigrationDeferredByPolicy events = %d, want 1: %v", got, events)
	}
	if got := countIn(events, "MigrationDeferredByPDB"); got != 0 {
		t.Errorf("MigrationDeferredByPDB events = %d, want 0: %v", got, events)
	}
	for _, e := range events {
		if strings.Contains(e, "MigrationDeferredByPolicy") && (!strings.Contains(e, policyWebhook) || strings.Contains(e, "policy-webhook.policy-system.svc")) {
			t.Errorf("event %q should name the webhook and leave out its URL", e)
		}
	}

	// A recheck that the webhook still fails doesn't repeat the event.
	reconcileBudget(t, c, checker, recorder)
	if events := drainEvents(recorder.Events); len(events) != 0 {
		t.Errorf("recheck emitted %v, want no events", events)
	}
	if got := testutil.ToFloat64(metrics.BudgetChecksTotal.WithLabelValues("policy_unavailable")) - before; got != 2 {
		t.Errorf("policy_unavailable checks counted %v times, want 2", got)
	}
}

// TestPodMigrationJobReconciler_DeferralThenAllowed: a job that waited for
// the budget, or for an admission webhook that couldn't be called, starts
// the migration as soon as a dry run is allowed, without another event.
func TestPodMigrationJobReconciler_DeferralThenAllowed(t *testing.T) {
	for name, blocked := range map[string]*stubBudgetChecker{
		"budget exhausted":              {reason: reasonBudgetExhausted, err: budgetRefusal()},
		"admission webhook unavailable": {reason: reasonPolicyUnavailable, err: webhookCallFailureError(policyWebhook)},
	} {
		t.Run(name, func(t *testing.T) {
			c := fake.NewClientBuilder().WithScheme(budgetScheme()).
				WithObjects(budgetSourcePod(), budgetJob(time.Now(), nil)).
				WithStatusSubresource(&pmv1alpha1.PodMigrationJob{}).Build()
			recorder := record.NewFakeRecorder(20)
			if _, job := reconcileBudget(t, c, blocked, recorder); job.Status.Phase != pmv1alpha1.PodMigrationJobPhasePending {
				t.Fatalf("blocked: phase = %q, want Pending", job.Status.Phase)
			}
			drainEvents(recorder.Events)

			_, job := reconcileBudget(t, c, &stubBudgetChecker{reason: reasonBudgetAllowed}, recorder)
			if job.Status.Phase != pmv1alpha1.PodMigrationJobPhaseSnapshotting {
				t.Errorf("allowed: phase = %q, want Snapshotting", job.Status.Phase)
			}
			cond := meta.FindStatusCondition(job.Status.Conditions, ConditionDisruptionBudgetChecked)
			if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != reasonBudgetAllowed {
				t.Errorf("allowed: condition = %+v, want True/%s", cond, reasonBudgetAllowed)
			}
			events := drainEvents(recorder.Events)
			if n := countIn(events, "MigrationDeferredBy"); n != 0 {
				t.Errorf("allowed: %d more deferral events, want none: %v", n, events)
			}
		})
	}
}

// TestPodMigrationJobReconciler_PolicyDeferralAfterOtherReasons: a job that
// was waiting for another reason when the webhook stops answering emits
// MigrationDeferredByPolicy once, and going back to the budget emits
// MigrationDeferredByPDB again.
func TestPodMigrationJobReconciler_PolicyDeferralAfterOtherReasons(t *testing.T) {
	down := &stubBudgetChecker{reason: reasonPolicyUnavailable, err: webhookCallFailureError(policyWebhook)}
	for name, before := range map[string]*stubBudgetChecker{
		"from budget exhausted":      {reason: reasonBudgetExhausted, err: budgetRefusal()},
		"from migrations in flight":  {reason: reasonMigrationsInFlight, err: errors.New("1 other migration in flight")},
		"from a failed budget check": {reason: reasonBudgetCheckError, err: errors.New("boom")},
	} {
		t.Run(name, func(t *testing.T) {
			c := fake.NewClientBuilder().WithScheme(budgetScheme()).
				WithObjects(budgetSourcePod(), budgetJob(time.Now(), nil)).
				WithStatusSubresource(&pmv1alpha1.PodMigrationJob{}).Build()
			recorder := record.NewFakeRecorder(20)
			reconcileBudget(t, c, before, recorder)
			drainEvents(recorder.Events)

			_, job := reconcileBudget(t, c, down, recorder)
			if !deferredByEvictionPolicy(job) {
				t.Fatalf("condition %+v, want False/%s", meta.FindStatusCondition(job.Status.Conditions, ConditionDisruptionBudgetChecked), reasonPolicyUnavailable)
			}
			if events := drainEvents(recorder.Events); countIn(events, "MigrationDeferredByPolicy") != 1 {
				t.Errorf("MigrationDeferredByPolicy events = %d, want 1: %v", countIn(events, "MigrationDeferredByPolicy"), events)
			}
			reconcileBudget(t, c, down, recorder)
			if events := drainEvents(recorder.Events); len(events) != 0 {
				t.Errorf("recheck emitted %v, want no events", events)
			}
			reconcileBudget(t, c, &stubBudgetChecker{reason: reasonBudgetExhausted, err: budgetRefusal()}, recorder)
			if events := drainEvents(recorder.Events); countIn(events, "MigrationDeferredByPDB") != 1 {
				t.Errorf("back to the budget: MigrationDeferredByPDB events = %d, want 1: %v", countIn(events, "MigrationDeferredByPDB"), events)
			}
		})
	}
}

// TestDeferredByEvictionPolicy: only a Pending job whose last check couldn't
// call an admission webhook times out as DisruptionPolicyTimeout.
func TestDeferredByEvictionPolicy(t *testing.T) {
	cond := func(status metav1.ConditionStatus, reason string) metav1.Condition {
		return metav1.Condition{Type: ConditionDisruptionBudgetChecked, Status: status, Reason: reason, LastTransitionTime: metav1.Now()}
	}
	for name, tc := range map[string]struct {
		phase pmv1alpha1.PodMigrationJobPhase
		conds []metav1.Condition
		want  bool
	}{
		"pending, webhook unavailable": {pmv1alpha1.PodMigrationJobPhasePending, []metav1.Condition{cond(metav1.ConditionFalse, reasonPolicyUnavailable)}, true},
		"past pending":                 {pmv1alpha1.PodMigrationJobPhaseSnapshotting, []metav1.Condition{cond(metav1.ConditionFalse, reasonPolicyUnavailable)}, false},
		"pending, budget exhausted":    {pmv1alpha1.PodMigrationJobPhasePending, []metav1.Condition{cond(metav1.ConditionFalse, reasonBudgetExhausted)}, false},
		"pending, check error":         {pmv1alpha1.PodMigrationJobPhasePending, []metav1.Condition{cond(metav1.ConditionUnknown, reasonBudgetCheckError)}, false},
		"pending, allowed":             {pmv1alpha1.PodMigrationJobPhasePending, []metav1.Condition{cond(metav1.ConditionTrue, reasonBudgetAllowed)}, false},
		"pending, not checked yet":     {pmv1alpha1.PodMigrationJobPhasePending, nil, false},
	} {
		t.Run(name, func(t *testing.T) {
			job := budgetJob(time.Now(), nil, tc.conds...)
			job.Status.Phase = tc.phase
			if got := deferredByEvictionPolicy(job); got != tc.want {
				t.Errorf("deferredByEvictionPolicy = %t, want %t", got, tc.want)
			}
		})
	}
}
