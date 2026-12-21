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
	"errors"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	pmv1alpha1 "github.com/gke-labs/pod-migration/controller/api/v1alpha1"
	"github.com/gke-labs/pod-migration/controller/internal/util"
)

const (
	budgetTestPod = "budget-pod"
	budgetTestUID = "budget-uid-1"
)

func budgetTestObjects(job *pmv1alpha1.PodMigrationJob) []client.Object {
	gvisor := "gvisor"
	psp := &unstructured.Unstructured{}
	psp.SetGroupVersionKind(schema.GroupVersionKind{Group: "podsnapshot.gke.io", Version: "v1", Kind: "PodSnapshotPolicy"})
	psp.SetName("psp-manual")
	psp.SetNamespace("default")
	psp.Object["spec"] = map[string]interface{}{
		"selector":      map[string]interface{}{"matchLabels": map[string]interface{}{"pod-migration.gke.io/enabled": "true"}},
		"triggerConfig": map[string]interface{}{"type": "manual", "postCheckpoint": "stop"},
	}
	psp.Object["status"] = map[string]interface{}{"conditions": []interface{}{map[string]interface{}{"type": "Ready", "status": "True"}}}
	objs := []client.Object{
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: "default",
				Name:      budgetTestPod,
				UID:       types.UID(budgetTestUID),
				Labels:    map[string]string{"pod-migration.gke.io/enabled": "true"},
			},
			Spec: corev1.PodSpec{RuntimeClassName: &gvisor, NodeName: cordonedTestNode},
		},
		psp,
		cordonedNode(cordonedTestNode),
	}
	if job != nil {
		objs = append(objs, job)
	}
	return objs
}

func budgetTestJob(phase pmv1alpha1.PodMigrationJobPhase, conds ...metav1.Condition) *pmv1alpha1.PodMigrationJob {
	return &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "default",
			Name:      util.FormatPMJName(budgetTestPod, budgetTestUID),
			UID:       types.UID("old-job-uid"),
		},
		Spec: pmv1alpha1.PodMigrationJobSpec{
			PodRef:       corev1.LocalObjectReference{Name: budgetTestPod},
			TargetPodUID: budgetTestUID,
		},
		Status: pmv1alpha1.PodMigrationJobStatus{Phase: phase, Conditions: conds},
	}
}

func handleBudgetEviction(t *testing.T, objs []client.Object, dryRun bool) (admission.Response, client.Client, *record.FakeRecorder) {
	t.Helper()
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).WithStatusSubresource(&pmv1alpha1.PodMigrationJob{}).Build()
	recorder := record.NewFakeRecorder(10)
	gate := &EvictionGate{Client: c, APIReader: c, Recorder: recorder}
	req := admission.Request{}
	req.Namespace = "default"
	req.Name = budgetTestPod
	req.SubResource = "eviction"
	req.DryRun = &dryRun
	return gate.Handle(context.Background(), req), c, recorder
}

func TestEvictionGate_ReplacesJobThatTimedOutOnBudget(t *testing.T) {
	expired := budgetTestJob(pmv1alpha1.PodMigrationJobPhaseFailed,
		metav1.Condition{Type: "Ready", Status: metav1.ConditionFalse, Reason: util.ReasonDisruptionBudgetTimeout, LastTransitionTime: metav1.Now()})
	resp, c, recorder := handleBudgetEviction(t, budgetTestObjects(expired), false)
	if resp.Allowed || resp.Result == nil || resp.Result.Code != 429 {
		t.Fatalf("expected 429, got allowed=%t result=%+v", resp.Allowed, resp.Result)
	}
	job := &pmv1alpha1.PodMigrationJob{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: expired.Name}, job); err != nil {
		t.Fatalf("expected a new job: %v", err)
	}
	if job.UID == expired.UID || job.Status.Phase == pmv1alpha1.PodMigrationJobPhaseFailed {
		t.Errorf("expected a fresh job, got UID %q phase %q", job.UID, job.Status.Phase)
	}
	select {
	case ev := <-recorder.Events:
		if !strings.Contains(ev, "MigrationRestartedAfterBudgetWait") || !strings.Contains(ev, "PodDisruptionBudget") || strings.Contains(ev, "admission webhook") {
			t.Errorf("unexpected event %q, want MigrationRestartedAfterBudgetWait naming the PodDisruptionBudget", ev)
		}
	default:
		t.Error("expected a MigrationRestartedAfterBudgetWait event")
	}
}

func TestEvictionGate_OtherFailedJobsStillFallBackCold(t *testing.T) {
	failed := budgetTestJob(pmv1alpha1.PodMigrationJobPhaseFailed,
		metav1.Condition{Type: "Ready", Status: metav1.ConditionFalse, Reason: "Timeout", LastTransitionTime: metav1.Now()})
	resp, c, _ := handleBudgetEviction(t, budgetTestObjects(failed), false)
	if !resp.Allowed {
		t.Fatalf("expected the cold-eviction fallback, got %+v", resp.Result)
	}
	job := &pmv1alpha1.PodMigrationJob{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: failed.Name}, job); err != nil || job.UID != failed.UID {
		t.Errorf("the failed job must stay as it was: uid=%q err=%v", job.UID, err)
	}
}

func TestEvictionGate_WaitingForBudgetAnswers429(t *testing.T) {
	for _, reason := range []string{"BudgetExhausted", "PolicyUnavailable"} {
		t.Run(reason, func(t *testing.T) {
			waiting := budgetTestJob(pmv1alpha1.PodMigrationJobPhasePending,
				metav1.Condition{Type: util.ConditionDisruptionBudgetChecked, Status: metav1.ConditionFalse, Reason: reason, LastTransitionTime: metav1.Now()})
			resp, _, _ := handleBudgetEviction(t, budgetTestObjects(waiting), false)
			if resp.Allowed || resp.Result == nil || resp.Result.Code != 429 || !strings.Contains(resp.Result.Message, "PodDisruptionBudget") {
				t.Fatalf("expected a 429 that names the PodDisruptionBudget, got allowed=%t result=%+v", resp.Allowed, resp.Result)
			}
		})
	}
}

// TestEvictionGate_ReplacesJobThatTimedOutOnPolicy: a job that timed out in
// Pending waiting for an admission webhook that couldn't be called
// checkpointed nothing, and the evictor couldn't get past that webhook
// either. Like a job that waited for the budget, it's replaced with a fresh
// job instead of falling back to a cold eviction (#292).
func TestEvictionGate_ReplacesJobThatTimedOutOnPolicy(t *testing.T) {
	expired := budgetTestJob(pmv1alpha1.PodMigrationJobPhaseFailed,
		metav1.Condition{Type: "Ready", Status: metav1.ConditionFalse, Reason: util.ReasonDisruptionPolicyTimeout, LastTransitionTime: metav1.Now()})
	resp, c, recorder := handleBudgetEviction(t, budgetTestObjects(expired), false)
	if resp.Allowed || resp.Result == nil || resp.Result.Code != 429 {
		t.Fatalf("expected 429, got allowed=%t result=%+v", resp.Allowed, resp.Result)
	}
	job := &pmv1alpha1.PodMigrationJob{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: expired.Name}, job); err != nil {
		t.Fatalf("expected a new job: %v", err)
	}
	if job.UID == expired.UID || job.Status.Phase == pmv1alpha1.PodMigrationJobPhaseFailed {
		t.Errorf("expected a fresh job, got UID %q phase %q", job.UID, job.Status.Phase)
	}
	select {
	case ev := <-recorder.Events:
		if !strings.Contains(ev, "MigrationRestartedAfterBudgetWait") || !strings.Contains(ev, "admission webhook") {
			t.Errorf("unexpected event %q, want MigrationRestartedAfterBudgetWait naming the admission webhook", ev)
		}
	default:
		t.Error("expected a MigrationRestartedAfterBudgetWait event")
	}
}

func TestEvictionGate_DryRunNeverReplacesAJob(t *testing.T) {
	expired := budgetTestJob(pmv1alpha1.PodMigrationJobPhaseFailed,
		metav1.Condition{Type: "Ready", Status: metav1.ConditionFalse, Reason: util.ReasonDisruptionBudgetTimeout, LastTransitionTime: metav1.Now()})
	resp, c, _ := handleBudgetEviction(t, budgetTestObjects(expired), true)
	if !resp.Allowed {
		t.Fatalf("expected a dry run to be allowed, got %+v", resp.Result)
	}
	job := &pmv1alpha1.PodMigrationJob{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: expired.Name}, job); err != nil || job.UID != expired.UID {
		t.Errorf("a dry run must not replace the job: uid=%q err=%v", job.UID, err)
	}
}

// TestEvictionGate_ExpiredBudgetJobKeptWhenNoNewJob: a job that timed out
// waiting for the disruption budget is deleted only when a new job replaces
// it. An eviction that a later check lets go ahead without a migration leaves
// it as it was.
func TestEvictionGate_ExpiredBudgetJobKeptWhenNoNewJob(t *testing.T) {
	expired := func() *pmv1alpha1.PodMigrationJob {
		return budgetTestJob(pmv1alpha1.PodMigrationJobPhaseFailed,
			metav1.Condition{Type: "Ready", Status: metav1.ConditionFalse, Reason: util.ReasonDisruptionBudgetTimeout, LastTransitionTime: metav1.Now()})
	}
	tests := map[string]struct {
		objs        func() []client.Object
		wantMessage string
	}{
		"pod without a parent workload on a schedulable node": {
			objs: func() []client.Object {
				objs := budgetTestObjects(expired())
				objs[0].(*corev1.Pod).Spec.NodeName = "node-1"
				return append(objs, schedulableNode("node-1"))
			},
			wantMessage: barePodSkipped,
		},
		"no policy selects the pod": {
			objs: func() []client.Object {
				var objs []client.Object
				for _, o := range budgetTestObjects(expired()) {
					if _, isPolicy := o.(*unstructured.Unstructured); !isPolicy {
						objs = append(objs, o)
					}
				}
				return objs
			},
			wantMessage: "skipping migration: no valid manual+stop policy found",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			resp, c, _ := handleBudgetEviction(t, tc.objs(), false)
			if !resp.Allowed || resp.Result == nil || resp.Result.Message != tc.wantMessage {
				t.Fatalf("expected the eviction to be allowed with %q, got allowed=%t result=%+v", tc.wantMessage, resp.Allowed, resp.Result)
			}
			job := &pmv1alpha1.PodMigrationJob{}
			if err := c.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: util.FormatPMJName(budgetTestPod, budgetTestUID)}, job); err != nil || job.UID != "old-job-uid" {
				t.Errorf("the expired job must stay as it was: uid=%q err=%v", job.UID, err)
			}
		})
	}
}

// TestEvictionGate_ExpiredBudgetJobDeleteFailureAnswers429: the expired job is
// deleted with its UID as a precondition, so a fresh job that another replica
// created under the same name in the meantime is never deleted. When the
// delete fails, the eviction is retried: no new job, no event.
func TestEvictionGate_ExpiredBudgetJobDeleteFailureAnswers429(t *testing.T) {
	expired := budgetTestJob(pmv1alpha1.PodMigrationJobPhaseFailed,
		metav1.Condition{Type: "Ready", Status: metav1.ConditionFalse, Reason: util.ReasonDisruptionBudgetTimeout, LastTransitionTime: metav1.Now()})
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)
	deletes := 0
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(budgetTestObjects(expired)...).
		WithStatusSubresource(&pmv1alpha1.PodMigrationJob{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				if _, isJob := obj.(*pmv1alpha1.PodMigrationJob); !isJob {
					return cl.Delete(ctx, obj, opts...)
				}
				deletes++
				do := &client.DeleteOptions{}
				do.ApplyOptions(opts)
				if do.Preconditions == nil || do.Preconditions.UID == nil || *do.Preconditions.UID != expired.UID {
					t.Errorf("expired job deleted without its UID as a precondition: %+v", do.Preconditions)
				}
				return apierrors.NewConflict(schema.GroupResource{Group: pmv1alpha1.GroupVersion.Group, Resource: "podmigrationjobs"},
					obj.GetName(), errors.New("the UID in the precondition doesn't match"))
			},
		}).Build()
	recorder := record.NewFakeRecorder(10)
	gate := &EvictionGate{Client: c, APIReader: c, Recorder: recorder}
	req := admission.Request{}
	req.Namespace = "default"
	req.Name = budgetTestPod
	req.SubResource = "eviction"

	resp := gate.Handle(context.Background(), req)

	if resp.Allowed || resp.Result == nil || resp.Result.Code != 429 || !strings.Contains(resp.Result.Message, "replacing a migration job that timed out") {
		t.Fatalf("expected a 429 that retries the replacement, got allowed=%t result=%+v", resp.Allowed, resp.Result)
	}
	if deletes != 1 {
		t.Errorf("job deletes = %d, want 1", deletes)
	}
	job := &pmv1alpha1.PodMigrationJob{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: expired.Name}, job); err != nil || job.UID != expired.UID {
		t.Errorf("the expired job must stay as it was: uid=%q err=%v", job.UID, err)
	}
	select {
	case ev := <-recorder.Events:
		t.Errorf("unexpected event %q", ev)
	default:
	}
}
