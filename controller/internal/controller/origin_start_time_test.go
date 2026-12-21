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
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	pmv1alpha1 "github.com/gke-labs/pod-migration/controller/api/v1alpha1"
	"github.com/gke-labs/pod-migration/controller/internal/util"
)

// TestPodMigrationJobReconciler_Pending_RecordsOriginStartTime checks that a
// pending job records when the original pod of its source pod's workload was
// created (#298): the source pod's own origin-start-time when it's valid and
// not later than the pod's creationTimestamp, and the creationTimestamp
// otherwise. Recording never holds the job back, never replaces a recorded
// time, and goes out with the status write that moves the job on.
func TestPodMigrationJobReconciler_Pending_RecordsOriginStartTime(t *testing.T) {
	const (
		namespace = "default"
		podName   = "pm-redis-0"
		podUID    = "6b0f6f3e-27d9-4f43-9b6f-0f8d2c1c9a51"
	)
	jobName := util.FormatPMJName(podName, podUID)
	created := time.Date(2026, time.December, 10, 14, 0, 25, 0, time.UTC)
	firstPod := time.Date(2026, time.November, 1, 10, 0, 0, 0, time.UTC)

	tests := []struct {
		name string
		// podCreated is the source pod's creationTimestamp; zero means unset.
		podCreated time.Time
		// annotation, if set, is the source pod's origin-start-time.
		annotation *string
		// recorded is already in the job's status before the reconcile.
		recorded *time.Time
		// noTimeout: the job has no timeout annotation yet, so the reconcile
		// writes the whole job before its status.
		noTimeout     bool
		want          *time.Time
		wantJobWrites int
	}{
		{
			name:       "a pod without the annotation records its creation time",
			podCreated: created,
			want:       ptrTo(created),
		},
		{
			name:       "a valid earlier annotation is kept, so a repeat move keeps the first pod's time",
			podCreated: created,
			annotation: ptrTo("2026-11-01T10:00:00Z"),
			want:       ptrTo(firstPod),
		},
		{
			name:       "an annotation equal to the creation time is kept",
			podCreated: created,
			annotation: ptrTo("2026-12-10T14:00:25Z"),
			want:       ptrTo(created),
		},
		{
			name:       "an annotation later than the creation time records the creation time",
			podCreated: created,
			annotation: ptrTo("2026-12-31T00:00:00Z"),
			want:       ptrTo(created),
		},
		{
			name:       "an annotation that doesn't parse records the creation time",
			podCreated: created,
			annotation: ptrTo("yesterday"),
			want:       ptrTo(created),
		},
		{
			name:       "an earlier time with an offset records the creation time",
			podCreated: created,
			annotation: ptrTo("2026-11-01T18:00:00+08:00"),
			want:       ptrTo(created),
		},
		{
			name:       "an earlier time with fractional seconds records the creation time",
			podCreated: created,
			annotation: ptrTo("2026-11-01T10:00:00.5Z"),
			want:       ptrTo(created),
		},
		{
			name:       "an empty annotation records the creation time",
			podCreated: created,
			annotation: ptrTo(""),
			want:       ptrTo(created),
		},
		{
			name:       "a recorded time is not replaced",
			podCreated: created,
			annotation: ptrTo("2026-10-01T08:00:00Z"),
			recorded:   ptrTo(firstPod),
			want:       ptrTo(firstPod),
		},
		{
			name:       "a recorded time is not replaced by a later creation time",
			podCreated: created,
			recorded:   ptrTo(firstPod),
			want:       ptrTo(firstPod),
		},
		{
			name: "a pod without a creation time records nothing and the job moves on",
		},
		{
			// The timeout's Update writes the whole job; the recorded time is
			// in its status, so it must survive it.
			name:          "the time survives the timeout written while pending",
			podCreated:    created,
			noTimeout:     true,
			want:          ptrTo(created),
			wantJobWrites: 1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			scheme := runtime.NewScheme()
			_ = corev1.AddToScheme(scheme)
			_ = pmv1alpha1.AddToScheme(scheme)

			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
				Namespace:         namespace,
				Name:              podName,
				UID:               types.UID(podUID),
				CreationTimestamp: metav1.NewTime(tc.podCreated),
			}}
			if tc.annotation != nil {
				pod.Annotations = map[string]string{util.AnnotationOriginStartTime: *tc.annotation}
			}
			annotations := map[string]string{util.AnnotationMigrationTimeout: "10m0s"}
			if tc.noTimeout {
				annotations = nil
			}
			pmj := &pmv1alpha1.PodMigrationJob{
				ObjectMeta: metav1.ObjectMeta{
					Namespace:         namespace,
					Name:              jobName,
					Annotations:       annotations,
					CreationTimestamp: metav1.Now(),
				},
				Spec: pmv1alpha1.PodMigrationJobSpec{
					PodRef:       corev1.LocalObjectReference{Name: podName},
					TargetPodUID: podUID,
				},
				Status: pmv1alpha1.PodMigrationJobStatus{Phase: pmv1alpha1.PodMigrationJobPhasePending},
			}
			if tc.recorded != nil {
				recorded := metav1.NewTime(*tc.recorded)
				pmj.Status.OriginPodStartTime = &recorded
			}
			jobWrites, statusWrites := 0, 0
			c := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(pod, pmj).
				WithStatusSubresource(&pmv1alpha1.PodMigrationJob{}).
				WithInterceptorFuncs(interceptor.Funcs{
					Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
						if _, ok := obj.(*pmv1alpha1.PodMigrationJob); ok {
							jobWrites++
						}
						return c.Patch(ctx, obj, patch, opts...)
					},
					Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
						if _, ok := obj.(*pmv1alpha1.PodMigrationJob); ok {
							jobWrites++
						}
						return c.Update(ctx, obj, opts...)
					},
					SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
						if _, ok := obj.(*pmv1alpha1.PodMigrationJob); ok && sub == "status" {
							statusWrites++
						}
						return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
					},
					SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
						if _, ok := obj.(*pmv1alpha1.PodMigrationJob); ok && sub == "status" {
							statusWrites++
						}
						return c.SubResource(sub).Update(ctx, obj, opts...)
					},
				}).
				Build()
			r := &PodMigrationJobReconciler{Client: c, Scheme: scheme}

			key := types.NamespacedName{Namespace: namespace, Name: jobName}
			if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
				t.Fatalf("Reconcile failed: %v", err)
			}

			got := &pmv1alpha1.PodMigrationJob{}
			if err := c.Get(ctx, key, got); err != nil {
				t.Fatalf("Failed to get PMJ: %v", err)
			}
			if got.Status.Phase != pmv1alpha1.PodMigrationJobPhaseSnapshotting {
				t.Errorf("phase = %s, want %s", got.Status.Phase, pmv1alpha1.PodMigrationJobPhaseSnapshotting)
			}
			switch {
			case tc.want == nil && got.Status.OriginPodStartTime != nil:
				t.Errorf("originPodStartTime = %v, want none", got.Status.OriginPodStartTime)
			case tc.want != nil && (got.Status.OriginPodStartTime == nil || !got.Status.OriginPodStartTime.Time.Equal(*tc.want)):
				t.Errorf("originPodStartTime = %v, want %v", got.Status.OriginPodStartTime, *tc.want)
			}
			if jobWrites != tc.wantJobWrites {
				t.Errorf("writes to the job outside its status = %d, want %d", jobWrites, tc.wantJobWrites)
			}
			// The time rides the one status write that moves the job on.
			if statusWrites != 1 {
				t.Errorf("status writes = %d, want 1", statusWrites)
			}
		})
	}
}

// TestRecordOriginStartTime_PodWithoutCreationTimestamp checks the guard
// directly. A zero time is written as null, so the reconcile tests can't
// tell it from no time, but in memory it would differ from the job's stored
// status and make a job waiting for its budget write that status every pass.
func TestRecordOriginStartTime_PodWithoutCreationTimestamp(t *testing.T) {
	job := &pmv1alpha1.PodMigrationJob{}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Annotations: map[string]string{util.AnnotationOriginStartTime: "2026-11-01T10:00:00Z"},
	}}
	recordOriginStartTime(context.Background(), job, pod)
	if job.Status.OriginPodStartTime != nil {
		t.Errorf("originPodStartTime = %v, want none for a pod without a creationTimestamp", job.Status.OriginPodStartTime)
	}
}

// TestPodMigrationJobReconciler_Pending_RecordsOriginStartTimeOnBothTriggers
// checks that jobs from both triggers record the time: the eviction webhook's,
// which pass the disruption budget check first, and the Spot preemption
// controller's, which skip it.
func TestPodMigrationJobReconciler_Pending_RecordsOriginStartTimeOnBothTriggers(t *testing.T) {
	created := time.Date(2026, time.December, 1, 8, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name       string
		labels     map[string]string
		wantChecks int
	}{
		{name: "eviction", wantChecks: 1},
		{
			name:       "Spot preemption",
			labels:     map[string]string{util.LabelTriggerSource: util.TriggerSourceSpotPreemption},
			wantChecks: 0,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := budgetSourcePod()
			pod.CreationTimestamp = metav1.NewTime(created)
			job := budgetJob(time.Now(), tc.labels)
			c := fake.NewClientBuilder().WithScheme(budgetScheme()).
				WithObjects(pod, job).
				WithStatusSubresource(&pmv1alpha1.PodMigrationJob{}).
				Build()
			checker := &stubBudgetChecker{reason: reasonBudgetAllowed}

			_, got := reconcileBudget(t, c, checker, nil)
			if got.Status.Phase != pmv1alpha1.PodMigrationJobPhaseSnapshotting {
				t.Fatalf("phase = %s, want Snapshotting", got.Status.Phase)
			}
			if checker.calls != tc.wantChecks {
				t.Errorf("budget checks = %d, want %d", checker.calls, tc.wantChecks)
			}
			if got.Status.OriginPodStartTime == nil || !got.Status.OriginPodStartTime.Time.Equal(created) {
				t.Errorf("originPodStartTime = %v, want %v", got.Status.OriginPodStartTime, created)
			}
		})
	}
}

// TestPodMigrationJobReconciler_Pending_NoOriginStartTimeForUnusableSource
// checks that the time is recorded only after the source pod passes the
// Pending checks: a source replaced under its name or one that has finished
// fails the job, which records no time.
func TestPodMigrationJobReconciler_Pending_NoOriginStartTimeForUnusableSource(t *testing.T) {
	created := time.Date(2026, time.December, 1, 8, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name       string
		mutate     func(pod *corev1.Pod)
		wantReason string
	}{
		{
			name:       "a source replaced under its name",
			mutate:     func(pod *corev1.Pod) { pod.UID = "another-uid" },
			wantReason: "PodNotFound",
		},
		{
			name:       "a source that has finished",
			mutate:     func(pod *corev1.Pod) { pod.Status.Phase = corev1.PodSucceeded },
			wantReason: "OriginPodTerminated",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := budgetSourcePod()
			pod.CreationTimestamp = metav1.NewTime(created)
			pod.Annotations = map[string]string{util.AnnotationOriginStartTime: "2026-11-01T10:00:00Z"}
			tc.mutate(pod)
			job := budgetJob(time.Now(), nil)
			job.Annotations = map[string]string{util.AnnotationMigrationTimeout: "10m0s"}
			c := fake.NewClientBuilder().WithScheme(budgetScheme()).
				WithObjects(pod, job).
				WithStatusSubresource(&pmv1alpha1.PodMigrationJob{}).
				Build()

			_, got := reconcileBudget(t, c, nil, nil)
			if got.Status.Phase != pmv1alpha1.PodMigrationJobPhaseFailed {
				t.Fatalf("phase = %s, want Failed", got.Status.Phase)
			}
			if cond := meta.FindStatusCondition(got.Status.Conditions, "Ready"); cond == nil || cond.Reason != tc.wantReason {
				t.Errorf("Ready condition = %+v, want reason %s", cond, tc.wantReason)
			}
			if got.Status.OriginPodStartTime != nil {
				t.Errorf("originPodStartTime = %v, want none for a job that failed on its source", got.Status.OriginPodStartTime)
			}
		})
	}
}

// TestPodMigrationJobReconciler_Pending_OriginStartTimeForUpgradedJob checks a
// pending job that an earlier controller version left with everything else
// recorded: the reconcile reads its source pod once more to record the time.
// Once the time is recorded, a pass doesn't read the source pod for it again.
func TestPodMigrationJobReconciler_Pending_OriginStartTimeForUpgradedJob(t *testing.T) {
	created := time.Date(2026, time.December, 1, 8, 0, 0, 0, time.UTC)
	recorded := time.Date(2026, time.November, 1, 10, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name         string
		recorded     *time.Time
		want         time.Time
		wantPodReads int
	}{
		{name: "no time recorded yet", want: created, wantPodReads: 1},
		{name: "a time already recorded", recorded: &recorded, want: recorded, wantPodReads: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := budgetSourcePod()
			pod.CreationTimestamp = metav1.NewTime(created)
			job := budgetJob(time.Now(), nil)
			job.Annotations = map[string]string{util.AnnotationMigrationTimeout: "10m0s"}
			// Everything else the Pending pass records is there already, so
			// only the missing time can make it read the source pod.
			job.Status.PVsToDetach = []string{"pv-data"}
			job.Status.OriginNodeName = "gvisor-node-a"
			job.Status.OriginNodeInstanceType = "n2-standard-4"
			job.Status.OriginNodeKubeletVersion = "v1.37.1-gke.2097000"
			if tc.recorded != nil {
				ts := metav1.NewTime(*tc.recorded)
				job.Status.OriginPodStartTime = &ts
			}
			podReads := 0
			c := fake.NewClientBuilder().WithScheme(budgetScheme()).
				WithObjects(pod, job).
				WithStatusSubresource(&pmv1alpha1.PodMigrationJob{}).
				WithInterceptorFuncs(interceptor.Funcs{
					Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
						if _, ok := obj.(*corev1.Pod); ok && key.Name == budgetPod {
							podReads++
						}
						return c.Get(ctx, key, obj, opts...)
					},
				}).
				Build()

			_, got := reconcileBudget(t, c, nil, nil)
			if got.Status.Phase != pmv1alpha1.PodMigrationJobPhaseSnapshotting {
				t.Fatalf("phase = %s, want Snapshotting", got.Status.Phase)
			}
			if got.Status.OriginPodStartTime == nil || !got.Status.OriginPodStartTime.Time.Equal(tc.want) {
				t.Errorf("originPodStartTime = %v, want %v", got.Status.OriginPodStartTime, tc.want)
			}
			if podReads != tc.wantPodReads {
				t.Errorf("source pod reads = %d, want %d", podReads, tc.wantPodReads)
			}
		})
	}
}

// TestPodMigrationJobReconciler_Pending_OriginStartTimeSurvivesBudgetWait
// checks that a job held in Pending by its disruption budget saves the time
// with the status write that records the wait, that a recheck with nothing
// new writes nothing, that a job an earlier version left waiting without the
// time gets it in one write, and that the time is kept when the job moves on.
func TestPodMigrationJobReconciler_Pending_OriginStartTimeSurvivesBudgetWait(t *testing.T) {
	created := time.Date(2026, time.December, 1, 8, 0, 0, 0, time.UTC)
	pod := budgetSourcePod()
	pod.CreationTimestamp = metav1.NewTime(created)
	job := budgetJob(time.Now(), nil)
	job.Annotations = map[string]string{util.AnnotationMigrationTimeout: "12m"}
	statusWrites := 0
	c := fake.NewClientBuilder().WithScheme(budgetScheme()).
		WithObjects(pod, job).
		WithStatusSubresource(&pmv1alpha1.PodMigrationJob{}).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
				if _, ok := obj.(*pmv1alpha1.PodMigrationJob); ok && sub == "status" {
					statusWrites++
				}
				return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
			},
		}).
		Build()
	checker := &stubBudgetChecker{reason: reasonBudgetExhausted, err: budgetRefusal()}
	recorded := func(t *testing.T, got *pmv1alpha1.PodMigrationJob) {
		t.Helper()
		if got.Status.OriginPodStartTime == nil || !got.Status.OriginPodStartTime.Time.Equal(created) {
			t.Errorf("originPodStartTime = %v, want %v", got.Status.OriginPodStartTime, created)
		}
	}

	_, got := reconcileBudget(t, c, checker, nil)
	if got.Status.Phase != pmv1alpha1.PodMigrationJobPhasePending {
		t.Fatalf("phase = %s, want Pending while the budget is exhausted", got.Status.Phase)
	}
	recorded(t, got)
	if statusWrites != 1 {
		t.Errorf("status writes on the first pass = %d, want 1", statusWrites)
	}

	_, _ = reconcileBudget(t, c, checker, nil)
	if statusWrites != 1 {
		t.Errorf("status writes after a recheck with nothing new = %d, want still 1", statusWrites)
	}

	// An earlier version recorded the wait but not the time.
	got.Status.OriginPodStartTime = nil
	if err := c.Status().Update(context.Background(), got); err != nil {
		t.Fatalf("clearing the time: %v", err)
	}
	_, got = reconcileBudget(t, c, checker, nil)
	recorded(t, got)
	if statusWrites != 2 {
		t.Errorf("status writes after the time was missing = %d, want 2", statusWrites)
	}
	_, _ = reconcileBudget(t, c, checker, nil)
	if statusWrites != 2 {
		t.Errorf("status writes after another recheck = %d, want still 2", statusWrites)
	}

	checker.reason, checker.err = reasonBudgetAllowed, nil
	_, got = reconcileBudget(t, c, checker, nil)
	if got.Status.Phase != pmv1alpha1.PodMigrationJobPhaseSnapshotting {
		t.Fatalf("phase = %s, want Snapshotting once the budget allows it", got.Status.Phase)
	}
	recorded(t, got)
}
