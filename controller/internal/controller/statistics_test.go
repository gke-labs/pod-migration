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
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	pmv1alpha1 "github.com/gke-labs/pod-migration/controller/api/v1alpha1"
	"github.com/gke-labs/pod-migration/controller/internal/util"
)

func newTestPodMigration(namespace, name string) *pmv1alpha1.PodMigration {
	return &pmv1alpha1.PodMigration{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      name,
		},
		Spec: pmv1alpha1.PodMigrationSpec{
			Storage: pmv1alpha1.StorageSpec{
				Location: fmt.Sprintf("gs://test-bucket/%s/snapshots", namespace),
			},
		},
	}
}

func newTestPMJ(namespace, name string, phase pmv1alpha1.PodMigrationJobPhase) *pmv1alpha1.PodMigrationJob {
	return &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      name,
		},
		Spec: pmv1alpha1.PodMigrationJobSpec{
			PodRef:       corev1.LocalObjectReference{Name: "pod-" + name},
			TargetPodUID: "uid-" + name,
		},
		Status: pmv1alpha1.PodMigrationJobStatus{
			Phase: phase,
		},
	}
}

func setupStatisticsReconciler(scheme *runtime.Scheme, objs ...client.Object) (*PodMigrationJobReconciler, client.Client) {
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&pmv1alpha1.PodMigrationJob{}, &pmv1alpha1.PodMigration{}).
		WithObjects(objs...).
		Build()
	r := &PodMigrationJobReconciler{
		Client:   c,
		Scheme:   scheme,
		Recorder: record.NewFakeRecorder(10),
	}
	return r, c
}

func TestStatistics_Succeeded(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = pmv1alpha1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)

	ns := "test-ns"
	pm := newTestPodMigration(ns, "test-pm")
	job := newTestPMJ(ns, "job-succ", pmv1alpha1.PodMigrationJobPhaseRestoring)

	r, c := setupStatisticsReconciler(scheme, pm, job)
	origJob := job.DeepCopy()

	// Conclude job as Succeeded
	job.Status.Phase = pmv1alpha1.PodMigrationJobPhaseSucceeded
	now := metav1.Now()
	job.Status.CompletionTime = &now
	meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
		Type:   "Ready",
		Status: metav1.ConditionTrue,
		Reason: "RestoreVerified",
	})

	ctx := context.Background()
	if err := r.patchStatus(ctx, job, origJob); err != nil {
		t.Fatalf("patchStatus failed: %v", err)
	}

	// Verify PodMigration statistics
	gotPM := &pmv1alpha1.PodMigration{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: pm.Name}, gotPM); err != nil {
		t.Fatalf("failed to get PodMigration: %v", err)
	}
	stats := gotPM.Status.Statistics
	if stats == nil {
		t.Fatalf("expected non-nil Statistics on PodMigration")
	}
	if stats.MigrationsTotal != 1 {
		t.Errorf("expected MigrationsTotal=1, got %d", stats.MigrationsTotal)
	}
	if stats.MigrationsSucceeded != 1 {
		t.Errorf("expected MigrationsSucceeded=1, got %d", stats.MigrationsSucceeded)
	}
	if stats.MigrationsFailed != 0 {
		t.Errorf("expected MigrationsFailed=0, got %d", stats.MigrationsFailed)
	}
	if stats.MigrationsSucceededWithoutRestore != 0 {
		t.Errorf("expected MigrationsSucceededWithoutRestore=0, got %d", stats.MigrationsSucceededWithoutRestore)
	}
	if stats.MigrationsFallback != 0 {
		t.Errorf("expected MigrationsFallback=0, got %d", stats.MigrationsFallback)
	}
	if stats.LastMigrationTime == nil {
		t.Errorf("expected non-nil LastMigrationTime")
	}

	// Verify BySource: direct
	if len(stats.BySource) != 1 || stats.BySource[0].Source != "direct" || stats.BySource[0].Total != 1 || stats.BySource[0].Succeeded != 1 {
		t.Errorf("unexpected BySource: %+v", stats.BySource)
	}

	// Verify ByTrigger: manual
	if len(stats.ByTrigger) != 1 || stats.ByTrigger[0].Trigger != "manual" || stats.ByTrigger[0].Total != 1 || stats.ByTrigger[0].Succeeded != 1 {
		t.Errorf("unexpected ByTrigger: %+v", stats.ByTrigger)
	}
}

func TestStatistics_SucceededWithoutRestore_And_Fallback(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = pmv1alpha1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)

	ns := "test-ns"
	pm := newTestPodMigration(ns, "test-pm")

	// Job 1: SucceededWithoutRestore with NoCompatibleNode (not fallback)
	job1 := newTestPMJ(ns, "job-swor", pmv1alpha1.PodMigrationJobPhasePending)
	job1.Labels = map[string]string{util.LabelTriggerSource: util.TriggerSourceEviction}

	// Job 2: SucceededWithoutRestore with FallbackToColdStart (fallback)
	job2 := newTestPMJ(ns, "job-fallback", pmv1alpha1.PodMigrationJobPhaseRestoring)
	job2.Labels = map[string]string{util.LabelTriggerSource: util.TriggerSourceSpotPreemption}

	r, c := setupStatisticsReconciler(scheme, pm, job1, job2)
	ctx := context.Background()

	// Patch job 1
	orig1 := job1.DeepCopy()
	job1.Status.Phase = pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore
	meta.SetStatusCondition(&job1.Status.Conditions, metav1.Condition{
		Type:   "Restored",
		Status: metav1.ConditionFalse,
		Reason: "NoCompatibleNode",
	})
	if err := r.patchStatus(ctx, job1, orig1); err != nil {
		t.Fatalf("patchStatus job1: %v", err)
	}

	// Patch job 2
	orig2 := job2.DeepCopy()
	job2.Status.Phase = pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore
	meta.SetStatusCondition(&job2.Status.Conditions, metav1.Condition{
		Type:   "Restored",
		Status: metav1.ConditionFalse,
		Reason: "FallbackToColdStart",
	})
	if err := r.patchStatus(ctx, job2, orig2); err != nil {
		t.Fatalf("patchStatus job2: %v", err)
	}

	gotPM := &pmv1alpha1.PodMigration{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: pm.Name}, gotPM); err != nil {
		t.Fatalf("get PodMigration: %v", err)
	}
	stats := gotPM.Status.Statistics
	if stats == nil {
		t.Fatalf("expected non-nil Statistics")
	}

	if stats.MigrationsTotal != 2 {
		t.Errorf("expected MigrationsTotal=2, got %d", stats.MigrationsTotal)
	}
	if stats.MigrationsSucceededWithoutRestore != 2 {
		t.Errorf("expected MigrationsSucceededWithoutRestore=2, got %d", stats.MigrationsSucceededWithoutRestore)
	}
	if stats.MigrationsFallback != 1 {
		t.Errorf("expected MigrationsFallback=1, got %d", stats.MigrationsFallback)
	}
	if stats.MigrationsSucceeded != 0 {
		t.Errorf("expected MigrationsSucceeded=0, got %d", stats.MigrationsSucceeded)
	}

	// Triggers should have eviction and spotPreemption with Succeeded=0
	foundEviction := false
	foundSpot := false
	for _, tr := range stats.ByTrigger {
		if tr.Trigger == "eviction" && tr.Total == 1 && tr.Succeeded == 0 {
			foundEviction = true
		}
		if tr.Trigger == "spotPreemption" && tr.Total == 1 && tr.Succeeded == 0 {
			foundSpot = true
		}
	}
	if !foundEviction || !foundSpot {
		t.Errorf("expected triggers eviction and spotPreemption, got %+v", stats.ByTrigger)
	}
}

func TestStatistics_Failed(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = pmv1alpha1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)

	ns := "test-ns"
	pm := newTestPodMigration(ns, "test-pm")
	job := newTestPMJ(ns, "job-fail", pmv1alpha1.PodMigrationJobPhaseSnapshotting)

	r, c := setupStatisticsReconciler(scheme, pm, job)
	ctx := context.Background()

	orig := job.DeepCopy()
	job.Status.Phase = pmv1alpha1.PodMigrationJobPhaseFailed
	meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
		Type:   "Ready",
		Status: metav1.ConditionFalse,
		Reason: "MigrationTimeout",
	})
	if err := r.patchStatus(ctx, job, orig); err != nil {
		t.Fatalf("patchStatus failed: %v", err)
	}

	gotPM := &pmv1alpha1.PodMigration{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: pm.Name}, gotPM); err != nil {
		t.Fatalf("get PodMigration: %v", err)
	}
	stats := gotPM.Status.Statistics
	if stats.MigrationsTotal != 1 || stats.MigrationsFailed != 1 {
		t.Errorf("expected Total=1, Failed=1, got Total=%d, Failed=%d", stats.MigrationsTotal, stats.MigrationsFailed)
	}
}

func TestStatistics_Idempotency(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = pmv1alpha1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)

	ns := "test-ns"
	pm := newTestPodMigration(ns, "test-pm")
	job := newTestPMJ(ns, "job-idemp", pmv1alpha1.PodMigrationJobPhaseRestoring)

	r, c := setupStatisticsReconciler(scheme, pm, job)
	ctx := context.Background()

	// Initial terminal transition
	orig := job.DeepCopy()
	job.Status.Phase = pmv1alpha1.PodMigrationJobPhaseSucceeded
	if err := r.patchStatus(ctx, job, orig); err != nil {
		t.Fatalf("first patchStatus failed: %v", err)
	}

	// Verify stats count is 1
	gotPM := &pmv1alpha1.PodMigration{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: pm.Name}, gotPM); err != nil {
		t.Fatalf("get PodMigration: %v", err)
	}
	if gotPM.Status.Statistics.MigrationsTotal != 1 {
		t.Fatalf("expected 1, got %d", gotPM.Status.Statistics.MigrationsTotal)
	}

	// Subsequent patchStatus calls on the already-terminal job
	orig2 := job.DeepCopy()
	if err := r.patchStatus(ctx, job, orig2); err != nil {
		t.Fatalf("second patchStatus failed: %v", err)
	}

	// Verify stats remain exactly 1
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: pm.Name}, gotPM); err != nil {
		t.Fatalf("get PodMigration: %v", err)
	}
	if gotPM.Status.Statistics.MigrationsTotal != 1 {
		t.Errorf("idempotency violated: expected MigrationsTotal=1, got %d", gotPM.Status.Statistics.MigrationsTotal)
	}
	if gotPM.Status.Statistics.MigrationsSucceeded != 1 {
		t.Errorf("idempotency violated: expected MigrationsSucceeded=1, got %d", gotPM.Status.Statistics.MigrationsSucceeded)
	}
}

func TestStatistics_WorkloadSource_KubeflowWorkspaces(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = pmv1alpha1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)

	ns := "test-ns"

	// Case 1: PodMigration carries app.kubernetes.io/managed-by: gke-workspace-snapshot-addon
	pm1 := newTestPodMigration(ns, "pm-addon")
	pm1.Labels = map[string]string{util.LabelAppManagedBy: util.ValueGKEWorkspaceSnapshotAddon}
	job1 := newTestPMJ(ns, "job-addon", pmv1alpha1.PodMigrationJobPhasePending)

	r1, c1 := setupStatisticsReconciler(scheme, pm1, job1)
	ctx := context.Background()

	orig1 := job1.DeepCopy()
	job1.Status.Phase = pmv1alpha1.PodMigrationJobPhaseSucceeded
	if err := r1.patchStatus(ctx, job1, orig1); err != nil {
		t.Fatalf("patchStatus job1: %v", err)
	}

	gotPM1 := &pmv1alpha1.PodMigration{}
	_ = c1.Get(ctx, types.NamespacedName{Namespace: ns, Name: pm1.Name}, gotPM1)
	if len(gotPM1.Status.Statistics.BySource) != 1 || gotPM1.Status.Statistics.BySource[0].Source != "kubeflow-workspaces" {
		t.Errorf("expected source kubeflow-workspaces via managed-by label, got %+v", gotPM1.Status.Statistics.BySource)
	}

	// Case 2: Pod carries workspaces.kubeflow.org/workspace-name
	pm2 := newTestPodMigration("ns2", "pm-plain")
	pod2 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "ns2",
			Name:      "pod-job-ws",
			Labels:    map[string]string{util.LabelKubeflowWorkspaceName: "my-workspace"},
		},
	}
	job2 := newTestPMJ("ns2", "job-ws", pmv1alpha1.PodMigrationJobPhasePending)

	r2, c2 := setupStatisticsReconciler(scheme, pm2, pod2, job2)
	orig2 := job2.DeepCopy()
	job2.Status.Phase = pmv1alpha1.PodMigrationJobPhaseSucceeded
	if err := r2.patchStatus(ctx, job2, orig2); err != nil {
		t.Fatalf("patchStatus job2: %v", err)
	}

	gotPM2 := &pmv1alpha1.PodMigration{}
	_ = c2.Get(ctx, types.NamespacedName{Namespace: "ns2", Name: pm2.Name}, gotPM2)
	if len(gotPM2.Status.Statistics.BySource) != 1 || gotPM2.Status.Statistics.BySource[0].Source != "kubeflow-workspaces" {
		t.Errorf("expected source kubeflow-workspaces via pod label, got %+v", gotPM2.Status.Statistics.BySource)
	}
}

// conflictClient wraps a client.Client and injects an optimistic lock conflict
// on the first N status updates to a PodMigration.
type conflictClient struct {
	client.Client
	conflictCount int32
	maxConflicts  int32
}

func (c *conflictClient) Status() client.SubResourceWriter {
	return &conflictStatusWriter{SubResourceWriter: c.Client.Status(), parent: c}
}

type conflictStatusWriter struct {
	client.SubResourceWriter
	parent *conflictClient
}

func (w *conflictStatusWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	if _, ok := obj.(*pmv1alpha1.PodMigration); ok {
		if atomic.AddInt32(&w.parent.conflictCount, 1) <= w.parent.maxConflicts {
			return apierrors.NewConflict(schema.GroupResource{Group: "podmigration.gke.io", Resource: "podmigrations"}, obj.GetName(), fmt.Errorf("simulated conflict"))
		}
	}
	return w.SubResourceWriter.Update(ctx, obj, opts...)
}

func (w *conflictStatusWriter) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
	if _, ok := obj.(*pmv1alpha1.PodMigration); ok {
		if atomic.AddInt32(&w.parent.conflictCount, 1) <= w.parent.maxConflicts {
			return apierrors.NewConflict(schema.GroupResource{Group: "podmigration.gke.io", Resource: "podmigrations"}, obj.GetName(), fmt.Errorf("simulated conflict"))
		}
	}
	return w.SubResourceWriter.Patch(ctx, obj, patch, opts...)
}

func TestStatistics_ConflictRetry(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = pmv1alpha1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)

	ns := "test-ns"
	pm := newTestPodMigration(ns, "test-pm")
	job := newTestPMJ(ns, "job-conflict", pmv1alpha1.PodMigrationJobPhasePending)

	baseClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&pmv1alpha1.PodMigrationJob{}, &pmv1alpha1.PodMigration{}).
		WithObjects(pm, job).
		Build()

	// Inject 2 conflicts before succeeding
	cClient := &conflictClient{
		Client:       baseClient,
		maxConflicts: 2,
	}

	r := &PodMigrationJobReconciler{
		Client:   cClient,
		Scheme:   scheme,
		Recorder: record.NewFakeRecorder(10),
	}

	ctx := context.Background()
	orig := job.DeepCopy()
	job.Status.Phase = pmv1alpha1.PodMigrationJobPhaseSucceeded

	if err := r.patchStatus(ctx, job, orig); err != nil {
		t.Fatalf("patchStatus failed despite retry: %v", err)
	}

	if atomic.LoadInt32(&cClient.conflictCount) <= 2 {
		t.Errorf("expected at least 3 update attempts (2 conflicts + 1 success), got %d", cClient.conflictCount)
	}

	gotPM := &pmv1alpha1.PodMigration{}
	if err := cClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: pm.Name}, gotPM); err != nil {
		t.Fatalf("get PodMigration: %v", err)
	}
	if gotPM.Status.Statistics == nil || gotPM.Status.Statistics.MigrationsTotal != 1 {
		t.Errorf("expected MigrationsTotal=1 after retried update, got %+v", gotPM.Status.Statistics)
	}
}

func TestStatistics_NonTerminalPhases_Skipped(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = pmv1alpha1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)

	nonTerminalPhases := []pmv1alpha1.PodMigrationJobPhase{
		pmv1alpha1.PodMigrationJobPhasePending,
		pmv1alpha1.PodMigrationJobPhaseSnapshotting,
		pmv1alpha1.PodMigrationJobPhaseEvicting,
		pmv1alpha1.PodMigrationJobPhaseRestoring,
	}

	for _, phase := range nonTerminalPhases {
		t.Run(string(phase), func(t *testing.T) {
			ns := "test-ns-" + strings.ToLower(string(phase))
			pm := newTestPodMigration(ns, "test-pm")
			job := newTestPMJ(ns, "job-1", phase)

			c := fake.NewClientBuilder().
				WithScheme(scheme).
				WithStatusSubresource(&pmv1alpha1.PodMigrationJob{}, &pmv1alpha1.PodMigration{}).
				WithObjects(pm, job).
				Build()

			r := &PodMigrationJobReconciler{
				Client:   c,
				Scheme:   scheme,
				Recorder: record.NewFakeRecorder(10),
			}

			ctx := context.Background()
			if err := r.recordTerminalStatistics(ctx, job); err != nil {
				t.Fatalf("unexpected error for non-terminal phase %s: %v", phase, err)
			}

			gotPM := &pmv1alpha1.PodMigration{}
			if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: pm.Name}, gotPM); err != nil {
				t.Fatalf("get PodMigration: %v", err)
			}
			if gotPM.Status.Statistics != nil {
				t.Errorf("expected Statistics to remain nil for non-terminal phase %s, got %+v", phase, gotPM.Status.Statistics)
			}
		})
	}
}

func TestStatistics_RestoreCrashFallback(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = pmv1alpha1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)

	ns := "test-ns-restore-crash"
	pm := newTestPodMigration(ns, "test-pm")
	job := newTestPMJ(ns, "job-crash", pmv1alpha1.PodMigrationJobPhaseRestoring)

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&pmv1alpha1.PodMigrationJob{}, &pmv1alpha1.PodMigration{}).
		WithObjects(pm, job).
		Build()

	r := &PodMigrationJobReconciler{
		Client:   c,
		Scheme:   scheme,
		Recorder: record.NewFakeRecorder(10),
	}

	ctx := context.Background()
	orig := job.DeepCopy()
	job.Status.Phase = pmv1alpha1.PodMigrationJobPhaseFailed
	meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
		Type:               "Restored",
		Status:             metav1.ConditionFalse,
		Reason:             ReasonRestoreCrashFallback,
		Message:            "Restore failed with known crash signature",
		ObservedGeneration: job.Generation,
	})
	meta.SetStatusCondition(&job.Status.Conditions, metav1.Condition{
		Type:               "Ready",
		Status:             metav1.ConditionFalse,
		Reason:             ReasonRestoreCrashFallback,
		Message:            "Restore failed with known crash signature",
		ObservedGeneration: job.Generation,
	})

	if err := r.patchStatus(ctx, job, orig); err != nil {
		t.Fatalf("patchStatus failed: %v", err)
	}

	gotPM := &pmv1alpha1.PodMigration{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: pm.Name}, gotPM); err != nil {
		t.Fatalf("get PodMigration: %v", err)
	}
	if gotPM.Status.Statistics == nil {
		t.Fatalf("expected Statistics to be populated")
	}
	if gotPM.Status.Statistics.MigrationsTotal != 1 {
		t.Errorf("expected MigrationsTotal=1, got %d", gotPM.Status.Statistics.MigrationsTotal)
	}
	if gotPM.Status.Statistics.MigrationsFailed != 1 {
		t.Errorf("expected MigrationsFailed=1, got %d", gotPM.Status.Statistics.MigrationsFailed)
	}
	if gotPM.Status.Statistics.MigrationsFallback != 1 {
		t.Errorf("expected MigrationsFallback=1 for restore crash fallback, got %d", gotPM.Status.Statistics.MigrationsFallback)
	}
}

type jobConflictClient struct {
	client.Client
	failJobPatch bool
}

func (c *jobConflictClient) Status() client.SubResourceWriter {
	return &jobConflictStatusWriter{SubResourceWriter: c.Client.Status(), parent: c}
}

type jobConflictStatusWriter struct {
	client.SubResourceWriter
	parent *jobConflictClient
}

func (w *jobConflictStatusWriter) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
	if _, ok := obj.(*pmv1alpha1.PodMigrationJob); ok && w.parent.failJobPatch {
		return apierrors.NewConflict(schema.GroupResource{Group: "podmigration.gke.io", Resource: "podmigrationjobs"}, obj.GetName(), fmt.Errorf("job patch conflict"))
	}
	return w.SubResourceWriter.Patch(ctx, obj, patch, opts...)
}

func TestStatistics_FailedJobWrite_NoDoubleCount(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = pmv1alpha1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)

	ns := "test-ns-fail-job"
	pm := newTestPodMigration(ns, "test-pm")
	job := newTestPMJ(ns, "job-fail-patch", pmv1alpha1.PodMigrationJobPhasePending)

	baseClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&pmv1alpha1.PodMigrationJob{}, &pmv1alpha1.PodMigration{}).
		WithObjects(pm, job).
		Build()

	cClient := &jobConflictClient{
		Client:       baseClient,
		failJobPatch: true,
	}

	r := &PodMigrationJobReconciler{
		Client:   cClient,
		Scheme:   scheme,
		Recorder: record.NewFakeRecorder(10),
	}

	ctx := context.Background()
	orig := job.DeepCopy()
	job.Status.Phase = pmv1alpha1.PodMigrationJobPhaseSucceeded

	// First attempt fails with Conflict on the PMJ write
	err := r.patchStatus(ctx, job, orig)
	if err == nil || !apierrors.IsConflict(err) {
		t.Fatalf("expected conflict on job status patch, got: %v", err)
	}

	// Verify that statistics were NOT updated on PodMigration
	gotPM := &pmv1alpha1.PodMigration{}
	if err := cClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: pm.Name}, gotPM); err != nil {
		t.Fatalf("get PodMigration: %v", err)
	}
	if gotPM.Status.Statistics != nil && gotPM.Status.Statistics.MigrationsTotal > 0 {
		t.Fatalf("statistics must NOT be updated when job status write fails, got MigrationsTotal=%d", gotPM.Status.Statistics.MigrationsTotal)
	}

	// Next attempt succeeds
	cClient.failJobPatch = false
	if err := r.patchStatus(ctx, job, orig); err != nil {
		t.Fatalf("patchStatus failed on retry: %v", err)
	}

	// Verify stats count is exactly 1 (not double counted)
	if err := cClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: pm.Name}, gotPM); err != nil {
		t.Fatalf("get PodMigration: %v", err)
	}
	if gotPM.Status.Statistics == nil || gotPM.Status.Statistics.MigrationsTotal != 1 {
		t.Fatalf("expected MigrationsTotal=1 after successful write, got %+v", gotPM.Status.Statistics)
	}
}

func TestStatistics_OptimisticLocking_PreventsDoubleCountingOnConcurrentReconcile(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = pmv1alpha1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)

	ns := "test-ns-opt-lock"
	pm := newTestPodMigration(ns, "test-pm")
	job := newTestPMJ(ns, "job-concurrent", pmv1alpha1.PodMigrationJobPhaseSnapshotting)

	r, c := setupStatisticsReconciler(scheme, pm, job)
	ctx := context.Background()

	// Both reconciles observe the same initial non-terminal state
	orig1 := job.DeepCopy()
	orig2 := job.DeepCopy()

	// Reconcile 1 completes and patches to Succeeded
	job1 := job.DeepCopy()
	job1.Status.Phase = pmv1alpha1.PodMigrationJobPhaseSucceeded
	if err := r.patchStatus(ctx, job1, orig1); err != nil {
		t.Fatalf("patchStatus Reconcile 1 failed: %v", err)
	}

	// Reconcile 2 attempts to patch to Succeeded using stale orig2
	job2 := job.DeepCopy()
	job2.Status.Phase = pmv1alpha1.PodMigrationJobPhaseSucceeded
	err := r.patchStatus(ctx, job2, orig2)
	if err == nil || !apierrors.IsConflict(err) {
		t.Fatalf("expected conflict on concurrent terminal patch with stale orig, got: %v", err)
	}

	// Verify stats count is exactly 1 (Reconcile 2 was blocked by optimistic lock)
	gotPM := &pmv1alpha1.PodMigration{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: pm.Name}, gotPM); err != nil {
		t.Fatalf("get PodMigration: %v", err)
	}
	if gotPM.Status.Statistics == nil || gotPM.Status.Statistics.MigrationsTotal != 1 {
		t.Fatalf("expected MigrationsTotal=1, got %+v", gotPM.Status.Statistics)
	}
}

func TestStatistics_StripedMutex_ConsistentAndBounded(t *testing.T) {
	r := &PodMigrationJobReconciler{}

	// Verify consistency for same namespace
	mu1 := r.getNamespaceStatsLock("default")
	mu2 := r.getNamespaceStatsLock("default")
	if mu1 != mu2 {
		t.Fatalf("expected same mutex pointer for same namespace, got %p vs %p", mu1, mu2)
	}

	// Verify striped bounds across 200 ephemeral namespaces:
	// Every returned pointer must point directly into r.statsStripedMu,
	// and the total number of distinct pointers must never exceed 64.
	seen := make(map[*sync.Mutex]bool)
	for i := 0; i < 200; i++ {
		ns := fmt.Sprintf("ephemeral-ns-%d", i)
		mu := r.getNamespaceStatsLock(ns)
		if mu == nil {
			t.Fatalf("nil mutex returned for namespace %s", ns)
		}
		found := false
		for j := range r.statsStripedMu {
			if mu == &r.statsStripedMu[j] {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("returned mutex %p is not an element of r.statsStripedMu", mu)
		}
		seen[mu] = true
	}
	if len(seen) > 64 {
		t.Fatalf("expected at most 64 distinct mutexes across 200 namespaces, got %d", len(seen))
	}
	if len(seen) == 0 {
		t.Fatal("expected non-empty mutex set")
	}
}

func TestStatistics_WorkloadSource_SanitizationAndBounding(t *testing.T) {
	stats := &pmv1alpha1.PodMigrationStatistics{}

	// 1. Valid sources
	updateSourceStatistics(stats, "batch-job", pmv1alpha1.PodMigrationJobPhaseSucceeded)
	updateSourceStatistics(stats, "kubeflow-workspaces", pmv1alpha1.PodMigrationJobPhaseSucceeded)

	// 2. Empty source defaults to "direct"
	updateSourceStatistics(stats, "", pmv1alpha1.PodMigrationJobPhaseSucceeded)

	// 3. Invalid characters or length > 63 routes to "other"
	updateSourceStatistics(stats, "invalid source with spaces", pmv1alpha1.PodMigrationJobPhaseFailed)
	updateSourceStatistics(stats, strings.Repeat("toolong-source-", 6), pmv1alpha1.PodMigrationJobPhaseFailed)

	hasSource := func(name string) bool {
		for _, s := range stats.BySource {
			if s.Source == name {
				return true
			}
		}
		return false
	}

	if !hasSource("direct") {
		t.Errorf("expected BySource to contain 'direct'")
	}
	if !hasSource("other") {
		t.Errorf("expected BySource to contain 'other'")
	}

	// 4. Exceeding 16 distinct sources folds overflow into "other"
	for i := 0; i < 25; i++ {
		src := fmt.Sprintf("custom-source-%02d", i)
		updateSourceStatistics(stats, src, pmv1alpha1.PodMigrationJobPhaseSucceeded)
	}

	if len(stats.BySource) > maxSourceEntries {
		t.Fatalf("expected len(stats.BySource) <= %d, got %d", maxSourceEntries, len(stats.BySource))
	}
	if !hasSource("other") {
		t.Errorf("expected overflow to route to 'other'")
	}
}

func TestStatistics_GenericWorkloadSourceLabel(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = pmv1alpha1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)

	ns := "test-ns-generic-source"
	pm := newTestPodMigration(ns, "pm-generic")
	job := newTestPMJ(ns, "job-generic", pmv1alpha1.PodMigrationJobPhasePending)
	job.Labels = map[string]string{util.LabelWorkloadSource: "batch-inference-worker"}

	r, c := setupStatisticsReconciler(scheme, pm, job)
	ctx := context.Background()

	orig := job.DeepCopy()
	job.Status.Phase = pmv1alpha1.PodMigrationJobPhaseSucceeded
	if err := r.patchStatus(ctx, job, orig); err != nil {
		t.Fatalf("patchStatus job: %v", err)
	}

	gotPM := &pmv1alpha1.PodMigration{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: pm.Name}, gotPM); err != nil {
		t.Fatalf("get PodMigration: %v", err)
	}
	if len(gotPM.Status.Statistics.BySource) != 1 || gotPM.Status.Statistics.BySource[0].Source != "batch-inference-worker" {
		t.Fatalf("expected source batch-inference-worker, got %+v", gotPM.Status.Statistics.BySource)
	}
}
