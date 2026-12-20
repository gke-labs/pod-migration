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
	"os"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"

	pmv1alpha1 "github.com/gke-labs/pod-migration/controller/api/v1alpha1"
	"github.com/gke-labs/pod-migration/controller/internal/engine"
	"github.com/gke-labs/pod-migration/controller/internal/invariants"
	"github.com/gke-labs/pod-migration/controller/internal/metrics"
	"github.com/gke-labs/pod-migration/controller/internal/snapshot"
	"github.com/gke-labs/pod-migration/controller/internal/util"
)

type testSnapshotProvider struct {
	checkStatus *snapshot.Status
}

func (p *testSnapshotProvider) EnsureTrigger(ctx context.Context, job *pmv1alpha1.PodMigrationJob, podName string) (ctrl.Result, error) {
	return ctrl.Result{}, nil
}

func (p *testSnapshotProvider) CheckStatus(ctx context.Context, job *pmv1alpha1.PodMigrationJob, podName string) (*snapshot.Status, error) {
	if p.checkStatus != nil {
		return p.checkStatus, nil
	}
	return &snapshot.Status{Phase: snapshot.PhaseReady, SnapshotRef: "snapshot-123"}, nil
}

func (p *testSnapshotProvider) Cleanup(ctx context.Context, job *pmv1alpha1.PodMigrationJob, podName string) error {
	return nil
}

func drainEvents(ch <-chan string) []string {
	var events []string
	for {
		select {
		case ev := <-ch:
			events = append(events, ev)
		default:
			return events
		}
	}
}

func containsEvent(events []string, eventType, reason string) bool {
	for _, ev := range events {
		if strings.Contains(ev, eventType) && strings.Contains(ev, reason) {
			return true
		}
	}
	return false
}

func getHistogramSampleCount(h prometheus.Observer) uint64 {
	m := &dto.Metric{}
	if h.(prometheus.Metric).Write(m) == nil && m.Histogram != nil {
		return m.Histogram.GetSampleCount()
	}
	return 0
}

func getHistogramSampleSum(h prometheus.Observer) float64 {
	m := &dto.Metric{}
	if h.(prometheus.Metric).Write(m) == nil && m.Histogram != nil {
		return m.Histogram.GetSampleSum()
	}
	return 0
}

func TestEvents_SourcePod_MigrationLifecycle(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "source-pod",
			Namespace: "default",
			UID:       types.UID("pod-uid-111"),
		},
	}

	pmj := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "test-pmj",
			Namespace:         "default",
			CreationTimestamp: metav1.Now(),
		},
		Spec: pmv1alpha1.PodMigrationJobSpec{
			PodRef:       corev1.LocalObjectReference{Name: "source-pod"},
			TargetPodUID: "pod-uid-111",
		},
		Status: pmv1alpha1.PodMigrationJobStatus{
			Phase: pmv1alpha1.PodMigrationJobPhasePending,
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(pod, pmj).
		WithStatusSubresource(pmj).
		Build()

	mockProvider := &testSnapshotProvider{
		checkStatus: &snapshot.Status{
			Phase:       snapshot.PhaseReady,
			SnapshotRef: "snapshot-test-1",
		},
	}

	fakeRecorder := record.NewFakeRecorder(50)
	r := &PodMigrationJobReconciler{
		Client:           fakeClient,
		Scheme:           scheme,
		SnapshotProvider: mockProvider,
		Recorder:         fakeRecorder,
	}

	ctx := context.Background()
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "test-pmj"}}

	// 1. Reconcile Pending -> Snapshotting
	res, err := r.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("Reconcile pending failed: %v", err)
	}
	if !res.Requeue {
		t.Errorf("Expected Requeue true when advancing from Pending")
	}

	events := drainEvents(fakeRecorder.Events)
	if !containsEvent(events, "Normal", "MigrationStarted") {
		t.Errorf("Expected MigrationStarted event, got events: %v", events)
	}

	// 2. Reconcile Snapshotting -> Evicting (mock provider reports Ready)
	res, err = r.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("Reconcile snapshotting failed: %v", err)
	}
	if !res.Requeue {
		t.Errorf("Expected Requeue true when advancing from Snapshotting")
	}

	events = drainEvents(fakeRecorder.Events)
	if !containsEvent(events, "Normal", "CheckpointReady") {
		t.Errorf("Expected CheckpointReady event, got events: %v", events)
	}

	// 3. Reconcile Evicting -> records evicting-since and emits EvictedForMigration
	_, err = r.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("Reconcile evicting failed: %v", err)
	}

	events = drainEvents(fakeRecorder.Events)
	if !containsEvent(events, "Normal", "EvictedForMigration") {
		t.Errorf("Expected EvictedForMigration event, got events: %v", events)
	}
}

func TestEvents_SourcePod_MigrationFailed(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	pmj := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-failed-pmj",
			Namespace: "default",
		},
		Spec: pmv1alpha1.PodMigrationJobSpec{
			PodRef:       corev1.LocalObjectReference{Name: "missing-source-pod"},
			TargetPodUID: "pod-uid-missing",
		},
		Status: pmv1alpha1.PodMigrationJobStatus{
			Phase: pmv1alpha1.PodMigrationJobPhasePending,
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(pmj).
		WithStatusSubresource(pmj).
		Build()

	fakeRecorder := record.NewFakeRecorder(10)
	r := &PodMigrationJobReconciler{
		Client:   fakeClient,
		Scheme:   scheme,
		Recorder: fakeRecorder,
	}

	ctx := context.Background()
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "test-failed-pmj"}}

	_, err := r.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("Reconcile failed: %v", err)
	}

	events := drainEvents(fakeRecorder.Events)
	if !containsEvent(events, "Warning", "MigrationFailed") {
		t.Errorf("Expected MigrationFailed event on origin pod not found, got events: %v", events)
	}
}

func TestEvents_ReplacementPod_MigrationRestoreReleased(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	pmj := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-restore-pmj",
			Namespace: "default",
		},
		Status: pmv1alpha1.PodMigrationJobStatus{
			Phase:       pmv1alpha1.PodMigrationJobPhaseRestoring,
			SnapshotRef: "test-snapshot-123",
		},
	}

	replacementPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "replacement-pod",
			Namespace: "default",
			UID:       types.UID("rep-uid-999"),
			Annotations: map[string]string{
				"pod-migration.gke.io/assigned-pmj": "test-restore-pmj",
			},
		},
		Spec: corev1.PodSpec{
			SchedulingGates: []corev1.PodSchedulingGate{
				{Name: MigrationGateName},
			},
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithRuntimeObjects(withReadySnapshots([]runtime.Object{pmj, replacementPod})...).
		WithIndex(&corev1.Pod{}, PodAssignedPMJIndex, PodAssignedPMJIndexValue).
		WithStatusSubresource(pmj).
		Build()

	fakeRecorder := record.NewFakeRecorder(10)
	gateReconciler := &PodGateReconciler{
		Client:   fakeClient,
		Scheme:   scheme,
		Recorder: fakeRecorder,
	}

	ctx := context.Background()
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "replacement-pod"}}

	_, err := gateReconciler.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("Reconcile gate failed: %v", err)
	}

	events := drainEvents(fakeRecorder.Events)
	if !containsEvent(events, "Normal", "MigrationRestoreReleased") {
		t.Errorf("Expected MigrationRestoreReleased event on replacement pod, got events: %v", events)
	}

	// Verify snapshot annotation was injected
	var updatedPod corev1.Pod
	if err := fakeClient.Get(ctx, req.NamespacedName, &updatedPod); err != nil {
		t.Fatalf("Failed to get updated pod: %v", err)
	}
	if updatedPod.Annotations["podsnapshot.gke.io/ps-name"] != "test-snapshot-123" {
		t.Errorf("Expected snapshot annotation 'test-snapshot-123', got %q", updatedPod.Annotations["podsnapshot.gke.io/ps-name"])
	}
	if podHasMigrationGate(&updatedPod) {
		t.Errorf("Expected scheduling gate to be removed from replacement pod")
	}
}

func TestMetrics_ActiveGaugeAndOutcomes(t *testing.T) {
	metrics.ResetActiveJobsForTest()

	key1 := "default/active-pmj-1"
	key2 := "default/active-pmj-2"

	metrics.MarkPMJActive(key1)
	if val := testutil.ToFloat64(metrics.ActiveMigrations); val != 1 {
		t.Errorf("Expected ActiveMigrations == 1, got %v", val)
	}

	metrics.MarkPMJActive(key2)
	if val := testutil.ToFloat64(metrics.ActiveMigrations); val != 2 {
		t.Errorf("Expected ActiveMigrations == 2, got %v", val)
	}

	// Re-marking active key should not increase gauge
	metrics.MarkPMJActive(key1)
	if val := testutil.ToFloat64(metrics.ActiveMigrations); val != 2 {
		t.Errorf("Expected ActiveMigrations == 2 on duplicate mark, got %v", val)
	}

	metrics.MarkPMJInactive(key1)
	if val := testutil.ToFloat64(metrics.ActiveMigrations); val != 1 {
		t.Errorf("Expected ActiveMigrations == 1 after removing key1, got %v", val)
	}

	metrics.MarkPMJInactive(key2)
	if val := testutil.ToFloat64(metrics.ActiveMigrations); val != 0 {
		t.Errorf("Expected ActiveMigrations == 0 after removing key2, got %v", val)
	}

	// Test outcomes mapping
	cases := []struct {
		phase    pmv1alpha1.PodMigrationJobPhase
		reason   string
		expected string
	}{
		{pmv1alpha1.PodMigrationJobPhaseSucceeded, "RestoreVerified", "succeeded"},
		{pmv1alpha1.PodMigrationJobPhaseSucceeded, ReasonRestoreInferred, "succeeded"},
		{pmv1alpha1.PodMigrationJobPhaseFailed, "Timeout", "timeout"},
		{pmv1alpha1.PodMigrationJobPhaseFailed, "PodNotFound", "failed"},
		{pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore, "FallbackToColdStart", "fallback"},
		{pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore, "RestoreTimeout", "timeout"},
		{pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore, "PDBEvictionTimeout", "timeout"},
		{pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore, ReasonVolumeDetachTimeout, "timeout"},
		{pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore, "ReplacementPodMismatch", "succeeded_without_restore"},
		{pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore, ReasonRestoreLost, "restore_lost"},
		{pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore, ReasonRestoreFailed, "succeeded_without_restore"},
		{pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore, ReasonNoCompatibleNode, "succeeded_without_restore"},
		{pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore, ReasonPlacementTimeout, "succeeded_without_restore"},
	}

	for _, c := range cases {
		out := metrics.OutcomeFor(c.phase, c.reason)
		if out != c.expected {
			t.Errorf("OutcomeFor(%s, %s) = %q, expected %q", c.phase, c.reason, out, c.expected)
		}
	}

	beforeSucceeded := testutil.ToFloat64(metrics.OutcomesTotal.WithLabelValues("succeeded"))
	metrics.RecordOutcome("succeeded")
	afterSucceeded := testutil.ToFloat64(metrics.OutcomesTotal.WithLabelValues("succeeded"))
	if afterSucceeded != beforeSucceeded+1 {
		t.Errorf("Expected succeeded outcome counter to increment by 1, before=%v after=%v", beforeSucceeded, afterSucceeded)
	}
}

func TestMetrics_PhaseDurations_ReconcileDriven(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "source-pod",
			Namespace: "default",
			UID:       types.UID("pod-uid-222"),
		},
	}

	// Anchor pending duration: created 2s ago
	creationTime := metav1.NewTime(time.Now().Add(-2 * time.Second))
	pmj := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "durations-pmj",
			Namespace:         "default",
			CreationTimestamp: creationTime,
		},
		Spec: pmv1alpha1.PodMigrationJobSpec{
			PodRef:       corev1.LocalObjectReference{Name: "source-pod"},
			TargetPodUID: "pod-uid-222",
		},
		Status: pmv1alpha1.PodMigrationJobStatus{
			Phase: pmv1alpha1.PodMigrationJobPhasePending,
		},
	}

	fakeClient := newFakeClientBuilderWithEventIndex(scheme).
		WithObjects(pod, pmj).
		WithStatusSubresource(pmj).
		Build()

	mockProvider := &testSnapshotProvider{
		checkStatus: &snapshot.Status{
			Phase:       snapshot.PhaseReady,
			SnapshotRef: "snapshot-durations",
		},
	}

	fakeRecorder := record.NewFakeRecorder(50)
	r := &PodMigrationJobReconciler{
		Client:           fakeClient,
		Scheme:           scheme,
		SnapshotProvider: mockProvider,
		Recorder:         fakeRecorder,
	}

	ctx := context.Background()
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "durations-pmj"}}

	pendingHist := metrics.PhaseDurationSeconds.WithLabelValues("pending")
	snapshottingHist := metrics.PhaseDurationSeconds.WithLabelValues("snapshotting")
	evictingHist := metrics.PhaseDurationSeconds.WithLabelValues("evicting")
	restoringHist := metrics.PhaseDurationSeconds.WithLabelValues("restoring")

	pendingBeforeCount := getHistogramSampleCount(pendingHist)
	snapshottingBeforeCount := getHistogramSampleCount(snapshottingHist)
	evictingBeforeCount := getHistogramSampleCount(evictingHist)
	restoringBeforeCount := getHistogramSampleCount(restoringHist)

	// Step 1: Reconcile Pending -> Snapshotting
	_, err := r.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("Reconcile pending failed: %v", err)
	}

	// Pending duration recorded
	if getHistogramSampleCount(pendingHist) != pendingBeforeCount+1 {
		t.Errorf("Expected pending duration histogram to observe 1 sample")
	}

	// Verify SnapshottingStartTime was recorded on status
	var currentPMJ pmv1alpha1.PodMigrationJob
	if err := fakeClient.Get(ctx, req.NamespacedName, &currentPMJ); err != nil {
		t.Fatalf("Failed to fetch PMJ: %v", err)
	}
	if currentPMJ.Status.SnapshottingStartTime == nil {
		t.Fatalf("Expected SnapshottingStartTime to be set, got nil")
	}

	// Simulate Snapshotting duration: anchor start time to 3s ago
	snapStartTime := metav1.NewTime(time.Now().Add(-3 * time.Second))
	currentPMJ.Status.SnapshottingStartTime = &snapStartTime
	if err := fakeClient.Status().Update(ctx, &currentPMJ); err != nil {
		t.Fatalf("Failed to update SnapshottingStartTime: %v", err)
	}

	snapSumBefore := getHistogramSampleSum(snapshottingHist)

	// Step 2: Reconcile Snapshotting -> Evicting (mock provider returns PhaseReady)
	_, err = r.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("Reconcile snapshotting failed: %v", err)
	}

	// Snapshotting duration recorded, ~3s (anchored by metav1.Time with second precision)
	if getHistogramSampleCount(snapshottingHist) != snapshottingBeforeCount+1 {
		t.Errorf("Expected snapshotting duration histogram to observe 1 sample")
	}
	observedSnapshotting := getHistogramSampleSum(snapshottingHist) - snapSumBefore
	if observedSnapshotting < 2.9 || observedSnapshotting > 4.2 {
		t.Errorf("Expected snapshotting duration ~3s (observed between 2.9s and 4.2s), got %v seconds", observedSnapshotting)
	}

	// Step 3: Reconcile Evicting (first pass records evicting-since annotation)
	_, err = r.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("Reconcile evicting pass 1 failed: %v", err)
	}

	// Verify evicting-since annotation exists
	if err := fakeClient.Get(ctx, req.NamespacedName, &currentPMJ); err != nil {
		t.Fatalf("Failed to fetch PMJ: %v", err)
	}
	if currentPMJ.Status.EvictingStartTime == nil {
		t.Fatalf("Expected EvictingStartTime to be set, got nil")
	}

	// Set EvictingStartTime and evicting-since to 1s ago to simulate realistic evicting duration
	evictingStartTime := metav1.NewTime(time.Now().Add(-1 * time.Second))
	currentPMJ.Status.EvictingStartTime = &evictingStartTime
	if err := fakeClient.Status().Update(ctx, &currentPMJ); err != nil {
		t.Fatalf("Failed to update EvictingStartTime: %v", err)
	}
	if currentPMJ.Annotations["pod-migration.gke.io/evicting-since"] == "" {
		t.Fatalf("Expected evicting-since annotation to be set")
	}

	currentPMJ.Annotations["pod-migration.gke.io/evicting-since"] = time.Now().Add(-1 * time.Second).Format(time.RFC3339Nano)
	// Delete source pod to simulate successful eviction and detachment
	if err := fakeClient.Delete(ctx, pod); err != nil {
		t.Fatalf("Failed to delete source pod: %v", err)
	}
	if err := fakeClient.Update(ctx, &currentPMJ); err != nil {
		t.Fatalf("Failed to update PMJ annotations: %v", err)
	}

	evictingSumBefore := getHistogramSampleSum(evictingHist)

	// Step 4: Reconcile Evicting -> Restoring
	_, err = r.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("Reconcile evicting -> restoring failed: %v", err)
	}

	if getHistogramSampleCount(evictingHist) != evictingBeforeCount+1 {
		t.Errorf("Expected evicting duration histogram to observe 1 sample")
	}

	observedEvicting := getHistogramSampleSum(evictingHist) - evictingSumBefore
	// The evicting duration must measure ~1s (anchored by metav1.Time EvictingStartTime with second precision),
	// tightened around the backdated 1s anchor to ensure leaks from snapshotting (e.g. 2.9s+) fail.
	if observedEvicting < 0.9 || observedEvicting > 2.2 {
		t.Errorf("Expected evicting duration ~1s without snapshotting leakage, got %v seconds", observedEvicting)
	}

	// Verify RestoringStartTime was recorded
	if err := fakeClient.Get(ctx, req.NamespacedName, &currentPMJ); err != nil {
		t.Fatalf("Failed to fetch PMJ: %v", err)
	}
	if currentPMJ.Status.RestoringStartTime == nil {
		t.Fatalf("Expected RestoringStartTime to be set, got nil")
	}

	// Simulate restoring duration: anchor start time to 2s ago
	restoringStartTime := metav1.NewTime(time.Now().Add(-2 * time.Second))
	currentPMJ.Status.RestoringStartTime = &restoringStartTime
	if err := fakeClient.Status().Update(ctx, &currentPMJ); err != nil {
		t.Fatalf("Failed to update RestoringStartTime: %v", err)
	}

	// Create replacement pod and mark Ready
	readyCond := corev1.PodCondition{
		Type:   corev1.PodReady,
		Status: corev1.ConditionTrue,
	}
	repPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "source-pod",
			Namespace: "default",
			UID:       types.UID("rep-pod-uid-333"),
			Annotations: map[string]string{
				"pod-migration.gke.io/assigned-pmj": "durations-pmj",
			},
		},
		Status: corev1.PodStatus{
			Conditions: []corev1.PodCondition{readyCond},
		},
	}
	if err := fakeClient.Create(ctx, repPod); err != nil {
		t.Fatalf("Failed to create replacement pod: %v", err)
	}

	// Update PMJ to record consumption by replacement pod
	currentPMJ.Status.Consumed = true
	currentPMJ.Status.RestoredPodUID = string(repPod.UID)
	currentPMJ.Status.RestoredPodName = repPod.Name
	currentPMJ.Status.GateReleased = true
	if err := fakeClient.Status().Update(ctx, &currentPMJ); err != nil {
		t.Fatalf("Failed to update PMJ status for consumed pod: %v", err)
	}

	restoringSumBefore := getHistogramSampleSum(restoringHist)

	// Step 5: Reconcile Restoring -> Succeeded
	_, err = r.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("Reconcile restoring -> succeeded failed: %v", err)
	}

	if getHistogramSampleCount(restoringHist) != restoringBeforeCount+1 {
		t.Errorf("Expected restoring duration histogram to observe 1 sample")
	}
	observedRestoring := getHistogramSampleSum(restoringHist) - restoringSumBefore
	if observedRestoring < 1.9 || observedRestoring > 3.2 {
		t.Errorf("Expected restoring duration ~2s (observed between 1.9s and 3.2s), got %v seconds", observedRestoring)
	}

	if err := fakeClient.Get(ctx, req.NamespacedName, &currentPMJ); err != nil {
		t.Fatalf("Failed to fetch final PMJ: %v", err)
	}
	if currentPMJ.Status.Phase != pmv1alpha1.PodMigrationJobPhaseSucceeded {
		t.Errorf("Expected PMJ to be in Succeeded phase, got %s", currentPMJ.Status.Phase)
	}
}

func TestMetrics_RestoringCeilingTimeout_DecrementsActiveGaugeAndRecordsMetrics(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	namespace := "default"
	podName := "test-pod"
	jobName := "pmj-" + podName

	sixMinutesAgo := metav1.NewTime(time.Now().Add(-6 * time.Minute))
	pmj := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:         namespace,
			Name:              jobName,
			CreationTimestamp: metav1.NewTime(time.Now().Add(-10 * time.Minute)),
		},
		Spec: pmv1alpha1.PodMigrationJobSpec{
			PodRef:       corev1.LocalObjectReference{Name: podName},
			TargetPodUID: "origin-uid-123",
		},
		Status: pmv1alpha1.PodMigrationJobStatus{
			Phase:              pmv1alpha1.PodMigrationJobPhaseRestoring,
			RestoringStartTime: &sixMinutesAgo,
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithIndex(&corev1.Pod{}, PodAssignedPMJIndex, PodAssignedPMJIndexValue).
		WithIndex(&pmv1alpha1.PodMigrationJob{}, PMJSnapshotRefIndex, PMJSnapshotRefIndexValue).
		WithStatusSubresource(&pmv1alpha1.PodMigrationJob{}).
		WithObjects(pmj).
		Build()

	recorder := record.NewFakeRecorder(10)
	r := &PodMigrationJobReconciler{
		Client:   fakeClient,
		Scheme:   scheme,
		Recorder: recorder,
	}

	metrics.ResetActiveJobsForTest()
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: namespace, Name: jobName}}
	metrics.MarkPMJActive(req.NamespacedName.String())

	if val := testutil.ToFloat64(metrics.ActiveMigrations); val != 1 {
		t.Fatalf("Expected ActiveMigrations to be 1 initially, got %v", val)
	}

	timeoutCounterBefore := testutil.ToFloat64(metrics.OutcomesTotal.WithLabelValues("timeout"))
	restoringHist := metrics.PhaseDurationSeconds.WithLabelValues("restoring")
	restoringBeforeCount := getHistogramSampleCount(restoringHist)
	restoringSumBefore := getHistogramSampleSum(restoringHist)

	ctx := context.Background()
	res, err := r.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("Reconcile failed: %v", err)
	}
	if res.Requeue || res.RequeueAfter != 0 {
		t.Errorf("Expected no requeue on terminal timeout, got %+v", res)
	}

	// 1. Verify ActiveMigrations gauge decremented to 0
	if val := testutil.ToFloat64(metrics.ActiveMigrations); val != 0 {
		t.Errorf("Expected ActiveMigrations to decrement to 0 after restore timeout, got %v", val)
	}

	// 2. Verify OutcomesTotal counter with outcome='timeout' incremented
	if val := testutil.ToFloat64(metrics.OutcomesTotal.WithLabelValues("timeout")); val != timeoutCounterBefore+1 {
		t.Errorf("Expected OutcomesTotal{outcome='timeout'} to increment by 1, got %v (before: %v)", val, timeoutCounterBefore)
	}

	// 3. Verify restoring phase duration was observed
	if count := getHistogramSampleCount(restoringHist); count != restoringBeforeCount+1 {
		t.Errorf("Expected restoring phase duration histogram count to increment, got %d (before: %d)", count, restoringBeforeCount)
	}
	observedRestoring := getHistogramSampleSum(restoringHist) - restoringSumBefore
	if observedRestoring < 350 || observedRestoring > 400 {
		t.Errorf("Expected restoring duration around ~360s (6m), got %v seconds", observedRestoring)
	}

	// 4. Verify PMJ reached SucceededWithoutRestore with RestoreTimeout conditions
	updatedPMJ := &pmv1alpha1.PodMigrationJob{}
	if err := fakeClient.Get(ctx, req.NamespacedName, updatedPMJ); err != nil {
		t.Fatalf("Failed to fetch updated PMJ: %v", err)
	}
	if updatedPMJ.Status.Phase != pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore {
		t.Errorf("Expected phase %s, got %s", pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore, updatedPMJ.Status.Phase)
	}
	restoredCond := meta.FindStatusCondition(updatedPMJ.Status.Conditions, "Restored")
	if restoredCond == nil || restoredCond.Status != metav1.ConditionFalse || restoredCond.Reason != "RestoreTimeout" {
		t.Errorf("Expected Restored=False (RestoreTimeout) condition, got %+v", restoredCond)
	}
	readyCond := meta.FindStatusCondition(updatedPMJ.Status.Conditions, "Ready")
	if readyCond == nil || readyCond.Status != metav1.ConditionTrue || readyCond.Reason != "RestoreTimeout" {
		t.Errorf("Expected Ready=True (RestoreTimeout) condition, got %+v", readyCond)
	}
}

func TestCRDSchema_PrinterColumnsAndShortName(t *testing.T) {
	// Verify CRD YAML content directly to ensure generated YAML reflects the kubebuilder markers
	crdPath := "../../config/crd/bases/podmigration.gke.io_podmigrationjobs.yaml"
	manifestBytes, err := os.ReadFile(crdPath)
	if err != nil {
		t.Fatalf("Failed to read CRD file %s: %v", crdPath, err)
	}

	manifest := string(manifestBytes)
	if !strings.Contains(manifest, "shortNames:\n    - pmj") {
		t.Errorf("CRD does not contain shortName 'pmj':\n%s", manifest)
	}
	if !strings.Contains(manifest, "name: Snapshot") {
		t.Errorf("CRD does not contain 'Snapshot' printcolumn")
	}
	if !strings.Contains(manifest, "name: Age") {
		t.Errorf("CRD does not contain 'Age' printcolumn")
	}
	if !strings.Contains(manifest, "name: Phase") {
		t.Errorf("CRD does not contain 'Phase' printcolumn")
	}
}

func TestInvariantEngine_ReconcilerStrictAndObserveIntegration(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	// Construct a non-terminal PMJ in Restoring whose assigned pod had its gate removed
	// without a snapshot or cold-start bypass -> triggers I2 in strict mode and transitions to Failed.
	pmj := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "pmj-invariant-i2",
			Namespace:         "default",
			CreationTimestamp: metav1.NewTime(time.Now().Add(-10 * time.Second)),
		},
		Spec: pmv1alpha1.PodMigrationJobSpec{
			PodRef: corev1.LocalObjectReference{Name: "source-pod"},
		},
		Status: pmv1alpha1.PodMigrationJobStatus{
			Phase:           pmv1alpha1.PodMigrationJobPhaseRestoring,
			SnapshotRef:     "snap-1",
			RestoredPodName: "ungated-pod-no-ps",
			RestoredPodUID:  "uid-ungated-1",
		},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "ungated-pod-no-ps",
			Namespace: "default",
			UID:       types.UID("uid-ungated-1"),
			Annotations: map[string]string{
				util.AnnotationAssignedPMJ: "pmj-invariant-i2",
			},
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(pmj, pod).
		WithStatusSubresource(pmj).
		Build()

	recorder := record.NewFakeRecorder(10)
	reconciler := &PodMigrationJobReconciler{
		Client:          fakeClient,
		Scheme:          scheme,
		Recorder:        recorder,
		InvariantEngine: invariants.NewEngine(invariants.ModeStrict, recorder),
	}

	i2Before := testutil.ToFloat64(metrics.InvariantViolationsTotal.WithLabelValues("I2"))
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "pmj-invariant-i2"}}

	if _, err := reconciler.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile returned unexpected error: %v", err)
	}

	if got := testutil.ToFloat64(metrics.InvariantViolationsTotal.WithLabelValues("I2")); got != i2Before+1 {
		t.Errorf("Expected pod_migration_invariant_violations_total{invariant='I2'} to increment by 1, got %v (before %v)", got, i2Before)
	}

	events := drainEvents(recorder.Events)
	if !containsEvent(events, corev1.EventTypeWarning, invariants.EventReasonInvariantViolation) {
		t.Errorf("Expected Warning InvariantViolation event, got: %v", events)
	}

	updated := &pmv1alpha1.PodMigrationJob{}
	if err := fakeClient.Get(context.Background(), req.NamespacedName, updated); err != nil {
		t.Fatalf("Failed to get updated PMJ: %v", err)
	}
	if updated.Status.Phase != pmv1alpha1.PodMigrationJobPhaseFailed {
		t.Errorf("Expected strict mode to transition non-terminal PMJ to PhaseFailed, got %s", updated.Status.Phase)
	}
}

func TestMetrics_SkippedMigrations(t *testing.T) {
	metrics.ResetCoverageForTest()

	beforeNotOpted := testutil.ToFloat64(metrics.SkippedMigrationsTotal.WithLabelValues("not_opted_in", "none"))
	beforeMultiContainer := testutil.ToFloat64(metrics.SkippedMigrationsTotal.WithLabelValues("multi_container", "criu"))
	beforeNoPolicy := testutil.ToFloat64(metrics.SkippedMigrationsTotal.WithLabelValues("no_ready_policy", "gke-pod-snapshots"))

	metrics.RecordMigrationSkipped("not_opted_in", "")
	metrics.RecordMigrationSkipped("multi_container", "criu")
	metrics.RecordMigrationSkipped("no_ready_policy", "gke-pod-snapshots")

	if got := testutil.ToFloat64(metrics.SkippedMigrationsTotal.WithLabelValues("not_opted_in", "none")); got != beforeNotOpted+1 {
		t.Errorf("Expected SkippedMigrationsTotal[not_opted_in, none] to increment by 1, got %v", got)
	}
	if got := testutil.ToFloat64(metrics.SkippedMigrationsTotal.WithLabelValues("multi_container", "criu")); got != beforeMultiContainer+1 {
		t.Errorf("Expected SkippedMigrationsTotal[multi_container, criu] to increment by 1, got %v", got)
	}
	if got := testutil.ToFloat64(metrics.SkippedMigrationsTotal.WithLabelValues("no_ready_policy", "gke-pod-snapshots")); got != beforeNoPolicy+1 {
		t.Errorf("Expected SkippedMigrationsTotal[no_ready_policy, gke-pod-snapshots] to increment by 1, got %v", got)
	}
}

func TestMetrics_PodMigrationCoverageObservability(t *testing.T) {
	metrics.ResetCoverageForTest()

	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	namespace := "test-coverage-ns"
	configName := "pm-config"

	config := &pmv1alpha1.PodMigration{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:  namespace,
			Name:       configName,
			Generation: 1,
		},
		Spec: pmv1alpha1.PodMigrationSpec{
			Storage: pmv1alpha1.StorageSpec{
				Location: "gs://test-bucket/" + namespace + "/path",
			},
		},
	}

	gvisorClass := "gvisor"
	node1 := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-1"},
	}

	// Pod 1: Running, opted-in, gvisor runtime -> covered
	pod1 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      "pod-1-covered",
			Labels: map[string]string{
				"pod-migration.gke.io/enabled": "true",
			},
		},
		Spec: corev1.PodSpec{
			NodeName:         "node-1",
			RuntimeClassName: &gvisorClass,
			Containers: []corev1.Container{
				{Name: "app", Image: "busybox"},
			},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
		},
	}

	// Pod 2: Running, NOT opted in -> not covered
	pod2 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      "pod-2-not-opted",
		},
		Spec: corev1.PodSpec{
			NodeName: "node-1",
			Containers: []corev1.Container{
				{Name: "web", Image: "nginx"},
			},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
		},
	}

	// Pod 3: Pending -> not counted in running pods
	pod3 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      "pod-3-pending",
			Labels: map[string]string{
				"pod-migration.gke.io/enabled": "true",
			},
		},
		Spec: corev1.PodSpec{
			RuntimeClassName: &gvisorClass,
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodPending,
		},
	}

	// Pod 4: Running, opted-in, but unsupported runtime class
	badClass := "unsupported-runtime"
	pod4 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      "pod-4-bad-runtime",
			Labels: map[string]string{
				"pod-migration.gke.io/enabled": "true",
			},
		},
		Spec: corev1.PodSpec{
			NodeName:         "node-1",
			RuntimeClassName: &badClass,
			Containers: []corev1.Container{
				{Name: "app", Image: "busybox"},
			},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
		},
	}

	// GKE Pod Snapshot Policy for pod 1
	psp := &unstructured.Unstructured{}
	psp.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "podsnapshot.gke.io",
		Version: "v1",
		Kind:    "PodSnapshotPolicy",
	})
	psp.SetName("test-policy")
	psp.SetNamespace(namespace)
	psp.Object["spec"] = map[string]interface{}{
		"triggerConfig": map[string]interface{}{
			"type":           "manual",
			"postCheckpoint": "stop",
		},
		"selector": map[string]interface{}{
			"matchLabels": map[string]interface{}{
				"pod-migration.gke.io/enabled": "true",
			},
		},
	}
	psp.Object["status"] = map[string]interface{}{
		"conditions": []interface{}{
			map[string]interface{}{
				"type":   "Ready",
				"status": "True",
			},
		},
	}

	pssc := &unstructured.Unstructured{}
	pssc.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "podsnapshot.gke.io",
		Version: "v1",
		Kind:    "PodSnapshotStorageConfig",
	})
	pssc.SetName("test-pssc")

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(config, node1, pod1, pod2, pod3, pod4, psp, pssc).
		WithStatusSubresource(config, psp, pssc).
		Build()

	r := &PodMigrationReconciler{
		Client: fakeClient,
		Scheme: scheme,
	}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: namespace, Name: configName}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile failed: %v", err)
	}

	// Pod 1, Pod 2, Pod 4 are running -> totalRunning = 3.
	// Only Pod 1 is opted in with valid policy & gvisor runtime -> coveredRunning = 1.
	// Coverage ratio = 1 / 3 = ~0.333333.
	if got := testutil.ToFloat64(metrics.MigratableTotalRunningPods.WithLabelValues(namespace)); got != 3 {
		t.Errorf("Expected MigratableTotalRunningPods = 3, got %v", got)
	}
	if got := testutil.ToFloat64(metrics.MigratableCoveredRunningPods.WithLabelValues(namespace)); got != 1 {
		t.Errorf("Expected MigratableCoveredRunningPods = 1, got %v", got)
	}
	ratio := testutil.ToFloat64(metrics.MigratableCoverageRatio.WithLabelValues(namespace))
	if ratio < 0.33 || ratio > 0.34 {
		t.Errorf("Expected MigratableCoverageRatio ~ 0.333, got %v", ratio)
	}

	// Deletion cleanup clears coverage gauges
	metrics.ClearNamespaceCoverage(namespace)
	if got := testutil.ToFloat64(metrics.MigratableCoverageRatio.WithLabelValues(namespace)); got != 0 {
		t.Errorf("Expected MigratableCoverageRatio to be deleted/0, got %v", got)
	}
}

func TestMetrics_MigratableCoverage_DuplicateLoserDoesNotClearActiveCoverage(t *testing.T) {
	metrics.ResetCoverageForTest()

	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	namespace := "test-ns-peers"
	now := time.Now().Truncate(time.Second)

	// Active (older creationTimestamp)
	configA := &pmv1alpha1.PodMigration{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "mig-a",
			Namespace:         namespace,
			CreationTimestamp: metav1.NewTime(now.Add(-10 * time.Minute)),
		},
		Spec: pmv1alpha1.PodMigrationSpec{
			Storage: pmv1alpha1.StorageSpec{Location: "gs://bucket-a/" + namespace + "/snapshots"},
		},
	}

	// Newer duplicate loser
	configB := &pmv1alpha1.PodMigration{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "mig-b",
			Namespace:         namespace,
			CreationTimestamp: metav1.NewTime(now.Add(-5 * time.Minute)),
		},
		Spec: pmv1alpha1.PodMigrationSpec{
			Storage: pmv1alpha1.StorageSpec{Location: "gs://bucket-b/" + namespace + "/snapshots"},
		},
	}

	gvisor := "gvisor"
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "running-pod",
			Namespace: namespace,
			Labels:    map[string]string{"pod-migration.gke.io/enabled": "true"},
		},
		Spec: corev1.PodSpec{
			RuntimeClassName: &gvisor,
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
		},
	}

	psp := &unstructured.Unstructured{}
	psp.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "podsnapshot.gke.io",
		Version: "v1",
		Kind:    "PodSnapshotPolicy",
	})
	psp.SetName("test-policy")
	psp.SetNamespace(namespace)
	psp.Object["spec"] = map[string]interface{}{
		"triggerConfig": map[string]interface{}{
			"type":           "manual",
			"postCheckpoint": "stop",
		},
		"selector": map[string]interface{}{
			"matchLabels": map[string]interface{}{
				"pod-migration.gke.io/enabled": "true",
			},
		},
	}
	psp.Object["status"] = map[string]interface{}{
		"conditions": []interface{}{
			map[string]interface{}{
				"type":   "Ready",
				"status": "True",
			},
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(configA, configB, pod, psp).
		WithStatusSubresource(configA, configB, psp).
		Build()

	r := &PodMigrationReconciler{
		Client: fakeClient,
		Scheme: scheme,
	}

	// 1. Reconcile active configA -> gauges populated
	reqA := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: namespace, Name: "mig-a"}}
	if _, err := r.Reconcile(context.Background(), reqA); err != nil {
		t.Fatalf("Reconciling active mig-a failed: %v", err)
	}

	if got := testutil.ToFloat64(metrics.MigratableCoveredRunningPods.WithLabelValues(namespace)); got != 1 {
		t.Fatalf("Expected 1 covered pod after active reconcile, got %v", got)
	}

	// 2. Reconcile duplicate loser configB -> MUST NOT clear active coverage
	reqB := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: namespace, Name: "mig-b"}}
	if _, err := r.Reconcile(context.Background(), reqB); err != nil {
		t.Fatalf("Reconciling loser mig-b failed: %v", err)
	}

	if got := testutil.ToFloat64(metrics.MigratableCoveredRunningPods.WithLabelValues(namespace)); got != 1 {
		t.Errorf("Loser reconcile incorrectly wiped active coverage: expected 1, got %v", got)
	}

	// 3. Delete loser configB and reconcile NotFound for B -> MUST NOT clear active coverage
	if err := fakeClient.Delete(context.Background(), configB); err != nil {
		t.Fatalf("deleting mig-b: %v", err)
	}
	if _, err := r.Reconcile(context.Background(), reqB); err != nil {
		t.Fatalf("NotFound reconcile for mig-b failed: %v", err)
	}

	if got := testutil.ToFloat64(metrics.MigratableCoveredRunningPods.WithLabelValues(namespace)); got != 1 {
		t.Errorf("Deleting loser mig-b incorrectly wiped active coverage: expected 1, got %v", got)
	}

	// 4. Delete active configA and reconcile NotFound for A -> coverage cleared
	if err := fakeClient.Delete(context.Background(), configA); err != nil {
		t.Fatalf("deleting mig-a: %v", err)
	}
	if _, err := r.Reconcile(context.Background(), reqA); err != nil {
		t.Fatalf("NotFound reconcile for mig-a failed: %v", err)
	}

	if count := testutil.CollectAndCount(metrics.MigratableCoveredRunningPods); count != 0 {
		t.Errorf("Deleting active mig-a should remove gauge series completely: expected 0, got %d", count)
	}
}

type errorListClient struct {
	client.Client
	failGroup string
	err       error
}

func (c *errorListClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if uList, ok := list.(*unstructured.UnstructuredList); ok {
		if c.failGroup != "" && uList.GroupVersionKind().Group == c.failGroup {
			return c.err
		}
	}
	return c.Client.List(ctx, list, opts...)
}

func TestCoverageMetrics_TransientPSPListError_PreservesExistingCoverage(t *testing.T) {
	metrics.ResetCoverageForTest()

	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	namespace := "test-transient-psp-error"
	config := &pmv1alpha1.PodMigration{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:         namespace,
			Name:              "mig-1",
			UID:               "uid-1",
			CreationTimestamp: metav1.NewTime(time.Now().Add(-5 * time.Minute)),
		},
		Spec: pmv1alpha1.PodMigrationSpec{
			Storage: pmv1alpha1.StorageSpec{Location: "gs://my-bucket/" + namespace + "/snapshots"},
		},
	}

	gvisor := "gvisor"
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      "opted-pod-1",
			Labels:    map[string]string{"pod-migration.gke.io/enabled": "true"},
		},
		Spec: corev1.PodSpec{
			RuntimeClassName: &gvisor,
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
		},
	}

	psp := &unstructured.Unstructured{}
	psp.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   engine.DefaultAPIGroup,
		Version: "v1",
		Kind:    "PodSnapshotPolicy",
	})
	psp.SetName("test-psp")
	psp.SetNamespace(namespace)
	psp.Object["spec"] = map[string]interface{}{
		"triggerConfig": map[string]interface{}{
			"type":           "manual",
			"postCheckpoint": "stop",
		},
		"selector": map[string]interface{}{
			"matchLabels": map[string]interface{}{
				"pod-migration.gke.io/enabled": "true",
			},
		},
	}
	psp.Object["status"] = map[string]interface{}{
		"conditions": []interface{}{
			map[string]interface{}{
				"type":   "Ready",
				"status": "True",
			},
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(config, pod, psp).
		WithStatusSubresource(config, psp).
		Build()

	r := &PodMigrationReconciler{
		Client: fakeClient,
		Scheme: scheme,
	}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: namespace, Name: "mig-1"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Initial reconcile failed: %v", err)
	}

	if got := testutil.ToFloat64(metrics.MigratableCoveredRunningPods.WithLabelValues(namespace)); got != 1 {
		t.Fatalf("Expected 1 covered pod initially, got %v", got)
	}

	// 2. Next reconcile: API server returns 429 TooManyRequests on PSP list
	errClient := &errorListClient{
		Client:    fakeClient,
		failGroup: engine.DefaultAPIGroup,
		err:       apierrors.NewTooManyRequests("APF throttled request", 1),
	}
	r.Client = errClient

	// Reconcile: should fail coverage calculation safely without resetting gauges to 0
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile with transient error failed: %v", err)
	}

	// Crucial invariant: coverage gauge must NOT drop to 0 on transient API server error (#253)!
	if got := testutil.ToFloat64(metrics.MigratableCoveredRunningPods.WithLabelValues(namespace)); got != 1 {
		t.Errorf("Transient PSP list error wiped coverage metric to 0: expected 1, got %v", got)
	}
}

func TestCoverageMetrics_DeleteActiveWhileLoserRemains(t *testing.T) {
	metrics.ResetCoverageForTest()

	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	namespace := "test-delete-active-with-loser"
	t0 := metav1.NewTime(time.Now().Add(-5 * time.Minute))
	t1 := metav1.NewTime(time.Now().Add(-2 * time.Minute))

	configA := &pmv1alpha1.PodMigration{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:         namespace,
			Name:              "mig-a",
			UID:               "uid-a",
			CreationTimestamp: t0,
			Finalizers:        []string{StorageCleanupFinalizer},
		},
		Spec: pmv1alpha1.PodMigrationSpec{
			Storage: pmv1alpha1.StorageSpec{Location: "gs://bucket-a/" + namespace + "/snapshots"},
		},
	}
	configB := &pmv1alpha1.PodMigration{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:         namespace,
			Name:              "mig-b",
			UID:               "uid-b",
			CreationTimestamp: t1,
		},
		Spec: pmv1alpha1.PodMigrationSpec{
			Storage: pmv1alpha1.StorageSpec{Location: "gs://bucket-b/" + namespace + "/snapshots"},
		},
	}

	gvisor := "gvisor"
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      "pod-1",
			Labels:    map[string]string{"pod-migration.gke.io/enabled": "true"},
		},
		Spec: corev1.PodSpec{
			RuntimeClassName: &gvisor,
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
		},
	}

	psp := &unstructured.Unstructured{}
	psp.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   engine.DefaultAPIGroup,
		Version: "v1",
		Kind:    "PodSnapshotPolicy",
	})
	psp.SetName("test-psp")
	psp.SetNamespace(namespace)
	psp.Object["spec"] = map[string]interface{}{
		"triggerConfig": map[string]interface{}{
			"type":           "manual",
			"postCheckpoint": "stop",
		},
		"selector": map[string]interface{}{
			"matchLabels": map[string]interface{}{
				"pod-migration.gke.io/enabled": "true",
			},
		},
	}
	psp.Object["status"] = map[string]interface{}{
		"conditions": []interface{}{
			map[string]interface{}{
				"type":   "Ready",
				"status": "True",
			},
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(configA, configB, pod, psp).
		WithStatusSubresource(configA, configB, psp).
		Build()

	r := &PodMigrationReconciler{
		Client: fakeClient,
		Scheme: scheme,
	}

	// 1. Initial reconcile on A: becomes active, populates coverage
	reqA := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: namespace, Name: "mig-a"}}
	if _, err := r.Reconcile(context.Background(), reqA); err != nil {
		t.Fatalf("Reconcile mig-a failed: %v", err)
	}
	if got := testutil.ToFloat64(metrics.MigratableCoveredRunningPods.WithLabelValues(namespace)); got != 1 {
		t.Fatalf("Expected 1 covered pod, got %v", got)
	}

	// 2. Mark configA under deletion (with Delete, which sets DeletionTimestamp because it has finalizers)
	curA := &pmv1alpha1.PodMigration{}
	if err := fakeClient.Get(context.Background(), types.NamespacedName{Namespace: namespace, Name: "mig-a"}, curA); err != nil {
		t.Fatalf("getting fresh mig-a: %v", err)
	}
	if err := fakeClient.Delete(context.Background(), curA); err != nil {
		t.Fatalf("deleting mig-a with finalizers: %v", err)
	}

	// Reconcile deletion of A: configB still remains, so coverage series MUST NOT be wiped!
	if _, err := r.Reconcile(context.Background(), reqA); err != nil {
		t.Fatalf("Reconciling deletion of mig-a failed: %v", err)
	}
	if count := testutil.CollectAndCount(metrics.MigratableCoveredRunningPods); count != 1 {
		t.Errorf("Coverage series was wiped while loser mig-b still existed in namespace: expected 1, got %d", count)
	}

	// 3. Reconcile B: now promotes to active, keeps coverage
	reqB := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: namespace, Name: "mig-b"}}
	if _, err := r.Reconcile(context.Background(), reqB); err != nil {
		t.Fatalf("Reconciling mig-b failed: %v", err)
	}
	if got := testutil.ToFloat64(metrics.MigratableCoveredRunningPods.WithLabelValues(namespace)); got != 1 {
		t.Errorf("Expected 1 covered pod after promoting mig-b, got %v", got)
	}

	// 4. Delete B as well -> now 0 PodMigrations remain, so coverage series is completely deleted
	if err := fakeClient.Delete(context.Background(), configB); err != nil {
		t.Fatalf("deleting mig-b: %v", err)
	}
	if _, err := r.Reconcile(context.Background(), reqB); err != nil {
		t.Fatalf("Reconciling NotFound mig-b failed: %v", err)
	}
	if count := testutil.CollectAndCount(metrics.MigratableCoveredRunningPods); count != 0 {
		t.Errorf("Expected 0 coverage series after all PodMigrations deleted: expected 0, got %d", count)
	}
}

func TestCoverageMetrics_CRIUAPIGroupResolution(t *testing.T) {
	metrics.ResetCoverageForTest()

	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	namespace := "test-criu-apigroup"
	config := &pmv1alpha1.PodMigration{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:         namespace,
			Name:              "mig-criu",
			CreationTimestamp: metav1.NewTime(time.Now().Add(-5 * time.Minute)),
		},
		Spec: pmv1alpha1.PodMigrationSpec{
			Storage: pmv1alpha1.StorageSpec{Location: "gs://my-bucket/" + namespace + "/snapshots"},
		},
	}

	runc := "runc"
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "criu-node",
			Labels: map[string]string{
				engine.CRIUNodeLabel: "true",
			},
			Annotations: map[string]string{
				engine.CRIUNodeReadyAnnotation: "true",
			},
		},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      "criu-pod",
			Labels: map[string]string{
				"pod-migration.gke.io/enabled": "true",
			},
		},
		Spec: corev1.PodSpec{
			RuntimeClassName: &runc,
			NodeName:         "criu-node",
			Containers: []corev1.Container{
				{Name: "c1", Command: []string{"sleep", "3600"}},
			},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
		},
	}

	// 1. Create a CRIU-labeled PSP in GKE group (podsnapshot.gke.io).
	// CRIU engine in criu.example.com MUST NOT match this!
	strayPSP := &unstructured.Unstructured{}
	strayPSP.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   engine.DefaultAPIGroup,
		Version: "v1",
		Kind:    "PodSnapshotPolicy",
	})
	strayPSP.SetName("stray-criu-psp")
	strayPSP.SetNamespace(namespace)
	strayPSP.SetLabels(map[string]string{
		util.LabelSnapshotEngine: engine.CRIUName,
	})
	strayPSP.Object["spec"] = map[string]interface{}{
		"triggerConfig": map[string]interface{}{
			"type":           "manual",
			"postCheckpoint": "stop",
		},
		"selector": map[string]interface{}{
			"matchLabels": map[string]interface{}{
				"pod-migration.gke.io/enabled": "true",
			},
		},
	}
	strayPSP.Object["status"] = map[string]interface{}{
		"conditions": []interface{}{
			map[string]interface{}{"type": "Ready", "status": "True"},
		},
	}

	// 2. Create proper CRIU PSP in custom group criu.example.com
	customGroup := "criu.example.com"
	customPSP := &unstructured.Unstructured{}
	customPSP.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   customGroup,
		Version: "v1",
		Kind:    "PodSnapshotPolicy",
	})
	customPSP.SetName("custom-criu-psp")
	customPSP.SetNamespace(namespace)
	customPSP.SetLabels(map[string]string{
		util.LabelSnapshotEngine: engine.CRIUName,
	})
	customPSP.Object["spec"] = map[string]interface{}{
		"triggerConfig": map[string]interface{}{
			"type":           "manual",
			"postCheckpoint": "stop",
		},
		"selector": map[string]interface{}{
			"matchLabels": map[string]interface{}{
				"pod-migration.gke.io/enabled": "true",
			},
		},
	}
	customPSP.Object["status"] = map[string]interface{}{
		"conditions": []interface{}{
			map[string]interface{}{"type": "Ready", "status": "True"},
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(config, node, pod, strayPSP).
		WithStatusSubresource(config, strayPSP).
		Build()

	criuEng, err := engine.NewCRIU(fakeClient, scheme, customGroup)
	if err != nil {
		t.Fatalf("NewCRIU: %v", err)
	}
	registry := engine.NewRegistry(engine.CRIUName)
	if err := registry.Register(criuEng); err != nil {
		t.Fatalf("Register: %v", err)
	}

	// Test Repro A: only strayPSP exists in podsnapshot.gke.io.
	// CRIU.ResolvePolicy searches criu.example.com, finding nothing.
	// Coverage MUST return covered=0 (not 1 from stray PSP!).
	if err := ComputeCoverageForNamespace(context.Background(), fakeClient, config, registry, nil); err != nil {
		t.Fatalf("ComputeCoverageForNamespace failed: %v", err)
	}
	if got := testutil.ToFloat64(metrics.MigratableCoveredRunningPods.WithLabelValues(namespace)); got != 0 {
		t.Errorf("Stray PSP in podsnapshot.gke.io gave covered=%v, want 0", got)
	}

	// Test Repro B: add customPSP in criu.example.com.
	// Coverage MUST find it in criu.example.com and return covered=1!
	if err := fakeClient.Create(context.Background(), customPSP); err != nil {
		t.Fatalf("creating customPSP: %v", err)
	}
	if err := ComputeCoverageForNamespace(context.Background(), fakeClient, config, registry, nil); err != nil {
		t.Fatalf("ComputeCoverageForNamespace with customPSP failed: %v", err)
	}
	if got := testutil.ToFloat64(metrics.MigratableCoveredRunningPods.WithLabelValues(namespace)); got != 1 {
		t.Errorf("Custom group PSP in %s gave covered=%v, want 1", customGroup, got)
	}
}

func TestMetrics_ApplicationDowntime(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)
	now := time.Now().Truncate(time.Second)
	trafficStop := metav1.NewTime(now.Add(-6 * time.Second))
	readyTime := metav1.NewTime(now.Add(-2 * time.Second))

	tests := []struct {
		name          string
		engine        string
		verdict       engine.RestoreVerdict
		isColdStart   bool
		wantOutcome   string
		wantDurationS float64
	}{
		{
			name:          "criu warm restore confirmed (RestoreVerified)",
			engine:        "criu",
			verdict:       engine.RestoreVerdict{Outcome: engine.Restored, Confirmed: true, Evidence: "criu dump restored"},
			wantOutcome:   metrics.OutcomeRestoreVerified,
			wantDurationS: 4.0,
		},
		{
			name:          "warm restore inferred (RestoreInferred)",
			engine:        "gke-pod-snapshots",
			verdict:       engine.RestoreVerdict{Outcome: engine.Restored, Confirmed: false, Evidence: "inferred from ready pod"},
			wantOutcome:   metrics.OutcomeRestoreInferred,
			wantDurationS: 4.0,
		},
		{
			name:          "cold start fallback (ColdStart)",
			engine:        "gke-pod-snapshots",
			verdict:       engine.RestoreVerdict{Outcome: engine.ColdStart, Reason: "Cold start fallback"},
			isColdStart:   true,
			wantOutcome:   metrics.OutcomeColdStart,
			wantDurationS: 4.0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := &pmv1alpha1.PodMigrationJob{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "downtime-" + strings.ToLower(tt.wantOutcome) + "-" + tt.engine,
					Namespace: "default",
				},
				Status: pmv1alpha1.PodMigrationJobStatus{
					Phase:              pmv1alpha1.PodMigrationJobPhaseRestoring,
					TrafficStoppedTime: &trafficStop,
				},
			}
			replacementPod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "replacement-" + strings.ToLower(tt.wantOutcome),
					Namespace: "default",
				},
				Status: corev1.PodStatus{
					Phase: corev1.PodRunning,
					Conditions: []corev1.PodCondition{
						{
							Type:               corev1.PodReady,
							Status:             corev1.ConditionTrue,
							LastTransitionTime: readyTime,
						},
					},
				},
			}

			fakeClient := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(job, replacementPod).
				WithStatusSubresource(job).
				Build()

			r := &PodMigrationJobReconciler{
				Client:   fakeClient,
				Scheme:   scheme,
				Recorder: record.NewFakeRecorder(10),
			}

			hist := metrics.ApplicationDowntimeSeconds.WithLabelValues(tt.engine, tt.wantOutcome)
			beforeCount := getHistogramSampleCount(hist)
			beforeSum := getHistogramSampleSum(hist)

			req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: job.Name}}
			origJob := job.DeepCopy()

			if tt.isColdStart {
				if err := r.concludeWithoutRestore(context.Background(), job, origJob, replacementPod, tt.engine, tt.verdict); err != nil {
					t.Fatalf("concludeWithoutRestore failed: %v", err)
				}
			} else {
				if _, err := r.concludeRestored(context.Background(), req, job, origJob, replacementPod, tt.engine, tt.verdict); err != nil {
					t.Fatalf("concludeRestored failed: %v", err)
				}
			}

			// Verify metrics observation
			afterCount := getHistogramSampleCount(hist)
			if afterCount != beforeCount+1 {
				t.Errorf("expected sample count for %s/%s to increment by 1, got %d (before: %d)", tt.engine, tt.wantOutcome, afterCount, beforeCount)
			}
			diffSum := getHistogramSampleSum(hist) - beforeSum
			if diffSum < tt.wantDurationS-0.1 || diffSum > tt.wantDurationS+0.1 {
				t.Errorf("expected observed downtime ~%fs, got %v", tt.wantDurationS, diffSum)
			}

			// Verify status fields on job
			var updated pmv1alpha1.PodMigrationJob
			if err := fakeClient.Get(context.Background(), req.NamespacedName, &updated); err != nil {
				t.Fatalf("failed to get updated PMJ: %v", err)
			}

			if updated.Status.TrafficStoppedTime == nil || !updated.Status.TrafficStoppedTime.Equal(&trafficStop) {
				t.Errorf("expected TrafficStoppedTime %v, got %v", trafficStop, updated.Status.TrafficStoppedTime)
			}
			if updated.Status.ReplacementReadyTime == nil || !updated.Status.ReplacementReadyTime.Equal(&readyTime) {
				t.Errorf("expected ReplacementReadyTime %v, got %v", readyTime, updated.Status.ReplacementReadyTime)
			}
			if updated.Status.ApplicationPauseDuration == nil {
				t.Fatalf("expected ApplicationPauseDuration to be set, got nil")
			}
			expectedDur := 4 * time.Second
			if updated.Status.ApplicationPauseDuration.Duration != expectedDur {
				t.Errorf("expected ApplicationPauseDuration %v, got %v", expectedDur, updated.Status.ApplicationPauseDuration.Duration)
			}
		})
	}
}

func TestMetrics_ApplicationDowntime_RestoreFailedZeroObservations(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	now := time.Now().Truncate(time.Second)
	trafficStop := metav1.NewTime(now.Add(-5 * time.Second))
	readyTime := metav1.NewTime(now.Add(-1 * time.Second))

	job := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "downtime-restore-failed",
			Namespace: "default",
		},
		Status: pmv1alpha1.PodMigrationJobStatus{
			Phase:              pmv1alpha1.PodMigrationJobPhaseRestoring,
			TrafficStoppedTime: &trafficStop,
		},
	}
	replacementPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "replacement-failed",
			Namespace: "default",
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{
				{
					Type:               corev1.PodReady,
					Status:             corev1.ConditionTrue,
					LastTransitionTime: readyTime,
				},
			},
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(job, replacementPod).
		WithStatusSubresource(job).
		Build()

	r := &PodMigrationJobReconciler{
		Client:   fakeClient,
		Scheme:   scheme,
		Recorder: record.NewFakeRecorder(10),
	}

	histCold := metrics.ApplicationDowntimeSeconds.WithLabelValues("gke-pod-snapshots", metrics.OutcomeColdStart)
	beforeCount := getHistogramSampleCount(histCold)

	origJob := job.DeepCopy()
	verdict := engine.RestoreVerdict{Outcome: engine.RestoreFailed, Reason: "restore agent crashed"}
	if err := r.concludeWithoutRestore(context.Background(), job, origJob, replacementPod, "gke-pod-snapshots", verdict); err != nil {
		t.Fatalf("concludeWithoutRestore failed: %v", err)
	}

	afterCount := getHistogramSampleCount(histCold)
	if afterCount != beforeCount {
		t.Errorf("expected RestoreFailed to emit 0 downtime samples, got count %d (before: %d)", afterCount, beforeCount)
	}
}

func TestMetrics_ApplicationDowntime_MarkSucceededWithoutRestoreTimeoutNoReplacement(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	job := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "downtime-placement-timeout",
			Namespace: "default",
		},
		Status: pmv1alpha1.PodMigrationJobStatus{
			Phase: pmv1alpha1.PodMigrationJobPhasePending,
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(job).
		WithStatusSubresource(job).
		Build()

	r := &PodMigrationJobReconciler{
		Client:   fakeClient,
		Scheme:   scheme,
		Recorder: record.NewFakeRecorder(10),
	}

	origJob := job.DeepCopy()
	if err := r.markSucceededWithoutRestore(context.Background(), job, origJob, ReasonPlacementTimeout, "placement timed out"); err != nil {
		t.Fatalf("markSucceededWithoutRestore failed: %v", err)
	}

	var updated pmv1alpha1.PodMigrationJob
	if err := fakeClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: job.Name}, &updated); err != nil {
		t.Fatalf("fetching PMJ: %v", err)
	}

	if updated.Status.ReplacementReadyTime != nil {
		t.Errorf("expected ReplacementReadyTime to remain nil on timeout without replacement, got %v", updated.Status.ReplacementReadyTime)
	}
	if updated.Status.ApplicationPauseDuration != nil {
		t.Errorf("expected ApplicationPauseDuration to remain nil on timeout without replacement, got %v", updated.Status.ApplicationPauseDuration)
	}
}

type failStatusPatchClient struct {
	client.Client
	failPatch         bool
	failPatchConflict bool
	failGetPod        error
}

func (c *failStatusPatchClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if c.failGetPod != nil {
		if _, ok := obj.(*corev1.Pod); ok {
			return c.failGetPod
		}
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func (c *failStatusPatchClient) Status() client.SubResourceWriter {
	return &failStatusPatchWriter{SubResourceWriter: c.Client.Status(), parent: c}
}

type failStatusPatchWriter struct {
	client.SubResourceWriter
	parent *failStatusPatchClient
}

func (w *failStatusPatchWriter) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
	if w.parent.failPatchConflict {
		return apierrors.NewConflict(schema.GroupResource{Group: "podmigration.gke.io", Resource: "podmigrationjobs"}, obj.GetName(), errors.New("simulated optimistic lock conflict"))
	}
	if w.parent.failPatch {
		return errors.New("simulated status patch failure")
	}
	return w.SubResourceWriter.Patch(ctx, obj, patch, opts...)
}

func TestMetrics_ApplicationDowntime_FailedStatusPatchRetryIdempotent(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	now := time.Now().Truncate(time.Second)
	trafficStop := metav1.NewTime(now.Add(-6 * time.Second))
	readyTime := metav1.NewTime(now.Add(-2 * time.Second))

	job := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "downtime-patch-fail-retry",
			Namespace: "default",
		},
		Status: pmv1alpha1.PodMigrationJobStatus{
			Phase:              pmv1alpha1.PodMigrationJobPhaseRestoring,
			TrafficStoppedTime: &trafficStop,
		},
	}
	replacementPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "replacement-patch-fail",
			Namespace: "default",
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{
				{
					Type:               corev1.PodReady,
					Status:             corev1.ConditionTrue,
					LastTransitionTime: readyTime,
				},
			},
		},
	}

	baseClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(job, replacementPod).
		WithStatusSubresource(job).
		Build()

	wrappingClient := &failStatusPatchClient{Client: baseClient, failPatch: true}

	r := &PodMigrationJobReconciler{
		Client:   wrappingClient,
		Scheme:   scheme,
		Recorder: record.NewFakeRecorder(10),
	}

	hist := metrics.ApplicationDowntimeSeconds.WithLabelValues("gke-pod-snapshots", metrics.OutcomeRestoreInferred)
	beforeCount := getHistogramSampleCount(hist)

	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: job.Name}}
	origJob := job.DeepCopy()
	verdict := engine.RestoreVerdict{Outcome: engine.Restored, Confirmed: false, Evidence: "inferred from ready pod"}

	// First attempt fails status patch
	if _, err := r.concludeRestored(context.Background(), req, job, origJob, replacementPod, "gke-pod-snapshots", verdict); err == nil {
		t.Fatalf("expected concludeRestored to fail when status patch fails")
	}

	midCount := getHistogramSampleCount(hist)
	if midCount != beforeCount {
		t.Errorf("histogram must not be observed when status patch fails (got %d, want %d)", midCount, beforeCount)
	}

	// Retry succeeds
	wrappingClient.failPatch = false
	if _, err := r.concludeRestored(context.Background(), req, job, origJob, replacementPod, "gke-pod-snapshots", verdict); err != nil {
		t.Fatalf("concludeRestored failed on retry: %v", err)
	}

	afterCount := getHistogramSampleCount(hist)
	if afterCount != beforeCount+1 {
		t.Errorf("expected exactly 1 observation across failure and retry, got %d (before: %d)", afterCount, beforeCount)
	}
}

func TestMetrics_ApplicationDowntime_ColdStartUnreadyReplacementAndBackfill(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	now := time.Now().Truncate(time.Second)
	trafficStop := metav1.NewTime(now.Add(-10 * time.Second))
	readyTime := metav1.NewTime(now.Add(-2 * time.Second))

	job := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "downtime-cold-unready",
			Namespace: "default",
		},
		Status: pmv1alpha1.PodMigrationJobStatus{
			Phase:              pmv1alpha1.PodMigrationJobPhaseRestoring,
			TrafficStoppedTime: &trafficStop,
			RestoredPodName:    "replacement-cold-unready",
			RestoredPodUID:     "cold-repl-uid",
			Consumed:           true,
		},
	}
	replacementPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "replacement-cold-unready",
			Namespace: "default",
			UID:       types.UID("cold-repl-uid"),
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{
				{
					Type:   corev1.PodReady,
					Status: corev1.ConditionFalse,
				},
			},
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(job, replacementPod).
		WithStatusSubresource(job).
		Build()

	r := &PodMigrationJobReconciler{
		Client:   fakeClient,
		Scheme:   scheme,
		Recorder: record.NewFakeRecorder(10),
	}

	hist := metrics.ApplicationDowntimeSeconds.WithLabelValues("gke-pod-snapshots", metrics.OutcomeColdStart)
	beforeCount := getHistogramSampleCount(hist)

	origJob := job.DeepCopy()
	verdict := engine.RestoreVerdict{Outcome: engine.ColdStart, Reason: "Cold start fallback"}
	if err := r.concludeWithoutRestore(context.Background(), job, origJob, replacementPod, "gke-pod-snapshots", verdict); err != nil {
		t.Fatalf("concludeWithoutRestore failed: %v", err)
	}

	// Because replacement pod was not Ready, fields remain unset and 0 observations emitted
	var unreadyJob pmv1alpha1.PodMigrationJob
	if err := fakeClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: job.Name}, &unreadyJob); err != nil {
		t.Fatalf("fetching PMJ: %v", err)
	}
	if unreadyJob.Status.ReplacementReadyTime != nil {
		t.Errorf("expected ReplacementReadyTime to remain nil for unready replacement, got %v", unreadyJob.Status.ReplacementReadyTime)
	}
	if unreadyJob.Status.ApplicationPauseDuration != nil {
		t.Errorf("expected ApplicationPauseDuration to remain nil for unready replacement, got %v", unreadyJob.Status.ApplicationPauseDuration)
	}
	if got := getHistogramSampleCount(hist); got != beforeCount {
		t.Errorf("expected 0 histogram observations before replacement becomes Ready, got %d", got)
	}

	// Replacement pod now transitions to Ready
	replacementPod.Status.Conditions = []corev1.PodCondition{
		{
			Type:               corev1.PodReady,
			Status:             corev1.ConditionTrue,
			LastTransitionTime: readyTime,
		},
	}
	if err := fakeClient.Status().Update(context.Background(), replacementPod); err != nil {
		t.Fatalf("updating pod status: %v", err)
	}

	// Terminal reconcile path calls backfillColdStartDowntime
	recheck, err := r.backfillColdStartDowntime(context.Background(), &unreadyJob)
	if err != nil {
		t.Fatalf("backfillColdStartDowntime failed: %v", err)
	}
	if recheck != 0 {
		t.Errorf("expected recheck 0 after successful backfill, got %v", recheck)
	}

	if got := getHistogramSampleCount(hist); got != beforeCount+1 {
		t.Errorf("expected 1 histogram observation after backfill, got %d (before: %d)", got, beforeCount)
	}

	var backfilledJob pmv1alpha1.PodMigrationJob
	if err := fakeClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: job.Name}, &backfilledJob); err != nil {
		t.Fatalf("fetching PMJ: %v", err)
	}
	if backfilledJob.Status.ReplacementReadyTime == nil || !backfilledJob.Status.ReplacementReadyTime.Equal(&readyTime) {
		t.Errorf("expected ReplacementReadyTime %v, got %v", readyTime, backfilledJob.Status.ReplacementReadyTime)
	}
	if backfilledJob.Status.ApplicationPauseDuration == nil || backfilledJob.Status.ApplicationPauseDuration.Duration != 8*time.Second {
		t.Errorf("expected ApplicationPauseDuration 8s, got %v", backfilledJob.Status.ApplicationPauseDuration)
	}
}

func TestMetrics_ApplicationDowntime_TrafficStoppedTimeFallbackAndNegativeClamp(t *testing.T) {
	now := metav1.Now()
	fencedTime := metav1.NewTime(now.Add(-20 * time.Second))
	snapshotTime := metav1.NewTime(now.Add(-15 * time.Second))
	createdTime := metav1.NewTime(now.Add(-30 * time.Second))

	r := &PodMigrationJobReconciler{}

	// 1. Explicit Status.TrafficStoppedTime wins
	job1 := &pmv1alpha1.PodMigrationJob{
		Status: pmv1alpha1.PodMigrationJobStatus{
			TrafficStoppedTime:    &fencedTime,
			SnapshottingStartTime: &snapshotTime,
		},
	}
	if got := r.trafficStoppedTime(job1); got == nil || !got.Equal(&fencedTime) {
		t.Errorf("expected trafficStoppedTime to return Status.TrafficStoppedTime, got %v", got)
	}

	// 2. ConditionSourceFenced wins if TrafficStoppedTime is nil
	job2 := &pmv1alpha1.PodMigrationJob{
		Status: pmv1alpha1.PodMigrationJobStatus{
			SnapshottingStartTime: &snapshotTime,
			Conditions: []metav1.Condition{
				{
					Type:               ConditionSourceFenced,
					Status:             metav1.ConditionTrue,
					LastTransitionTime: fencedTime,
				},
			},
		},
	}
	if got := r.trafficStoppedTime(job2); got == nil || !got.Equal(&fencedTime) {
		t.Errorf("expected trafficStoppedTime to return ConditionSourceFenced transition time, got %v", got)
	}

	// 3. SnapshottingStartTime wins if ConditionSourceFenced is absent
	job3 := &pmv1alpha1.PodMigrationJob{
		Status: pmv1alpha1.PodMigrationJobStatus{
			SnapshottingStartTime: &snapshotTime,
		},
	}
	if got := r.trafficStoppedTime(job3); got == nil || !got.Equal(&snapshotTime) {
		t.Errorf("expected trafficStoppedTime to return SnapshottingStartTime, got %v", got)
	}

	// 4. CreationTimestamp is ultimate fallback
	job4 := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			CreationTimestamp: createdTime,
		},
	}
	if got := r.trafficStoppedTime(job4); got == nil || !got.Equal(&createdTime) {
		t.Errorf("expected trafficStoppedTime to return CreationTimestamp, got %v", got)
	}

	// 5. Negative clamp: if replacement pod clock is skewed behind source traffic stop
	trafficStop := metav1.NewTime(now.Add(5 * time.Second)) // future stop relative to ready
	readyTime := metav1.NewTime(now.Add(-5 * time.Second))
	jobSkew := &pmv1alpha1.PodMigrationJob{
		Status: pmv1alpha1.PodMigrationJobStatus{
			TrafficStoppedTime: &trafficStop,
		},
	}
	skewPod := &corev1.Pod{
		Status: corev1.PodStatus{
			Conditions: []corev1.PodCondition{
				{
					Type:               corev1.PodReady,
					Status:             corev1.ConditionTrue,
					LastTransitionTime: readyTime,
				},
			},
		},
	}
	r.recordDowntimeStatus(jobSkew, skewPod)
	if jobSkew.Status.ApplicationPauseDuration == nil || jobSkew.Status.ApplicationPauseDuration.Duration != 0 {
		t.Errorf("expected pause duration to clamp to 0 on clock skew, got %v", jobSkew.Status.ApplicationPauseDuration)
	}
}

func TestMetrics_ApplicationDowntime_FenceSourceSetsTrafficStoppedTime(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	sourcePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "source-pod",
			Namespace: "default",
			UID:       types.UID("target-uid"),
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: "app", ContainerID: "containerd://testcid", Ready: true},
			},
		},
	}

	job := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{Name: "test-pmj", Namespace: "default"},
		Spec: pmv1alpha1.PodMigrationJobSpec{
			PodRef:       corev1.LocalObjectReference{Name: "source-pod"},
			TargetPodUID: "target-uid",
		},
		Status: pmv1alpha1.PodMigrationJobStatus{
			Phase: pmv1alpha1.PodMigrationJobPhaseSnapshotting,
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(sourcePod, job).
		WithStatusSubresource(job).
		Build()

	r := &PodMigrationJobReconciler{
		Client:   fakeClient,
		Scheme:   scheme,
		Recorder: record.NewFakeRecorder(10),
	}

	origJob := job.DeepCopy()
	if err := r.fenceSource(context.Background(), job, origJob); err != nil {
		t.Fatalf("fenceSource failed: %v", err)
	}

	var updated pmv1alpha1.PodMigrationJob
	if err := fakeClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: job.Name}, &updated); err != nil {
		t.Fatalf("fetching PMJ: %v", err)
	}

	fencedCond := meta.FindStatusCondition(updated.Status.Conditions, ConditionSourceFenced)
	if fencedCond == nil || fencedCond.Status != metav1.ConditionTrue {
		t.Fatalf("expected ConditionSourceFenced to be True")
	}

	if updated.Status.TrafficStoppedTime == nil {
		t.Fatalf("expected TrafficStoppedTime to be set by fenceSource, got nil")
	}
	if !updated.Status.TrafficStoppedTime.Equal(&fencedCond.LastTransitionTime) {
		t.Errorf("expected TrafficStoppedTime %v to equal ConditionSourceFenced transition time %v",
			updated.Status.TrafficStoppedTime, fencedCond.LastTransitionTime)
	}
}

func TestMetrics_ApplicationDowntime_ColdStartReconcileLifecycle(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	now := time.Now().Truncate(time.Second)
	compTime := metav1.NewTime(now)
	trafficStop := metav1.NewTime(now.Add(-10 * time.Second))
	readyTime := metav1.NewTime(now.Add(-2 * time.Second))

	job := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "downtime-cold-reconcile",
			Namespace: "default",
		},
		Status: pmv1alpha1.PodMigrationJobStatus{
			Phase:              pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore,
			CompletionTime:     &compTime,
			TrafficStoppedTime: &trafficStop,
			RestoredPodName:    "replacement-cold-pod",
			RestoredPodUID:     "cold-uid-123",
			Conditions: []metav1.Condition{
				{
					Type:               "Restored",
					Status:             metav1.ConditionFalse,
					Reason:             ReasonFallbackToColdStart,
					LastTransitionTime: compTime,
				},
				{
					Type:               ConditionSnapshotReleased,
					Status:             metav1.ConditionTrue,
					Reason:             ReasonSnapshotDeleted,
					LastTransitionTime: compTime,
				},
			},
		},
	}

	replacementPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "replacement-cold-pod",
			Namespace: "default",
			UID:       types.UID("cold-uid-123"),
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{
				{
					Type:   corev1.PodReady,
					Status: corev1.ConditionFalse,
				},
			},
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(job, replacementPod).
		WithStatusSubresource(job).
		Build()

	r := &PodMigrationJobReconciler{
		Client:   fakeClient,
		Scheme:   scheme,
		Recorder: record.NewFakeRecorder(10),
	}

	hist := metrics.ApplicationDowntimeSeconds.WithLabelValues("gke-pod-snapshots", metrics.OutcomeColdStart)
	beforeCount := getHistogramSampleCount(hist)

	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: job.Name}}

	// Pass 1: replacement pod is not Ready -> Reconcile folds 5s coldStartRecheck into RequeueAfter
	res1, err := r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("pass 1 Reconcile failed: %v", err)
	}
	if res1.RequeueAfter != 5*time.Second {
		t.Errorf("pass 1: expected RequeueAfter 5s, got %v", res1.RequeueAfter)
	}
	var jobAfterPass1 pmv1alpha1.PodMigrationJob
	if err := fakeClient.Get(context.Background(), req.NamespacedName, &jobAfterPass1); err != nil {
		t.Fatalf("fetching job after pass 1: %v", err)
	}
	if jobAfterPass1.Status.ReplacementReadyTime != nil {
		t.Errorf("pass 1: expected ReplacementReadyTime to remain nil, got %v", jobAfterPass1.Status.ReplacementReadyTime)
	}
	if got := getHistogramSampleCount(hist); got != beforeCount {
		t.Errorf("pass 1: expected 0 histogram samples, got %d", got)
	}

	// Transition replacement pod to Ready
	replacementPod.Status.Conditions = []corev1.PodCondition{
		{
			Type:               corev1.PodReady,
			Status:             corev1.ConditionTrue,
			LastTransitionTime: readyTime,
		},
	}
	if err := fakeClient.Status().Update(context.Background(), replacementPod); err != nil {
		t.Fatalf("updating pod status to Ready: %v", err)
	}

	// Pass 2: replacement pod is Ready -> backfill patches status and observes 1 sample
	res2, err := r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("pass 2 Reconcile failed: %v", err)
	}
	expectedTTL := 30*time.Minute - time.Since(compTime.Time)
	if res2.RequeueAfter < expectedTTL-5*time.Second || res2.RequeueAfter > expectedTTL+5*time.Second {
		t.Errorf("pass 2: expected RequeueAfter close to TTL %v, got %v", expectedTTL, res2.RequeueAfter)
	}
	var jobAfterPass2 pmv1alpha1.PodMigrationJob
	if err := fakeClient.Get(context.Background(), req.NamespacedName, &jobAfterPass2); err != nil {
		t.Fatalf("fetching job after pass 2: %v", err)
	}
	if jobAfterPass2.Status.ReplacementReadyTime == nil || !jobAfterPass2.Status.ReplacementReadyTime.Equal(&readyTime) {
		t.Errorf("pass 2: expected ReplacementReadyTime %v, got %v", readyTime, jobAfterPass2.Status.ReplacementReadyTime)
	}
	if jobAfterPass2.Status.ApplicationPauseDuration == nil || jobAfterPass2.Status.ApplicationPauseDuration.Duration != 8*time.Second {
		t.Errorf("pass 2: expected ApplicationPauseDuration 8s, got %v", jobAfterPass2.Status.ApplicationPauseDuration)
	}
	if got := getHistogramSampleCount(hist); got != beforeCount+1 {
		t.Errorf("pass 2: expected exactly 1 histogram sample, got %d (before: %d)", got, beforeCount)
	}

	// Pass 3: already backfilled -> 0 new samples and normal TTL requeue
	res3, err := r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("pass 3 Reconcile failed: %v", err)
	}
	expectedTTL = 30*time.Minute - time.Since(compTime.Time)
	if res3.RequeueAfter < expectedTTL-5*time.Second || res3.RequeueAfter > expectedTTL+5*time.Second {
		t.Errorf("pass 3: expected RequeueAfter close to TTL %v, got %v", expectedTTL, res3.RequeueAfter)
	}
	if got := getHistogramSampleCount(hist); got != beforeCount+1 {
		t.Errorf("pass 3: expected 0 additional samples, got %d", got)
	}
}

func TestMetrics_ApplicationDowntime_ColdStartBackfill_UIDMismatch(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	now := time.Now().Truncate(time.Second)
	compTime := metav1.NewTime(now)
	trafficStop := metav1.NewTime(now.Add(-10 * time.Second))
	readyTime := metav1.NewTime(now.Add(-2 * time.Second))

	job := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "downtime-cold-uid-mismatch",
			Namespace: "default",
		},
		Status: pmv1alpha1.PodMigrationJobStatus{
			Phase:              pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore,
			CompletionTime:     &compTime,
			TrafficStoppedTime: &trafficStop,
			RestoredPodName:    "replacement-cold-pod",
			RestoredPodUID:     "expected-uid",
			Conditions: []metav1.Condition{
				{
					Type:               "Restored",
					Status:             metav1.ConditionFalse,
					Reason:             ReasonFallbackToColdStart,
					LastTransitionTime: compTime,
				},
				{
					Type:               ConditionSnapshotReleased,
					Status:             metav1.ConditionTrue,
					Reason:             ReasonSnapshotDeleted,
					LastTransitionTime: compTime,
				},
			},
		},
	}

	// Pod with different UID
	replacementPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "replacement-cold-pod",
			Namespace: "default",
			UID:       types.UID("different-uid"),
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{
				{
					Type:               corev1.PodReady,
					Status:             corev1.ConditionTrue,
					LastTransitionTime: readyTime,
				},
			},
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(job, replacementPod).
		WithStatusSubresource(job).
		Build()

	r := &PodMigrationJobReconciler{
		Client:   fakeClient,
		Scheme:   scheme,
		Recorder: record.NewFakeRecorder(10),
	}

	hist := metrics.ApplicationDowntimeSeconds.WithLabelValues("gke-pod-snapshots", metrics.OutcomeColdStart)
	beforeCount := getHistogramSampleCount(hist)

	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: job.Name}}
	res, err := r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("Reconcile failed: %v", err)
	}
	if res.RequeueAfter == 5*time.Second {
		t.Errorf("UID mismatch should not request 5s recheck, got %v", res.RequeueAfter)
	}
	if got := getHistogramSampleCount(hist); got != beforeCount {
		t.Errorf("UID mismatch should not emit histogram samples, got %d", got)
	}

	var updated pmv1alpha1.PodMigrationJob
	if err := fakeClient.Get(context.Background(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("fetching job: %v", err)
	}
	if updated.Status.ReplacementReadyTime != nil {
		t.Errorf("expected ReplacementReadyTime nil on UID mismatch, got %v", updated.Status.ReplacementReadyTime)
	}
}

func TestMetrics_ApplicationDowntime_ColdStartBackfill_ExpiredTimeout(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	now := time.Now().Truncate(time.Second)
	// Completed 6 minutes ago (exceeding 5m restoreTimeout)
	compTime := metav1.NewTime(now.Add(-6 * time.Minute))
	trafficStop := metav1.NewTime(now.Add(-7 * time.Minute))
	readyTime := metav1.NewTime(now.Add(-10 * time.Second))

	job := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "downtime-cold-expired",
			Namespace: "default",
		},
		Status: pmv1alpha1.PodMigrationJobStatus{
			Phase:              pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore,
			CompletionTime:     &compTime,
			TrafficStoppedTime: &trafficStop,
			RestoredPodName:    "replacement-cold-pod",
			RestoredPodUID:     "cold-uid",
			Conditions: []metav1.Condition{
				{
					Type:               "Restored",
					Status:             metav1.ConditionFalse,
					Reason:             ReasonFallbackToColdStart,
					LastTransitionTime: compTime,
				},
				{
					Type:               ConditionSnapshotReleased,
					Status:             metav1.ConditionTrue,
					Reason:             ReasonSnapshotDeleted,
					LastTransitionTime: compTime,
				},
			},
		},
	}

	replacementPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "replacement-cold-pod",
			Namespace: "default",
			UID:       types.UID("cold-uid"),
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{
				{
					Type:               corev1.PodReady,
					Status:             corev1.ConditionTrue,
					LastTransitionTime: readyTime,
				},
			},
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(job, replacementPod).
		WithStatusSubresource(job).
		Build()

	r := &PodMigrationJobReconciler{
		Client:   fakeClient,
		Scheme:   scheme,
		Recorder: record.NewFakeRecorder(10),
	}

	hist := metrics.ApplicationDowntimeSeconds.WithLabelValues("gke-pod-snapshots", metrics.OutcomeColdStart)
	beforeCount := getHistogramSampleCount(hist)

	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: job.Name}}
	res, err := r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("Reconcile failed: %v", err)
	}
	if res.RequeueAfter == 5*time.Second {
		t.Errorf("expired job (>5m) should not request 5s recheck, got %v", res.RequeueAfter)
	}
	if got := getHistogramSampleCount(hist); got != beforeCount {
		t.Errorf("expired job should not emit histogram samples, got %d", got)
	}

	var updated pmv1alpha1.PodMigrationJob
	if err := fakeClient.Get(context.Background(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("fetching job: %v", err)
	}
	if updated.Status.ReplacementReadyTime != nil {
		t.Errorf("expected ReplacementReadyTime nil on expired job, got %v", updated.Status.ReplacementReadyTime)
	}
}

func TestMetrics_ApplicationDowntime_ColdStartBackfill_TransientRetryTiming(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	now := time.Now().Truncate(time.Second)
	compTime := metav1.NewTime(now)
	trafficStop := metav1.NewTime(now.Add(-10 * time.Second))
	readyTime := metav1.NewTime(now.Add(-2 * time.Second))

	job := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "downtime-cold-transient-retry",
			Namespace: "default",
		},
		Status: pmv1alpha1.PodMigrationJobStatus{
			Phase:              pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore,
			CompletionTime:     &compTime,
			TrafficStoppedTime: &trafficStop,
			RestoredPodName:    "replacement-cold-pod",
			RestoredPodUID:     "cold-uid",
			Conditions: []metav1.Condition{
				{
					Type:               "Restored",
					Status:             metav1.ConditionFalse,
					Reason:             ReasonFallbackToColdStart,
					LastTransitionTime: compTime,
				},
				{
					Type:               ConditionSnapshotReleased,
					Status:             metav1.ConditionTrue,
					Reason:             ReasonSnapshotDeleted,
					LastTransitionTime: compTime,
				},
			},
		},
	}

	replacementPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "replacement-cold-pod",
			Namespace: "default",
			UID:       types.UID("cold-uid"),
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{
				{
					Type:               corev1.PodReady,
					Status:             corev1.ConditionTrue,
					LastTransitionTime: readyTime,
				},
			},
		},
	}

	baseClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(job, replacementPod).
		WithStatusSubresource(job).
		Build()

	wrappingClient := &failStatusPatchClient{Client: baseClient, failPatch: true}
	r := &PodMigrationJobReconciler{
		Client:   wrappingClient,
		Scheme:   scheme,
		Recorder: record.NewFakeRecorder(10),
	}

	// On transient patch failure, backfillColdStartDowntime returns (5s, err) and restores *job = *orig
	recheck, err := r.backfillColdStartDowntime(context.Background(), job)
	if err == nil {
		t.Fatalf("expected error on simulated patch failure")
	}
	if recheck != 5*time.Second {
		t.Errorf("expected 5s recheck on transient failure, got %v", recheck)
	}
	if job.Status.ReplacementReadyTime != nil {
		t.Errorf("expected *job = *orig restoration on failed patch, but ReplacementReadyTime was populated")
	}

	// Drive transient patch failure through Reconcile: turns (5s, err) into a 5s requeue
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: job.Namespace, Name: job.Name}}
	resPatch, err := r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("Reconcile returned unexpected error on handled patch failure: %v", err)
	}
	if resPatch.RequeueAfter != 5*time.Second {
		t.Errorf("expected Reconcile to requeue after 5s on transient patch error, got %v", resPatch.RequeueAfter)
	}

	// Drive transient pod Get failure through Reconcile: pins Get-error 5s return path
	wrappingClient.failPatch = false
	wrappingClient.failGetPod = errors.New("transient apiserver connection reset")
	resGet, err := r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("Reconcile returned unexpected error on handled Get error: %v", err)
	}
	if resGet.RequeueAfter != 5*time.Second {
		t.Errorf("expected Reconcile to requeue after 5s on transient Get error, got %v", resGet.RequeueAfter)
	}

	// Drive status patch conflict through Reconcile: pins conflict 1s return path
	wrappingClient.failGetPod = nil
	wrappingClient.failPatchConflict = true
	resConflict, err := r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("Reconcile returned unexpected error on handled conflict: %v", err)
	}
	if resConflict.RequeueAfter != 1*time.Second {
		t.Errorf("expected Reconcile to requeue after 1s on patch conflict, got %v", resConflict.RequeueAfter)
	}

	// Now transient failures resolved: backfill succeeds and Reconcile falls back to TTL GC
	wrappingClient.failPatchConflict = false
	resSuccess, err := r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("Reconcile failed after transient errors cleared: %v", err)
	}
	expectedTTL := 30*time.Minute - time.Since(compTime.Time)
	if resSuccess.RequeueAfter < expectedTTL-5*time.Second || resSuccess.RequeueAfter > expectedTTL+5*time.Second {
		t.Errorf("expected TTL GC requeue after successful backfill, got %v", resSuccess.RequeueAfter)
	}

	var updatedJob pmv1alpha1.PodMigrationJob
	if err := baseClient.Get(context.Background(), req.NamespacedName, &updatedJob); err != nil {
		t.Fatalf("fetching job: %v", err)
	}
	if updatedJob.Status.ReplacementReadyTime == nil || !updatedJob.Status.ReplacementReadyTime.Equal(&readyTime) {
		t.Errorf("expected ReplacementReadyTime %v, got %v", readyTime, updatedJob.Status.ReplacementReadyTime)
	}
}

func TestFailJob(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	existingCompletion := metav1.NewTime(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))

	tests := []struct {
		name               string
		initialPhase       pmv1alpha1.PodMigrationJobPhase
		initialCompletion  *metav1.Time
		opts               failJobOptions
		failStatusPatch    bool
		wantOutcome        string
		wantEventSubstring string
		wantNoEvent        bool
	}{
		{
			name:         "defaults and literal percent in message",
			initialPhase: pmv1alpha1.PodMigrationJobPhasePending,
			opts: failJobOptions{
				Reason:  "PodNotFound",
				Message: "pod failed 100% of %s checks",
			},
			wantOutcome:        "failed",
			wantEventSubstring: "pod failed 100% of %s checks",
		},
		{
			name:              "preserves completion time, extra conditions, custom outcome and event",
			initialPhase:      pmv1alpha1.PodMigrationJobPhaseSnapshotting,
			initialCompletion: &existingCompletion,
			opts: failJobOptions{
				Reason:       "Deleted",
				Message:      "job deleted",
				Outcome:      "deleted",
				EventMessage: "custom failure event",
				ExtraConditions: []metav1.Condition{{
					Type:    ConditionSourceFenced,
					Status:  metav1.ConditionTrue,
					Reason:  util.ReasonFenceKept,
					Message: "kept fenced",
				}},
			},
			wantOutcome:        "deleted",
			wantEventSubstring: "custom failure event",
		},
		{
			name:         "skip event suppresses MigrationFailed",
			initialPhase: pmv1alpha1.PodMigrationJobPhaseEvicting,
			opts: failJobOptions{
				Reason:    invariants.EventReasonInvariantViolation,
				Message:   "[I1:test] violated",
				SkipEvent: true,
			},
			wantOutcome: "failed",
			wantNoEvent: true,
		},
		{
			name:            "patch error skips metrics and events",
			initialPhase:    pmv1alpha1.PodMigrationJobPhasePending,
			failStatusPatch: true,
			opts: failJobOptions{
				Reason:  "Timeout",
				Message: "timed out",
				Outcome: "timeout",
			},
			wantOutcome: "timeout",
			wantNoEvent: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			job := &pmv1alpha1.PodMigrationJob{
				ObjectMeta: metav1.ObjectMeta{
					Name:              "pmj-fail-helper",
					Namespace:         "default",
					Generation:        3,
					CreationTimestamp: metav1.NewTime(time.Now().Add(-10 * time.Second)),
				},
				Spec: pmv1alpha1.PodMigrationJobSpec{
					PodRef: corev1.LocalObjectReference{Name: "app-pod"},
				},
				Status: pmv1alpha1.PodMigrationJobStatus{
					Phase:          tc.initialPhase,
					CompletionTime: tc.initialCompletion.DeepCopy(),
				},
			}
			builder := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(job)
			if !tc.failStatusPatch {
				builder = builder.WithObjects(job)
			}
			fakeClient := builder.Build()
			recorder := record.NewFakeRecorder(10)
			r := &PodMigrationJobReconciler{
				Client:   fakeClient,
				Scheme:   scheme,
				Recorder: recorder,
			}

			origJob := job.DeepCopy()
			outcomeBefore := testutil.ToFloat64(metrics.OutcomesTotal.WithLabelValues(tc.wantOutcome))
			err := r.failJob(context.Background(), job, origJob, tc.opts)

			if tc.failStatusPatch {
				if err == nil {
					t.Fatalf("expected patch error, got nil")
				}
				if got := testutil.ToFloat64(metrics.OutcomesTotal.WithLabelValues(tc.wantOutcome)); got != outcomeBefore {
					t.Errorf("expected outcome %q metric unchanged on patch error, got %v (before %v)", tc.wantOutcome, got, outcomeBefore)
				}
				if events := drainEvents(recorder.Events); len(events) != 0 {
					t.Errorf("expected no events on patch error, got %v", events)
				}
				return
			}
			if err != nil {
				t.Fatalf("failJob returned unexpected error: %v", err)
			}

			var persisted pmv1alpha1.PodMigrationJob
			if err := fakeClient.Get(context.Background(), types.NamespacedName{Namespace: job.Namespace, Name: job.Name}, &persisted); err != nil {
				t.Fatalf("get persisted job: %v", err)
			}
			if persisted.Status.Phase != pmv1alpha1.PodMigrationJobPhaseFailed {
				t.Errorf("phase = %s, want Failed", persisted.Status.Phase)
			}
			if persisted.Status.CompletionTime == nil {
				t.Fatalf("expected CompletionTime to be set")
			}
			if tc.initialCompletion != nil && !persisted.Status.CompletionTime.Equal(tc.initialCompletion) {
				t.Errorf("CompletionTime = %v, want preserved %v", persisted.Status.CompletionTime, tc.initialCompletion)
			}
			ready := meta.FindStatusCondition(persisted.Status.Conditions, "Ready")
			if ready == nil || ready.Status != metav1.ConditionFalse || ready.Reason != tc.opts.Reason || ready.Message != tc.opts.Message || ready.ObservedGeneration != job.Generation {
				t.Errorf("unexpected Ready condition: %+v", ready)
			}
			for _, extra := range tc.opts.ExtraConditions {
				got := meta.FindStatusCondition(persisted.Status.Conditions, extra.Type)
				if got == nil || got.Status != extra.Status || got.Reason != extra.Reason {
					t.Errorf("missing or mismatched extra condition %s: %+v", extra.Type, got)
				}
			}
			if got := testutil.ToFloat64(metrics.OutcomesTotal.WithLabelValues(tc.wantOutcome)); got != outcomeBefore+1 {
				t.Errorf("outcome %q metric = %v, want %v", tc.wantOutcome, got, outcomeBefore+1)
			}
			events := drainEvents(recorder.Events)
			if tc.wantNoEvent {
				if len(events) != 0 {
					t.Errorf("expected no events, got %v", events)
				}
			} else if len(events) != 1 || !strings.Contains(events[0], "MigrationFailed") || !strings.Contains(events[0], tc.wantEventSubstring) {
				t.Errorf("events = %v, want single MigrationFailed containing %q", events, tc.wantEventSubstring)
			}
		})
	}
}
