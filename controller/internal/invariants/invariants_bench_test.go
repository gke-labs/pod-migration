// SPDX-License-Identifier: Apache-2.0

package invariants

import (
	"context"
	"fmt"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	pmv1alpha1 "github.com/gke-labs/pod-migration/controller/api/v1alpha1"
)

func BenchmarkEngineEvaluate_100Pods(b *testing.B) {
	const count = 100
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

	pods := make([]corev1.Pod, count)
	jobs := make([]pmv1alpha1.PodMigrationJob, count)
	for i := 0; i < count; i++ {
		srcUID := types.UID(fmt.Sprintf("src-uid-%03d", i))
		dstUID := types.UID(fmt.Sprintf("dst-uid-%03d", i))
		podName := fmt.Sprintf("workload-%03d", i)
		pmjName := fmt.Sprintf("pmj-%03d", i)
		snapRef := fmt.Sprintf("snap-%03d", i)

		pods[i] = corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace:         "default",
				Name:              podName,
				UID:               dstUID,
				CreationTimestamp: metav1.NewTime(now.Add(-2 * time.Minute)),
				Labels: map[string]string{
					LabelPodTemplateHash: "hash-v1",
				},
				Annotations: map[string]string{
					AnnotationAssignedPMJ: pmjName,
					AnnotationPSName:      snapRef,
				},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
			},
		}

		jobs[i] = pmv1alpha1.PodMigrationJob{
			ObjectMeta: metav1.ObjectMeta{
				Namespace:         "default",
				Name:              pmjName,
				CreationTimestamp: metav1.NewTime(now.Add(-3 * time.Minute)),
				Labels: map[string]string{
					LabelPMJPodTemplateHash: "hash-v1",
				},
			},
			Spec: pmv1alpha1.PodMigrationJobSpec{
				PodRef:       corev1.LocalObjectReference{Name: podName},
				TargetPodUID: string(srcUID),
			},
			Status: pmv1alpha1.PodMigrationJobStatus{
				Phase:           pmv1alpha1.PodMigrationJobPhaseSucceeded,
				SnapshotRef:     snapRef,
				Consumed:        true,
				GateReleased:    true,
				RestoredPodName: podName,
				RestoredPodUID:  string(dstUID),
				Conditions: []metav1.Condition{
					{
						Type:   ConditionRestored,
						Status: metav1.ConditionTrue,
						Reason: ReasonRestoreInferred,
					},
				},
			},
		}
	}

	snap := &ReconcileSnapshot{
		Now:           now,
		Reconciler:    "PodMigrationJobReconciler",
		PrimaryPMJ:    &jobs[0],
		NamespacePMJs: jobs,
		NamespacePods: pods,
	}
	engine := NewEngine(ModeObserve, nil)
	ctx := context.Background()

	// Warm up once to verify zero violations.
	if vs, _ := engine.Evaluate(ctx, snap); len(vs) != 0 {
		b.Fatalf("expected 0 violations in benchmark snapshot, got %d: %+v", len(vs), vs[0])
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		vs, _ := engine.Evaluate(ctx, snap)
		if len(vs) != 0 {
			b.Fatalf("unexpected violations: %d", len(vs))
		}
	}
}
