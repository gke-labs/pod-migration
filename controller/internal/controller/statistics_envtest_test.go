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
	"os"
	"path/filepath"
	"sync"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	pmv1alpha1 "github.com/gke-labs/pod-migration/controller/api/v1alpha1"
)

// TestStatistics_Envtest verifies that PodMigration.status.statistics updates
// accurately against a live API server under real status subresource updates,
// remains idempotent on subsequent reconciles, and handles concurrent completions cleanly.
func TestStatistics_Envtest(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("KUBEBUILDER_ASSETS not set; skipping envtest statistics test")
	}

	testEnv := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd", "bases")},
		ErrorIfCRDPathMissing: true,
	}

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
	if err := pmv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("adding pmv1alpha1 to scheme: %v", err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("adding corev1 to scheme: %v", err)
	}

	k8sClient, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("creating client: %v", err)
	}

	ctx := context.Background()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "test-stats-envtest"}}
	if err := k8sClient.Create(ctx, ns); err != nil {
		t.Fatalf("creating namespace: %v", err)
	}

	pm := &pmv1alpha1.PodMigration{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: ns.Name,
			Name:      "main-config",
		},
		Spec: pmv1alpha1.PodMigrationSpec{
			Storage: pmv1alpha1.StorageSpec{
				Location: fmt.Sprintf("gs://bucket/%s/snapshots", ns.Name),
			},
		},
	}
	if err := k8sClient.Create(ctx, pm); err != nil {
		t.Fatalf("creating PodMigration: %v", err)
	}

	r := &PodMigrationJobReconciler{
		Client:   k8sClient,
		Scheme:   scheme,
		Recorder: record.NewFakeRecorder(50),
	}

	// 1. Single job completion test
	job1 := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: ns.Name,
			Name:      "pmj-envtest-1",
		},
		Spec: pmv1alpha1.PodMigrationJobSpec{
			PodRef:       corev1.LocalObjectReference{Name: "pod-1"},
			TargetPodUID: "uid-1",
		},
	}
	if err := k8sClient.Create(ctx, job1); err != nil {
		t.Fatalf("creating PMJ 1: %v", err)
	}

	// Patch status to Succeeded
	orig1 := job1.DeepCopy()
	job1.Status.Phase = pmv1alpha1.PodMigrationJobPhaseSucceeded
	now := metav1.Now()
	job1.Status.CompletionTime = &now
	meta.SetStatusCondition(&job1.Status.Conditions, metav1.Condition{
		Type:   "Ready",
		Status: metav1.ConditionTrue,
		Reason: "RestoreVerified",
	})
	if err := r.patchStatus(ctx, job1, orig1); err != nil {
		t.Fatalf("patchStatus failed: %v", err)
	}

	// Verify PodMigration on live API server
	fetchedPM := &pmv1alpha1.PodMigration{}
	if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(pm), fetchedPM); err != nil {
		t.Fatalf("get PodMigration: %v", err)
	}
	if fetchedPM.Status.Statistics == nil || fetchedPM.Status.Statistics.MigrationsTotal != 1 || fetchedPM.Status.Statistics.MigrationsSucceeded != 1 {
		t.Fatalf("unexpected statistics on live API server: %+v", fetchedPM.Status.Statistics)
	}

	// 2. Idempotency on live API server
	origReconcile := job1.DeepCopy()
	if err := r.patchStatus(ctx, job1, origReconcile); err != nil {
		t.Fatalf("idempotent patchStatus failed: %v", err)
	}
	if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(pm), fetchedPM); err != nil {
		t.Fatalf("get PodMigration after second patch: %v", err)
	}
	if fetchedPM.Status.Statistics.MigrationsTotal != 1 {
		t.Fatalf("expected MigrationsTotal=1 after duplicate patch, got %d", fetchedPM.Status.Statistics.MigrationsTotal)
	}

	// 3. Concurrent terminal job completions
	const numConcurrent = 5
	var wg sync.WaitGroup
	errCh := make(chan error, numConcurrent)

	for i := 0; i < numConcurrent; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			jobName := fmt.Sprintf("pmj-concurrent-%d", idx)
			cJob := &pmv1alpha1.PodMigrationJob{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: ns.Name,
					Name:      jobName,
				},
				Spec: pmv1alpha1.PodMigrationJobSpec{
					PodRef:       corev1.LocalObjectReference{Name: fmt.Sprintf("pod-c-%d", idx)},
					TargetPodUID: fmt.Sprintf("uid-c-%d", idx),
				},
			}
			if err := k8sClient.Create(ctx, cJob); err != nil {
				errCh <- fmt.Errorf("create job %s: %w", jobName, err)
				return
			}
			cOrig := cJob.DeepCopy()
			cJob.Status.Phase = pmv1alpha1.PodMigrationJobPhaseFailed
			cNow := metav1.Now()
			cJob.Status.CompletionTime = &cNow
			meta.SetStatusCondition(&cJob.Status.Conditions, metav1.Condition{
				Type:   "Ready",
				Status: metav1.ConditionFalse,
				Reason: "MigrationTimeout",
			})
			if err := r.patchStatus(ctx, cJob, cOrig); err != nil {
				errCh <- fmt.Errorf("patch job %s: %w", jobName, err)
				return
			}
		}(i)
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("concurrent job completion failed: %v", err)
		}
	}

	// Verify total count is exactly 1 (initial) + numConcurrent (5) = 6
	if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(pm), fetchedPM); err != nil {
		t.Fatalf("get PodMigration after concurrent run: %v", err)
	}
	if fetchedPM.Status.Statistics.MigrationsTotal != 1+numConcurrent {
		t.Errorf("expected MigrationsTotal=%d, got %d", 1+numConcurrent, fetchedPM.Status.Statistics.MigrationsTotal)
	}
	if fetchedPM.Status.Statistics.MigrationsSucceeded != 1 {
		t.Errorf("expected MigrationsSucceeded=1, got %d", fetchedPM.Status.Statistics.MigrationsSucceeded)
	}
	if fetchedPM.Status.Statistics.MigrationsFailed != numConcurrent {
		t.Errorf("expected MigrationsFailed=%d, got %d", numConcurrent, fetchedPM.Status.Statistics.MigrationsFailed)
	}
}

// Dummy reference to avoid unused import
var _ = ctrl.Result{}
