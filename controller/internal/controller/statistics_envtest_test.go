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
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	pmv1alpha1 "github.com/gke-labs/pod-migration/controller/api/v1alpha1"
	"github.com/gke-labs/pod-migration/controller/internal/eligibility"
	"github.com/gke-labs/pod-migration/controller/internal/engine"
	"github.com/gke-labs/pod-migration/controller/internal/util"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

// TestStatistics_Envtest verifies that PodMigration.status.statistics updates
// accurately against a live API server driven through real reconcilers using a cached
// client and concurrent workers, without retry exhaustion, double counting, or stuck jobs.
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

	scheme := k8sruntime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatalf("adding clientgoscheme to scheme: %v", err)
	}
	if err := pmv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("adding pmv1alpha1 to scheme: %v", err)
	}

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme: scheme,
	})
	if err != nil {
		t.Fatalf("creating manager: %v", err)
	}

	if err := RegisterFieldIndexes(context.Background(), mgr.GetFieldIndexer()); err != nil {
		t.Fatalf("RegisterFieldIndexes: %v", err)
	}

	allowPolicy, err := eligibility.ParseRuntimeClassPolicy("gvisor,@default")
	if err != nil {
		t.Fatalf("ParseRuntimeClassPolicy: %v", err)
	}
	engines, err := engine.NewDefaultRegistry(mgr.GetClient(), mgr.GetScheme(), allowPolicy,
		engine.WithAPIReader(mgr.GetAPIReader()))
	if err != nil {
		t.Fatalf("NewDefaultRegistry: %v", err)
	}

	pmRec := &PodMigrationReconciler{
		Client:             mgr.GetClient(),
		Scheme:             mgr.GetScheme(),
		Engines:            engines,
		RuntimeClassPolicy: allowPolicy,
	}
	if err := pmRec.SetupWithManager(mgr); err != nil {
		t.Fatalf("PodMigrationReconciler.SetupWithManager: %v", err)
	}

	pmjRec := &PodMigrationJobReconciler{
		Client:                  mgr.GetClient(),
		APIReader:               mgr.GetAPIReader(),
		Scheme:                  mgr.GetScheme(),
		Recorder:                record.NewFakeRecorder(100),
		DefaultMigrationTimeout: 2 * time.Minute,
		Engines:                 engines,
	}
	const concurrentWorkers = 10
	if err := pmjRec.SetupWithManager(mgr, controller.Options{MaxConcurrentReconciles: concurrentWorkers}); err != nil {
		t.Fatalf("PodMigrationJobReconciler.SetupWithManager: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	mgrDone := make(chan error, 1)
	go func() { mgrDone <- mgr.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-mgrDone; err != nil {
			t.Errorf("manager stopped with error: %v", err)
		}
	})

	directClient, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("creating direct client: %v", err)
	}

	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "test-stats-reconcile-envtest"}}
	if err := directClient.Create(ctx, ns); err != nil {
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
	if err := directClient.Create(ctx, pm); err != nil {
		t.Fatalf("creating PodMigration: %v", err)
	}

	waitFor := func(what string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(25 * time.Second)
		for !cond() {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s", what)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}

	// 1. Single job driven through real Reconcile
	job1 := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: ns.Name,
			Name:      "pmj-reconcile-1",
			Annotations: map[string]string{
				engine.AnnotationEngine: "unregistered-engine-test",
			},
		},
		Spec: pmv1alpha1.PodMigrationJobSpec{
			PodRef:       corev1.LocalObjectReference{Name: "pod-1"},
			TargetPodUID: "uid-1",
		},
	}
	if err := directClient.Create(ctx, job1); err != nil {
		t.Fatalf("creating PMJ 1: %v", err)
	}

	// Wait for Reconcile to process and fail the job with EngineNotRegistered
	waitFor("PMJ 1 reaching Failed phase via Reconcile", func() bool {
		curJob := &pmv1alpha1.PodMigrationJob{}
		if err := directClient.Get(ctx, client.ObjectKeyFromObject(job1), curJob); err != nil {
			return false
		}
		return curJob.Status.Phase == pmv1alpha1.PodMigrationJobPhaseFailed
	})

	// Verify PodMigration statistics updated to 1
	fetchedPM := &pmv1alpha1.PodMigration{}
	waitFor("PodMigration.status.statistics showing 1 total migration", func() bool {
		if err := directClient.Get(ctx, client.ObjectKeyFromObject(pm), fetchedPM); err != nil {
			return false
		}
		return fetchedPM.Status.Statistics != nil && fetchedPM.Status.Statistics.MigrationsTotal == 1
	})

	if fetchedPM.Status.Statistics.MigrationsFailed != 1 {
		t.Errorf("expected MigrationsFailed=1, got %d", fetchedPM.Status.Statistics.MigrationsFailed)
	}

	// 2. Drive 20 concurrent completions through real Reconciler with 10 concurrent workers
	const numConcurrent = 20
	var wg sync.WaitGroup
	for i := 0; i < numConcurrent; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			cJob := &pmv1alpha1.PodMigrationJob{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: ns.Name,
					Name:      fmt.Sprintf("pmj-concurrent-%d", idx),
					Annotations: map[string]string{
						engine.AnnotationEngine: "unregistered-engine-test",
					},
					Labels: map[string]string{
						util.LabelTriggerSource: util.TriggerSourceSpotPreemption,
					},
				},
				Spec: pmv1alpha1.PodMigrationJobSpec{
					PodRef:       corev1.LocalObjectReference{Name: fmt.Sprintf("pod-c-%d", idx)},
					TargetPodUID: fmt.Sprintf("uid-c-%d", idx),
				},
			}
			if err := directClient.Create(ctx, cJob); err != nil {
				t.Errorf("creating concurrent job %d: %v", idx, err)
			}
		}(i)
	}
	wg.Wait()

	// Wait for all 20 concurrent jobs to complete without wedging or retry exhaustion
	for i := 0; i < numConcurrent; i++ {
		jobKey := client.ObjectKey{Namespace: ns.Name, Name: fmt.Sprintf("pmj-concurrent-%d", i)}
		waitFor(fmt.Sprintf("concurrent job %d to reach Failed", i), func() bool {
			curJob := &pmv1alpha1.PodMigrationJob{}
			if err := directClient.Get(ctx, jobKey, curJob); err != nil {
				return false
			}
			return curJob.Status.Phase == pmv1alpha1.PodMigrationJobPhaseFailed
		})
	}

	// Verify total count is exactly 1 (initial) + 20 (concurrent) = 21
	waitFor("PodMigration.status.statistics showing 21 total migrations", func() bool {
		if err := directClient.Get(ctx, client.ObjectKeyFromObject(pm), fetchedPM); err != nil {
			return false
		}
		return fetchedPM.Status.Statistics != nil && fetchedPM.Status.Statistics.MigrationsTotal == 1+numConcurrent
	})

	if fetchedPM.Status.Statistics.MigrationsFailed != 1+numConcurrent {
		t.Errorf("expected MigrationsFailed=%d, got %d", 1+numConcurrent, fetchedPM.Status.Statistics.MigrationsFailed)
	}

	// 3. Verify Idempotency: re-reconciling already terminal jobs must not increment statistics
	for i := 0; i < 5; i++ {
		jobKey := client.ObjectKey{Namespace: ns.Name, Name: fmt.Sprintf("pmj-concurrent-%d", i)}
		curJob := &pmv1alpha1.PodMigrationJob{}
		if err := directClient.Get(ctx, jobKey, curJob); err == nil {
			curJob.Annotations["test-touch"] = fmt.Sprintf("touch-%d", time.Now().UnixNano())
			_ = directClient.Update(ctx, curJob)
		}
	}

	// Wait 1 second to ensure any potential re-reconciles process
	time.Sleep(1 * time.Second)

	if err := directClient.Get(ctx, client.ObjectKeyFromObject(pm), fetchedPM); err != nil {
		t.Fatalf("get PodMigration after idempotency check: %v", err)
	}
	if fetchedPM.Status.Statistics.MigrationsTotal != 1+numConcurrent {
		t.Fatalf("idempotency violated: expected MigrationsTotal=%d, got %d", 1+numConcurrent, fetchedPM.Status.Statistics.MigrationsTotal)
	}
}

// TestPMJReconcile_StatusPatchFollowedByResourceVersionCheckedWrite_Envtest verifies
// that calling patchStatus on a PMJ does not overwrite the object's ResourceVersion
// with a stale informer cache version, allowing subsequent resourceVersion-checked
// writes (optimistic-lock terminal status patches and finalizer removal)
// to succeed cleanly without 409 Conflict.
func TestPMJReconcile_StatusPatchFollowedByResourceVersionCheckedWrite_Envtest(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("KUBEBUILDER_ASSETS not set; skipping envtest")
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

	scheme := k8sruntime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme: scheme,
	})
	if err != nil {
		t.Fatalf("creating manager: %v", err)
	}

	pmjRec := &PodMigrationJobReconciler{
		Client:                  mgr.GetClient(),
		APIReader:               mgr.GetAPIReader(),
		Scheme:                  mgr.GetScheme(),
		Recorder:                record.NewFakeRecorder(100),
		DefaultMigrationTimeout: 2 * time.Minute,
	}

	ctx, cancel := context.WithCancel(context.Background())
	mgrDone := make(chan error, 1)
	go func() { mgrDone <- mgr.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		_ = <-mgrDone
	})

	directClient, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("creating direct client: %v", err)
	}

	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "test-stats-rv-envtest"}}
	if err := directClient.Create(ctx, ns); err != nil {
		t.Fatalf("creating namespace: %v", err)
	}

	// Run across 20 jobs to match the exact failure scenario reported in review
	const numJobs = 20
	for i := 0; i < numJobs; i++ {
		jobName := fmt.Sprintf("pmj-rv-check-%d", i)
		job := &pmv1alpha1.PodMigrationJob{
			ObjectMeta: metav1.ObjectMeta{
				Namespace:  ns.Name,
				Name:       jobName,
				Finalizers: []string{SourceFenceFinalizer},
			},
			Spec: pmv1alpha1.PodMigrationJobSpec{
				PodRef:       corev1.LocalObjectReference{Name: fmt.Sprintf("pod-%d", i)},
				TargetPodUID: fmt.Sprintf("uid-%d", i),
			},
		}
		if err := directClient.Create(ctx, job); err != nil {
			t.Fatalf("job %d: creating PMJ: %v", i, err)
		}

		// Wait for job to appear in cached client
		cachedJob := &pmv1alpha1.PodMigrationJob{}
		deadline := time.Now().Add(5 * time.Second)
		for {
			if err := mgr.GetClient().Get(ctx, client.ObjectKeyFromObject(job), cachedJob); err == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("job %d: timed out waiting for cached read", i)
			}
			time.Sleep(20 * time.Millisecond)
		}

		// 1. Initial status patch (non-terminal transition: Pending -> Evicting)
		orig := cachedJob.DeepCopy()
		cachedJob.Status.Phase = pmv1alpha1.PodMigrationJobPhaseEvicting
		if err := pmjRec.patchStatus(ctx, cachedJob, orig); err != nil {
			t.Fatalf("job %d: initial patchStatus: %v", i, err)
		}

		// 2. Immediately follow with a resourceVersion-checked write:
		// Terminal status patch (forcing MergeFromWithOptimisticLock)
		terminalOrig := cachedJob.DeepCopy()
		cachedJob.Status.Phase = pmv1alpha1.PodMigrationJobPhaseSucceeded
		if err := pmjRec.patchStatus(ctx, cachedJob, terminalOrig); err != nil {
			t.Fatalf("job %d: status patch followed by terminal patch failed: %v", i, err)
		}

		// 3. Follow with finalizer removal (resourceVersion-checked via MergeFromWithOptimisticLock)
		finOrig := cachedJob.DeepCopy()
		controllerutil.RemoveFinalizer(cachedJob, SourceFenceFinalizer)
		patch := client.MergeFromWithOptions(finOrig, client.MergeFromWithOptimisticLock{})
		if err := mgr.GetClient().Patch(ctx, cachedJob, patch); err != nil {
			t.Fatalf("job %d: finalizer removal failed: %v", i, err)
		}
	}
}
