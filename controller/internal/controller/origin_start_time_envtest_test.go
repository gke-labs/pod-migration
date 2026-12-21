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
	"os"
	"path/filepath"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	pmv1alpha1 "github.com/gke-labs/pod-migration/controller/api/v1alpha1"
	"github.com/gke-labs/pod-migration/controller/internal/util"
)

// TestPodMigrationJobReconciler_Pending_RecordsOriginStartTime_Envtest runs a
// Pending pass against a real API server (#298). The job keeps the source
// pod's creationTimestamp as the API server set it, or the earlier
// origin-start-time the pod carries, and the API server stores it as RFC 3339
// in UTC with whole seconds, the form the controller will stamp on pods.
func TestPodMigrationJobReconciler_Pending_RecordsOriginStartTime_Envtest(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("KUBEBUILDER_ASSETS not set; skipping envtest origin start time test")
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
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatalf("adding client-go scheme: %v", err)
	}
	if err := pmv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("adding pmv1alpha1 scheme: %v", err)
	}
	c, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("creating client: %v", err)
	}
	ctx := context.Background()
	const ns = "origin-start-time"
	if err := c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}); err != nil {
		t.Fatalf("creating namespace: %v", err)
	}
	r := &PodMigrationJobReconciler{Client: c, Scheme: scheme}
	// A time three days before the pods are created, as a pod moved warm
	// before would carry.
	earlier := time.Now().UTC().Add(-72 * time.Hour).Truncate(time.Second).Format(time.RFC3339)

	for _, tc := range []struct {
		name       string
		annotation string // the source pod's origin-start-time, if set
		// wantAnnotation: the job records the annotation, not the pod's
		// creationTimestamp.
		wantAnnotation bool
	}{
		{name: "first-move"},
		{name: "repeat-move", annotation: earlier, wantAnnotation: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: tc.name, Namespace: ns},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "registry.k8s.io/pause:3.10"}}},
			}
			if tc.annotation != "" {
				pod.Annotations = map[string]string{util.AnnotationOriginStartTime: tc.annotation}
			}
			if err := c.Create(ctx, pod); err != nil {
				t.Fatalf("creating pod: %v", err)
			}
			job := &pmv1alpha1.PodMigrationJob{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "pmj-" + tc.name,
					Namespace:   ns,
					Annotations: map[string]string{util.AnnotationMigrationTimeout: "10m0s"},
				},
				Spec: pmv1alpha1.PodMigrationJobSpec{
					PodRef:       corev1.LocalObjectReference{Name: tc.name},
					TargetPodUID: string(pod.UID),
				},
			}
			if err := c.Create(ctx, job); err != nil {
				t.Fatalf("creating job: %v", err)
			}
			job.Status.Phase = pmv1alpha1.PodMigrationJobPhasePending
			if err := c.Status().Update(ctx, job); err != nil {
				t.Fatalf("setting the job Pending: %v", err)
			}

			key := types.NamespacedName{Namespace: ns, Name: job.Name}
			if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
				t.Fatalf("Reconcile: %v", err)
			}

			// Read the job as the API server stores it.
			stored := &unstructured.Unstructured{}
			stored.SetGroupVersionKind(pmv1alpha1.GroupVersion.WithKind("PodMigrationJob"))
			if err := c.Get(ctx, key, stored); err != nil {
				t.Fatalf("getting job: %v", err)
			}
			phase, _, _ := unstructured.NestedString(stored.Object, "status", "phase")
			if phase != string(pmv1alpha1.PodMigrationJobPhaseSnapshotting) {
				t.Errorf("phase = %q, want %q", phase, pmv1alpha1.PodMigrationJobPhaseSnapshotting)
			}
			want := pod.CreationTimestamp.UTC().Format(time.RFC3339)
			if tc.wantAnnotation {
				want = tc.annotation
			}
			got, found, err := unstructured.NestedString(stored.Object, "status", "originPodStartTime")
			if err != nil || !found || got != want {
				t.Errorf("status.originPodStartTime = %q (found %v, err %v), want %q", got, found, err, want)
			}
			if _, ok := util.ParseOriginStartTime(got); !ok {
				t.Errorf("status.originPodStartTime %q isn't in the form the controller writes", got)
			}
		})
	}
}
