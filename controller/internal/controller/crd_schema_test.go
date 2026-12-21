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
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	pmv1alpha1 "github.com/gke-labs/pod-migration/controller/api/v1alpha1"
)

func TestCRDSchema_PodMigrationJob_StatusFields(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("KUBEBUILDER_ASSETS not set; skipping envtest CRD schema test")
	}

	testEnv := &envtest.Environment{
		CRDDirectoryPaths:     []string{"../../config/crd/bases"},
		ErrorIfCRDPathMissing: true,
	}

	cfg, err := testEnv.Start()
	if err != nil {
		t.Fatalf("Failed to start envtest environment: %v", err)
	}
	defer func() {
		if err := testEnv.Stop(); err != nil {
			t.Errorf("Failed to stop envtest environment: %v", err)
		}
	}()

	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatalf("Failed to add client-go scheme: %v", err)
	}
	if err := pmv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("Failed to add pmv1alpha1 scheme: %v", err)
	}

	k8sClient, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("Failed to create k8s client: %v", err)
	}

	ctx := context.Background()
	job := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pmj-schema-drift",
			Namespace: "default",
		},
		Spec: pmv1alpha1.PodMigrationJobSpec{
			PodRef: corev1.LocalObjectReference{
				Name: "test-workload-pod",
			},
			TargetPodUID: "target-uid-12345",
		},
	}

	if err := k8sClient.Create(ctx, job); err != nil {
		t.Fatalf("Failed to create PodMigrationJob: %v", err)
	}

	// Update status fields
	job.Status.Consumed = true
	job.Status.RestoredPodUID = "uid-123"
	job.Status.RestoredPodName = "pod-xyz"
	job.Status.OriginNodeInstanceType = "n2-standard-4"
	job.Status.OriginNodeKubeletVersion = "v1.37.1-gke.2097000"
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	job.Status.RestoringStartTime = &now
	originPodStart := metav1.NewTime(now.Add(-72 * time.Hour))
	job.Status.OriginPodStartTime = &originPodStart
	trafficStopped := metav1.NewTime(now.Add(-5 * time.Second))
	job.Status.TrafficStoppedTime = &trafficStopped
	readyTime := metav1.NewTime(now.Add(2 * time.Second))
	job.Status.ReplacementReadyTime = &readyTime
	pauseDur := metav1.Duration{Duration: 7 * time.Second}
	job.Status.ApplicationPauseDuration = &pauseDur
	if err := k8sClient.Status().Update(ctx, job); err != nil {
		t.Fatalf("Failed to update PodMigrationJob status: %v", err)
	}

	// Re-fetch the object from the API server and assert status fields
	var fetched pmv1alpha1.PodMigrationJob
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: job.Namespace, Name: job.Name}, &fetched); err != nil {
		t.Fatalf("Failed to fetch PodMigrationJob: %v", err)
	}

	if !fetched.Status.Consumed {
		t.Errorf("Expected fetched.Status.Consumed == true, got false")
	}
	if fetched.Status.RestoredPodUID != "uid-123" {
		t.Errorf("Expected fetched.Status.RestoredPodUID == %q, got %q", "uid-123", fetched.Status.RestoredPodUID)
	}
	if fetched.Status.RestoredPodName != "pod-xyz" {
		t.Errorf("Expected fetched.Status.RestoredPodName == %q, got %q", "pod-xyz", fetched.Status.RestoredPodName)
	}
	// The CRD must carry the source node fields and the origin start time, or
	// the API server drops them.
	if fetched.Status.OriginNodeInstanceType != "n2-standard-4" {
		t.Errorf("Expected fetched.Status.OriginNodeInstanceType == %q, got %q", "n2-standard-4", fetched.Status.OriginNodeInstanceType)
	}
	if fetched.Status.OriginNodeKubeletVersion != "v1.37.1-gke.2097000" {
		t.Errorf("Expected fetched.Status.OriginNodeKubeletVersion == %q, got %q", "v1.37.1-gke.2097000", fetched.Status.OriginNodeKubeletVersion)
	}
	if fetched.Status.OriginPodStartTime == nil || !fetched.Status.OriginPodStartTime.Equal(&originPodStart) {
		t.Errorf("Expected fetched.Status.OriginPodStartTime == %v, got %v", originPodStart, fetched.Status.OriginPodStartTime)
	}
	if fetched.Status.RestoringStartTime == nil || !fetched.Status.RestoringStartTime.Equal(&now) {
		t.Errorf("Expected fetched.Status.RestoringStartTime == %v, got %v", now, fetched.Status.RestoringStartTime)
	}
	if fetched.Status.TrafficStoppedTime == nil || !fetched.Status.TrafficStoppedTime.Equal(&trafficStopped) {
		t.Errorf("Expected fetched.Status.TrafficStoppedTime == %v, got %v", trafficStopped, fetched.Status.TrafficStoppedTime)
	}
	if fetched.Status.ReplacementReadyTime == nil || !fetched.Status.ReplacementReadyTime.Equal(&readyTime) {
		t.Errorf("Expected fetched.Status.ReplacementReadyTime == %v, got %v", readyTime, fetched.Status.ReplacementReadyTime)
	}
	if fetched.Status.ApplicationPauseDuration == nil || fetched.Status.ApplicationPauseDuration.Duration != pauseDur.Duration {
		t.Errorf("Expected fetched.Status.ApplicationPauseDuration == %v, got %v", pauseDur, fetched.Status.ApplicationPauseDuration)
	}
}
