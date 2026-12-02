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
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	admissionv1 "k8s.io/api/admission/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	pmv1alpha1 "github.com/gke-labs/pod-migration/controller/api/v1alpha1"
	"github.com/gke-labs/pod-migration/controller/internal/engine"
	"github.com/gke-labs/pod-migration/controller/internal/util"
)

func TestPodGateInjector(t *testing.T) {
	tests := []struct {
		name            string
		pod             *corev1.Pod
		initObjs        []runtime.Object
		expectedAllowed bool
		expectGate      bool
		expectBypass    bool
	}{
		{
			name: "Pod not opted in",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "test-pod",
				},
			},
			expectedAllowed: true,
			expectGate:      false,
			expectBypass:    false,
		},
		{
			name: "Pod opted in, gate bypassed (no active PMJ)",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "test-pod",
					Labels: map[string]string{
						"pod-migration.gke.io/enabled": "true",
					},
				},
			},
			expectedAllowed: true,
			expectGate:      false,
			expectBypass:    true,
		},
		{
			name: "Pod opted in with pre-existing podsnapshot.gke.io/ps-name (e.g. Kubeflow UI resume), no active PMJ, preserves ps-name",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "test-workspace-pod",
					Labels: map[string]string{
						"pod-migration.gke.io/enabled": "true",
					},
					Annotations: map[string]string{
						"podsnapshot.gke.io/ps-name": "ws-snapshot-123",
					},
				},
			},
			expectedAllowed: true,
			expectGate:      false,
			expectBypass:    false,
		},
		{
			name: "Pod already has gate, bypassed (no active PMJ)",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "test-pod",
					Labels: map[string]string{
						"pod-migration.gke.io/enabled": "true",
					},
				},
				Spec: corev1.PodSpec{
					SchedulingGates: []corev1.PodSchedulingGate{
						{Name: "gke.io/pod-migration-gate"},
					},
				},
			},
			expectedAllowed: true,
			expectGate:      false,
			expectBypass:    true,
		},
		{
			name: "Pod opted in, active PMJ exists, gate injected",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "test-pod",
					Labels: map[string]string{
						"pod-migration.gke.io/enabled": "true",
					},
				},
			},
			initObjs: []runtime.Object{
				&pmv1alpha1.PodMigrationJob{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: "default",
						Name:      util.FormatPMJName("test-pod", "12345678"),
					},
					Spec: pmv1alpha1.PodMigrationJobSpec{
						PodRef: corev1.LocalObjectReference{
							Name: "test-pod",
						},
					},
					Status: pmv1alpha1.PodMigrationJobStatus{
						Phase: pmv1alpha1.PodMigrationJobPhaseSnapshotting,
					},
				},
			},
			expectedAllowed: true,
			expectGate:      true,
			expectBypass:    false,
		},
		{
			name: "Pod opted in, parent workload exists, no active PMJ (scale-up), bypass gate",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "test-pod-12345",
					Labels: map[string]string{
						"pod-migration.gke.io/enabled": "true",
					},
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion: "apps/v1",
							Kind:       "ReplicaSet",
							Name:       "test-rs",
							UID:        "rs-uid",
							Controller: ptr(true),
						},
					},
				},
			},
			initObjs: []runtime.Object{
				&appsv1.ReplicaSet{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: "default",
						Name:      "test-rs",
						UID:       "rs-uid",
						OwnerReferences: []metav1.OwnerReference{
							{
								APIVersion: "apps/v1",
								Kind:       "Deployment",
								Name:       "test-deployment",
								UID:        "deploy-uid",
								Controller: ptr(true),
							},
						},
					},
				},
			},
			expectedAllowed: true,
			expectGate:      false,
			expectBypass:    true,
		},
		{
			name: "Pod opted in, parent workload exists, active PMJ exists, gate injected",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "test-pod-12345",
					Labels: map[string]string{
						"pod-migration.gke.io/enabled": "true",
					},
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion: "apps/v1",
							Kind:       "ReplicaSet",
							Name:       "test-rs",
							UID:        "rs-uid",
							Controller: ptr(true),
						},
					},
				},
			},
			initObjs: []runtime.Object{
				&appsv1.ReplicaSet{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: "default",
						Name:      "test-rs",
						UID:       "rs-uid",
						OwnerReferences: []metav1.OwnerReference{
							{
								APIVersion: "apps/v1",
								Kind:       "Deployment",
								Name:       "test-deployment",
								UID:        "deploy-uid",
								Controller: ptr(true),
							},
						},
					},
				},
				&pmv1alpha1.PodMigrationJob{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: "default",
						Name:      "pmj-test",
						Labels: map[string]string{
							"pod-migration.gke.io/parent-name": "test-deployment",
							"pod-migration.gke.io/parent-kind": "Deployment",
						},
					},
					Status: pmv1alpha1.PodMigrationJobStatus{
						Phase: pmv1alpha1.PodMigrationJobPhaseSnapshotting,
					},
				},
			},
			expectedAllowed: true,
			expectGate:      true,
			expectBypass:    false,
		},
		{
			name: "Deployment rolling update: pod for new revision (v2) does not inject gate or attach to v1 PMJ (bypass gate)",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "test-deploy-v2-99999",
					Labels: map[string]string{
						"pod-migration.gke.io/enabled":         "true",
						appsv1.DefaultDeploymentUniqueLabelKey: "hash-v2",
					},
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion: "apps/v1",
							Kind:       "ReplicaSet",
							Name:       "test-rs-v2",
							UID:        "rs-v2-uid",
							Controller: ptr(true),
						},
					},
				},
			},
			initObjs: []runtime.Object{
				&appsv1.ReplicaSet{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: "default",
						Name:      "test-rs-v2",
						UID:       "rs-v2-uid",
						OwnerReferences: []metav1.OwnerReference{
							{
								APIVersion: "apps/v1",
								Kind:       "Deployment",
								Name:       "test-deployment",
								UID:        "deploy-uid",
								Controller: ptr(true),
							},
						},
					},
				},
				&pmv1alpha1.PodMigrationJob{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: "default",
						Name:      "pmj-test-v1",
						Labels: map[string]string{
							"pod-migration.gke.io/parent-name":       "test-deployment",
							"pod-migration.gke.io/parent-kind":       "Deployment",
							"pod-migration.gke.io/pod-template-hash": "hash-v1",
						},
					},
					Status: pmv1alpha1.PodMigrationJobStatus{
						Phase: pmv1alpha1.PodMigrationJobPhaseSnapshotting,
					},
				},
			},
			expectedAllowed: true,
			expectGate:      false,
			expectBypass:    true,
		},
		{
			name: "Deployment rolling update: pod for old revision (v1) matches v1 PMJ and injects gate",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "test-deploy-v1-88888",
					Labels: map[string]string{
						"pod-migration.gke.io/enabled":         "true",
						appsv1.DefaultDeploymentUniqueLabelKey: "hash-v1",
					},
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion: "apps/v1",
							Kind:       "ReplicaSet",
							Name:       "test-rs-v1",
							UID:        "rs-v1-uid",
							Controller: ptr(true),
						},
					},
				},
			},
			initObjs: []runtime.Object{
				&appsv1.ReplicaSet{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: "default",
						Name:      "test-rs-v1",
						UID:       "rs-v1-uid",
						OwnerReferences: []metav1.OwnerReference{
							{
								APIVersion: "apps/v1",
								Kind:       "Deployment",
								Name:       "test-deployment",
								UID:        "deploy-uid",
								Controller: ptr(true),
							},
						},
					},
				},
				&pmv1alpha1.PodMigrationJob{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: "default",
						Name:      "pmj-test-v1",
						Labels: map[string]string{
							"pod-migration.gke.io/parent-name":       "test-deployment",
							"pod-migration.gke.io/parent-kind":       "Deployment",
							"pod-migration.gke.io/pod-template-hash": "hash-v1",
						},
					},
					Status: pmv1alpha1.PodMigrationJobStatus{
						Phase: pmv1alpha1.PodMigrationJobPhaseSnapshotting,
					},
				},
			},
			expectedAllowed: true,
			expectGate:      true,
			expectBypass:    false,
		},
		{
			name: "Deployment rolling update: pod for new revision (v2) matches v2 PMJ when both v1 and v2 have PMJs",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "test-deploy-v2-77777",
					Labels: map[string]string{
						"pod-migration.gke.io/enabled":         "true",
						appsv1.DefaultDeploymentUniqueLabelKey: "hash-v2",
					},
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion: "apps/v1",
							Kind:       "ReplicaSet",
							Name:       "test-rs-v2",
							UID:        "rs-v2-uid",
							Controller: ptr(true),
						},
					},
				},
			},
			initObjs: []runtime.Object{
				&appsv1.ReplicaSet{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: "default",
						Name:      "test-rs-v2",
						UID:       "rs-v2-uid",
						OwnerReferences: []metav1.OwnerReference{
							{
								APIVersion: "apps/v1",
								Kind:       "Deployment",
								Name:       "test-deployment",
								UID:        "deploy-uid",
								Controller: ptr(true),
							},
						},
					},
				},
				&pmv1alpha1.PodMigrationJob{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: "default",
						Name:      "pmj-test-v1",
						Labels: map[string]string{
							"pod-migration.gke.io/parent-name":       "test-deployment",
							"pod-migration.gke.io/parent-kind":       "Deployment",
							"pod-migration.gke.io/pod-template-hash": "hash-v1",
						},
					},
					Status: pmv1alpha1.PodMigrationJobStatus{
						Phase: pmv1alpha1.PodMigrationJobPhaseSnapshotting,
					},
				},
				&pmv1alpha1.PodMigrationJob{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: "default",
						Name:      "pmj-test-v2",
						Labels: map[string]string{
							"pod-migration.gke.io/parent-name":       "test-deployment",
							"pod-migration.gke.io/parent-kind":       "Deployment",
							"pod-migration.gke.io/pod-template-hash": "hash-v2",
						},
					},
					Status: pmv1alpha1.PodMigrationJobStatus{
						Phase: pmv1alpha1.PodMigrationJobPhaseSnapshotting,
					},
				},
			},
			expectedAllowed: true,
			expectGate:      true,
			expectBypass:    false,
		},
		{
			name: "Indexed Job pod index 0 matches PMJ for index 0 (gate injected)",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "test-job-0-abc",
					Labels: map[string]string{
						"pod-migration.gke.io/enabled":             "true",
						"batch.kubernetes.io/job-completion-index": "0",
					},
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion: "batch/v1",
							Kind:       "Job",
							Name:       "test-indexed-job",
							UID:        "job-uid-1",
							Controller: ptr(true),
						},
					},
				},
			},
			initObjs: []runtime.Object{
				&batchv1.Job{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: "default",
						Name:      "test-indexed-job",
						UID:       "job-uid-1",
					},
				},
				&pmv1alpha1.PodMigrationJob{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: "default",
						Name:      "pmj-job-0",
						Labels: map[string]string{
							"pod-migration.gke.io/parent-name":         "test-indexed-job",
							"pod-migration.gke.io/parent-kind":         "Job",
							"batch.kubernetes.io/job-completion-index": "0",
						},
					},
					Status: pmv1alpha1.PodMigrationJobStatus{
						Phase: pmv1alpha1.PodMigrationJobPhaseSnapshotting,
					},
				},
			},
			expectedAllowed: true,
			expectGate:      true,
			expectBypass:    false,
		},
		{
			name: "Indexed Job pod index 2 with only index 0 PMJ bypasses gate (scale-up pod)",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "test-job-2-xyz",
					Labels: map[string]string{
						"pod-migration.gke.io/enabled":             "true",
						"batch.kubernetes.io/job-completion-index": "2",
					},
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion: "batch/v1",
							Kind:       "Job",
							Name:       "test-indexed-job",
							UID:        "job-uid-1",
							Controller: ptr(true),
						},
					},
				},
			},
			initObjs: []runtime.Object{
				&batchv1.Job{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: "default",
						Name:      "test-indexed-job",
						UID:       "job-uid-1",
					},
				},
				&pmv1alpha1.PodMigrationJob{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: "default",
						Name:      "pmj-job-0",
						Labels: map[string]string{
							"pod-migration.gke.io/parent-name":         "test-indexed-job",
							"pod-migration.gke.io/parent-kind":         "Job",
							"batch.kubernetes.io/job-completion-index": "0",
						},
					},
					Status: pmv1alpha1.PodMigrationJobStatus{
						Phase: pmv1alpha1.PodMigrationJobPhaseSnapshotting,
					},
				},
			},
			expectedAllowed: true,
			expectGate:      false,
			expectBypass:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			_ = corev1.AddToScheme(scheme)
			_ = appsv1.AddToScheme(scheme)
			_ = batchv1.AddToScheme(scheme)
			_ = pmv1alpha1.AddToScheme(scheme)
			dec := admission.NewDecoder(scheme)

			cl := fake.NewClientBuilder().
				WithScheme(scheme).
				WithIndex(&pmv1alpha1.PodMigrationJob{}, util.PMJParentKeyIndexKey, util.PMJParentKeyIndexValue).
				WithIndex(&corev1.Pod{}, util.PodAssignedPMJIndexKey, util.PodAssignedPMJIndexValue).
				WithRuntimeObjects(tt.initObjs...).
				Build()

			emptyReader := fake.NewClientBuilder().WithScheme(scheme).Build()

			handler := &PodGateInjector{
				Client:    cl,
				APIReader: emptyReader,
				decoder:   dec,
			}

			rawPod, err := json.Marshal(tt.pod)
			if err != nil {
				t.Fatalf("Failed to marshal pod: %v", err)
			}

			req := admission.Request{}
			req.Namespace = tt.pod.Namespace
			req.Name = tt.pod.Name
			req.Object = runtime.RawExtension{Raw: rawPod}

			resp := handler.Handle(context.Background(), req)

			if tt.expectedAllowed != resp.Allowed {
				t.Errorf("Expected allowed %t, got %t", tt.expectedAllowed, resp.Allowed)
			}

			gateAdded := false
			bypassAnnotated := false

			for _, patch := range resp.Patches {
				if patch.Operation == "add" && (patch.Path == "/spec/schedulingGates" || patch.Path == "/spec/schedulingGates/-") {
					gateAdded = true
				}
				if patch.Path == "/metadata/annotations" {
					if valMap, ok := patch.Value.(map[string]interface{}); ok {
						if psName, ok := valMap["podsnapshot.gke.io/ps-name"]; ok && psName == "" {
							bypassAnnotated = true
						}
					}
				}
				if patch.Path == "/metadata/annotations/podsnapshot.gke.io~1ps-name" {
					if valStr, ok := patch.Value.(string); ok && valStr == "" {
						bypassAnnotated = true
					}
				}
			}

			if tt.expectGate != gateAdded {
				t.Errorf("Expected gateAdded %t, got %t (patches: %+v)", tt.expectGate, gateAdded, resp.Patches)
			}

			if tt.expectBypass != bypassAnnotated {
				t.Errorf("Expected bypassAnnotated %t, got %t (patches: %+v)", tt.expectBypass, bypassAnnotated, resp.Patches)
			}
		})
	}
}

func TestPodGateInjector_APIReaderFallback(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	namespace := "default"
	podName := "test-pod"

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      podName,
			Labels: map[string]string{
				"pod-migration.gke.io/enabled": "true",
			},
		},
	}

	pmj := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      "pmj-test-pod-uid1234",
		},
		Spec: pmv1alpha1.PodMigrationJobSpec{
			PodRef:       corev1.LocalObjectReference{Name: podName},
			TargetPodUID: "uid1234",
		},
		Status: pmv1alpha1.PodMigrationJobStatus{
			Phase: pmv1alpha1.PodMigrationJobPhaseEvicting,
		},
	}

	rawPod, err := json.Marshal(pod)
	if err != nil {
		t.Fatalf("Failed to marshal pod: %v", err)
	}

	req := admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Name:      podName,
			Namespace: namespace,
			Object: runtime.RawExtension{
				Raw: rawPod,
			},
		},
	}

	t.Run("Cache miss with live hit injects scheduling gate and assigned PMJ", func(t *testing.T) {
		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithIndex(&pmv1alpha1.PodMigrationJob{}, util.PMJParentKeyIndexKey, util.PMJParentKeyIndexValue).
			WithIndex(&corev1.Pod{}, util.PodAssignedPMJIndexKey, util.PodAssignedPMJIndexValue).
			Build()
		fakeAPIReader := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pmj).Build()

		handler := &PodGateInjector{
			Client:    fakeClient,
			APIReader: fakeAPIReader,
		}
		_ = handler.InjectDecoder(admission.NewDecoder(scheme))

		resp := handler.Handle(context.Background(), req)
		if !resp.Allowed {
			t.Fatalf("Expected allowed with patches, got denied: %v", resp.Result)
		}

		gateAdded := false
		pmjAssigned := false
		for _, patch := range resp.Patches {
			if patch.Operation == "add" && (patch.Path == "/spec/schedulingGates" || patch.Path == "/spec/schedulingGates/-") {
				gateAdded = true
			}
			if patch.Path == "/metadata/annotations" {
				if valMap, ok := patch.Value.(map[string]interface{}); ok {
					if assigned, ok := valMap[util.AnnotationAssignedPMJ]; ok && assigned == pmj.Name {
						pmjAssigned = true
					}
				}
			}
			if patch.Path == "/metadata/annotations/pod-migration.gke.io~1assigned-pmj" {
				if valStr, ok := patch.Value.(string); ok && valStr == pmj.Name {
					pmjAssigned = true
				}
			}
		}

		if !gateAdded {
			t.Errorf("Expected scheduling gate to be injected via live APIReader hit, got patches: %+v", resp.Patches)
		}
		if !pmjAssigned {
			t.Errorf("Expected assigned-pmj annotation to be stamped via live APIReader hit, got patches: %+v", resp.Patches)
		}
	})

	t.Run("Cache miss with live miss bypasses gate with cold-start bypass", func(t *testing.T) {
		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithIndex(&pmv1alpha1.PodMigrationJob{}, util.PMJParentKeyIndexKey, util.PMJParentKeyIndexValue).
			WithIndex(&corev1.Pod{}, util.PodAssignedPMJIndexKey, util.PodAssignedPMJIndexValue).
			Build()
		fakeAPIReader := fake.NewClientBuilder().WithScheme(scheme).Build()

		handler := &PodGateInjector{
			Client:    fakeClient,
			APIReader: fakeAPIReader,
		}
		_ = handler.InjectDecoder(admission.NewDecoder(scheme))

		resp := handler.Handle(context.Background(), req)
		if !resp.Allowed {
			t.Fatalf("Expected allowed with bypass patches, got denied: %v", resp.Result)
		}

		bypassAnnotated := false
		gateAdded := false
		for _, patch := range resp.Patches {
			if patch.Operation == "add" && (patch.Path == "/spec/schedulingGates" || patch.Path == "/spec/schedulingGates/-") {
				gateAdded = true
			}
			if patch.Path == "/metadata/annotations" {
				if valMap, ok := patch.Value.(map[string]interface{}); ok {
					if psName, ok := valMap["podsnapshot.gke.io/ps-name"]; ok && psName == "" {
						bypassAnnotated = true
					}
				}
			}
			if patch.Path == "/metadata/annotations/podsnapshot.gke.io~1ps-name" {
				if valStr, ok := patch.Value.(string); ok && valStr == "" {
					bypassAnnotated = true
				}
			}
		}

		if gateAdded {
			t.Errorf("Expected gate NOT to be added on scale-up pod, got patches: %+v", resp.Patches)
		}
		if !bypassAnnotated {
			t.Errorf("Expected ps-name: \"\" bypass annotation on scale-up pod, got patches: %+v", resp.Patches)
		}
	})

	t.Run("Live read error returns 500 error", func(t *testing.T) {
		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithIndex(&pmv1alpha1.PodMigrationJob{}, util.PMJParentKeyIndexKey, util.PMJParentKeyIndexValue).
			WithIndex(&corev1.Pod{}, util.PodAssignedPMJIndexKey, util.PodAssignedPMJIndexValue).
			Build()
		errClient := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
			List: func(ctx context.Context, client client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				return fmt.Errorf("simulated live apiserver list error")
			},
		}).Build()

		handler := &PodGateInjector{
			Client:    fakeClient,
			APIReader: errClient,
		}
		_ = handler.InjectDecoder(admission.NewDecoder(scheme))

		resp := handler.Handle(context.Background(), req)
		if resp.Allowed {
			t.Fatalf("Expected admission error on live read failure, got allowed")
		}
		if resp.Result == nil || resp.Result.Code != http.StatusInternalServerError {
			t.Fatalf("Expected status code 500, got: %+v", resp.Result)
		}
	})

	t.Run("Cached parent missing but live parent resolved via APIReader injects scheduling gate", func(t *testing.T) {
		rs := &appsv1.ReplicaSet{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: "default",
				Name:      "test-deploy-rs-v1",
				UID:       "rs-v1-uid",
				OwnerReferences: []metav1.OwnerReference{
					{
						APIVersion: "apps/v1",
						Kind:       "Deployment",
						Name:       "test-deploy",
						UID:        "deploy-uid",
						Controller: ptr(true),
					},
				},
			},
		}

		deployPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: "default",
				Name:      "test-deploy-replacement-xyz",
				Labels: map[string]string{
					"pod-migration.gke.io/enabled": "true",
					"pod-template-hash":            "hash-v1",
				},
				OwnerReferences: []metav1.OwnerReference{
					{
						APIVersion: "apps/v1",
						Kind:       "ReplicaSet",
						Name:       "test-deploy-rs-v1",
						UID:        "rs-v1-uid",
						Controller: ptr(true),
					},
				},
			},
		}

		deployPMJ := &pmv1alpha1.PodMigrationJob{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: "default",
				Name:      "pmj-test-deploy-orig-1234",
				Labels: map[string]string{
					util.LabelParentName:      "test-deploy",
					util.LabelParentKind:      "Deployment",
					util.LabelParentUID:       "deploy-uid",
					util.LabelPodTemplateHash: "hash-v1",
				},
			},
			Spec: pmv1alpha1.PodMigrationJobSpec{
				TargetPodUID: "orig-uid-1234",
			},
			Status: pmv1alpha1.PodMigrationJobStatus{
				Phase: pmv1alpha1.PodMigrationJobPhaseSnapshotting,
			},
		}

		// Cache is empty (lagging), live APIReader has the ReplicaSet and PMJ
		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithIndex(&pmv1alpha1.PodMigrationJob{}, util.PMJParentKeyIndexKey, util.PMJParentKeyIndexValue).
			WithIndex(&corev1.Pod{}, util.PodAssignedPMJIndexKey, util.PodAssignedPMJIndexValue).
			Build()
		fakeAPIReader := fake.NewClientBuilder().WithScheme(scheme).WithObjects(rs, deployPMJ).Build()

		handler := &PodGateInjector{
			Client:    fakeClient,
			APIReader: fakeAPIReader,
		}
		_ = handler.InjectDecoder(admission.NewDecoder(scheme))

		rawDeployPod, _ := json.Marshal(deployPod)
		deployReq := admission.Request{}
		deployReq.Namespace = deployPod.Namespace
		deployReq.Name = deployPod.Name
		deployReq.Object = runtime.RawExtension{Raw: rawDeployPod}

		resp := handler.Handle(context.Background(), deployReq)
		if !resp.Allowed {
			t.Fatalf("Expected allowed, got denied: %v", resp.Result)
		}

		gateAdded := false
		pmjAssigned := false
		for _, patch := range resp.Patches {
			if patch.Operation == "add" && (patch.Path == "/spec/schedulingGates" || patch.Path == "/spec/schedulingGates/-") {
				gateAdded = true
			}
			if patch.Path == "/metadata/annotations" {
				if valMap, ok := patch.Value.(map[string]interface{}); ok {
					if val, ok := valMap["pod-migration.gke.io/assigned-pmj"]; ok && val == deployPMJ.Name {
						pmjAssigned = true
					}
				}
			}
			if patch.Path == "/metadata/annotations/pod-migration.gke.io~1assigned-pmj" {
				if valStr, ok := patch.Value.(string); ok && valStr == deployPMJ.Name {
					pmjAssigned = true
				}
			}
		}

		if !gateAdded {
			t.Errorf("Expected scheduling gate to be added via live parent resolution, got patches: %+v", resp.Patches)
		}
		if !pmjAssigned {
			t.Errorf("Expected assigned-pmj annotation to be stamped via live parent resolution, got patches: %+v", resp.Patches)
		}
	})

	t.Run("Live parent resolution error returns 500 error", func(t *testing.T) {
		deployPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: "default",
				Name:      "test-deploy-replacement-xyz",
				Labels: map[string]string{
					"pod-migration.gke.io/enabled": "true",
					"pod-template-hash":            "hash-v1",
				},
				OwnerReferences: []metav1.OwnerReference{
					{
						APIVersion: "apps/v1",
						Kind:       "ReplicaSet",
						Name:       "test-deploy-rs-v1",
						UID:        "rs-v1-uid",
						Controller: ptr(true),
					},
				},
			},
		}

		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithIndex(&pmv1alpha1.PodMigrationJob{}, util.PMJParentKeyIndexKey, util.PMJParentKeyIndexValue).
			WithIndex(&corev1.Pod{}, util.PodAssignedPMJIndexKey, util.PodAssignedPMJIndexValue).
			Build()
		errAPIReader := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, client client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*appsv1.ReplicaSet); ok {
					return fmt.Errorf("simulated live apiserver error resolving ReplicaSet")
				}
				return nil
			},
		}).Build()

		handler := &PodGateInjector{
			Client:    fakeClient,
			APIReader: errAPIReader,
		}
		_ = handler.InjectDecoder(admission.NewDecoder(scheme))

		rawDeployPod, _ := json.Marshal(deployPod)
		deployReq := admission.Request{}
		deployReq.Namespace = deployPod.Namespace
		deployReq.Name = deployPod.Name
		deployReq.Object = runtime.RawExtension{Raw: rawDeployPod}

		resp := handler.Handle(context.Background(), deployReq)
		if resp.Allowed {
			t.Fatalf("Expected admission error on live parent resolution failure, got allowed")
		}
		if resp.Result == nil || resp.Result.Code != http.StatusInternalServerError {
			t.Fatalf("Expected status code 500, got: %+v", resp.Result)
		}
	})
}

func TestReplacementWebhook_ColdStartBypassPreservesGKEBypassOnRouteChange(t *testing.T) {
	// Verifies that scale-up or unassigned replacement pod cold-start bypass stamps
	// podsnapshot.gke.io/ps-name: "" to prevent stale GKE snapshot restoration even
	// when a route change is in effect.
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "default",
			Name:      "scale-up-pod",
			Labels: map[string]string{
				"pod-migration.gke.io/enabled": "true",
			},
			Annotations: map[string]string{
				util.AnnotationAssignedPMJ: "",
			},
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithIndex(&pmv1alpha1.PodMigrationJob{}, util.PMJParentKeyIndexKey, util.PMJParentKeyIndexValue).
		WithIndex(&corev1.Pod{}, util.PodAssignedPMJIndexKey, util.PodAssignedPMJIndexValue).
		Build()

	handler := &PodGateInjector{
		Client: fakeClient,
	}
	_ = handler.InjectDecoder(admission.NewDecoder(scheme))

	rawPod, _ := json.Marshal(pod)
	req := admission.Request{}
	req.Namespace = pod.Namespace
	req.Name = pod.Name
	req.Object = runtime.RawExtension{Raw: rawPod}

	resp := handler.Handle(context.Background(), req)
	if !resp.Allowed {
		t.Fatalf("Expected allowed, got denied: %+v", resp.Result)
	}

	hasBypass := false
	for _, patch := range resp.Patches {
		if patch.Path == "/metadata/annotations/podsnapshot.gke.io~1ps-name" && patch.Value == "" {
			hasBypass = true
			break
		}
	}
	if !hasBypass {
		t.Errorf("Expected cold start bypass patch for podsnapshot.gke.io/ps-name, got patches: %+v", resp.Patches)
	}
}

func TestReplacementWebhook_RayHead_GatedAndAssigned(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	namespace := "default"
	clusterName := "sample-ray"
	clusterKind := "RayCluster"
	clusterUID := "ray-uid-111"
	isController := true

	pmj := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pmj-sample-ray-head-origin",
			Namespace: namespace,
			Labels: map[string]string{
				util.LabelParentName: clusterName,
				util.LabelParentKind: clusterKind,
				util.LabelParentUID:  clusterUID,
			},
			Annotations: map[string]string{
				util.AnnotationReplicaIdentityKey: "ray.io/group=headgroup,ray.io/node-type=head",
			},
		},
		Spec: pmv1alpha1.PodMigrationJobSpec{
			PodRef:       corev1.LocalObjectReference{Name: "sample-ray-head-origin"},
			TargetPodUID: "origin-head-uid",
		},
		Status: pmv1alpha1.PodMigrationJobStatus{
			Phase: pmv1alpha1.PodMigrationJobPhaseRestoring,
		},
	}

	replacementPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:    namespace,
			GenerateName: "sample-ray-head-",
			Labels: map[string]string{
				"pod-migration.gke.io/enabled": "true",
				"ray.io/group":                 "headgroup",
				"ray.io/node-type":             "head",
			},
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: "ray.io/v1",
					Kind:       clusterKind,
					Name:       clusterName,
					UID:        types.UID(clusterUID),
					Controller: &isController,
				},
			},
		},
	}

	rayCluster := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "ray.io/v1",
			"kind":       clusterKind,
			"metadata": map[string]interface{}{
				"name":      clusterName,
				"namespace": namespace,
				"uid":       clusterUID,
			},
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithIndex(&pmv1alpha1.PodMigrationJob{}, util.PMJParentKeyIndexKey, util.PMJParentKeyIndexValue).
		WithIndex(&corev1.Pod{}, util.PodAssignedPMJIndexKey, util.PodAssignedPMJIndexValue).
		WithObjects(pmj, rayCluster).
		Build()

	handler := &PodGateInjector{
		Client: fakeClient,
	}
	_ = handler.InjectDecoder(admission.NewDecoder(scheme))

	rawPod, _ := json.Marshal(replacementPod)
	req := admission.Request{}
	req.Namespace = namespace
	req.Object = runtime.RawExtension{Raw: rawPod}

	resp := handler.Handle(context.Background(), req)
	if !resp.Allowed {
		t.Fatalf("Expected allowed, got denied: %+v", resp.Result)
	}

	hasGate := false
	hasAssignedPMJ := false
	for _, patch := range resp.Patches {
		if patch.Operation == "add" && (patch.Path == "/spec/schedulingGates" || patch.Path == "/spec/schedulingGates/-") {
			hasGate = true
		}
		if patch.Path == "/metadata/annotations" {
			if valMap, ok := patch.Value.(map[string]interface{}); ok {
				if val, ok := valMap[util.AnnotationAssignedPMJ]; ok && val == pmj.Name {
					hasAssignedPMJ = true
				}
			}
		}
		if patch.Path == "/metadata/annotations/pod-migration.gke.io~1assigned-pmj" && patch.Value == pmj.Name {
			hasAssignedPMJ = true
		}
	}

	if !hasGate {
		t.Errorf("Expected scheduling gate injected for Ray head replacement pod, got patches: %+v", resp.Patches)
	}
	if !hasAssignedPMJ {
		t.Errorf("Expected assigned-pmj annotation %q on Ray head replacement pod, got patches: %+v", pmj.Name, resp.Patches)
	}
}

func TestReplacementWebhook_RayWorker_AmbiguousSibling_BypassedColdStart(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	namespace := "default"
	clusterName := "sample-ray"
	clusterKind := "RayCluster"
	clusterUID := "ray-uid-111"
	isController := true

	pmj := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pmj-sample-ray-worker-1",
			Namespace: namespace,
			Labels: map[string]string{
				util.LabelParentName: clusterName,
				util.LabelParentKind: clusterKind,
				util.LabelParentUID:  clusterUID,
			},
			Annotations: map[string]string{
				util.AnnotationReplicaIdentityKey: "ray.io/group=workergroup,ray.io/node-type=worker",
			},
		},
		Spec: pmv1alpha1.PodMigrationJobSpec{
			PodRef:       corev1.LocalObjectReference{Name: "sample-ray-worker-1"},
			TargetPodUID: "worker-1-uid",
		},
		Status: pmv1alpha1.PodMigrationJobStatus{
			Phase: pmv1alpha1.PodMigrationJobPhaseRestoring,
		},
	}

	// Sibling worker-2 is running
	siblingWorker2 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      "sample-ray-worker-2",
			UID:       "worker-2-uid",
			Labels: map[string]string{
				"pod-migration.gke.io/enabled": "true",
				"ray.io/group":                 "workergroup",
				"ray.io/node-type":             "worker",
			},
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: "ray.io/v1",
					Kind:       clusterKind,
					Name:       clusterName,
					UID:        types.UID(clusterUID),
					Controller: &isController,
				},
			},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
		},
	}

	replacementWorker := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:    namespace,
			GenerateName: "sample-ray-worker-",
			Labels: map[string]string{
				"pod-migration.gke.io/enabled": "true",
				"ray.io/group":                 "workergroup",
				"ray.io/node-type":             "worker",
			},
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: "ray.io/v1",
					Kind:       clusterKind,
					Name:       clusterName,
					UID:        types.UID(clusterUID),
					Controller: &isController,
				},
			},
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithIndex(&pmv1alpha1.PodMigrationJob{}, util.PMJParentKeyIndexKey, util.PMJParentKeyIndexValue).
		WithIndex(&corev1.Pod{}, util.PodAssignedPMJIndexKey, util.PodAssignedPMJIndexValue).
		WithObjects(pmj, siblingWorker2).
		Build()

	handler := &PodGateInjector{
		Client: fakeClient,
	}
	_ = handler.InjectDecoder(admission.NewDecoder(scheme))

	rawPod, _ := json.Marshal(replacementWorker)
	req := admission.Request{}
	req.Namespace = namespace
	req.Object = runtime.RawExtension{Raw: rawPod}

	resp := handler.Handle(context.Background(), req)
	if !resp.Allowed {
		t.Fatalf("Expected allowed, got denied: %+v", resp.Result)
	}

	hasBypass := false
	hasGate := false
	for _, patch := range resp.Patches {
		if patch.Path == "/metadata/annotations" {
			if valMap, ok := patch.Value.(map[string]interface{}); ok {
				if val, ok := valMap["podsnapshot.gke.io/ps-name"]; ok && val == "" {
					hasBypass = true
				}
			}
		}
		if patch.Path == "/metadata/annotations/podsnapshot.gke.io~1ps-name" && patch.Value == "" {
			hasBypass = true
		}
		if patch.Operation == "add" && (patch.Path == "/spec/schedulingGates" || patch.Path == "/spec/schedulingGates/-") {
			hasGate = true
		}
	}

	if hasGate {
		t.Errorf("Expected ambiguous worker replacement NOT to be gated, but gate was injected")
	}
	if !hasBypass {
		t.Errorf("Expected cold-start bypass (ps-name='') for ambiguous worker replacement, got patches: %+v", resp.Patches)
	}
}

func TestPodGateInjector_AlreadyGatedReinvocationScrubbing(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	namespace := "default"
	podName := "replacement-pod"
	pmjName := util.FormatPMJName(podName, "12345678")

	pmj := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      pmjName,
			UID:       types.UID("pmj-uid-1234"),
		},
		Spec: pmv1alpha1.PodMigrationJobSpec{
			PodRef: corev1.LocalObjectReference{Name: podName},
		},
		Status: pmv1alpha1.PodMigrationJobStatus{
			Phase: pmv1alpha1.PodMigrationJobPhaseSnapshotting,
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithIndex(&pmv1alpha1.PodMigrationJob{}, util.PMJParentKeyIndexKey, util.PMJParentKeyIndexValue).
		WithIndex(&corev1.Pod{}, util.PodAssignedPMJIndexKey, util.PodAssignedPMJIndexValue).
		WithObjects(pmj).
		Build()

	handler := &PodGateInjector{
		Client: fakeClient,
	}
	_ = handler.InjectDecoder(admission.NewDecoder(scheme))

	// Case 1: An already-gated pod with matching assigned-pmj, carrying injected CRIU marker
	// AND spoofed restore annotations (GKE ps-name, CRIU restore outcome/reason).
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      podName,
			Labels: map[string]string{
				"pod-migration.gke.io/enabled": "true",
			},
			Annotations: map[string]string{
				util.AnnotationAssignedPMJ:         pmjName,
				engine.CRIUInjectedAnnotation:      "true",
				engine.CRIURestoreStatusAnnotation: "restored",
				engine.CRIURestoreReasonAnnotation: "pre-supplied",
				"podsnapshot.gke.io/ps-name":       "spoofed-snap",
			},
		},
		Spec: corev1.PodSpec{
			SchedulingGates: []corev1.PodSchedulingGate{
				{Name: "gke.io/pod-migration-gate"},
			},
			Containers: []corev1.Container{
				{
					Name:  "app",
					Image: "pause",
				},
			},
		},
	}

	rawPod, _ := json.Marshal(pod)
	req := admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: namespace,
			Object:    runtime.RawExtension{Raw: rawPod},
		},
	}

	resp := handler.Handle(context.Background(), req)
	if !resp.Allowed {
		t.Fatalf("Expected allowed, got denied: %+v", resp.Result)
	}

	// Because spoofed annotations were scrubbed, response must contain patches rather than unmutated Allowed.
	if len(resp.Patches) == 0 {
		t.Fatalf("Expected patches removing spoofed annotations, got empty patches")
	}

	patchedPod := applyReadinessAdmissionPatches(t, rawPod, resp)
	if _, ok := patchedPod.Annotations["podsnapshot.gke.io/ps-name"]; ok {
		t.Errorf("podsnapshot.gke.io/ps-name survived scrubbing on reinvocation")
	}
	if _, ok := patchedPod.Annotations[engine.CRIURestoreStatusAnnotation]; ok {
		t.Errorf("%s survived scrubbing on reinvocation", engine.CRIURestoreStatusAnnotation)
	}
	if _, ok := patchedPod.Annotations[engine.CRIURestoreReasonAnnotation]; ok {
		t.Errorf("%s survived scrubbing on reinvocation", engine.CRIURestoreReasonAnnotation)
	}
	if val, ok := patchedPod.Annotations[engine.CRIUInjectedAnnotation]; !ok || val != "true" {
		t.Errorf("%s was scrubbed: got %v, want 'true'", engine.CRIUInjectedAnnotation, val)
	}

	// Case 2: Clean already-gated pod with matching assigned-pmj and CRIU injected marker,
	// with NO spoofed annotations. Must return pure Allowed (0 patches, no-op).
	cleanPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      podName,
			Labels: map[string]string{
				"pod-migration.gke.io/enabled": "true",
			},
			Annotations: map[string]string{
				util.AnnotationAssignedPMJ:    pmjName,
				engine.CRIUInjectedAnnotation: "true",
			},
		},
		Spec: corev1.PodSpec{
			SchedulingGates: []corev1.PodSchedulingGate{
				{Name: "gke.io/pod-migration-gate"},
			},
			Containers: []corev1.Container{
				{
					Name:  "app",
					Image: "pause",
				},
			},
		},
	}

	rawCleanPod, _ := json.Marshal(cleanPod)
	cleanReq := admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: namespace,
			Object:    runtime.RawExtension{Raw: rawCleanPod},
		},
	}

	cleanResp := handler.Handle(context.Background(), cleanReq)
	if !cleanResp.Allowed {
		t.Fatalf("Expected clean pod allowed, got: %+v", cleanResp.Result)
	}
	if len(cleanResp.Patches) != 0 {
		t.Errorf("Expected 0 patches on clean already-gated reinvocation, got %d patches: %+v", len(cleanResp.Patches), cleanResp.Patches)
	}
}

func TestPodGateInjector_OperatorOwned_OwnerForbiddenOrNoMatch_ScrubsAndBypassesColdStart(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	namespace := "default"
	podName := "custom-op-pod"
	gvisorClass := "gvisor"
	isController := true

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      podName,
			Labels: map[string]string{
				"pod-migration.gke.io/enabled": "true",
			},
			Annotations: map[string]string{
				util.AnnotationAssignedPMJ:    "stale-pmj",
				engine.CRIUInjectedAnnotation: "true",
			},
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: "custom.io/v1",
					Kind:       "CustomCR",
					Name:       "sample-custom",
					UID:        "custom-uid-123",
					Controller: &isController,
				},
			},
		},
		Spec: corev1.PodSpec{
			RuntimeClassName: &gvisorClass,
		},
	}

	rawPod, err := json.Marshal(pod)
	if err != nil {
		t.Fatalf("Failed to marshal pod: %v", err)
	}

	req := admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Name:      podName,
			Namespace: namespace,
			Object: runtime.RawExtension{
				Raw: rawPod,
			},
		},
	}

	baseClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod).Build()
	cl := interceptor.NewClient(baseClient, interceptor.Funcs{
		Get: func(ctx context.Context, client client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if key.Name == "sample-custom" {
				return apierrors.NewForbidden(schema.GroupResource{Group: "custom.io", Resource: "customcrs"}, key.Name, nil)
			}
			return client.Get(ctx, key, obj, opts...)
		},
	})

	handler := &PodGateInjector{
		Client:    cl,
		APIReader: cl,
	}
	_ = handler.InjectDecoder(admission.NewDecoder(scheme))

	resp := handler.Handle(context.Background(), req)
	if !resp.Allowed {
		t.Fatalf("Expected allowed, got denied: %v", resp.Result)
	}

	// Gate must NOT be added
	for _, patch := range resp.Patches {
		if patch.Path == "/spec/schedulingGates" || patch.Path == "/spec/schedulingGates/-" {
			t.Fatalf("Expected NO scheduling gate injected for unreadable owner, but got patch: %+v", patch)
		}
	}

	// Must have patches scrubbing stale annotations and stamping ps-name: ""
	if len(resp.Patches) == 0 {
		t.Fatalf("Expected patches scrubbing stale annotations and stamping cold start bypass, got 0 patches")
	}

	hasColdStartBypass := false
	scrubbedAssignedPMJ := false
	for _, patch := range resp.Patches {
		if patch.Path == "/metadata/annotations" {
			if valMap, ok := patch.Value.(map[string]interface{}); ok {
				if val, exists := valMap["podsnapshot.gke.io/ps-name"]; exists && val == "" {
					hasColdStartBypass = true
				}
				if _, exists := valMap[util.AnnotationAssignedPMJ]; !exists {
					scrubbedAssignedPMJ = true
				}
			}
		} else if patch.Path == "/metadata/annotations/podsnapshot.gke.io~1ps-name" && patch.Value == "" {
			hasColdStartBypass = true
		} else if patch.Operation == "remove" && patch.Path == "/metadata/annotations/pod-migration.gke.io~1assigned-pmj" {
			scrubbedAssignedPMJ = true
		}
	}

	if !hasColdStartBypass {
		t.Errorf("Expected cold start bypass annotation podsnapshot.gke.io/ps-name: \"\" in patches, got %+v", resp.Patches)
	}
	if !scrubbedAssignedPMJ {
		t.Errorf("Expected assigned-pmj annotation to be scrubbed, got patches: %+v", resp.Patches)
	}
}

func TestPodGateInjector_APIReaderFallback_ReusesClientParentResolution(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	namespace := "default"
	podName := "test-rs-pod"
	isController := true

	rs := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      "web-rs",
			UID:       "rs-uid-123",
			Labels: map[string]string{
				"app": "web",
			},
		},
		Spec: appsv1.ReplicaSetSpec{
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{"app": "web"},
			},
		},
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      podName,
			Labels: map[string]string{
				"pod-migration.gke.io/enabled": "true",
				"app":                          "web",
			},
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: "apps/v1",
					Kind:       "ReplicaSet",
					Name:       "web-rs",
					UID:        "rs-uid-123",
					Controller: &isController,
				},
			},
		},
	}

	pmj := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      "pmj-web-rs",
			Labels: map[string]string{
				util.LabelParentName: "web-rs",
				util.LabelParentKind: "ReplicaSet",
				util.LabelParentUID:  "rs-uid-123",
			},
		},
		Spec: pmv1alpha1.PodMigrationJobSpec{
			PodRef:       corev1.LocalObjectReference{Name: "old-pod"},
			TargetPodUID: "uid-old",
		},
		Status: pmv1alpha1.PodMigrationJobStatus{
			Phase: pmv1alpha1.PodMigrationJobPhaseEvicting,
		},
	}

	rawPod, err := json.Marshal(pod)
	if err != nil {
		t.Fatalf("Failed to marshal pod: %v", err)
	}

	req := admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Name:      podName,
			Namespace: namespace,
			Object: runtime.RawExtension{
				Raw: rawPod,
			},
		},
	}

	// Client has the ReplicaSet, but NO PMJ (simulating informer cache lag for the PMJ)
	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithIndex(&pmv1alpha1.PodMigrationJob{}, util.PMJParentKeyIndexKey, util.PMJParentKeyIndexValue).
		WithIndex(&corev1.Pod{}, util.PodAssignedPMJIndexKey, util.PodAssignedPMJIndexValue).
		WithObjects(rs).
		Build()

	// APIReader has both the ReplicaSet and the PMJ
	baseAPIReader := fake.NewClientBuilder().
		WithScheme(scheme).
		WithIndex(&pmv1alpha1.PodMigrationJob{}, util.PMJParentKeyIndexKey, util.PMJParentKeyIndexValue).
		WithIndex(&corev1.Pod{}, util.PodAssignedPMJIndexKey, util.PodAssignedPMJIndexValue).
		WithObjects(rs, pmj).
		Build()

	var apiReaderRSGetCount int
	trackedAPIReader := interceptor.NewClient(baseAPIReader, interceptor.Funcs{
		Get: func(ctx context.Context, client client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if key.Name == "web-rs" {
				apiReaderRSGetCount++
			}
			return client.Get(ctx, key, obj, opts...)
		},
	})

	handler := &PodGateInjector{
		Client:    fakeClient,
		APIReader: trackedAPIReader,
	}
	_ = handler.InjectDecoder(admission.NewDecoder(scheme))

	resp := handler.Handle(context.Background(), req)
	if !resp.Allowed {
		t.Fatalf("Expected allowed, got %v", resp.Result)
	}

	// Because Client already resolved the parent ReplicaSet, APIReader fallback MUST NOT re-fetch web-rs!
	if apiReaderRSGetCount != 0 {
		t.Fatalf("Expected 0 ReplicaSet GET calls via APIReader (parent workload must be reused from Client resolution), got %d", apiReaderRSGetCount)
	}
}

func TestPodGateInjector_OperatorOwned_APIReaderFallback_OwnerForbidden_ScrubsAndBypassesColdStart(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	namespace := "default"
	podName := "custom-op-pod"
	gvisorClass := "gvisor"
	isController := true

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      podName,
			Labels: map[string]string{
				"pod-migration.gke.io/enabled": "true",
			},
			Annotations: map[string]string{
				util.AnnotationAssignedPMJ:    "stale-pmj",
				engine.CRIUInjectedAnnotation: "true",
			},
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: "custom.io/v1",
					Kind:       "CustomCR",
					Name:       "sample-custom",
					UID:        "custom-uid-123",
					Controller: &isController,
				},
			},
		},
		Spec: corev1.PodSpec{
			RuntimeClassName: &gvisorClass,
		},
	}

	rawPod, err := json.Marshal(pod)
	if err != nil {
		t.Fatalf("Failed to marshal pod: %v", err)
	}

	req := admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Name:      podName,
			Namespace: namespace,
			Object: runtime.RawExtension{
				Raw: rawPod,
			},
		},
	}

	// Bare PMJ in APIReader that would match pod.Name if owner unreadability is not enforced
	barePMJ := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      "bare-pmj-match",
		},
		Spec: pmv1alpha1.PodMigrationJobSpec{
			PodRef:       corev1.LocalObjectReference{Name: podName},
			TargetPodUID: "uid-old",
		},
		Status: pmv1alpha1.PodMigrationJobStatus{
			Phase: pmv1alpha1.PodMigrationJobPhaseEvicting,
		},
	}

	// Client returns NotFound for the custom owner (simulating cache miss / deleted / un-synced cache)
	baseClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithIndex(&pmv1alpha1.PodMigrationJob{}, util.PMJParentKeyIndexKey, util.PMJParentKeyIndexValue).
		WithIndex(&corev1.Pod{}, util.PodAssignedPMJIndexKey, util.PodAssignedPMJIndexValue).
		WithObjects(pod).
		Build()
	cl := interceptor.NewClient(baseClient, interceptor.Funcs{
		Get: func(ctx context.Context, client client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if key.Name == "sample-custom" {
				return apierrors.NewNotFound(schema.GroupResource{Group: "custom.io", Resource: "customcrs"}, key.Name)
			}
			return client.Get(ctx, key, obj, opts...)
		},
	})

	// APIReader returns 403 Forbidden on the live lookup of the custom owner, and has barePMJ
	baseAPIReader := fake.NewClientBuilder().
		WithScheme(scheme).
		WithIndex(&pmv1alpha1.PodMigrationJob{}, util.PMJParentKeyIndexKey, util.PMJParentKeyIndexValue).
		WithIndex(&corev1.Pod{}, util.PodAssignedPMJIndexKey, util.PodAssignedPMJIndexValue).
		WithObjects(pod, barePMJ).
		Build()
	trackedAPIReader := interceptor.NewClient(baseAPIReader, interceptor.Funcs{
		Get: func(ctx context.Context, client client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if key.Name == "sample-custom" {
				return apierrors.NewForbidden(schema.GroupResource{Group: "custom.io", Resource: "customcrs"}, key.Name, nil)
			}
			return client.Get(ctx, key, obj, opts...)
		},
	})

	handler := &PodGateInjector{
		Client:    cl,
		APIReader: trackedAPIReader,
	}
	_ = handler.InjectDecoder(admission.NewDecoder(scheme))

	resp := handler.Handle(context.Background(), req)
	if !resp.Allowed {
		t.Fatalf("Expected allowed, got denied: %v", resp.Result)
	}

	// Gate must NOT be added (must not match barePMJ when owner read is Forbidden on live APIReader)
	for _, patch := range resp.Patches {
		if patch.Path == "/spec/schedulingGates" || patch.Path == "/spec/schedulingGates/-" {
			t.Fatalf("Expected NO scheduling gate injected when live owner read is Forbidden, but got patch: %+v", patch)
		}
	}

	hasColdStartBypass := false
	scrubbedAssignedPMJ := false
	for _, patch := range resp.Patches {
		if patch.Path == "/metadata/annotations" {
			if valMap, ok := patch.Value.(map[string]interface{}); ok {
				if val, exists := valMap["podsnapshot.gke.io/ps-name"]; exists && val == "" {
					hasColdStartBypass = true
				}
				if _, exists := valMap[util.AnnotationAssignedPMJ]; !exists {
					scrubbedAssignedPMJ = true
				}
			}
		} else if patch.Path == "/metadata/annotations/podsnapshot.gke.io~1ps-name" && patch.Value == "" {
			hasColdStartBypass = true
		} else if patch.Operation == "remove" && patch.Path == "/metadata/annotations/pod-migration.gke.io~1assigned-pmj" {
			scrubbedAssignedPMJ = true
		}
	}

	if !hasColdStartBypass {
		t.Errorf("Expected cold start bypass annotation podsnapshot.gke.io/ps-name: \"\" in patches, got %+v", resp.Patches)
	}
	if !scrubbedAssignedPMJ {
		t.Errorf("Expected assigned-pmj annotation to be scrubbed, got patches: %+v", resp.Patches)
	}
}

func TestRestoreOriginContainerResources(t *testing.T) {
	pod := &corev1.Pod{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name: "worker",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("100m"),
							corev1.ResourceMemory: resource.MustParse("256Mi"),
						},
						Limits: corev1.ResourceList{
							corev1.ResourceMemory: resource.MustParse("512Mi"),
						},
					},
				},
				{
					Name: "sidecar",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU: resource.MustParse("50m"),
						},
					},
				},
			},
		},
	}

	// Origin resources recorded from source pod (e.g. rightsized to 500m / 1Gi)
	originRecs := []pmv1alpha1.ContainerResourceRecord{
		{
			Name: "worker",
			Requests: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("500m"),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
			},
			Limits: corev1.ResourceList{
				corev1.ResourceMemory: resource.MustParse("2Gi"),
			},
		},
		{
			Name: "sidecar",
			Requests: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("50m"),
			},
		},
	}

	restored := restoreOriginContainerResources(pod, originRecs)
	if restored != 1 {
		t.Fatalf("restoreOriginContainerResources returned %d, want 1 container mutated", restored)
	}

	worker := pod.Spec.Containers[0]
	if worker.Resources.Requests[corev1.ResourceCPU] != resource.MustParse("500m") {
		t.Errorf("worker request CPU = %v, want 500m", worker.Resources.Requests[corev1.ResourceCPU])
	}
	if worker.Resources.Requests[corev1.ResourceMemory] != resource.MustParse("1Gi") {
		t.Errorf("worker request Memory = %v, want 1Gi", worker.Resources.Requests[corev1.ResourceMemory])
	}
	if worker.Resources.Limits[corev1.ResourceMemory] != resource.MustParse("2Gi") {
		t.Errorf("worker limit Memory = %v, want 2Gi", worker.Resources.Limits[corev1.ResourceMemory])
	}

	// Idempotent: second call restores 0 because values already match
	if second := restoreOriginContainerResources(pod, originRecs); second != 0 {
		t.Errorf("second restore call returned %d, want 0", second)
	}

	// Semantic equality check: 1024Mi == 1Gi, 500m == 0.5; .Cmp equality reports no change (#332)
	podEquiv := &corev1.Pod{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name: "worker",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("0.5"),
							corev1.ResourceMemory: resource.MustParse("1024Mi"),
						},
						Limits: corev1.ResourceList{
							corev1.ResourceMemory: resource.MustParse("2048Mi"),
						},
					},
				},
				{
					Name: "sidecar",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU: resource.MustParse("50m"),
						},
					},
				},
			},
		},
	}
	if equivRestored := restoreOriginContainerResources(podEquiv, originRecs); equivRestored != 0 {
		t.Errorf("restoreOriginContainerResources returned %d for semantically equal quantities, want 0", equivRestored)
	}

	// Nil / empty checks
	if restoreOriginContainerResources(nil, originRecs) != 0 {
		t.Errorf("nil pod should return 0")
	}
	if restoreOriginContainerResources(pod, nil) != 0 {
		t.Errorf("nil originRecs should return 0")
	}

	// Pod-level resources restored when replacement has Spec.Resources == nil
	podNoLevel := &corev1.Pod{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name: "worker",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("500m"),
							corev1.ResourceMemory: resource.MustParse("1Gi"),
						},
					},
				},
			},
		},
	}
	podLevelRecs := []pmv1alpha1.ContainerResourceRecord{
		{
			Name: "",
			Limits: corev1.ResourceList{
				corev1.ResourceMemory: resource.MustParse("4Gi"),
			},
		},
	}
	if n := restoreOriginContainerResources(podNoLevel, podLevelRecs); n != 1 {
		t.Errorf("restoreOriginContainerResources returned %d, want 1 for pod-level resources", n)
	}
	if podNoLevel.Spec.Resources == nil || podNoLevel.Spec.Resources.Limits[corev1.ResourceMemory] != resource.MustParse("4Gi") {
		t.Errorf("pod-level limit not re-added when Spec.Resources was nil: %v", podNoLevel.Spec.Resources)
	}
}

// TestPodGateInjector_Handle_RestoresOriginContainerResources tests the Handle wiring (#332 item 5):
// when a replacement pod is admitted with an assigned PMJ in Restoring phase carrying OriginContainerResources,
// Handle must generate patches restoring the origin resources. When the PMJ is Failed or lacks a snapshot ref,
// it must NOT restore old resources, allowing the replacement to run with its newly recommended sizes.
func TestPodGateInjector_Handle_RestoresOriginContainerResources(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	namespace := "default"
	pmjName := "pmj-warm-restore"

	pmj := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pmjName,
			Namespace: namespace,
			Labels: map[string]string{
				util.LabelParentName: "web-rs",
				util.LabelParentKind: "ReplicaSet",
				util.LabelParentUID:  "rs-uid-123",
			},
		},
		Spec: pmv1alpha1.PodMigrationJobSpec{
			PodRef: corev1.LocalObjectReference{Name: "origin-pod"},
		},
		Status: pmv1alpha1.PodMigrationJobStatus{
			Phase:       pmv1alpha1.PodMigrationJobPhaseRestoring,
			SnapshotRef: "snapshot-123",
			OriginContainerResources: []pmv1alpha1.ContainerResourceRecord{
				{
					Name: "app",
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("500m"),
						corev1.ResourceMemory: resource.MustParse("1Gi"),
					},
					Limits: corev1.ResourceList{
						corev1.ResourceMemory: resource.MustParse("2Gi"),
					},
				},
			},
		},
	}

	// Workload owner (ReplicaSet)
	isController := true
	rs := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "web-rs",
			Namespace: namespace,
			UID:       "rs-uid-123",
		},
	}

	// Replacement pod with VPA-downsized specs (100m / 256Mi)
	replacementPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "web-rs-repl",
			Namespace: namespace,
			Labels: map[string]string{
				"app":                          "web",
				"pod-migration.gke.io/enabled": "true",
			},
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: "apps/v1",
					Kind:       "ReplicaSet",
					Name:       "web-rs",
					UID:        "rs-uid-123",
					Controller: &isController,
				},
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name:  "app",
					Image: "web:latest",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("100m"),
							corev1.ResourceMemory: resource.MustParse("256Mi"),
						},
						Limits: corev1.ResourceList{
							corev1.ResourceMemory: resource.MustParse("512Mi"),
						},
					},
				},
			},
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithIndex(&pmv1alpha1.PodMigrationJob{}, util.PMJParentKeyIndexKey, util.PMJParentKeyIndexValue).
		WithIndex(&corev1.Pod{}, util.PodAssignedPMJIndexKey, util.PodAssignedPMJIndexValue).
		WithObjects(pmj, rs).
		Build()
	injector := &PodGateInjector{
		Client:    fakeClient,
		APIReader: fakeClient,
		decoder:   admission.NewDecoder(scheme),
	}

	podBytes, err := json.Marshal(replacementPod)
	if err != nil {
		t.Fatalf("failed to marshal replacement pod: %v", err)
	}

	req := admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			UID:       types.UID("adm-req-uid"),
			Namespace: namespace,
			Name:      "web-rs-repl",
			Operation: admissionv1.Create,
			Object: runtime.RawExtension{
				Raw: podBytes,
			},
		},
	}

	resp := injector.Handle(context.Background(), req)
	if !resp.Allowed {
		t.Fatalf("Handle rejected admission: %v", resp.Result)
	}

	// Verify patches contain resource restorations
	var restoredCPU, restoredMemReq, restoredMemLim bool
	for _, p := range resp.Patches {
		if strings.Contains(p.Path, "/spec/containers/0/resources") {
			valStr := fmt.Sprintf("%v", p.Value)
			if strings.Contains(valStr, "500m") {
				restoredCPU = true
			}
			if strings.Contains(valStr, "1Gi") {
				restoredMemReq = true
			}
			if strings.Contains(valStr, "2Gi") {
				restoredMemLim = true
			}
		}
	}
	if !restoredCPU || !restoredMemReq || !restoredMemLim {
		t.Errorf("Handle failed to restore container resources on warm replacement; patches = %+v", resp.Patches)
	}

	// Edge case 1: replacement matching an active PMJ in Snapshotting (even with SnapshotRef set)
	// must be gated and assigned to the PMJ, but must NOT restore origin resources (#332 item 1).
	// This pins the phase requirement (Evicting/Restoring) independently of SnapshotRef != "".
	snapshottingNamespace := "snap-ns"
	pmjSnapshotting := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pmj-snapshotting",
			Namespace: snapshottingNamespace,
			Labels: map[string]string{
				util.LabelParentName: "web-rs-snap",
				util.LabelParentKind: "ReplicaSet",
				util.LabelParentUID:  "rs-uid-snap",
			},
		},
		Spec: pmv1alpha1.PodMigrationJobSpec{
			PodRef: corev1.LocalObjectReference{Name: "origin-pod-snap"},
		},
		Status: pmv1alpha1.PodMigrationJobStatus{
			Phase:       pmv1alpha1.PodMigrationJobPhaseSnapshotting,
			SnapshotRef: "snapshot-active-123", // Set: snapshot ref present but phase is still Snapshotting
			OriginContainerResources: []pmv1alpha1.ContainerResourceRecord{
				{
					Name: "app",
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("500m"),
						corev1.ResourceMemory: resource.MustParse("1Gi"),
					},
					Limits: corev1.ResourceList{
						corev1.ResourceMemory: resource.MustParse("2Gi"),
					},
				},
			},
		},
	}
	rsSnap := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "web-rs-snap",
			Namespace: snapshottingNamespace,
			UID:       "rs-uid-snap",
		},
	}
	_ = fakeClient.Create(context.Background(), pmjSnapshotting)
	_ = fakeClient.Create(context.Background(), rsSnap)

	snapPod := replacementPod.DeepCopy()
	snapPod.Namespace = snapshottingNamespace
	snapPod.Name = "web-rs-snap-repl"
	snapPod.OwnerReferences[0].Name = "web-rs-snap"
	snapPod.OwnerReferences[0].UID = "rs-uid-snap"
	snapBytes, _ := json.Marshal(snapPod)

	reqSnap := admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			UID:       types.UID("adm-snap-uid"),
			Namespace: snapshottingNamespace,
			Name:      "web-rs-snap-repl",
			Operation: admissionv1.Create,
			Object: runtime.RawExtension{
				Raw: snapBytes,
			},
		},
	}
	respSnap := injector.Handle(context.Background(), reqSnap)
	if !respSnap.Allowed {
		t.Fatalf("Handle rejected admission: %v", respSnap.Result)
	}

	var assignedToPMJ, hasGate bool
	for _, p := range respSnap.Patches {
		if strings.Contains(p.Path, "/metadata/annotations") && strings.Contains(fmt.Sprintf("%v", p.Value), "pmj-snapshotting") {
			assignedToPMJ = true
		}
		if strings.Contains(p.Path, "/spec/schedulingGates") {
			hasGate = true
		}
		if strings.Contains(p.Path, "/spec/containers/0/resources") {
			t.Errorf("Early replacement in Snapshotting unexpectedly received resource restoration patch: %+v", p)
		}
	}
	if !assignedToPMJ || !hasGate {
		t.Errorf("Expected replacement to be assigned to PMJ and gated, got patches: %+v", respSnap.Patches)
	}

	// Edge case 2: replacement matching an active PMJ in Evicting with an empty SnapshotRef
	// must be gated and assigned to the PMJ, but must NOT restore origin resources (#332 item 1).
	// This pins the SnapshotRef != "" requirement independently of the phase check.
	evictingNamespace := "evict-ns"
	pmjEvictingNoSnap := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pmj-evicting-nosnap",
			Namespace: evictingNamespace,
			Labels: map[string]string{
				util.LabelParentName: "web-rs-evict",
				util.LabelParentKind: "ReplicaSet",
				util.LabelParentUID:  "rs-uid-evict",
			},
		},
		Spec: pmv1alpha1.PodMigrationJobSpec{
			PodRef: corev1.LocalObjectReference{Name: "origin-pod-evict"},
		},
		Status: pmv1alpha1.PodMigrationJobStatus{
			Phase:       pmv1alpha1.PodMigrationJobPhaseEvicting,
			SnapshotRef: "", // Empty: snapshot reference missing
			OriginContainerResources: []pmv1alpha1.ContainerResourceRecord{
				{
					Name: "app",
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("500m"),
						corev1.ResourceMemory: resource.MustParse("1Gi"),
					},
					Limits: corev1.ResourceList{
						corev1.ResourceMemory: resource.MustParse("2Gi"),
					},
				},
			},
		},
	}
	rsEvict := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "web-rs-evict",
			Namespace: evictingNamespace,
			UID:       "rs-uid-evict",
		},
	}
	_ = fakeClient.Create(context.Background(), pmjEvictingNoSnap)
	_ = fakeClient.Create(context.Background(), rsEvict)

	evictPod := replacementPod.DeepCopy()
	evictPod.Namespace = evictingNamespace
	evictPod.Name = "web-rs-evict-repl"
	evictPod.OwnerReferences[0].Name = "web-rs-evict"
	evictPod.OwnerReferences[0].UID = "rs-uid-evict"
	evictBytes, _ := json.Marshal(evictPod)

	reqEvict := admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			UID:       types.UID("adm-evict-uid"),
			Namespace: evictingNamespace,
			Name:      "web-rs-evict-repl",
			Operation: admissionv1.Create,
			Object: runtime.RawExtension{
				Raw: evictBytes,
			},
		},
	}
	respEvict := injector.Handle(context.Background(), reqEvict)
	if !respEvict.Allowed {
		t.Fatalf("Handle rejected admission: %v", respEvict.Result)
	}

	var assignedToEvictPMJ, hasEvictGate bool
	for _, p := range respEvict.Patches {
		if strings.Contains(p.Path, "/metadata/annotations") && strings.Contains(fmt.Sprintf("%v", p.Value), "pmj-evicting-nosnap") {
			assignedToEvictPMJ = true
		}
		if strings.Contains(p.Path, "/spec/schedulingGates") {
			hasEvictGate = true
		}
		if strings.Contains(p.Path, "/spec/containers/0/resources") {
			t.Errorf("Evicting replacement without SnapshotRef unexpectedly received resource restoration patch: %+v", p)
		}
	}
	if !assignedToEvictPMJ || !hasEvictGate {
		t.Errorf("Expected replacement to be assigned to PMJ and gated, got patches: %+v", respEvict.Patches)
	}
}

func TestCanAdoptVPAUpsize(t *testing.T) {
	originRecs := []pmv1alpha1.ContainerResourceRecord{
		{
			Name: "worker",
			Requests: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("500m"),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
			},
			Limits: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("1"),
				corev1.ResourceMemory: resource.MustParse("2Gi"),
			},
		},
	}

	podWith := func(mutate func(p *corev1.Pod)) *corev1.Pod {
		p := &corev1.Pod{
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name: "worker",
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("500m"),
								corev1.ResourceMemory: resource.MustParse("1Gi"),
							},
							Limits: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("1"),
								corev1.ResourceMemory: resource.MustParse("2Gi"),
							},
						},
					},
				},
			},
		}
		if mutate != nil {
			mutate(p)
		}
		return p
	}

	// 1. Equal resources (no growth) -> returns false (keep origin resources)
	if canAdoptVPAUpsize(podWith(nil), originRecs) {
		t.Errorf("expected equal resources to return false (no growth)")
	}

	// 2. Pure upsize: memory limit 2Gi -> 4Gi, cpu limit 1 -> 2 -> returns true (#349)
	pGrow := podWith(func(p *corev1.Pod) {
		p.Spec.Containers[0].Resources.Limits[corev1.ResourceMemory] = resource.MustParse("4Gi")
		p.Spec.Containers[0].Resources.Limits[corev1.ResourceCPU] = resource.MustParse("2")
	})
	if !canAdoptVPAUpsize(pGrow, originRecs) {
		t.Errorf("expected pure upsize to return true")
	}

	// 3. Memory limit grows, CPU unchanged -> returns true
	pMemGrow := podWith(func(p *corev1.Pod) {
		p.Spec.Containers[0].Resources.Limits[corev1.ResourceMemory] = resource.MustParse("4Gi")
	})
	if !canAdoptVPAUpsize(pMemGrow, originRecs) {
		t.Errorf("expected memory-only upsize to return true")
	}

	// 4. Memory limit shrinks (2Gi -> 1500Mi) -> returns false (must restore origin to prevent OOM)
	pMemShrink := podWith(func(p *corev1.Pod) {
		p.Spec.Containers[0].Resources.Limits[corev1.ResourceMemory] = resource.MustParse("1500Mi")
		p.Spec.Containers[0].Resources.Limits[corev1.ResourceCPU] = resource.MustParse("2")
	})
	if canAdoptVPAUpsize(pMemShrink, originRecs) {
		t.Errorf("expected memory downscale to return false")
	}

	// 5. CPU limit shrinks (1 -> 500m) -> returns false
	pCPUShrink := podWith(func(p *corev1.Pod) {
		p.Spec.Containers[0].Resources.Limits[corev1.ResourceMemory] = resource.MustParse("4Gi")
		p.Spec.Containers[0].Resources.Limits[corev1.ResourceCPU] = resource.MustParse("500m")
	})
	if canAdoptVPAUpsize(pCPUShrink, originRecs) {
		t.Errorf("expected CPU downscale to return false")
	}

	// 6. Memory request shrinks (1Gi -> 512Mi) -> returns false
	pReqShrink := podWith(func(p *corev1.Pod) {
		p.Spec.Containers[0].Resources.Requests[corev1.ResourceMemory] = resource.MustParse("512Mi")
		p.Spec.Containers[0].Resources.Limits[corev1.ResourceMemory] = resource.MustParse("4Gi")
	})
	if canAdoptVPAUpsize(pReqShrink, originRecs) {
		t.Errorf("expected memory request shrink to return false")
	}

	// 7. RestartContainer policy on memory -> returns false (#349 invariant 2)
	pRestartMem := podWith(func(p *corev1.Pod) {
		p.Spec.Containers[0].Resources.Limits[corev1.ResourceMemory] = resource.MustParse("4Gi")
		p.Spec.Containers[0].ResizePolicy = []corev1.ContainerResizePolicy{
			{ResourceName: corev1.ResourceMemory, RestartPolicy: corev1.RestartContainer},
		}
	})
	if canAdoptVPAUpsize(pRestartMem, originRecs) {
		t.Errorf("expected resizePolicy RestartContainer on memory to return false")
	}

	// 8. RestartContainer policy on CPU -> returns false (#349 invariant 2)
	pRestartCPU := podWith(func(p *corev1.Pod) {
		p.Spec.Containers[0].Resources.Limits[corev1.ResourceCPU] = resource.MustParse("2")
		p.Spec.Containers[0].ResizePolicy = []corev1.ContainerResizePolicy{
			{ResourceName: corev1.ResourceCPU, RestartPolicy: corev1.RestartContainer},
		}
	})
	if canAdoptVPAUpsize(pRestartCPU, originRecs) {
		t.Errorf("expected resizePolicy RestartContainer on CPU to return false")
	}

	// 9. RestartContainer on init container -> returns false
	pRestartInit := podWith(func(p *corev1.Pod) {
		p.Spec.Containers[0].Resources.Limits[corev1.ResourceMemory] = resource.MustParse("4Gi")
		p.Spec.InitContainers = []corev1.Container{
			{
				Name: "init-db",
				ResizePolicy: []corev1.ContainerResizePolicy{
					{ResourceName: corev1.ResourceMemory, RestartPolicy: corev1.RestartContainer},
				},
			},
		}
	})
	if canAdoptVPAUpsize(pRestartInit, originRecs) {
		t.Errorf("expected resizePolicy RestartContainer on init container to return false")
	}

	// 10. Native sidecar (init container) limit shrink (512Mi -> 64Mi) while main container upsized -> returns false (#349)
	originWithSidecar := append(originRecs, pmv1alpha1.ContainerResourceRecord{
		Name: "sidecar",
		Limits: corev1.ResourceList{
			corev1.ResourceMemory: resource.MustParse("512Mi"),
		},
	})
	pSidecarShrink := pGrow.DeepCopy()
	pSidecarShrink.Spec.InitContainers = []corev1.Container{
		{
			Name: "sidecar",
			Resources: corev1.ResourceRequirements{
				Limits: corev1.ResourceList{
					corev1.ResourceMemory: resource.MustParse("64Mi"),
				},
			},
		},
	}
	if canAdoptVPAUpsize(pSidecarShrink, originWithSidecar) {
		t.Errorf("expected sidecar limit downscale to return false")
	}

	// 11. Pod-level memory limit shrink (4Gi -> 1500Mi) -> returns false (#349)
	originWithPodLevel := append(originRecs, pmv1alpha1.ContainerResourceRecord{
		Name: "",
		Limits: corev1.ResourceList{
			corev1.ResourceMemory: resource.MustParse("4Gi"),
		},
	})
	pPodLevelShrink := pGrow.DeepCopy()
	pPodLevelShrink.Spec.Resources = &corev1.ResourceRequirements{
		Limits: corev1.ResourceList{
			corev1.ResourceMemory: resource.MustParse("1500Mi"),
		},
	}
	if canAdoptVPAUpsize(pPodLevelShrink, originWithPodLevel) {
		t.Errorf("expected pod-level limit downscale to return false")
	}

	// 12. No origin limit (unlimited) -> newly added 1100Mi limit on replacement -> returns false (#349)
	originUnlimited := []pmv1alpha1.ContainerResourceRecord{
		{
			Name: "worker",
			Requests: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("500m"),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
			},
		},
	}
	pNewLimit := podWith(func(p *corev1.Pod) {
		p.Spec.Containers[0].Resources.Requests[corev1.ResourceMemory] = resource.MustParse("2Gi")
		p.Spec.Containers[0].Resources.Limits = corev1.ResourceList{
			corev1.ResourceMemory: resource.MustParse("1100Mi"),
		}
	})
	if canAdoptVPAUpsize(pNewLimit, originUnlimited) {
		t.Errorf("expected newly added limit to an unlimited source to return false")
	}

	// 13. Requests-only growth (controlledValues: RequestsOnly) -> returns true (#349)
	pReqOnlyGrow := podWith(func(p *corev1.Pod) {
		p.Spec.Containers[0].Resources.Requests[corev1.ResourceMemory] = resource.MustParse("2Gi")
	})
	if !canAdoptVPAUpsize(pReqOnlyGrow, originRecs) {
		t.Errorf("expected requests-only growth to return true")
	}

	// 14. Nil / empty checks
	if canAdoptVPAUpsize(nil, originRecs) {
		t.Errorf("nil pod should return false")
	}
	if canAdoptVPAUpsize(pGrow, nil) {
		t.Errorf("nil originRecs should return false")
	}
}

func TestPodGateInjector_Handle_PreservesVPAUpsizedResources(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	namespace := "default"
	pmjName := "pmj-gvisor-warm-vpa"
	gvisorRuntime := "gvisor"

	pmj := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pmjName,
			Namespace: namespace,
			Annotations: map[string]string{
				engine.AnnotationEngine: engine.GKEPodSnapshotsName,
			},
			Labels: map[string]string{
				util.LabelParentName: "web-rs",
				util.LabelParentKind: "ReplicaSet",
				util.LabelParentUID:  "rs-uid-123",
			},
		},
		Spec: pmv1alpha1.PodMigrationJobSpec{
			PodRef: corev1.LocalObjectReference{Name: "origin-pod"},
		},
		Status: pmv1alpha1.PodMigrationJobStatus{
			Phase:       pmv1alpha1.PodMigrationJobPhaseRestoring,
			SnapshotRef: "snapshot-123",
			OriginContainerResources: []pmv1alpha1.ContainerResourceRecord{
				{
					Name: "app",
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("500m"),
						corev1.ResourceMemory: resource.MustParse("1Gi"),
					},
					Limits: corev1.ResourceList{
						corev1.ResourceMemory: resource.MustParse("2Gi"),
					},
				},
			},
		},
	}

	isController := true
	rs := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "web-rs",
			Namespace: namespace,
			UID:       "rs-uid-123",
		},
	}

	// Replacement pod with VPA-upsized specs (1 CPU, 2Gi req, 4Gi limit)
	upsizedPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "web-rs-repl",
			Namespace: namespace,
			Labels: map[string]string{
				"app":                          "web",
				"pod-migration.gke.io/enabled": "true",
			},
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: "apps/v1",
					Kind:       "ReplicaSet",
					Name:       "web-rs",
					UID:        "rs-uid-123",
					Controller: &isController,
				},
			},
		},
		Spec: corev1.PodSpec{
			RuntimeClassName: &gvisorRuntime,
			Containers: []corev1.Container{
				{
					Name:  "app",
					Image: "web:latest",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("1"),
							corev1.ResourceMemory: resource.MustParse("2Gi"),
						},
						Limits: corev1.ResourceList{
							corev1.ResourceMemory: resource.MustParse("4Gi"),
						},
					},
				},
			},
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithIndex(&pmv1alpha1.PodMigrationJob{}, util.PMJParentKeyIndexKey, util.PMJParentKeyIndexValue).
		WithIndex(&corev1.Pod{}, util.PodAssignedPMJIndexKey, util.PodAssignedPMJIndexValue).
		WithObjects(pmj, rs).
		Build()
	injector := &PodGateInjector{
		Client:    fakeClient,
		APIReader: fakeClient,
		decoder:   admission.NewDecoder(scheme),
	}

	podBytes, err := json.Marshal(upsizedPod)
	if err != nil {
		t.Fatalf("failed to marshal upsized pod: %v", err)
	}

	req := admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			UID:       types.UID("adm-req-uid"),
			Namespace: namespace,
			Name:      "web-rs-repl",
			Operation: admissionv1.Create,
			Object: runtime.RawExtension{
				Raw: podBytes,
			},
		},
	}

	resp := injector.Handle(context.Background(), req)
	if !resp.Allowed {
		t.Fatalf("Handle rejected admission: %v", resp.Result)
	}

	// 1. Invariant: replacement MUST NOT receive patches reverting resources to old sizes (#349)
	for _, p := range resp.Patches {
		if strings.Contains(p.Path, "/spec/containers/0/resources") {
			t.Errorf("Expected upsized replacement to keep new sizes, but got resource patch: %+v", p)
		}
	}

	// 2. But scheduling gate and PMJ assignment must still be stamped
	var assigned, hasGate bool
	for _, p := range resp.Patches {
		if strings.Contains(p.Path, "/metadata/annotations") && strings.Contains(fmt.Sprintf("%v", p.Value), pmjName) {
			assigned = true
		}
		if strings.Contains(p.Path, "/spec/schedulingGates") {
			hasGate = true
		}
	}
	if !assigned || !hasGate {
		t.Errorf("Expected replacement to be assigned and gated; patches = %+v", resp.Patches)
	}

	// 3. Contrast: Downscaled replacement DOES get reverted to origin resources (#349 invariant 3)
	downscaledPod := upsizedPod.DeepCopy()
	downscaledPod.Spec.Containers[0].Resources.Limits[corev1.ResourceMemory] = resource.MustParse("512Mi")
	downBytes, _ := json.Marshal(downscaledPod)
	reqDown := req
	reqDown.Object.Raw = downBytes
	respDown := injector.Handle(context.Background(), reqDown)
	if !respDown.Allowed {
		t.Fatalf("Handle rejected admission: %v", respDown.Result)
	}
	var revertedMem bool
	for _, p := range respDown.Patches {
		if strings.Contains(p.Path, "/spec/containers/0/resources") && strings.Contains(fmt.Sprintf("%v", p.Value), "2Gi") {
			revertedMem = true
		}
	}
	if !revertedMem {
		t.Errorf("Expected downscaled replacement to be reverted to origin sizes (2Gi limit), but got patches: %+v", respDown.Patches)
	}

	// 4. Contrast: Replacement with RestartContainer DOES get reverted to origin resources (#349 invariant 2)
	restartPod := upsizedPod.DeepCopy()
	restartPod.Spec.Containers[0].ResizePolicy = []corev1.ContainerResizePolicy{
		{ResourceName: corev1.ResourceMemory, RestartPolicy: corev1.RestartContainer},
	}
	restartBytes, _ := json.Marshal(restartPod)
	reqRestart := req
	reqRestart.Object.Raw = restartBytes
	respRestart := injector.Handle(context.Background(), reqRestart)
	if !respRestart.Allowed {
		t.Fatalf("Handle rejected admission: %v", respRestart.Result)
	}
	var revertedRestartMem bool
	for _, p := range respRestart.Patches {
		if strings.Contains(p.Path, "/spec/containers/0/resources") && strings.Contains(fmt.Sprintf("%v", p.Value), "2Gi") {
			revertedRestartMem = true
		}
	}
	if !revertedRestartMem {
		t.Errorf("Expected RestartContainer replacement to be reverted to origin sizes (2Gi limit), but got patches: %+v", respRestart.Patches)
	}

	// 5. Contrast: Native sidecar (init container) limit shrink DOES get reverted to origin resources (#349)
	rsSidecar := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "web-rs-sidecar",
			Namespace: namespace,
			UID:       "rs-uid-sidecar",
		},
	}
	if err := fakeClient.Create(context.Background(), rsSidecar); err != nil {
		t.Fatalf("create rs sidecar: %v", err)
	}
	pmjWithSidecar := pmj.DeepCopy()
	pmjWithSidecar.Name = "pmj-sidecar-shrink"
	pmjWithSidecar.ResourceVersion = ""
	pmjWithSidecar.Labels = map[string]string{
		util.LabelParentName: "web-rs-sidecar",
		util.LabelParentKind: "ReplicaSet",
		util.LabelParentUID:  "rs-uid-sidecar",
	}
	pmjWithSidecar.Status.OriginContainerResources = append(pmjWithSidecar.Status.OriginContainerResources, pmv1alpha1.ContainerResourceRecord{
		Name: "sidecar",
		Limits: corev1.ResourceList{
			corev1.ResourceMemory: resource.MustParse("512Mi"),
		},
	})
	if err := fakeClient.Create(context.Background(), pmjWithSidecar); err != nil {
		t.Fatalf("create pmj with sidecar: %v", err)
	}
	sidecarPod := upsizedPod.DeepCopy()
	sidecarPod.Name = "sidecar-shrink-pod"
	sidecarPod.OwnerReferences = []metav1.OwnerReference{
		{
			APIVersion: "apps/v1",
			Kind:       "ReplicaSet",
			Name:       "web-rs-sidecar",
			UID:        "rs-uid-sidecar",
			Controller: &isController,
		},
	}
	sidecarPod.Spec.InitContainers = []corev1.Container{
		{
			Name: "sidecar",
			Resources: corev1.ResourceRequirements{
				Limits: corev1.ResourceList{
					corev1.ResourceMemory: resource.MustParse("64Mi"),
				},
			},
		},
	}
	sidecarBytes, _ := json.Marshal(sidecarPod)
	reqSidecar := req
	reqSidecar.Name = sidecarPod.Name
	reqSidecar.Object.Raw = sidecarBytes
	respSidecar := injector.Handle(context.Background(), reqSidecar)
	if !respSidecar.Allowed {
		t.Fatalf("Handle rejected admission: %v", respSidecar.Result)
	}
	var revertedSidecar bool
	for _, p := range respSidecar.Patches {
		if strings.Contains(p.Path, "/spec/initContainers/0/resources") && strings.Contains(fmt.Sprintf("%v", p.Value), "512Mi") {
			revertedSidecar = true
		}
	}
	if !revertedSidecar {
		t.Errorf("Expected sidecar-shrunk replacement to be reverted to origin sizes (512Mi limit), but got patches: %+v", respSidecar.Patches)
	}

	// 6. Contrast: CRIU engine replacement DOES NOT adopt upsize, but reverts to origin resources (#349)
	rsCRIU := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "web-rs-criu",
			Namespace: namespace,
			UID:       "rs-uid-criu",
		},
	}
	if err := fakeClient.Create(context.Background(), rsCRIU); err != nil {
		t.Fatalf("create rs criu: %v", err)
	}
	pmjCRIU := pmj.DeepCopy()
	pmjCRIU.Name = "pmj-criu-vpa"
	pmjCRIU.ResourceVersion = ""
	pmjCRIU.Labels = map[string]string{
		util.LabelParentName: "web-rs-criu",
		util.LabelParentKind: "ReplicaSet",
		util.LabelParentUID:  "rs-uid-criu",
	}
	pmjCRIU.Annotations = map[string]string{
		engine.AnnotationEngine: engine.CRIUName,
	}
	if err := fakeClient.Create(context.Background(), pmjCRIU); err != nil {
		t.Fatalf("create criu pmj: %v", err)
	}
	criuReplPod := upsizedPod.DeepCopy()
	criuReplPod.Name = "criu-repl-pod"
	criuReplPod.OwnerReferences = []metav1.OwnerReference{
		{
			APIVersion: "apps/v1",
			Kind:       "ReplicaSet",
			Name:       "web-rs-criu",
			UID:        "rs-uid-criu",
			Controller: &isController,
		},
	}
	criuReplBytes, _ := json.Marshal(criuReplPod)
	reqCRIU := req
	reqCRIU.Name = criuReplPod.Name
	reqCRIU.Object.Raw = criuReplBytes
	respCRIU := injector.Handle(context.Background(), reqCRIU)
	if !respCRIU.Allowed {
		t.Fatalf("Handle rejected admission: %v", respCRIU.Result)
	}
	var revertedCRIUMem bool
	for _, p := range respCRIU.Patches {
		if strings.Contains(p.Path, "/spec/containers/0/resources") && strings.Contains(fmt.Sprintf("%v", p.Value), "2Gi") {
			revertedCRIUMem = true
		}
	}
	if !revertedCRIUMem {
		t.Errorf("Expected CRIU engine replacement to be reverted to origin sizes (2Gi limit), but got patches: %+v", respCRIU.Patches)
	}
}
