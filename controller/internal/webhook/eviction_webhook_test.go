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
	"net/http"
	"strings"
	"testing"

	admissionv1 "k8s.io/api/admission/v1"
	appsv1 "k8s.io/api/apps/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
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
	"github.com/gke-labs/pod-migration/controller/internal/eligibility"
	"github.com/gke-labs/pod-migration/controller/internal/engine"
	"github.com/gke-labs/pod-migration/controller/internal/metrics"
	"github.com/gke-labs/pod-migration/controller/internal/snapshot"
	"github.com/gke-labs/pod-migration/controller/internal/util"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestEvictionGate(t *testing.T) {
	// Helper to create a fake PodSnapshotPolicy
	createPSP := func(name, triggerType, postCheckpoint string) *unstructured.Unstructured {
		psp := &unstructured.Unstructured{}
		psp.SetGroupVersionKind(schema.GroupVersionKind{
			Group:   "podsnapshot.gke.io",
			Version: "v1",
			Kind:    "PodSnapshotPolicy",
		})
		psp.SetName(name)
		psp.SetNamespace("default")
		psp.Object["spec"] = map[string]interface{}{
			"selector": map[string]interface{}{
				"matchExpressions": []interface{}{
					map[string]interface{}{
						"key":      "pod-migration.gke.io/enabled",
						"operator": "In",
						"values":   []interface{}{"true"},
					},
				},
			},
			"triggerConfig": map[string]interface{}{
				"type":           triggerType,
				"postCheckpoint": postCheckpoint,
			},
		}
		// Inject Ready=True condition in status
		psp.Object["status"] = map[string]interface{}{
			"conditions": []interface{}{
				map[string]interface{}{
					"type":   "Ready",
					"status": "True",
				},
			},
		}
		return psp
	}

	gvisorRuntime := "gvisor"
	otherRuntime := "other"

	tests := []struct {
		name                string
		pod                 *corev1.Pod
		initObjects         []client.Object
		subResource         string
		runtimeClasses      string // --migratable-runtime-classes value; empty means the default (nil) policy
		expectedAllowed     bool
		expectedStatusCode  int32
		expectedMessage     string
		verifyPMJCreated    bool
		expectedLabels      map[string]string
		expectedAnnotations map[string]string
		expectNoPolicyWarn  bool
	}{
		{
			name: "Not an eviction request",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "test-pod",
				},
			},
			subResource:     "status",
			expectedAllowed: true,
			expectedMessage: "not an eviction request",
		},
		{
			name: "Feature not enabled",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "test-pod",
				},
			},
			subResource:     "eviction",
			expectedAllowed: true,
			expectedMessage: "feature not enabled",
		},
		{
			name: "Trigger migration successful (Manual)",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "test-pod",
					Labels: map[string]string{
						"pod-migration.gke.io/enabled": "true",
					},
					UID: "test-uid-12345",
				},
				Spec: corev1.PodSpec{
					RuntimeClassName: &gvisorRuntime,
					NodeName:         cordonedTestNode,
				},
			},
			initObjects: []client.Object{
				createPSP("psp-test-manual", "manual", "stop"),
			},
			subResource:        "eviction",
			expectedAllowed:    false,
			expectedStatusCode: 429,
			expectedMessage:    "migration job spawned",
			verifyPMJCreated:   true,
		},
		{
			name: "Trigger migration on Deployment pod sets parent labels and pod-template-hash",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "deploy-pod-xyz",
					Labels: map[string]string{
						"pod-migration.gke.io/enabled":         "true",
						appsv1.DefaultDeploymentUniqueLabelKey: "hash-deploy-v1",
					},
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion: "apps/v1",
							Kind:       "ReplicaSet",
							Name:       "deploy-rs-v1",
							UID:        "rs-uid-111",
							Controller: ptr(true),
						},
					},
					UID: "deploy-pod-uid-999",
				},
				Spec: corev1.PodSpec{
					RuntimeClassName: &gvisorRuntime,
				},
			},
			initObjects: []client.Object{
				createPSP("psp-test-manual", "manual", "stop"),
				&appsv1.ReplicaSet{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: "default",
						Name:      "deploy-rs-v1",
						UID:       "rs-uid-111",
						OwnerReferences: []metav1.OwnerReference{
							{
								APIVersion: "apps/v1",
								Kind:       "Deployment",
								Name:       "my-deployment",
								UID:        "deploy-uid-111",
								Controller: ptr(true),
							},
						},
					},
				},
			},
			subResource:        "eviction",
			expectedAllowed:    false,
			expectedStatusCode: 429,
			expectedMessage:    "migration job spawned",
			verifyPMJCreated:   true,
			expectedLabels: map[string]string{
				util.LabelParentName:      "my-deployment",
				util.LabelParentKind:      "Deployment",
				util.LabelPodTemplateHash: "hash-deploy-v1",
			},
		},
		{
			name: "Trigger migration on Indexed Job pod sets parent labels and job completion index",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "indexed-job-pod-0",
					UID:       "pod-uid-job-0",
					Labels: map[string]string{
						"pod-migration.gke.io/enabled":             "true",
						"batch.kubernetes.io/job-completion-index": "0",
					},
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion: "batch/v1",
							Kind:       "Job",
							Name:       "my-indexed-job",
							UID:        "job-uid-999",
							Controller: ptr(true),
						},
					},
				},
				Spec: corev1.PodSpec{
					RuntimeClassName: &gvisorRuntime,
				},
			},
			initObjects: []client.Object{
				createPSP("psp-test-manual", "manual", "stop"),
				&batchv1.Job{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: "default",
						Name:      "my-indexed-job",
						UID:       "job-uid-999",
					},
				},
			},
			subResource:        "eviction",
			expectedAllowed:    false,
			expectedStatusCode: 429,
			expectedMessage:    "migration job spawned",
			verifyPMJCreated:   true,
			expectedLabels: map[string]string{
				util.LabelParentName:         "my-indexed-job",
				util.LabelParentKind:         "Job",
				util.LabelJobCompletionIndex: "0",
			},
		},
		{
			name: "Bypass migration when no policy found (No Policy)",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "test-pod",
					Labels: map[string]string{
						"pod-migration.gke.io/enabled": "true",
					},
					UID: "test-uid-12345",
				},
				Spec: corev1.PodSpec{
					RuntimeClassName: &gvisorRuntime,
				},
			},
			subResource:        "eviction",
			expectedAllowed:    true,
			expectedMessage:    "skipping migration: no valid manual+stop policy found",
			expectNoPolicyWarn: true,
		},
		{
			name: "Bypass migration when policy has resume instead of stop",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "test-pod",
					Labels: map[string]string{
						"pod-migration.gke.io/enabled": "true",
					},
					UID: "test-uid-12345",
				},
				Spec: corev1.PodSpec{
					RuntimeClassName: &gvisorRuntime,
				},
			},
			initObjects: []client.Object{
				createPSP("psp-test-manual-resume", "manual", "resume"),
			},
			subResource:        "eviction",
			expectedAllowed:    true,
			expectedMessage:    "skipping migration: no valid manual+stop policy found",
			expectNoPolicyWarn: true,
		},
		{
			name: "Pod lacks runtimeClassName",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "test-pod",
					Labels: map[string]string{
						"pod-migration.gke.io/enabled": "true",
					},
					UID: "test-uid-12345",
				},
			},
			subResource:     "eviction",
			expectedAllowed: true,
			expectedMessage: "Pod runtime class @default is not migratable (allowed: gvisor), skipping migration",
		},
		{
			name: "Pod has non-gvisor runtimeClassName",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "test-pod",
					Labels: map[string]string{
						"pod-migration.gke.io/enabled": "true",
					},
					UID: "test-uid-12345",
				},
				Spec: corev1.PodSpec{
					RuntimeClassName: &otherRuntime,
				},
			},
			subResource:     "eviction",
			expectedAllowed: true,
			expectedMessage: "Pod runtime class other is not migratable (allowed: gvisor), skipping migration",
		},
		{
			name: "Default-runtime pod migrates when @default is migratable",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "test-pod",
					Labels: map[string]string{
						"pod-migration.gke.io/enabled": "true",
					},
					UID: "test-uid-12345",
				},
				Spec: corev1.PodSpec{NodeName: cordonedTestNode},
			},
			runtimeClasses: "gvisor,@default",
			initObjects: []client.Object{
				createPSP("psp-test-manual", "manual", "stop"),
			},
			subResource:        "eviction",
			expectedAllowed:    false,
			expectedStatusCode: 429,
			expectedMessage:    "migration job spawned",
			verifyPMJCreated:   true,
		},
		{
			name: "Default-runtime pod without a policy is skipped with a warning when @default is migratable",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "test-pod",
					Labels: map[string]string{
						"pod-migration.gke.io/enabled": "true",
					},
					UID: "test-uid-12345",
				},
			},
			runtimeClasses:     "gvisor,@default",
			subResource:        "eviction",
			expectedAllowed:    true,
			expectedMessage:    "skipping migration: no valid manual+stop policy found",
			expectNoPolicyWarn: true,
		},
		{
			name: "gVisor pod is skipped when only @default is migratable",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "test-pod",
					Labels: map[string]string{
						"pod-migration.gke.io/enabled": "true",
					},
					UID: "test-uid-12345",
				},
				Spec: corev1.PodSpec{
					RuntimeClassName: &gvisorRuntime,
				},
			},
			runtimeClasses: "@default",
			initObjects: []client.Object{
				createPSP("psp-test-manual", "manual", "stop"),
			},
			subResource:     "eviction",
			expectedAllowed: true,
			expectedMessage: "Pod runtime class gvisor is not migratable (allowed: @default), skipping migration",
		},
		{
			name: "Pod with an unlisted runtimeClassName is skipped under a custom policy",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "test-pod",
					Labels: map[string]string{
						"pod-migration.gke.io/enabled": "true",
					},
					UID: "test-uid-12345",
				},
				Spec: corev1.PodSpec{
					RuntimeClassName: &otherRuntime,
				},
			},
			runtimeClasses: "gvisor,@default",
			initObjects: []client.Object{
				createPSP("psp-test-manual", "manual", "stop"),
			},
			subResource:     "eviction",
			expectedAllowed: true,
			expectedMessage: "Pod runtime class other is not migratable (allowed: gvisor,@default), skipping migration",
		},
		{
			name: "PMJ in SucceededWithoutRestore allows cold eviction with origin pod alive",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "test-pod",
					Labels: map[string]string{
						"pod-migration.gke.io/enabled": "true",
					},
					UID: "test-uid-12345",
				},
				Spec: corev1.PodSpec{
					RuntimeClassName: &gvisorRuntime,
				},
			},
			initObjects: []client.Object{
				&pmv1alpha1.PodMigrationJob{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: "default",
						Name:      util.FormatPMJName("test-pod", "test-uid-12345"),
					},
					Status: pmv1alpha1.PodMigrationJobStatus{
						Phase: pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore,
					},
				},
			},
			subResource:     "eviction",
			expectedAllowed: true,
			expectedMessage: "migration concluded without restore, falling back to cold eviction",
		},
		{
			name: "PMJ in Failed phase allows cold eviction with origin pod alive",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "test-pod",
					Labels: map[string]string{
						"pod-migration.gke.io/enabled": "true",
					},
					UID: "test-uid-12345",
				},
				Spec: corev1.PodSpec{
					RuntimeClassName: &gvisorRuntime,
				},
			},
			initObjects: []client.Object{
				&pmv1alpha1.PodMigrationJob{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: "default",
						Name:      util.FormatPMJName("test-pod", "test-uid-12345"),
					},
					Status: pmv1alpha1.PodMigrationJobStatus{
						Phase: pmv1alpha1.PodMigrationJobPhaseFailed,
					},
				},
			},
			subResource:     "eviction",
			expectedAllowed: true,
			expectedMessage: "migration concluded without restore, falling back to cold eviction",
		},
		{
			name: "Pod with pdb-eviction-timeout annotation skips re-snapshot and allows eviction",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "test-pod",
					Labels: map[string]string{
						"pod-migration.gke.io/enabled": "true",
					},
					Annotations: map[string]string{
						util.AnnotationPDBEvictionTimeout: "true",
					},
					UID: "test-uid-12345",
				},
				Spec: corev1.PodSpec{
					RuntimeClassName: &gvisorRuntime,
				},
			},
			subResource:     "eviction",
			expectedAllowed: true,
			expectedMessage: "skipping migration: prior migration timed out on PDB budget",
		},
		{
			name: "Trigger migration propagates explicit timeout annotation from pod",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "timeout-annotated-pod",
					Labels: map[string]string{
						"pod-migration.gke.io/enabled": "true",
					},
					Annotations: map[string]string{
						util.AnnotationMigrationTimeout: "25m",
					},
					UID: "test-uid-timeout-annotated",
				},
				Spec: corev1.PodSpec{
					RuntimeClassName: &gvisorRuntime,
					NodeName:         cordonedTestNode,
				},
			},
			initObjects: []client.Object{
				createPSP("psp-test-manual", "manual", "stop"),
			},
			subResource:        "eviction",
			expectedAllowed:    false,
			expectedStatusCode: 429,
			expectedMessage:    "migration job spawned",
			verifyPMJCreated:   true,
			expectedAnnotations: map[string]string{
				util.AnnotationMigrationTimeout: "25m0s",
			},
		},
		{
			name: "Trigger migration scales timeout for pod with memory request",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "large-memory-pod",
					Labels: map[string]string{
						"pod-migration.gke.io/enabled": "true",
					},
					UID: "test-uid-large-memory",
				},
				Spec: corev1.PodSpec{
					RuntimeClassName: &gvisorRuntime,
					NodeName:         cordonedTestNode,
					Containers: []corev1.Container{
						{
							Name: "redis",
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{
									corev1.ResourceMemory: resource.MustParse("16Gi"),
								},
							},
						},
					},
				},
			},
			initObjects: []client.Object{
				createPSP("psp-test-manual", "manual", "stop"),
			},
			subResource:        "eviction",
			expectedAllowed:    false,
			expectedStatusCode: 429,
			expectedMessage:    "migration job spawned",
			verifyPMJCreated:   true,
			expectedAnnotations: map[string]string{
				util.AnnotationMigrationTimeout: "15m27s",
			},
		},
		{
			name: "Trigger migration with malformed timeout annotation falls back to memory-request scaling",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "malformed-timeout-pod",
					Labels: map[string]string{
						"pod-migration.gke.io/enabled": "true",
					},
					Annotations: map[string]string{
						util.AnnotationMigrationTimeout: "invalid-duration",
					},
					UID: "test-uid-malformed-timeout",
				},
				Spec: corev1.PodSpec{
					RuntimeClassName: &gvisorRuntime,
					NodeName:         cordonedTestNode,
					Containers: []corev1.Container{
						{
							Name: "redis",
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{
									corev1.ResourceMemory: resource.MustParse("16Gi"),
								},
							},
						},
					},
				},
			},
			initObjects: []client.Object{
				createPSP("psp-test-manual", "manual", "stop"),
			},
			subResource:        "eviction",
			expectedAllowed:    false,
			expectedStatusCode: 429,
			expectedMessage:    "migration job spawned",
			verifyPMJCreated:   true,
			expectedAnnotations: map[string]string{
				util.AnnotationMigrationTimeout: "15m27s",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			_ = corev1.AddToScheme(scheme)
			_ = appsv1.AddToScheme(scheme)
			_ = batchv1.AddToScheme(scheme)
			_ = pmv1alpha1.AddToScheme(scheme)

			initObjs := append(tt.initObjects, tt.pod, cordonedNode(cordonedTestNode))
			fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(initObjs...).Build()
			recorder := record.NewFakeRecorder(10)

			var policy *eligibility.RuntimeClassPolicy
			if tt.runtimeClasses != "" {
				var err error
				if policy, err = eligibility.ParseRuntimeClassPolicy(tt.runtimeClasses); err != nil {
					t.Fatalf("invalid runtimeClasses %q: %v", tt.runtimeClasses, err)
				}
			}
			handler := &EvictionGate{Client: fakeClient, APIReader: fakeClient, Recorder: recorder, Eligibility: policy}

			req := admission.Request{}
			req.Namespace = tt.pod.Namespace
			req.Name = tt.pod.Name
			req.SubResource = tt.subResource

			resp := handler.Handle(context.Background(), req)

			if tt.expectedAllowed && !resp.Allowed {
				t.Errorf("Expected allowed, got denied: %s", resp.Result.Message)
			}

			if !tt.expectedAllowed && resp.Allowed {
				t.Errorf("Expected denied, got allowed")
			}

			if tt.expectedStatusCode != 0 {
				if resp.Result == nil {
					t.Errorf("Expected status code %d, but resp.Result is nil", tt.expectedStatusCode)
				} else if resp.Result.Code != tt.expectedStatusCode {
					t.Errorf("Expected status code %d, got %d", tt.expectedStatusCode, resp.Result.Code)
				}
			}

			if tt.expectedMessage != "" {
				gotMsg := ""
				if resp.Result != nil {
					gotMsg = resp.Result.Message
				}
				if gotMsg != tt.expectedMessage {
					t.Errorf("Expected message %q, got %q", tt.expectedMessage, gotMsg)
				}
			}

			gotNoPolicyWarn := false
			select {
			case ev := <-recorder.Events:
				if ev == "Warning MigrationSkippedNoPolicy Pod is opted into live migration, but no matching Ready manual+stop PodSnapshotPolicy was found; allowing cold eviction" {
					gotNoPolicyWarn = true
				} else {
					t.Errorf("Unexpected event recorded: %s", ev)
				}
			default:
			}
			if tt.expectNoPolicyWarn != gotNoPolicyWarn {
				t.Errorf("Expected expectNoPolicyWarn=%t, got %t", tt.expectNoPolicyWarn, gotNoPolicyWarn)
			}

			if tt.verifyPMJCreated {
				pmj := &pmv1alpha1.PodMigrationJob{}
				err := fakeClient.Get(context.Background(), client.ObjectKey{Namespace: tt.pod.Namespace, Name: util.FormatPMJName(tt.pod.Name, string(tt.pod.UID))}, pmj)
				if err != nil {
					t.Errorf("Failed to find expected PodMigrationJob: %v", err)
				}
				// Verify standardized trigger-source and policy-provenance stamps
				if pmj.Labels[util.LabelTriggerSource] != util.TriggerSourceEviction {
					t.Errorf("Expected label %s=%s, got %s", util.LabelTriggerSource, util.TriggerSourceEviction, pmj.Labels[util.LabelTriggerSource])
				}
				if pmj.Annotations[util.AnnotationTriggerSource] != util.TriggerSourceEviction {
					t.Errorf("Expected annotation %s=%s, got %s", util.AnnotationTriggerSource, util.TriggerSourceEviction, pmj.Annotations[util.AnnotationTriggerSource])
				}
				if pmj.Annotations[util.AnnotationPodSnapshotPolicy] != "psp-test-manual" {
					t.Errorf("Expected annotation %s=psp-test-manual, got %s", util.AnnotationPodSnapshotPolicy, pmj.Annotations[util.AnnotationPodSnapshotPolicy])
				}
				// Without a registry, GKE Pod Snapshots serves the job.
				if pmj.Annotations[engine.AnnotationEngine] != engine.GKEPodSnapshotsName {
					t.Errorf("Expected annotation %s=%s, got %s", engine.AnnotationEngine, engine.GKEPodSnapshotsName, pmj.Annotations[engine.AnnotationEngine])
				}
				for k, v := range tt.expectedLabels {
					if pmj.Labels[k] != v {
						t.Errorf("Expected label %s=%s, got %s", k, v, pmj.Labels[k])
					}
				}
				for k, v := range tt.expectedAnnotations {
					if pmj.Annotations[k] != v {
						t.Errorf("Expected annotation %s=%s, got %s", k, v, pmj.Annotations[k])
					}
				}
				// Verify that PodSnapshot was NOT created in the webhook
				psList := &unstructured.UnstructuredList{}
				psList.SetGroupVersionKind(schema.GroupVersionKind{
					Group:   "podsnapshot.gke.io",
					Version: "v1",
					Kind:    "PodSnapshotList",
				})
				err = fakeClient.List(context.Background(), psList, client.InNamespace(tt.pod.Namespace))
				if err == nil && len(psList.Items) > 0 {
					t.Errorf("Expected no PodSnapshot to be created by webhook, but found %d", len(psList.Items))
				}
			}
		})
	}
}

func TestEvictionGate_APIReaderFallback(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	namespace := "default"
	podName := "test-pod"
	podUID := "uid1234"
	gvisorRuntime := "gvisor"
	jobName := util.FormatPMJName(podName, podUID)

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      podName,
			UID:       types.UID(podUID),
			Labels: map[string]string{
				"pod-migration.gke.io/enabled": "true",
			},
		},
		Spec: corev1.PodSpec{
			RuntimeClassName: &gvisorRuntime,
			NodeName:         cordonedTestNode,
		},
	}

	createPSP := func(name, triggerType, postCheckpoint string) *unstructured.Unstructured {
		psp := &unstructured.Unstructured{}
		psp.SetGroupVersionKind(schema.GroupVersionKind{
			Group:   "podsnapshot.gke.io",
			Version: "v1",
			Kind:    "PodSnapshotPolicy",
		})
		psp.SetName(name)
		psp.SetNamespace(namespace)
		psp.Object["spec"] = map[string]interface{}{
			"selector": map[string]interface{}{
				"matchExpressions": []interface{}{
					map[string]interface{}{
						"key":      "pod-migration.gke.io/enabled",
						"operator": "In",
						"values":   []interface{}{"true"},
					},
				},
			},
			"triggerConfig": map[string]interface{}{
				"type":           triggerType,
				"postCheckpoint": postCheckpoint,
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
		return psp
	}

	psp := createPSP("psp-test-manual", "manual", "stop")

	pmj := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      jobName,
		},
		Spec: pmv1alpha1.PodMigrationJobSpec{
			PodRef:       corev1.LocalObjectReference{Name: podName},
			TargetPodUID: podUID,
		},
		Status: pmv1alpha1.PodMigrationJobStatus{
			Phase: pmv1alpha1.PodMigrationJobPhaseSnapshotting,
		},
	}

	req := admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace:   namespace,
			Name:        podName,
			SubResource: "eviction",
		},
	}

	t.Run("Cache miss with live hit", func(t *testing.T) {
		// Omit PMJ from fakeClient (simulating cache lag), but include in fakeAPIReader
		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod, psp).Build()
		fakeAPIReader := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod, psp, pmj).Build()

		handler := &EvictionGate{
			Client:    fakeClient,
			APIReader: fakeAPIReader,
		}

		resp := handler.Handle(context.Background(), req)
		if resp.Allowed {
			t.Fatalf("Expected eviction to be denied (429), got allowed")
		}
		if resp.Result == nil || resp.Result.Code != http.StatusTooManyRequests {
			t.Fatalf("Expected status code 429, got: %+v", resp.Result)
		}
		expectedMsg := "migration job in progress: status " + string(pmv1alpha1.PodMigrationJobPhaseSnapshotting)
		if resp.Result.Message != expectedMsg {
			t.Errorf("Expected message %q, got %q", expectedMsg, resp.Result.Message)
		}

		// Verify no duplicate PMJ was created in fakeClient
		pmjInClient := &pmv1alpha1.PodMigrationJob{}
		err := fakeClient.Get(context.Background(), client.ObjectKey{Namespace: namespace, Name: jobName}, pmjInClient)
		if err == nil || !apierrors.IsNotFound(err) {
			t.Errorf("Expected PMJ to not exist in Client cache, got err: %v", err)
		}
	})

	t.Run("Create race condition with IsAlreadyExists", func(t *testing.T) {
		clientWithRace := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod, psp, cordonedNode(cordonedTestNode)).WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, client client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*pmv1alpha1.PodMigrationJob); ok {
					return apierrors.NewAlreadyExists(schema.GroupResource{Group: "podmigration.gke.io", Resource: "podmigrationjobs"}, obj.GetName())
				}
				return client.Create(ctx, obj, opts...)
			},
		}).Build()

		handler := &EvictionGate{
			Client:    clientWithRace,
			APIReader: clientWithRace,
		}

		resp := handler.Handle(context.Background(), req)
		if resp.Allowed {
			t.Fatalf("Expected eviction to be denied (429), got allowed")
		}
		if resp.Result == nil || resp.Result.Code != http.StatusTooManyRequests {
			t.Fatalf("Expected status code 429, got: %+v", resp.Result)
		}
		expectedMsg := "migration job already exists, retrying"
		if resp.Result.Message != expectedMsg {
			t.Errorf("Expected message %q, got %q", expectedMsg, resp.Result.Message)
		}
	})
}

func TestEvictionGate_PropagatesControllerRevisionHashLabel(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	namespace := "default"
	podName := "sts-web-0"
	podUID := "uid-sts-web-0"

	gvisorRuntime := "gvisor"
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      podName,
			UID:       types.UID(podUID),
			Labels: map[string]string{
				"pod-migration.gke.io/enabled": "true",
				"app":                          "sts-web",
				"controller-revision-hash":     "sts-web-6b7f8c9d4",
			},
			OwnerReferences: []metav1.OwnerReference{
				{
					Kind:       "StatefulSet",
					Name:       "sts-web",
					UID:        types.UID("uid-sts-parent"),
					Controller: ptr(true),
				},
			},
		},
		Spec: corev1.PodSpec{
			RuntimeClassName: &gvisorRuntime,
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
	psp.SetName("psp-sts")
	psp.SetNamespace(namespace)
	psp.Object["spec"] = map[string]interface{}{
		"selector": map[string]interface{}{
			"matchLabels": map[string]interface{}{
				"app": "sts-web",
			},
		},
		"triggerConfig": map[string]interface{}{
			"type":           "manual",
			"postCheckpoint": "stop",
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

	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      "sts-web",
			UID:       types.UID("uid-sts-parent"),
		},
		Spec: appsv1.StatefulSetSpec{
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					"app": "sts-web",
				},
			},
		},
	}

	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod, sts, psp).Build()

	handler := &EvictionGate{
		Client:    fakeClient,
		APIReader: fakeClient,
		decoder:   admission.NewDecoder(scheme),
	}

	resp := handler.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace:   namespace,
			Name:        podName,
			SubResource: "eviction",
		},
	})
	if resp.Allowed {
		t.Fatalf("Expected initial eviction to create PMJ and return 429, got allowed")
	}

	jobName := util.FormatPMJName(podName, podUID)
	createdJob := &pmv1alpha1.PodMigrationJob{}
	if err := fakeClient.Get(context.Background(), client.ObjectKey{Namespace: namespace, Name: jobName}, createdJob); err != nil {
		t.Fatalf("Expected PMJ %s to be created, got error: %v", jobName, err)
	}
	if got := createdJob.Labels[util.LabelControllerRevisionHash]; got != "sts-web-6b7f8c9d4" {
		t.Fatalf("Expected PMJ label %s=%q, got %q", util.LabelControllerRevisionHash, "sts-web-6b7f8c9d4", got)
	}
}

func TestEvictionGate_UnsatisfiedReadinessGate_SkipsMigration(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)
	gvisorRuntime := "gvisor"
	namespace := "default"
	podName := "ws-dev-0"
	podUID := "uid-ws-001"
	gateType := corev1.PodConditionType("snapshot.workspaces.gke.io/active")

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      podName,
			UID:       types.UID(podUID),
			Labels: map[string]string{
				"pod-migration.gke.io/enabled": "true",
			},
		},
		Spec: corev1.PodSpec{
			RuntimeClassName: &gvisorRuntime,
			ReadinessGates: []corev1.PodReadinessGate{
				{ConditionType: gateType},
			},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{
				{
					Type:   gateType,
					Status: corev1.ConditionFalse,
					Reason: "CheckpointingInProgress",
				},
			},
		},
	}

	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod).Build()
	handler := &EvictionGate{
		Client:    fakeClient,
		APIReader: fakeClient,
		decoder:   admission.NewDecoder(scheme),
	}

	resp := handler.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace:   namespace,
			Name:        podName,
			SubResource: "eviction",
		},
	})
	if !resp.Allowed {
		t.Fatalf("Expected eviction to be allowed without creating PMJ when readiness gate is False, got denied: %v", resp.Result)
	}

	pmjList := &pmv1alpha1.PodMigrationJobList{}
	if err := fakeClient.List(context.Background(), pmjList); err != nil {
		t.Fatalf("Failed to list PMJs: %v", err)
	}
	if len(pmjList.Items) != 0 {
		t.Fatalf("Expected 0 PMJs when readiness gate is unsatisfied, got %d", len(pmjList.Items))
	}
}

func TestEvictionGate_OperatorOwned_RayHead_CreatesPMJ(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	gvisorRuntime := "gvisor"
	namespace := "default"
	podName := "sample-ray-head-001"
	podUID := "uid-ray-head-001"
	clusterName := "sample-ray"
	clusterKind := "RayCluster"
	clusterUID := "ray-uid-111"
	isController := true

	createPSP := func(name, triggerType, postCheckpoint string) *unstructured.Unstructured {
		psp := &unstructured.Unstructured{}
		psp.SetGroupVersionKind(schema.GroupVersionKind{
			Group:   "podsnapshot.gke.io",
			Version: "v1",
			Kind:    "PodSnapshotPolicy",
		})
		psp.SetName(name)
		psp.SetNamespace(namespace)
		psp.Object["spec"] = map[string]interface{}{
			"selector": map[string]interface{}{
				"matchExpressions": []interface{}{
					map[string]interface{}{
						"key":      "pod-migration.gke.io/enabled",
						"operator": "In",
						"values":   []interface{}{"true"},
					},
				},
			},
			"triggerConfig": map[string]interface{}{
				"type":           triggerType,
				"postCheckpoint": postCheckpoint,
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
		return psp
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      podName,
			UID:       types.UID(podUID),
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
		Spec: corev1.PodSpec{
			RuntimeClassName: &gvisorRuntime,
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
		},
	}

	psp := createPSP("sample-ray-psp", "manual", "stop")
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
	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod, psp, rayCluster).Build()
	recorder := record.NewFakeRecorder(10)
	handler := &EvictionGate{
		Client:    fakeClient,
		APIReader: fakeClient,
		Recorder:  recorder,
		decoder:   admission.NewDecoder(scheme),
	}

	resp := handler.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace:   namespace,
			Name:        podName,
			SubResource: "eviction",
		},
	})

	if resp.Allowed {
		t.Fatalf("Expected eviction to be denied (429) for valid RayCluster head pod, got allowed: %v", resp.Result)
	}

	pmjList := &pmv1alpha1.PodMigrationJobList{}
	if err := fakeClient.List(context.Background(), pmjList); err != nil {
		t.Fatalf("Failed to list PMJs: %v", err)
	}
	if len(pmjList.Items) != 1 {
		t.Fatalf("Expected 1 PMJ for Ray head, got %d", len(pmjList.Items))
	}

	job := pmjList.Items[0]
	if job.Labels[util.LabelParentName] != clusterName || job.Labels[util.LabelParentKind] != clusterKind || job.Labels[util.LabelParentUID] != clusterUID {
		t.Errorf("PMJ parent labels mismatch: got name=%q, kind=%q, uid=%q",
			job.Labels[util.LabelParentName], job.Labels[util.LabelParentKind], job.Labels[util.LabelParentUID])
	}
	expectedReplicaKey := "ray.io/group=headgroup,ray.io/node-type=head"
	if job.Annotations[util.AnnotationReplicaIdentityKey] != expectedReplicaKey {
		t.Errorf("PMJ replica identity annotation mismatch: got %q, want %q",
			job.Annotations[util.AnnotationReplicaIdentityKey], expectedReplicaKey)
	}
}

func TestEvictionGate_OperatorOwned_OwnerForbidden_AllowsColdEvictionWithoutDegradingToBare(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	gvisorRuntime := "gvisor"
	namespace := "default"
	podName := "sample-ray-head-001"
	podUID := "uid-ray-head-001"
	clusterName := "sample-ray"
	clusterKind := "RayCluster"
	clusterUID := "ray-uid-111"
	isController := true

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      podName,
			UID:       types.UID(podUID),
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
		Spec: corev1.PodSpec{
			RuntimeClassName: &gvisorRuntime,
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
		},
	}

	baseClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod).Build()
	// Interceptor returns 403 Forbidden on the operator CRD lookup
	fakeClient := interceptor.NewClient(baseClient, interceptor.Funcs{
		Get: func(ctx context.Context, client client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if key.Name == clusterName {
				return apierrors.NewForbidden(schema.GroupResource{Group: "ray.io", Resource: "rayclusters"}, key.Name, nil)
			}
			return client.Get(ctx, key, obj, opts...)
		},
	})

	recorder := record.NewFakeRecorder(10)
	handler := &EvictionGate{
		Client:    fakeClient,
		APIReader: fakeClient,
		Recorder:  recorder,
		decoder:   admission.NewDecoder(scheme),
	}

	beforeMetric := testutil.ToFloat64(metrics.SkippedMigrationsTotal.WithLabelValues("owner_unreadable", "gke-pod-snapshots"))

	resp := handler.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace:   namespace,
			Name:        podName,
			SubResource: "eviction",
		},
	})

	if !resp.Allowed {
		t.Fatalf("Expected cold eviction to be allowed when operator owner is 403 Forbidden, got denied: %v", resp.Result)
	}

	// Verify MigrationSkippedOwnerUnreadable warning event was recorded
	select {
	case event := <-recorder.Events:
		if !strings.Contains(event, "MigrationSkippedOwnerUnreadable") {
			t.Errorf("Expected MigrationSkippedOwnerUnreadable event, got %q", event)
		}
	default:
		t.Fatalf("Expected warning event to be emitted on 403 owner read, got none")
	}

	// Verify eviction owner_unreadable metric was incremented
	if got := testutil.ToFloat64(metrics.SkippedMigrationsTotal.WithLabelValues("owner_unreadable", "gke-pod-snapshots")); got != beforeMetric+1 {
		t.Errorf("Expected SkippedMigrationsTotal[owner_unreadable, gke-pod-snapshots] to increment by 1, got %v (before=%v)", got, beforeMetric)
	}

	// Verify no PMJ was created (must NOT degrade to bare pod PMJ!)
	pmjList := &pmv1alpha1.PodMigrationJobList{}
	if err := baseClient.List(context.Background(), pmjList); err != nil {
		t.Fatalf("Failed to list PMJs: %v", err)
	}
	if len(pmjList.Items) != 0 {
		t.Fatalf("Expected 0 PMJs created (must not degrade to bare pod!), got %d: %+v", len(pmjList.Items), pmjList.Items)
	}
}

func TestEvictionGate_OperatorOwned_OwnerNoMatch_AllowsColdEvictionWithoutDegradingToBare(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	gvisorRuntime := "gvisor"
	namespace := "default"
	podName := "sample-ray-head-001"
	podUID := "uid-ray-head-001"
	clusterName := "sample-ray"
	clusterKind := "RayCluster"
	clusterUID := "ray-uid-111"
	isController := true

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      podName,
			UID:       types.UID(podUID),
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
		Spec: corev1.PodSpec{
			RuntimeClassName: &gvisorRuntime,
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
		},
	}

	baseClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod).Build()
	fakeClient := interceptor.NewClient(baseClient, interceptor.Funcs{
		Get: func(ctx context.Context, client client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if key.Name == clusterName {
				return &meta.NoKindMatchError{GroupKind: schema.GroupKind{Group: "ray.io", Kind: "RayCluster"}}
			}
			return client.Get(ctx, key, obj, opts...)
		},
	})

	recorder := record.NewFakeRecorder(10)
	handler := &EvictionGate{
		Client:    fakeClient,
		APIReader: fakeClient,
		Recorder:  recorder,
		decoder:   admission.NewDecoder(scheme),
	}

	resp := handler.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace:   namespace,
			Name:        podName,
			SubResource: "eviction",
		},
	})

	if !resp.Allowed {
		t.Fatalf("Expected cold eviction to be allowed when operator CRD is not matched, got denied: %v", resp.Result)
	}

	select {
	case event := <-recorder.Events:
		if !strings.Contains(event, "MigrationSkippedOwnerUnreadable") {
			t.Errorf("Expected MigrationSkippedOwnerUnreadable event, got %q", event)
		}
	default:
		t.Fatalf("Expected warning event to be emitted on NoMatch owner read, got none")
	}

	pmjList := &pmv1alpha1.PodMigrationJobList{}
	if err := baseClient.List(context.Background(), pmjList); err != nil {
		t.Fatalf("Failed to list PMJs: %v", err)
	}
	if len(pmjList.Items) != 0 {
		t.Fatalf("Expected 0 PMJs created (must not degrade to bare pod!), got %d: %+v", len(pmjList.Items), pmjList.Items)
	}
}

func TestEvictionGate_OperatorOwned_AmbiguousSiblingWorker_AllowsColdEviction(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	gvisorRuntime := "gvisor"
	namespace := "default"
	podName := "sample-ray-worker-1"
	podUID := "uid-ray-worker-001"
	siblingName := "sample-ray-worker-2"
	siblingUID := "uid-ray-worker-002"
	clusterName := "sample-ray"
	clusterKind := "RayCluster"
	clusterUID := "ray-uid-111"
	isController := true

	createPSP := func(name, triggerType, postCheckpoint string) *unstructured.Unstructured {
		psp := &unstructured.Unstructured{}
		psp.SetGroupVersionKind(schema.GroupVersionKind{
			Group:   "podsnapshot.gke.io",
			Version: "v1",
			Kind:    "PodSnapshotPolicy",
		})
		psp.SetName(name)
		psp.SetNamespace(namespace)
		psp.Object["spec"] = map[string]interface{}{
			"selector": map[string]interface{}{
				"matchExpressions": []interface{}{
					map[string]interface{}{
						"key":      "pod-migration.gke.io/enabled",
						"operator": "In",
						"values":   []interface{}{"true"},
					},
				},
			},
			"triggerConfig": map[string]interface{}{
				"type":           triggerType,
				"postCheckpoint": postCheckpoint,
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
		return psp
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      podName,
			UID:       types.UID(podUID),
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
		Spec: corev1.PodSpec{
			RuntimeClassName: &gvisorRuntime,
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
		},
	}

	sibling := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      siblingName,
			UID:       types.UID(siblingUID),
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
		Spec: corev1.PodSpec{
			RuntimeClassName: &gvisorRuntime,
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
		},
	}

	psp := createPSP("sample-ray-psp", "manual", "stop")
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
	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod, sibling, psp, rayCluster).Build()
	recorder := record.NewFakeRecorder(10)
	handler := &EvictionGate{
		Client:    fakeClient,
		APIReader: fakeClient,
		Recorder:  recorder,
		decoder:   admission.NewDecoder(scheme),
	}

	resp := handler.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace:   namespace,
			Name:        podName,
			SubResource: "eviction",
		},
	})

	if !resp.Allowed {
		t.Fatalf("Expected eviction to be allowed (cold eviction) for ambiguous worker pod, got denied: %v", resp.Result)
	}

	pmjList := &pmv1alpha1.PodMigrationJobList{}
	if err := fakeClient.List(context.Background(), pmjList); err != nil {
		t.Fatalf("Failed to list PMJs: %v", err)
	}
	if len(pmjList.Items) != 0 {
		t.Fatalf("Expected 0 PMJs created for ambiguous worker pod, got %d", len(pmjList.Items))
	}

	// Verify Warning event emitted
	select {
	case event := <-recorder.Events:
		if event != "Warning MigrationSkippedAmbiguousReplicaKey Operator-owned pod replica identity \"ray.io/group=workergroup,ray.io/node-type=worker\" is shared with sibling pod sample-ray-worker-2; refusing migration and allowing cold eviction" {
			t.Errorf("Unexpected event: %s", event)
		}
	default:
		t.Errorf("Expected MigrationSkippedAmbiguousReplicaKey event, but none was recorded")
	}
}

func TestEvictionGate_OperatorOwned_NoReplicaKey_AllowsColdEviction(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	gvisorRuntime := "gvisor"
	namespace := "default"
	podName := "custom-worker-xyz"
	podUID := "uid-custom-001"
	isController := true

	createPSP := func(name, triggerType, postCheckpoint string) *unstructured.Unstructured {
		psp := &unstructured.Unstructured{}
		psp.SetGroupVersionKind(schema.GroupVersionKind{
			Group:   "podsnapshot.gke.io",
			Version: "v1",
			Kind:    "PodSnapshotPolicy",
		})
		psp.SetName(name)
		psp.SetNamespace(namespace)
		psp.Object["spec"] = map[string]interface{}{
			"selector": map[string]interface{}{
				"matchExpressions": []interface{}{
					map[string]interface{}{
						"key":      "pod-migration.gke.io/enabled",
						"operator": "In",
						"values":   []interface{}{"true"},
					},
				},
			},
			"triggerConfig": map[string]interface{}{
				"type":           triggerType,
				"postCheckpoint": postCheckpoint,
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
		return psp
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:    namespace,
			Name:         podName,
			GenerateName: "custom-worker-",
			UID:          types.UID(podUID),
			Labels: map[string]string{
				"pod-migration.gke.io/enabled": "true",
			},
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: "custom.io/v1",
					Kind:       "CustomOperator",
					Name:       "custom-cr",
					UID:        "custom-uid-111",
					Controller: &isController,
				},
			},
		},
		Spec: corev1.PodSpec{
			RuntimeClassName: &gvisorRuntime,
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
		},
	}

	psp := createPSP("custom-psp", "manual", "stop")
	customCR := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "custom.io/v1",
			"kind":       "CustomOperator",
			"metadata": map[string]interface{}{
				"name":      "custom-cr",
				"namespace": namespace,
				"uid":       "custom-uid-111",
			},
		},
	}
	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod, psp, customCR).Build()
	recorder := record.NewFakeRecorder(10)
	handler := &EvictionGate{
		Client:    fakeClient,
		APIReader: fakeClient,
		Recorder:  recorder,
		decoder:   admission.NewDecoder(scheme),
	}

	resp := handler.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace:   namespace,
			Name:        podName,
			SubResource: "eviction",
		},
	})

	if !resp.Allowed {
		t.Fatalf("Expected eviction to be allowed (cold eviction) when operator pod has no replica key, got denied: %v", resp.Result)
	}

	pmjList := &pmv1alpha1.PodMigrationJobList{}
	if err := fakeClient.List(context.Background(), pmjList); err != nil {
		t.Fatalf("Failed to list PMJs: %v", err)
	}
	if len(pmjList.Items) != 0 {
		t.Fatalf("Expected 0 PMJs created when operator pod has no replica key, got %d", len(pmjList.Items))
	}

	select {
	case event := <-recorder.Events:
		if event != "Warning MigrationSkippedNoReplicaKey Pod is owned by operator CustomOperator/custom-cr but has no resolvable replica identity key; allowing cold eviction" {
			t.Errorf("Unexpected event: %s", event)
		}
	default:
		t.Errorf("Expected MigrationSkippedNoReplicaKey event, but none was recorded")
	}
}

func TestEvictionGate_OperatorOwned_StableName_CreatesPMJ(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	gvisorRuntime := "gvisor"
	namespace := "default"
	podName := "pytorch-worker-0"
	podUID := "uid-pytorch-001"
	parentName := "pytorch-job-sample"
	parentKind := "PyTorchJob"
	parentUID := "pytorch-uid-123"
	isController := true

	createPSP := func(name, triggerType, postCheckpoint string) *unstructured.Unstructured {
		psp := &unstructured.Unstructured{}
		psp.SetGroupVersionKind(schema.GroupVersionKind{
			Group:   "podsnapshot.gke.io",
			Version: "v1",
			Kind:    "PodSnapshotPolicy",
		})
		psp.SetName(name)
		psp.SetNamespace(namespace)
		psp.Object["spec"] = map[string]interface{}{
			"selector": map[string]interface{}{
				"matchExpressions": []interface{}{
					map[string]interface{}{
						"key":      "pod-migration.gke.io/enabled",
						"operator": "In",
						"values":   []interface{}{"true"},
					},
				},
			},
			"triggerConfig": map[string]interface{}{
				"type":           triggerType,
				"postCheckpoint": postCheckpoint,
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
		return psp
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:    namespace,
			Name:         podName,
			GenerateName: "", // Stable name!
			UID:          types.UID(podUID),
			Labels: map[string]string{
				"pod-migration.gke.io/enabled": "true",
			},
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: "kubeflow.org/v1",
					Kind:       parentKind,
					Name:       parentName,
					UID:        types.UID(parentUID),
					Controller: &isController,
				},
			},
		},
		Spec: corev1.PodSpec{
			RuntimeClassName: &gvisorRuntime,
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
		},
	}

	psp := createPSP("pytorch-psp", "manual", "stop")
	pytorchJob := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kubeflow.org/v1",
			"kind":       parentKind,
			"metadata": map[string]interface{}{
				"name":      parentName,
				"namespace": namespace,
				"uid":       parentUID,
			},
		},
	}
	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod, psp, pytorchJob).Build()
	recorder := record.NewFakeRecorder(10)
	handler := &EvictionGate{
		Client:    fakeClient,
		APIReader: fakeClient,
		Recorder:  recorder,
		decoder:   admission.NewDecoder(scheme),
	}

	resp := handler.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace:   namespace,
			Name:        podName,
			SubResource: "eviction",
		},
	})

	if resp.Allowed {
		t.Fatalf("Expected eviction to be denied (429) for stable-name operator pod, got allowed: %v", resp.Result)
	}

	pmjList := &pmv1alpha1.PodMigrationJobList{}
	if err := fakeClient.List(context.Background(), pmjList); err != nil {
		t.Fatalf("Failed to list PMJs: %v", err)
	}
	if len(pmjList.Items) != 1 {
		t.Fatalf("Expected 1 PMJ for stable-name operator pod, got %d", len(pmjList.Items))
	}

	job := pmjList.Items[0]
	expectedKey := "pod-name=" + podName
	if job.Annotations[util.AnnotationReplicaIdentityKey] != expectedKey {
		t.Errorf("expected replica key %q, got %q", expectedKey, job.Annotations[util.AnnotationReplicaIdentityKey])
	}
}

func TestEvictionGate_OperatorOwned_InFlightReplicaKey_Refused(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	gvisorRuntime := "gvisor"
	namespace := "default"
	podName := "sample-ray-head-002"
	podUID := "uid-ray-head-002"
	clusterName := "sample-ray"
	clusterKind := "RayCluster"
	clusterUID := "ray-uid-111"
	isController := true
	headReplicaKey := "ray.io/group=headgroup,ray.io/node-type=head"

	createPSP := func(name, triggerType, postCheckpoint string) *unstructured.Unstructured {
		psp := &unstructured.Unstructured{}
		psp.SetGroupVersionKind(schema.GroupVersionKind{
			Group:   "podsnapshot.gke.io",
			Version: "v1",
			Kind:    "PodSnapshotPolicy",
		})
		psp.SetName(name)
		psp.SetNamespace(namespace)
		psp.Object["spec"] = map[string]interface{}{
			"selector": map[string]interface{}{
				"matchExpressions": []interface{}{
					map[string]interface{}{
						"key":      "pod-migration.gke.io/enabled",
						"operator": "In",
						"values":   []interface{}{"true"},
					},
				},
			},
			"triggerConfig": map[string]interface{}{
				"type":           triggerType,
				"postCheckpoint": postCheckpoint,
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
		return psp
	}

	// Active PMJ already in flight for this parent and replica key!
	existingPMJ := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pmj-sample-ray-head-001",
			Namespace: namespace,
			Labels: map[string]string{
				util.LabelParentName: clusterName,
				util.LabelParentKind: clusterKind,
				util.LabelParentUID:  clusterUID,
			},
			Annotations: map[string]string{
				util.AnnotationReplicaIdentityKey: headReplicaKey,
			},
		},
		Spec: pmv1alpha1.PodMigrationJobSpec{
			PodRef:       corev1.LocalObjectReference{Name: "sample-ray-head-001"},
			TargetPodUID: "uid-ray-head-001",
		},
		Status: pmv1alpha1.PodMigrationJobStatus{
			Phase: pmv1alpha1.PodMigrationJobPhaseEvicting,
		},
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      podName,
			UID:       types.UID(podUID),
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
		Spec: corev1.PodSpec{
			RuntimeClassName: &gvisorRuntime,
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
		},
	}

	psp := createPSP("sample-ray-psp", "manual", "stop")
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
	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod, existingPMJ, psp, rayCluster).Build()
	recorder := record.NewFakeRecorder(10)
	handler := &EvictionGate{
		Client:    fakeClient,
		APIReader: fakeClient,
		Recorder:  recorder,
		decoder:   admission.NewDecoder(scheme),
	}

	resp := handler.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace:   namespace,
			Name:        podName,
			SubResource: "eviction",
		},
	})

	if !resp.Allowed {
		t.Fatalf("Expected eviction to be allowed (cold eviction) when PMJ is already in flight for replica key, got denied: %v", resp.Result)
	}

	select {
	case event := <-recorder.Events:
		if event != "Warning MigrationSkippedAmbiguousReplicaKey Operator-owned pod replica identity \"ray.io/group=headgroup,ray.io/node-type=head\" is already in-flight under migration job pmj-sample-ray-head-001; refusing migration and allowing cold eviction" {
			t.Errorf("Unexpected event: %s", event)
		}
	default:
		t.Errorf("Expected MigrationSkippedAmbiguousReplicaKey event, but none was recorded")
	}
}

func TestEvictionGate_VPAUpdaterCaller(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	namespace := "default"
	podName := "vpa-evicted-pod"
	gvisorRuntime := "gvisor"

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      podName,
			Namespace: namespace,
			Labels: map[string]string{
				"app":                          "worker",
				"pod-migration.gke.io/enabled": "true",
			},
		},
		Spec: corev1.PodSpec{
			RuntimeClassName: &gvisorRuntime,
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
		},
	}

	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod).Build()
	recorder := record.NewFakeRecorder(10)
	handler := &EvictionGate{
		Client:            fakeClient,
		APIReader:         fakeClient,
		Recorder:          recorder,
		VPAUpdaterCallers: []string{"system:serviceaccount:kube-system:vpa-updater", "custom-vpa-sa", "system:vpa-updater"},
		decoder:           admission.NewDecoder(scheme),
	}

	// 1. Caller matches VPAUpdaterCallers: allowed cold without creating a PMJ (#332).
	resp := handler.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace:   namespace,
			Name:        podName,
			SubResource: "eviction",
			UserInfo: authenticationv1.UserInfo{
				Username: "system:serviceaccount:kube-system:vpa-updater",
			},
		},
	})

	if !resp.Allowed {
		t.Fatalf("Expected VPA eviction to be allowed directly, got refused: %v", resp.Result)
	}
	if !strings.Contains(resp.Result.Message, "VPA updater") {
		t.Errorf("Expected response message to mention VPA updater, got: %q", resp.Result.Message)
	}

	// Verify no PMJ was created
	pmjList := &pmv1alpha1.PodMigrationJobList{}
	if err := fakeClient.List(context.Background(), pmjList); err != nil {
		t.Fatalf("Failed to list PMJs: %v", err)
	}
	if len(pmjList.Items) != 0 {
		t.Errorf("Expected 0 PMJs created for VPA updater eviction, got %d", len(pmjList.Items))
	}

	// Verify MigrationSkippedVPAResize warning event was emitted (#332)
	select {
	case event := <-recorder.Events:
		if !strings.Contains(event, "MigrationSkippedVPAResize") {
			t.Errorf("Expected MigrationSkippedVPAResize event, got: %q", event)
		}
	default:
		t.Errorf("Expected MigrationSkippedVPAResize event to be emitted on VPA bypass")
	}

	// 2. Caller does not bypass when a migration job is already in progress (#332 item 2).
	inProgressJobName := util.FormatPMJName(pod.Name, string(pod.UID))
	inProgressJob := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:      inProgressJobName,
			Namespace: namespace,
		},
		Status: pmv1alpha1.PodMigrationJobStatus{
			Phase: pmv1alpha1.PodMigrationJobPhaseSnapshotting,
		},
	}
	if err := fakeClient.Create(context.Background(), inProgressJob); err != nil {
		t.Fatalf("failed to create in-progress PMJ: %v", err)
	}

	respInProgress := handler.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace:   namespace,
			Name:        podName,
			SubResource: "eviction",
			UserInfo: authenticationv1.UserInfo{
				Username: "system:serviceaccount:kube-system:vpa-updater",
			},
		},
	})
	if respInProgress.Allowed {
		t.Errorf("Expected VPA eviction to be rejected with 429 when PMJ is in Snapshotting, got allowed")
	}
	if respInProgress.Result.Code != http.StatusTooManyRequests {
		t.Errorf("Expected 429 TooManyRequests, got %d: %v", respInProgress.Result.Code, respInProgress.Result.Message)
	}

	// 3. Caller does not bypass when a replacement pod is still being restored by its migration job (#162 / #332 item 2).
	restoringPodName := "restoring-replacement-pod"
	restoringJobName := "pmj-restoring-origin"
	restoringPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      restoringPodName,
			Namespace: namespace,
			UID:       types.UID("restoring-pod-uid-456"),
			Annotations: map[string]string{
				util.AnnotationAssignedPMJ: restoringJobName,
			},
			Labels: map[string]string{
				"app":                          "worker",
				"pod-migration.gke.io/enabled": "true",
			},
		},
		Spec: corev1.PodSpec{
			RuntimeClassName: &gvisorRuntime,
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodPending,
		},
	}
	restoringPMJ := &pmv1alpha1.PodMigrationJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:      restoringJobName,
			Namespace: namespace,
		},
		Status: pmv1alpha1.PodMigrationJobStatus{
			Phase: pmv1alpha1.PodMigrationJobPhaseRestoring,
		},
	}
	if err := fakeClient.Create(context.Background(), restoringPod); err != nil {
		t.Fatalf("failed to create restoring pod: %v", err)
	}
	if err := fakeClient.Create(context.Background(), restoringPMJ); err != nil {
		t.Fatalf("failed to create restoring PMJ: %v", err)
	}

	respRestoring := handler.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace:   namespace,
			Name:        restoringPodName,
			SubResource: "eviction",
			UserInfo: authenticationv1.UserInfo{
				Username: "system:serviceaccount:kube-system:vpa-updater",
			},
		},
	})
	if respRestoring.Allowed {
		t.Errorf("Expected VPA eviction of restoring replacement pod to be rejected with 429, got allowed")
	}
	if respRestoring.Result.Code != http.StatusTooManyRequests {
		t.Errorf("Expected 429 TooManyRequests for restoring pod eviction, got %d: %v", respRestoring.Result.Code, respRestoring.Result.Message)
	}
	if !strings.Contains(respRestoring.Result.Message, "still being restored by migration job") {
		t.Errorf("Expected response message to mention pod is still being restored, got: %q", respRestoring.Result.Message)
	}

	// 4. Different user does NOT match VPAUpdaterCallers.
	if handler.isVPAUpdaterCaller("system:serviceaccount:kube-system:generic-drainer") {
		t.Errorf("isVPAUpdaterCaller returned true for generic-drainer, want false")
	}
	if !handler.isVPAUpdaterCaller("custom-vpa-sa") {
		t.Errorf("isVPAUpdaterCaller returned false for custom-vpa-sa, want true")
	}
	if !handler.isVPAUpdaterCaller("system:vpa-updater") {
		t.Errorf("isVPAUpdaterCaller returned false for system:vpa-updater, want true")
	}
}

func TestHasInfeasibleUpsize(t *testing.T) {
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
			Status: corev1.PodStatus{
				ContainerStatuses: []corev1.ContainerStatus{
					{
						Name: "worker",
						Resources: &corev1.ResourceRequirements{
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

	// 1. No resize status/condition -> returns false
	if hasInfeasibleUpsize(podWith(nil)) {
		t.Errorf("expected pod without resize status/condition to return false")
	}

	// 2. Status.Resize == Infeasible with spec upsize -> returns true (#349)
	pInfeasible := podWith(func(p *corev1.Pod) {
		p.Status.Resize = corev1.PodResizeStatusInfeasible
		p.Spec.Containers[0].Resources.Limits[corev1.ResourceMemory] = resource.MustParse("4Gi")
	})
	if !hasInfeasibleUpsize(pInfeasible) {
		t.Errorf("expected Infeasible upsize to return true")
	}

	// 3. Condition PodResizePending with Reason: Deferred -> returns false (Deferred restarts cold, #349)
	pDeferred := podWith(func(p *corev1.Pod) {
		p.Status.Conditions = []corev1.PodCondition{
			{Type: corev1.PodResizePending, Status: corev1.ConditionTrue, Reason: "Deferred"},
		}
		p.Spec.Containers[0].Resources.Limits[corev1.ResourceCPU] = resource.MustParse("2")
	})
	if hasInfeasibleUpsize(pDeferred) {
		t.Errorf("expected Deferred resize to return false (restart cold)")
	}

	// 4. Infeasible but downscale (spec memory limit 1Gi < status 2Gi) -> returns false (#349 invariant 3)
	pDown := podWith(func(p *corev1.Pod) {
		p.Status.Resize = corev1.PodResizeStatusInfeasible
		p.Spec.Containers[0].Resources.Limits[corev1.ResourceMemory] = resource.MustParse("1Gi")
	})
	if hasInfeasibleUpsize(pDown) {
		t.Errorf("expected Infeasible downscale to return false")
	}

	// 5. Infeasible upsize but container specifies RestartContainer -> returns false (#349 invariant 2)
	pRestart := podWith(func(p *corev1.Pod) {
		p.Status.Resize = corev1.PodResizeStatusInfeasible
		p.Spec.Containers[0].Resources.Limits[corev1.ResourceMemory] = resource.MustParse("4Gi")
		p.Spec.Containers[0].ResizePolicy = []corev1.ContainerResizePolicy{
			{ResourceName: corev1.ResourceMemory, RestartPolicy: corev1.RestartContainer},
		}
	})
	if hasInfeasibleUpsize(pRestart) {
		t.Errorf("expected RestartContainer policy to return false")
	}

	// 6. No limit in status -> limit added in spec -> returns false (#349 fail closed)
	pNoLim := podWith(func(p *corev1.Pod) {
		p.Status.Resize = corev1.PodResizeStatusInfeasible
		p.Status.ContainerStatuses[0].Resources.Limits = nil
		p.Spec.Containers[0].Resources.Limits = corev1.ResourceList{
			corev1.ResourceMemory: resource.MustParse("4Gi"),
		}
		p.Spec.Containers[0].Resources.Requests[corev1.ResourceMemory] = resource.MustParse("2Gi")
	})
	if hasInfeasibleUpsize(pNoLim) {
		t.Errorf("expected newly added limit to unlimited status to return false")
	}

	// 7. Init container downscale in spec -> returns false (#349)
	pInitDown := podWith(func(p *corev1.Pod) {
		p.Status.Resize = corev1.PodResizeStatusInfeasible
		p.Spec.Containers[0].Resources.Limits[corev1.ResourceMemory] = resource.MustParse("4Gi")
		p.Spec.InitContainers = []corev1.Container{
			{
				Name: "sidecar",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{
						corev1.ResourceMemory: resource.MustParse("64Mi"),
					},
				},
			},
		}
		p.Status.InitContainerStatuses = []corev1.ContainerStatus{
			{
				Name: "sidecar",
				Resources: &corev1.ResourceRequirements{
					Limits: corev1.ResourceList{
						corev1.ResourceMemory: resource.MustParse("512Mi"),
					},
				},
			},
		}
	})
	if hasInfeasibleUpsize(pInitDown) {
		t.Errorf("expected init container downscale to return false")
	}

	// 8. Nil pod
	if hasInfeasibleUpsize(nil) {
		t.Errorf("nil pod should return false")
	}
}

func TestEvictionGate_VPAUpdaterCaller_AllowsWarmRelocationForInfeasibleUpsize(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	_ = pmv1alpha1.AddToScheme(scheme)

	namespace := "default"
	podName := "infeasible-upsize-pod"
	gvisorRuntime := "gvisor"

	trueVal := true
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      podName,
			Namespace: namespace,
			UID:       types.UID("infeasible-pod-uid"),
			Labels: map[string]string{
				"app":                          "worker",
				"pod-migration.gke.io/enabled": "true",
			},
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: "apps/v1",
					Kind:       "ReplicaSet",
					Name:       "worker-rs",
					UID:        "worker-rs-uid",
					Controller: &trueVal,
				},
			},
		},
		Spec: corev1.PodSpec{
			RuntimeClassName: &gvisorRuntime,
			Containers: []corev1.Container{
				{
					Name: "app",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("1"),
							corev1.ResourceMemory: resource.MustParse("2Gi"),
						},
						Limits: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("2"),
							corev1.ResourceMemory: resource.MustParse("4Gi"),
						},
					},
				},
			},
		},
		Status: corev1.PodStatus{
			Phase:  corev1.PodRunning,
			Resize: corev1.PodResizeStatusInfeasible,
			ContainerStatuses: []corev1.ContainerStatus{
				{
					Name: "app",
					Resources: &corev1.ResourceRequirements{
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

	psp := &unstructured.Unstructured{}
	psp.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "podsnapshot.gke.io",
		Version: "v1",
		Kind:    "PodSnapshotPolicy",
	})
	psp.SetName("test-psp")
	psp.SetNamespace(namespace)
	psp.Object["spec"] = map[string]interface{}{
		"selector": map[string]interface{}{
			"matchExpressions": []interface{}{
				map[string]interface{}{
					"key":      "pod-migration.gke.io/enabled",
					"operator": "In",
					"values":   []interface{}{"true"},
				},
			},
		},
		"triggerConfig": map[string]interface{}{
			"type":           "manual",
			"postCheckpoint": "stop",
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

	workerRS := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "worker-rs",
			Namespace: namespace,
			UID:       types.UID("worker-rs-uid"),
		},
	}

	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod, psp, workerRS).Build()
	recorder := record.NewFakeRecorder(10)
	handler := &EvictionGate{
		Client:            fakeClient,
		APIReader:         fakeClient,
		Recorder:          recorder,
		VPAUpdaterCallers: []string{"system:serviceaccount:kube-system:vpa-updater"},
		decoder:           admission.NewDecoder(scheme),
	}

	// 1. Caller is VPA updater, pod is on GKE Pod Snapshots with an Infeasible upsize:
	// MUST NOT skip live migration; must deny with 429 and spawn PMJ to relocate to a larger node (#349).
	beforeVPAResizeMetric := testutil.ToFloat64(metrics.VPAResizeTriggeredTotal)
	resp := handler.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace:   namespace,
			Name:        podName,
			SubResource: "eviction",
			UserInfo: authenticationv1.UserInfo{
				Username: "system:serviceaccount:kube-system:vpa-updater",
			},
		},
	})

	if resp.Allowed {
		t.Fatalf("Expected VPA eviction with Infeasible upsize on GKE Pod Snapshots to be denied (migrated warm), got allowed cold: %v", resp.Result.Message)
	}
	if resp.Result.Code != http.StatusTooManyRequests {
		t.Errorf("Expected 429 TooManyRequests, got %d: %v", resp.Result.Code, resp.Result.Message)
	}

	// Verify PMJ was created
	pmjList := &pmv1alpha1.PodMigrationJobList{}
	if err := fakeClient.List(context.Background(), pmjList); err != nil {
		t.Fatalf("Failed to list PMJs: %v", err)
	}
	if len(pmjList.Items) != 1 {
		t.Fatalf("Expected 1 PMJ created for warm upsize relocation, got %d", len(pmjList.Items))
	}

	// Verify MigrationInitiatedVPAResize event was emitted (#349)
	select {
	case event := <-recorder.Events:
		if !strings.Contains(event, "MigrationInitiatedVPAResize") {
			t.Errorf("Expected MigrationInitiatedVPAResize event, got: %q", event)
		}
	default:
		t.Errorf("Expected MigrationInitiatedVPAResize event to be emitted on warm VPA eviction")
	}

	if got := testutil.ToFloat64(metrics.VPAResizeTriggeredTotal) - beforeVPAResizeMetric; got != 1 {
		t.Errorf("VPAResizeTriggeredTotal diff = %v, want 1 after warm VPA job creation", got)
	}

	// 2. Contrast: If the resize was a downscale, it MUST be allowed cold (#349 invariant 3)
	downscaledPod := pod.DeepCopy()
	downscaledPod.Name = "downscaled-pod"
	downscaledPod.UID = types.UID("downscaled-pod-uid")
	downscaledPod.ResourceVersion = ""
	downscaledPod.Spec.Containers[0].Resources.Limits[corev1.ResourceMemory] = resource.MustParse("512Mi")
	if err := fakeClient.Create(context.Background(), downscaledPod); err != nil {
		t.Fatalf("create downscaled pod: %v", err)
	}

	respDown := handler.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace:   namespace,
			Name:        downscaledPod.Name,
			SubResource: "eviction",
			UserInfo: authenticationv1.UserInfo{
				Username: "system:serviceaccount:kube-system:vpa-updater",
			},
		},
	})
	if !respDown.Allowed {
		t.Fatalf("Expected downscaled VPA eviction to be allowed cold, got rejected: %v", respDown.Result)
	}

	// 3. Contrast: If the upsize specified RestartContainer, it MUST be allowed cold (#349 invariant 2)
	restartPod := pod.DeepCopy()
	restartPod.Name = "restart-policy-pod"
	restartPod.UID = types.UID("restart-policy-pod-uid")
	restartPod.ResourceVersion = ""
	restartPod.Spec.Containers[0].ResizePolicy = []corev1.ContainerResizePolicy{
		{ResourceName: corev1.ResourceMemory, RestartPolicy: corev1.RestartContainer},
	}
	if err := fakeClient.Create(context.Background(), restartPod); err != nil {
		t.Fatalf("create restart policy pod: %v", err)
	}

	respRestart := handler.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace:   namespace,
			Name:        restartPod.Name,
			SubResource: "eviction",
			UserInfo: authenticationv1.UserInfo{
				Username: "system:serviceaccount:kube-system:vpa-updater",
			},
		},
	})
	if !respRestart.Allowed {
		t.Fatalf("Expected RestartContainer VPA eviction to be allowed cold, got rejected: %v", respRestart.Result)
	}

	// 4. Contrast: Deferred resize MUST be allowed cold (#349)
	deferredPod := pod.DeepCopy()
	deferredPod.Name = "deferred-pod"
	deferredPod.UID = types.UID("deferred-pod-uid")
	deferredPod.ResourceVersion = ""
	deferredPod.Status.Resize = corev1.PodResizeStatusDeferred
	if err := fakeClient.Create(context.Background(), deferredPod); err != nil {
		t.Fatalf("create deferred pod: %v", err)
	}
	respDeferred := handler.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace:   namespace,
			Name:        deferredPod.Name,
			SubResource: "eviction",
			UserInfo: authenticationv1.UserInfo{
				Username: "system:serviceaccount:kube-system:vpa-updater",
			},
		},
	})
	if !respDeferred.Allowed {
		t.Fatalf("Expected Deferred VPA eviction to be allowed cold, got rejected: %v", respDeferred.Result)
	}

	// 5. Contrast: No limit at origin status -> limit added in spec MUST be allowed cold (#349)
	noLimPod := pod.DeepCopy()
	noLimPod.Name = "no-limit-pod"
	noLimPod.UID = types.UID("no-limit-pod-uid")
	noLimPod.ResourceVersion = ""
	noLimPod.Status.ContainerStatuses[0].Resources.Limits = nil
	if err := fakeClient.Create(context.Background(), noLimPod); err != nil {
		t.Fatalf("create no-limit pod: %v", err)
	}
	respNoLim := handler.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace:   namespace,
			Name:        noLimPod.Name,
			SubResource: "eviction",
			UserInfo: authenticationv1.UserInfo{
				Username: "system:serviceaccount:kube-system:vpa-updater",
			},
		},
	})
	if !respNoLim.Allowed {
		t.Fatalf("Expected no-limit-to-limit VPA eviction to be allowed cold, got rejected: %v", respNoLim.Result)
	}

	// 6. Contrast: CRIU engine pod with Infeasible upsize MUST be allowed cold (#349 item 4)
	readyNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "node-criu-ready",
			Labels:      map[string]string{engine.CRIUNodeLabel: "true"},
			Annotations: map[string]string{engine.CRIUNodeReadyAnnotation: "true"},
		},
	}
	if err := fakeClient.Create(context.Background(), readyNode); err != nil {
		t.Fatalf("create ready node: %v", err)
	}
	criuPSP := &unstructured.Unstructured{}
	criuPSP.SetGroupVersionKind(snapshot.PolicyGVK(engine.CRIUAPIGroup))
	criuPSP.SetNamespace(namespace)
	criuPSP.SetName("psp-mig-criu-manual")
	criuPSP.SetLabels(map[string]string{engine.CRIUPolicyLabel: engine.CRIUName})
	criuPSP.Object["spec"] = map[string]interface{}{
		"selector":      map[string]interface{}{"matchLabels": map[string]interface{}{"pod-migration.gke.io/enabled": "true"}},
		"triggerConfig": map[string]interface{}{"type": "manual", "postCheckpoint": "stop"},
	}
	criuPSP.Object["status"] = map[string]interface{}{
		"conditions": []interface{}{map[string]interface{}{"type": "Ready", "status": "True"}},
	}
	if err := fakeClient.Create(context.Background(), criuPSP); err != nil {
		t.Fatalf("create criu psp: %v", err)
	}

	criuRuntime := "criu"
	criuPod := pod.DeepCopy()
	criuPod.Name = "criu-infeasible-pod"
	criuPod.UID = types.UID("criu-pod-uid")
	criuPod.ResourceVersion = ""
	criuPod.Spec.RuntimeClassName = &criuRuntime
	criuPod.Spec.NodeName = readyNode.Name
	criuPod.Spec.Containers[0].Command = []string{"/app"}
	if err := fakeClient.Create(context.Background(), criuPod); err != nil {
		t.Fatalf("create criu pod: %v", err)
	}
	criuEngine, err := engine.NewCRIU(fakeClient, scheme, engine.CRIUAPIGroup)
	if err != nil {
		t.Fatalf("NewCRIU: %v", err)
	}
	reg := engine.NewRegistry(engine.GKEPodSnapshotsName)
	if err := reg.Register(&engine.GKEPodSnapshots{}); err != nil {
		t.Fatalf("Register GKE: %v", err)
	}
	if err := reg.Register(criuEngine); err != nil {
		t.Fatalf("Register CRIU: %v", err)
	}
	routes, err := engine.ParseRoutes("criu=criu")
	if err != nil {
		t.Fatalf("ParseRoutes: %v", err)
	}
	if err := reg.SetRoutes(routes); err != nil {
		t.Fatalf("SetRoutes: %v", err)
	}
	policy, err := eligibility.ParseRuntimeClassPolicy("criu,gvisor")
	if err != nil {
		t.Fatalf("ParseRuntimeClassPolicy: %v", err)
	}
	handlerWithEngines := &EvictionGate{
		Client:            fakeClient,
		APIReader:         fakeClient,
		Recorder:          recorder,
		Engines:           reg,
		Eligibility:       policy,
		VPAUpdaterCallers: []string{"system:serviceaccount:kube-system:vpa-updater"},
		decoder:           admission.NewDecoder(scheme),
	}
	respCRIU := handlerWithEngines.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace:   namespace,
			Name:        criuPod.Name,
			SubResource: "eviction",
			UserInfo: authenticationv1.UserInfo{
				Username: "system:serviceaccount:kube-system:vpa-updater",
			},
		},
	})
	if !respCRIU.Allowed {
		t.Fatalf("Expected CRIU engine VPA eviction to be allowed cold even with Infeasible upsize, got rejected: %v", respCRIU.Result)
	}
	if respCRIU.Result.Message != "skipping migration: eviction requested by VPA updater" {
		t.Errorf("Expected reason 'skipping migration: eviction requested by VPA updater', got %q", respCRIU.Result.Message)
	}

	// 7. Contrast: Ineligible pod (no ready manual+stop policy) with Infeasible upsize
	// MUST NOT emit MigrationInitiatedVPAResize or increment VPAResizeTriggeredTotal (#349 review finding)
	ineligiblePod := pod.DeepCopy()
	ineligiblePod.Name = "ineligible-vpa-pod"
	ineligiblePod.UID = types.UID("ineligible-vpa-pod-uid")
	ineligiblePod.ResourceVersion = ""
	ineligiblePod.Labels = map[string]string{"unmatched-label": "true"}
	if err := fakeClient.Create(context.Background(), ineligiblePod); err != nil {
		t.Fatalf("create ineligible pod: %v", err)
	}
	// Drain any existing events in recorder
	for len(recorder.Events) > 0 {
		<-recorder.Events
	}
	respIneligible := handler.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace:   namespace,
			Name:        ineligiblePod.Name,
			SubResource: "eviction",
			UserInfo: authenticationv1.UserInfo{
				Username: "system:serviceaccount:kube-system:vpa-updater",
			},
		},
	})
	if !respIneligible.Allowed {
		t.Fatalf("Expected ineligible pod to be allowed cold, got rejected: %v", respIneligible.Result)
	}
	select {
	case event := <-recorder.Events:
		if strings.Contains(event, "MigrationInitiatedVPAResize") {
			t.Errorf("Unexpected MigrationInitiatedVPAResize event on ineligible pod: %q", event)
		}
	default:
	}

	// Counter must strictly remain at beforeVPAResizeMetric+1 across all cold / ineligible paths
	if got := testutil.ToFloat64(metrics.VPAResizeTriggeredTotal) - beforeVPAResizeMetric; got != 1 {
		t.Errorf("VPAResizeTriggeredTotal diff = %v across cold/ineligible checks, want 1", got)
	}
}
