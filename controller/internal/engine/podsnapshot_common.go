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

package engine

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	pmv1alpha1 "github.com/gke-labs/pod-migration/controller/api/v1alpha1"
	"github.com/gke-labs/pod-migration/controller/internal/snapshot"
	"github.com/gke-labs/pod-migration/controller/internal/util"
)

const migrationEnabledLabel = "pod-migration.gke.io/enabled"

type podSnapshotResourcesSpec struct {
	Group             string
	StorageConfigName string
	PolicyName        string
	ExtraLabels       map[string]string
	ExtraGCSFields    map[string]interface{}
}

func renderPodSnapshotNamespaceResources(pm *pmv1alpha1.PodMigration, spec podSnapshotResourcesSpec) ([]*unstructured.Unstructured, error) {
	if pm == nil {
		return nil, errors.New("rendering namespace resources for a nil PodMigration")
	}
	location := pm.Spec.Storage.Location
	bucket, path, err := util.ParseStorageLocation(location)
	if err != nil {
		return nil, &StorageLocationError{Location: location, Message: err.Error()}
	}
	gcs := map[string]interface{}{"bucket": bucket}
	if path != "" {
		gcs["path"] = path
	}
	maps.Copy(gcs, spec.ExtraGCSFields)

	storageConfigLabels := map[string]string{OwnerUIDLabel: string(pm.UID)}
	maps.Copy(storageConfigLabels, spec.ExtraLabels)

	storageConfig := &unstructured.Unstructured{}
	storageConfig.SetGroupVersionKind(snapshot.StorageConfigGVK(spec.Group))
	storageConfig.SetName(spec.StorageConfigName)
	storageConfig.SetLabels(storageConfigLabels)
	storageConfig.Object["spec"] = map[string]interface{}{
		"snapshotStorageConfig": map[string]interface{}{"gcs": gcs},
	}

	policy := &unstructured.Unstructured{}
	policy.SetGroupVersionKind(snapshot.PolicyGVK(spec.Group))
	policy.SetName(spec.PolicyName)
	policy.SetNamespace(pm.Namespace)
	if len(spec.ExtraLabels) > 0 {
		policy.SetLabels(maps.Clone(spec.ExtraLabels))
	}
	policy.Object["spec"] = map[string]interface{}{
		"storageConfigName": spec.StorageConfigName,
		"selector": map[string]interface{}{
			"matchExpressions": []interface{}{
				map[string]interface{}{
					"key":      migrationEnabledLabel,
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

	return []*unstructured.Unstructured{storageConfig, policy}, nil
}

func orderRestoreAnnotation(annotation string, pod *corev1.Pod, job *pmv1alpha1.PodMigrationJob) error {
	if pod == nil || job == nil {
		return errors.New("ordering a restore needs a pod and a job")
	}
	if job.Status.SnapshotRef == "" {
		return fmt.Errorf("job %s/%s has no snapshot to restore", job.Namespace, job.Name)
	}
	if pod.Annotations == nil {
		pod.Annotations = make(map[string]string)
	}
	pod.Annotations[annotation] = job.Status.SnapshotRef
	return nil
}

func orderColdStartBypassAnnotation(annotation string, pod *corev1.Pod) error {
	if pod == nil {
		return errors.New("ordering a cold start needs a pod")
	}
	if pod.Annotations == nil {
		pod.Annotations = make(map[string]string)
	}
	pod.Annotations[annotation] = ""
	return nil
}

func inspectRestoreOrderAnnotation(annotation string, pod *corev1.Pod) (snapshotRef string, coldStartBypass bool, present bool) {
	if pod == nil || pod.Annotations == nil {
		return "", false, false
	}
	val, exists := pod.Annotations[annotation]
	if !exists {
		return "", false, false
	}
	trimmed := strings.TrimSpace(val)
	if trimmed == "" {
		return "", true, true
	}
	return trimmed, false, true
}

func podSnapshotStorageConfigName(prefix, namespace, name string) string {
	h := sha256.New()
	h.Write([]byte(fmt.Sprintf("%s/%s", namespace, name)))
	return fmt.Sprintf("%s%s", prefix, hex.EncodeToString(h.Sum(nil))[:16])
}
