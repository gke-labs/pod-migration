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

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/log"

	pmv1alpha1 "github.com/gke-labs/pod-migration/controller/api/v1alpha1"
)

// recordSourceNode records in job's status the machine type and the kubelet
// version of nodeName, the node the source pod runs on (#14). A checkpoint
// only restores on a node of a compatible machine type and, for GKE Pod
// Snapshots, the same GKE version, and the source node can be gone by the
// time the replacement is released, so these facts are captured before the
// checkpoint.
//
// It only sets job.Status in memory, like the caller does for
// status.originNodeName, so the values go out with the status write that
// already ends the Pending pass and cost no write of their own. Only the
// controller is granted write access to the status subresource, so editing
// the job's metadata or spec (its annotations, say) can't change them.
//
// It is best effort and never holds the job back. It reads the node from the
// cache; a node it can't read leaves the missing fields empty, and a node
// without the label leaves the machine type empty. It never replaces a
// recorded value.
func (r *PodMigrationJobReconciler) recordSourceNode(ctx context.Context, job *pmv1alpha1.PodMigrationJob, nodeName string) {
	if nodeName == "" {
		return
	}
	if job.Status.OriginNodeInstanceType != "" && job.Status.OriginNodeKubeletVersion != "" {
		return
	}
	node := &corev1.Node{}
	if err := r.Get(ctx, types.NamespacedName{Name: nodeName}, node); err != nil {
		log.FromContext(ctx).Info("Couldn't read the source node; not recording its machine type and version",
			"node", nodeName, "error", err.Error())
		return
	}
	if job.Status.OriginNodeInstanceType == "" {
		job.Status.OriginNodeInstanceType = node.Labels[corev1.LabelInstanceTypeStable]
	}
	if job.Status.OriginNodeKubeletVersion == "" {
		job.Status.OriginNodeKubeletVersion = node.Status.NodeInfo.KubeletVersion
	}
}

// recordSourcePodResources records in job's status the container resource requests
// and limits of originPod at fence time (#332). Resizes are allowed while a job
// waits in Pending; capturing resources at fence time from status.containerStatuses[].resources
// ensures the recorded sizes reflect the enacted allocations at checkpoint time,
// preventing stale pre-resize records from pinning warm replacements to obsolete sizes.
func (r *PodMigrationJobReconciler) recordSourcePodResources(job *pmv1alpha1.PodMigrationJob, originPod *corev1.Pod) {
	if originPod == nil || len(job.Status.OriginContainerResources) > 0 {
		return
	}

	statusByName := make(map[string]corev1.ContainerStatus, len(originPod.Status.ContainerStatuses)+len(originPod.Status.InitContainerStatuses))
	for _, cs := range originPod.Status.ContainerStatuses {
		statusByName[cs.Name] = cs
	}
	for _, cs := range originPod.Status.InitContainerStatuses {
		statusByName[cs.Name] = cs
	}

	var records []pmv1alpha1.ContainerResourceRecord

	recordContainer := func(c corev1.Container) {
		req := corev1.ResourceList{}
		lim := corev1.ResourceList{}

		if c.Resources.Requests != nil {
			req = c.Resources.Requests.DeepCopy()
		}
		if c.Resources.Limits != nil {
			lim = c.Resources.Limits.DeepCopy()
		}

		if cs, ok := statusByName[c.Name]; ok {
			if cs.Resources != nil {
				for k, v := range cs.Resources.Requests {
					req[k] = v.DeepCopy()
				}
				for k, v := range cs.Resources.Limits {
					lim[k] = v.DeepCopy()
				}
			}
			if len(cs.AllocatedResources) > 0 {
				for k, v := range cs.AllocatedResources {
					hasStatus := false
					if cs.Resources != nil && cs.Resources.Requests != nil {
						_, hasStatus = cs.Resources.Requests[k]
					}
					if !hasStatus {
						req[k] = v.DeepCopy()
					}
				}
			}
		}

		if len(req) > 0 || len(lim) > 0 {
			records = append(records, pmv1alpha1.ContainerResourceRecord{
				Name:     c.Name,
				Requests: req,
				Limits:   lim,
			})
		}
	}

	for _, c := range originPod.Spec.Containers {
		recordContainer(c)
	}
	for _, c := range originPod.Spec.InitContainers {
		recordContainer(c)
	}

	if originPod.Spec.Resources != nil {
		req := originPod.Spec.Resources.Requests.DeepCopy()
		lim := originPod.Spec.Resources.Limits.DeepCopy()
		if len(req) > 0 || len(lim) > 0 {
			records = append(records, pmv1alpha1.ContainerResourceRecord{
				Name:     "",
				Requests: req,
				Limits:   lim,
			})
		}
	}

	if len(records) > 0 {
		job.Status.OriginContainerResources = records
	}
}
