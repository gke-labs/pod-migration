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
	"net/http"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	pmv1alpha1 "github.com/gke-labs/pod-migration/controller/api/v1alpha1"
	"github.com/gke-labs/pod-migration/controller/internal/util"
)

// PodStatusMutator intercepts pod status updates and mutates Succeeded to Failed for migrating pods.
type PodStatusMutator struct {
	Client    client.Client
	APIReader client.Reader
	decoder   admission.Decoder
}

// Handle inspects pod status updates and mutates the phase and exit codes if the pod is migrating.
func (a *PodStatusMutator) Handle(ctx context.Context, req admission.Request) admission.Response {
	logger := log.FromContext(ctx).WithValues("pod", req.Name, "namespace", req.Namespace)

	// Only intercept status updates
	if req.SubResource != "status" {
		return admission.Allowed("not a status update")
	}

	pod := &corev1.Pod{}
	err := a.decoder.Decode(req, pod)
	if err != nil {
		logger.Error(err, "Failed to decode pod status update")
		return admission.Errored(http.StatusBadRequest, err)
	}

	// Check if pod opted in
	if pod.Labels["pod-migration.gke.io/enabled"] != "true" {
		return admission.Allowed("pod not opted in")
	}

	// Only intercept Pods owned by a Job (StatefulSets/Deployments handle rescheduling natively)
	isJob := false
	for _, owner := range pod.OwnerReferences {
		if owner.Kind == "Job" {
			isJob = true
			break
		}
	}
	if !isJob {
		return admission.Allowed("pod is not owned by a Job")
	}

	// We only care if the pod is transitioning to Succeeded phase
	if pod.Status.Phase != corev1.PodSucceeded {
		return admission.Allowed("pod phase is not Succeeded")
	}

	// Check if there is an active PodMigrationJob for this pod.
	// Read via APIReader unconditionally if available. On live-read error,
	// fall back to the cached Get, and if that fails too, fail toward mutation
	// instead of Errored(500) to avoid failurePolicy: Ignore bypassing the gate.
	pmjName := util.FormatPMJName(pod.Name, string(pod.UID))
	pmj := &pmv1alpha1.PodMigrationJob{}
	var getErr error

	if a.APIReader != nil {
		getErr = a.APIReader.Get(ctx, types.NamespacedName{Namespace: pod.Namespace, Name: pmjName}, pmj)
		if getErr != nil && apierrors.IsNotFound(getErr) {
			logger.Info("Pod succeeded but no active PodMigrationJob found, allowing normal completion")
			return admission.Allowed("no active migration job")
		}
	}

	if a.APIReader == nil || (getErr != nil && !apierrors.IsNotFound(getErr)) {
		if getErr != nil {
			logger.Error(getErr, "Live API read failed, falling back to cache", "pmj", pmjName)
		}
		cacheErr := a.Client.Get(ctx, types.NamespacedName{Namespace: pod.Namespace, Name: pmjName}, pmj)
		if cacheErr != nil {
			if apierrors.IsNotFound(cacheErr) {
				logger.Info("Pod succeeded but no active PodMigrationJob found in cache, allowing normal completion")
				return admission.Allowed("no active migration job")
			}
			logger.Error(cacheErr, "Cache read failed, failing toward mutation instead of erroring out")
			// Fail toward mutation: The cache Get essentially cannot error after startup. If both the live
			// and cached reads suffer fatal connection failures, we intentionally mock an active Snapshotting PMJ
			// so the status update is mutated to Failed (exit 137). Because this webhook uses failurePolicy: Ignore,
			// returning Errored(500) would allow Kubelet's Succeeded (exit 0) update to slip through unmutated,
			// permanently completing a migrating Job without rescheduling.
			pmj.Spec.TargetPodUID = string(pod.UID)
			pmj.Status.Phase = pmv1alpha1.PodMigrationJobPhaseSnapshotting
		}
	}

	// Verify if pmj.Spec.TargetPodUID matches string(pod.UID). If not, log it and return admission.Allowed("PMJ UID mismatch").
	if pmj.Spec.TargetPodUID != string(pod.UID) {
		logger.Info("Pod UID mismatch with PodMigrationJob target UID, allowing normal completion", "pmjUID", pmj.Spec.TargetPodUID, "podUID", pod.UID)
		return admission.Allowed("PMJ UID mismatch")
	}

	// Since Kubelet is trying to mark it Succeeded (exit 0), we only override it to Failed (exit 137)
	// if the PMJ has actually reached the checkpoint/evict phase. Otherwise (e.g. Pending), the pod
	// finished naturally or was deleted out of band before migration took action, so we allow it.
	// This exclusion applies identically whether the pod is terminating (DeletionTimestamp != nil) or not.
	phase := pmj.Status.Phase
	if phase != pmv1alpha1.PodMigrationJobPhaseSnapshotting &&
		phase != pmv1alpha1.PodMigrationJobPhaseEvicting {
		logger.Info("Pod completion not caused by active migration, allowing normal completion", "phase", phase, "terminating", pod.DeletionTimestamp != nil)
		return admission.Allowed("migration not active")
	}

	// If PMJ exists and is active, it means this pod is undergoing migration.
	// Since Kubelet is trying to mark it Succeeded (exit 0), we override it to Failed (exit 137)
	// to trigger rescheduling by the Job controller.
	logger.Info("Intercepted Succeeded status update for migrating pod; forcing failure state to trigger rescheduling", "pmj", pmjName)

	pod.Status.Phase = corev1.PodFailed
	pod.Status.Reason = "EvictedByMigration"
	pod.Status.Message = "Pod was evicted and checkpointed during migration. Forcing failure to trigger rescheduling."

	// Mutate container exit codes to 137 to ensure Job controller treats it as failure
	// and to allow podFailurePolicy to match it.
	for i := range pod.Status.ContainerStatuses {
		cs := &pod.Status.ContainerStatuses[i]
		if cs.State.Terminated != nil && cs.State.Terminated.ExitCode == 0 {
			cs.State.Terminated.ExitCode = 137
			cs.State.Terminated.Reason = "CheckpointBeforeDelete"
			cs.State.Terminated.Message = "Container was checkpointed and stopped during migration."
		}
	}

	marshaledPod, err := json.Marshal(pod)
	if err != nil {
		logger.Error(err, "Failed to marshal mutated pod status")
		return admission.Errored(http.StatusInternalServerError, err)
	}

	return admission.PatchResponseFromRaw(req.Object.Raw, marshaledPod)
}

// InjectDecoder injects the decoder.
func (a *PodStatusMutator) InjectDecoder(d admission.Decoder) error {
	a.decoder = d
	return nil
}

// StatusPath is the path of the pod status webhook on the webhook server.
const StatusPath = "/mutate-v1-pod-status"

// SetupStatusWebhookWithManager registers the mutating status webhook on the manager.
func SetupStatusWebhookWithManager(mgr ctrl.Manager, apiReader client.Reader) error {
	dec := admission.NewDecoder(mgr.GetScheme())
	mgr.GetWebhookServer().Register(
		StatusPath,
		&admission.Webhook{
			Handler: &PodStatusMutator{
				Client:    mgr.GetClient(),
				APIReader: apiReader,
				decoder:   dec,
			},
		},
	)
	return nil
}
