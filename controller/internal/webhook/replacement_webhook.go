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
	"slices"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	pmv1alpha1 "github.com/gke-labs/pod-migration/controller/api/v1alpha1"
	"github.com/gke-labs/pod-migration/controller/internal/engine"
	"github.com/gke-labs/pod-migration/controller/internal/util"
)

const (
	gkeRestoreAnnotationKey = "podsnapshot.gke.io/ps-name"
)

// PodGateInjector injects the scheduling gate into replacement pods and
// scrubs/stamps per-engine restore-order annotations (<group>/ps-name) on Pod
// CREATE (#135).
type PodGateInjector struct {
	Client    client.Client
	APIReader client.Reader
	Engines   *engine.Registry
	// PreserveReadinessDelay disables clearing readinessProbe.initialDelaySeconds
	// on gated restore-candidate replacement pods (#141).
	PreserveReadinessDelay bool
	decoder                admission.Decoder
}

func (a *PodGateInjector) restoreAnnotations() []string {
	out := []string{gkeRestoreAnnotationKey}
	if a.Engines != nil {
		for _, ann := range a.Engines.RestoreAnnotations() {
			if ann != "" && !slices.Contains(out, ann) {
				out = append(out, ann)
			}
		}
	}
	return out
}

func (a *PodGateInjector) podEngine(ctx context.Context, pod *corev1.Pod) (engine.Engine, bool) {
	if a.Engines == nil {
		return engine.NewGKEPodSnapshots(a.Client, nil), true
	}
	pm, err := util.ActivePodMigration(ctx, a.Client, pod.Namespace)
	if err != nil {
		pm = nil
	}
	return a.Engines.ForPod(pod, pm)
}

// Handle inspects pod CREATE requests, injecting the scheduling gate on
// migration replacement pods and scrubbing/stamping <group>/ps-name across all
// registered engines (#135).
func (a *PodGateInjector) Handle(ctx context.Context, req admission.Request) admission.Response {
	logger := log.FromContext(ctx).WithValues("pod", req.Name, "namespace", req.Namespace)
	logger.Info("Intercepted pod creation for scheduling gate check")

	pod := &corev1.Pod{}
	err := a.decoder.Decode(req, pod)
	if err != nil {
		logger.Error(err, "Failed to decode pod")
		return admission.Errored(http.StatusBadRequest, err)
	}

	if pod.Namespace == "" {
		pod.Namespace = req.Namespace
	}
	if req.Name == "" {
		if pod.Name != "" {
			logger = log.FromContext(ctx).WithValues("pod", pod.Name, "namespace", pod.Namespace)
		} else if pod.GenerateName != "" {
			logger = log.FromContext(ctx).WithValues("pod", pod.GenerateName, "namespace", pod.Namespace)
		}
	}

	// Check if pod opted in
	if pod.Labels["pod-migration.gke.io/enabled"] != "true" {
		logger.Info("Pod not opted in, bypassing scheduling gate injection")
		return admission.Allowed("pod not opted in")
	}

	var assignedPMJ string
	ownerUnreadable := false

	// Resolve parent owner details
	parentName, parentKind, parentUID, err := util.ResolveParentWorkload(ctx, a.Client, pod)
	if err != nil {
		if apierrors.IsNotFound(err) {
			logger.Info("Parent ReplicaSet not found (likely deleted), treating as bare pod")
		} else if apierrors.IsForbidden(err) || meta.IsNoMatchError(err) || runtime.IsNotRegisteredError(err) {
			logger.Info("Pod owner cannot be read, treating as no PMJ and falling through to cold-start scrub")
			ownerUnreadable = true
		} else {
			logger.Error(err, "Failed to resolve parent workload")
			return admission.Errored(http.StatusInternalServerError, err)
		}
	}

	if !ownerUnreadable {
		var podTemplateHash string
		var jobCompletionIndex string
		var replicaKey string
		if pod.Labels != nil {
			podTemplateHash = pod.Labels[appsv1.DefaultDeploymentUniqueLabelKey]
			jobCompletionIndex = pod.Labels[util.LabelJobCompletionIndex]
		}
		if !util.IsBuiltInWorkloadKind(parentKind) {
			replicaKey, _ = util.ResolveOperatorReplicaKey(pod, parentKind)
		}

		// Find active unassigned PMJ
		assignedPMJ, err = util.FindUnassignedActivePMJ(ctx, a.Client, req.Namespace, pod.Name, parentName, parentKind, parentUID, podTemplateHash, jobCompletionIndex, true, replicaKey)
		if err != nil {
			logger.Error(err, "Failed to check unassigned active PMJs")
			return admission.Errored(http.StatusInternalServerError, err)
		}

		// Fallback to APIReader on cache miss to protect against cross-replica informer lag:
		// If a peer replica just created a PMJ, it may not yet have synced to our local informer cache.
		// A false miss here would irreversibly stamp ps-name: "" and skip the scheduling gate,
		// permanently forcing a cold start and stranding the PMJ.
		if assignedPMJ == "" && a.APIReader != nil {
			liveParentName := parentName
			liveParentKind := parentKind
			liveParentUID := parentUID
			liveReplicaKey := replicaKey
			// Only resolve parent via live APIReader if not already resolved by Client
			if liveParentName == "" {
				liveParentName, liveParentKind, liveParentUID, err = util.ResolveParentWorkload(ctx, a.APIReader, pod)
				if err != nil {
					if apierrors.IsNotFound(err) {
						logger.Info("Parent ReplicaSet not found via live APIReader, treating as bare pod")
					} else if apierrors.IsForbidden(err) || meta.IsNoMatchError(err) || runtime.IsNotRegisteredError(err) {
						logger.Info("Pod owner cannot be read via live APIReader, treating as no PMJ and falling through to cold-start scrub")
						ownerUnreadable = true
					} else {
						logger.Error(err, "Failed to resolve parent workload via live APIReader")
						return admission.Errored(http.StatusInternalServerError, err)
					}
				}
				if !util.IsBuiltInWorkloadKind(liveParentKind) {
					liveReplicaKey, _ = util.ResolveOperatorReplicaKey(pod, liveParentKind)
				}
			}
			if !ownerUnreadable {
				assignedPMJ, err = util.FindUnassignedActivePMJ(ctx, a.APIReader, pod.Namespace, pod.Name, liveParentName, liveParentKind, liveParentUID, podTemplateHash, jobCompletionIndex, false, liveReplicaKey)
				if err != nil {
					logger.Error(err, "Failed to check unassigned active PMJs via APIReader fallback")
					return admission.Errored(http.StatusInternalServerError, err)
				}
				if assignedPMJ != "" {
					logger.Info("Found unassigned active PMJ via live APIReader fallback", "pmj", assignedPMJ)
				}
			}
		}
	}

	// If there is no active unassigned migration job, this is a scale-up or unrelated pod.
	// For GKE Pod Snapshots (or unrouted runtime classes, matching main), preserve a
	// pre-existing non-empty podsnapshot.gke.io/ps-name (e.g. Kubeflow workspace resume
	// or Sandbox template restore, authorized by GKE's own admission policy, C10 R1 / #55).
	// Pods routed to non-GKE engines (such as CRIU) never accept user-supplied restore
	// orders: strip/overwrite <group>/ps-name across all registered engines with "".
	if assignedPMJ == "" {
		eng, hasEngine := a.podEngine(ctx, pod)
		_, isGKEEngine := eng.(*engine.GKEPodSnapshots)
		existingGKEPS := pod.Annotations[gkeRestoreAnnotationKey]
		preserveGKEPSName := (!hasEngine || isGKEEngine) && existingGKEPS != ""

		scrubbed := false
		if pod.Annotations != nil {
			if _, ok := pod.Annotations[util.AnnotationAssignedPMJ]; ok {
				delete(pod.Annotations, util.AnnotationAssignedPMJ)
				scrubbed = true
			}
			if _, ok := pod.Annotations[engine.CRIUInjectedAnnotation]; ok {
				delete(pod.Annotations, engine.CRIUInjectedAnnotation)
				scrubbed = true
			}
			if _, ok := pod.Annotations[engine.CRIURestoreStatusAnnotation]; ok {
				delete(pod.Annotations, engine.CRIURestoreStatusAnnotation)
				scrubbed = true
			}
			if _, ok := pod.Annotations[engine.CRIURestoreReasonAnnotation]; ok {
				delete(pod.Annotations, engine.CRIURestoreReasonAnnotation)
				scrubbed = true
			}
			for _, ann := range a.restoreAnnotations() {
				if ann == gkeRestoreAnnotationKey && preserveGKEPSName {
					continue
				}
				if _, ok := pod.Annotations[ann]; ok {
					delete(pod.Annotations, ann)
					scrubbed = true
				}
			}
		}

		if preserveGKEPSName && !scrubbed {
			logger.Info("Preserving pre-existing snapshot annotation (no active PMJ)", "snapshotName", existingGKEPS)
			return admission.Allowed("preserving pre-existing podsnapshot.gke.io/ps-name annotation")
		}

		if !preserveGKEPSName {
			logger.Info("Bypassing scheduling gate injection (scale-up pod)")
			if pod.Annotations == nil {
				pod.Annotations = make(map[string]string)
			}
			// Why this matters: GKE Pod Snapshots restores a pod that has no ps-name from a
			// matching snapshot when its sandbox is created. Without "", a new replica, a pod
			// recreated after a delete, or a restarted migration source can come back from a
			// leftover snapshot as a copy or with stale state (#151, #157). Don't remove it
			// without a replacement; the empty value costs one Warning event per pod (#74).
			pod.Annotations[gkeRestoreAnnotationKey] = ""
			if hasEngine {
				if orderer, ok := eng.(engine.RestoreOrderer); ok {
					_ = orderer.OrderColdStartBypass(pod)
				}
			}
		}
		marshaledPod, err := json.Marshal(pod)
		if err != nil {
			logger.Error(err, "Failed to marshal scale-up pod")
			return admission.Errored(http.StatusInternalServerError, err)
		}
		return admission.PatchResponseFromRaw(req.Object.Raw, marshaledPod)
	}

	// Replacement pod matched an active PMJ: check whether the scheduling gate
	// and matching PMJ assignment are already present from a prior round of
	// admission mutation (#303).
	hasGate := false
	for _, gate := range pod.Spec.SchedulingGates {
		if gate.Name == "gke.io/pod-migration-gate" {
			hasGate = true
			break
		}
	}
	alreadyGatedAndAssigned := hasGate && pod.Annotations != nil && pod.Annotations[util.AnnotationAssignedPMJ] == assignedPMJ

	// Scrub any pre-existing or spoofed restore annotations across ALL registered
	// engines (plus engine status markers) so PodGateReconciler is the sole
	// authority to order the restore once the checkpoint is durable (#135, C10 R1).
	// Crucially:
	// - restoreAnnotations, CRIURestoreStatusAnnotation, and CRIURestoreReasonAnnotation
	//   are ALWAYS scrubbed (even on reinvocation / already-gated pods, to prevent
	//   spoofed restore orders or statuses on CREATE requests that pre-supply
	//   the gate and assigned-pmj).
	// - CRIUInjectedAnnotation is scrubbed only on initial gating (!alreadyGatedAndAssigned),
	//   so reinvocation does not strip the marker stamped by a downstream injector (#303).
	scrubbed := false
	if pod.Annotations != nil {
		for _, ann := range a.restoreAnnotations() {
			if _, ok := pod.Annotations[ann]; ok {
				delete(pod.Annotations, ann)
				scrubbed = true
			}
		}
		if !alreadyGatedAndAssigned {
			if _, ok := pod.Annotations[engine.CRIUInjectedAnnotation]; ok {
				delete(pod.Annotations, engine.CRIUInjectedAnnotation)
				scrubbed = true
			}
		}
		if _, ok := pod.Annotations[engine.CRIURestoreStatusAnnotation]; ok {
			delete(pod.Annotations, engine.CRIURestoreStatusAnnotation)
			scrubbed = true
		}
		if _, ok := pod.Annotations[engine.CRIURestoreReasonAnnotation]; ok {
			delete(pod.Annotations, engine.CRIURestoreReasonAnnotation)
			scrubbed = true
		}
	}

	cleared := 0
	if !a.PreserveReadinessDelay {
		preserveVal, hasPreserveAnnotation := pod.Annotations[util.AnnotationPreserveReadinessDelay]
		if preserveVal != "true" {
			if hasPreserveAnnotation {
				logger.Info("Ignoring preserve-readiness-delay annotation: value must be \"true\"",
					"annotation", util.AnnotationPreserveReadinessDelay, "value", preserveVal)
			}
			cleared = clearReadinessInitialDelay(pod)
			if cleared > 0 {
				logger.Info("Cleared readinessProbe.initialDelaySeconds on restore-candidate replacement pod", "containers", cleared)
			}
		}
	}

	var pmj *pmv1alpha1.PodMigrationJob
	jobObj := &pmv1alpha1.PodMigrationJob{}
	if err := a.Client.Get(ctx, types.NamespacedName{Namespace: req.Namespace, Name: assignedPMJ}, jobObj); err == nil {
		pmj = jobObj
	} else if apierrors.IsNotFound(err) && a.APIReader != nil {
		if errReader := a.APIReader.Get(ctx, types.NamespacedName{Namespace: req.Namespace, Name: assignedPMJ}, jobObj); errReader == nil {
			pmj = jobObj
		}
	}
	restoredResources := 0
	// Only restore origin container resources if the PMJ is warm-restoring a completed snapshot (#332).
	// If the migration failed or completed without restore, the replacement is released cold and should
	// retain the workload's latest resource specs rather than being pinned to old sizes.
	if pmj != nil &&
		(pmj.Status.Phase == pmv1alpha1.PodMigrationJobPhaseEvicting || pmj.Status.Phase == pmv1alpha1.PodMigrationJobPhaseRestoring) &&
		pmj.Status.SnapshotRef != "" &&
		len(pmj.Status.OriginContainerResources) > 0 {

		engineName := engine.GKEPodSnapshotsName
		if pmj.Annotations != nil {
			if ann, ok := pmj.Annotations[engine.AnnotationEngine]; ok && strings.TrimSpace(ann) != "" {
				engineName = strings.TrimSpace(ann)
			}
		}
		isGKEEngine := (engineName == engine.GKEPodSnapshotsName)

		if isGKEEngine && canAdoptVPAUpsize(pod, pmj.Status.OriginContainerResources) {
			logger.Info("Preserving VPA upsized container resources on warm replacement pod",
				"pmj", assignedPMJ)
		} else {
			restoredResources = restoreOriginContainerResources(pod, pmj.Status.OriginContainerResources)
			if restoredResources > 0 {
				logger.Info("Preserved origin container resources from PodMigrationJob onto warm replacement pod",
					"pmj", assignedPMJ, "containers", restoredResources)
			}
		}
	}

	// If the pod was already gated and assigned to this PMJ, and neither scrubbing,
	// readiness-delay clearing, nor origin container resource restoration required mutation,
	// reinvocation is a clean no-op.
	if alreadyGatedAndAssigned && !scrubbed && cleared == 0 && restoredResources == 0 {
		logger.Info("Pod already has the scheduling gate and PMJ assignment, bypassing")
		return admission.Allowed("scheduling gate already present")
	}

	if !hasGate {
		logger.Info("Injecting scheduling gate gke.io/pod-migration-gate")
		pod.Spec.SchedulingGates = append(pod.Spec.SchedulingGates, corev1.PodSchedulingGate{
			Name: "gke.io/pod-migration-gate",
		})
	}

	if pod.Annotations == nil {
		pod.Annotations = make(map[string]string)
	}
	pod.Annotations[util.AnnotationAssignedPMJ] = assignedPMJ

	marshaledPod, err := json.Marshal(pod)
	if err != nil {
		logger.Error(err, "Failed to marshal modified pod")
		return admission.Errored(http.StatusInternalServerError, err)
	}

	return admission.PatchResponseFromRaw(req.Object.Raw, marshaledPod)
}

// canAdoptVPAUpsize reports whether a warm replacement pod on GKE Pod Snapshots
// can adopt VPA's new recommended resource sizes instead of being pinned to
// origin allocations (#349).
//
// Invariants:
// 1. No container or init container in the pod may specify resizePolicy: RestartContainer for CPU or Memory.
// 2. Across all containers and init containers matching an origin record, and pod-level resources:
//   - If origin had a limit, the replacement limit must be at least origin limit (and at least origin request).
//   - If origin had no limit (unlimited), the replacement must not specify a limit (no new limit added, fail closed).
//   - Neither memory nor CPU request has decreased below origin request.
//   - If origin had an init/sidecar container or pod-level record, it must not shrink.
// 3. At least one resource limit or request grew across the containers, init containers, or pod-level resources.
func canAdoptVPAUpsize(pod *corev1.Pod, originResources []pmv1alpha1.ContainerResourceRecord) bool {
	if pod == nil || len(originResources) == 0 {
		return false
	}

	// 1. Invariant: no container or init container may specify resizePolicy: RestartContainer.
	for _, c := range pod.Spec.Containers {
		for _, pol := range c.ResizePolicy {
			if pol.RestartPolicy == corev1.RestartContainer {
				return false
			}
		}
	}
	for _, c := range pod.Spec.InitContainers {
		for _, pol := range c.ResizePolicy {
			if pol.RestartPolicy == corev1.RestartContainer {
				return false
			}
		}
	}

	byName := make(map[string]pmv1alpha1.ContainerResourceRecord, len(originResources))
	for _, rec := range originResources {
		byName[rec.Name] = rec
	}

	hasGrowth := false

	// Helper to check resource upsize rules between replacement and origin:
	checkResources := func(newReq, newLim, origReq, origLim corev1.ResourceList) (growth bool, ok bool) {
		for _, res := range []corev1.ResourceName{corev1.ResourceMemory, corev1.ResourceCPU} {
			origLimVal, hasOrigLim := origLim[res]
			newLimVal, hasNewLim := newLim[res]
			origHasLim := hasOrigLim && !origLimVal.IsZero()
			newHasLim := hasNewLim && !newLimVal.IsZero()

			if origHasLim {
				if !newHasLim || newLimVal.Cmp(origLimVal) < 0 {
					return false, false // limit removed or shrank below origin limit
				}
				if newLimVal.Cmp(origLimVal) > 0 {
					growth = true
				}
			} else {
				// Origin had no limit (unlimited). Adding a limit constrains the container (fail closed, #349).
				if newHasLim {
					return false, false
				}
			}

			origReqVal, hasOrigReq := origReq[res]
			newReqVal, hasNewReq := newReq[res]
			origHasReq := hasOrigReq && !origReqVal.IsZero()
			newHasReq := hasNewReq && !newReqVal.IsZero()

			if origHasReq {
				// New limit cannot be less than origin request
				if newHasLim && newLimVal.Cmp(origReqVal) < 0 {
					return false, false
				}
				if !newHasReq || newReqVal.Cmp(origReqVal) < 0 {
					return false, false // request removed or shrank below origin request
				}
				if newReqVal.Cmp(origReqVal) > 0 {
					growth = true
				}
			} else {
				if newHasReq {
					growth = true
				}
			}
		}
		return growth, true
	}

	for _, c := range pod.Spec.Containers {
		rec, ok := byName[c.Name]
		if !ok {
			continue
		}
		growth, ok := checkResources(c.Resources.Requests, c.Resources.Limits, rec.Requests, rec.Limits)
		if !ok {
			return false
		}
		if growth {
			hasGrowth = true
		}
	}

	for _, c := range pod.Spec.InitContainers {
		rec, ok := byName[c.Name]
		if !ok {
			continue
		}
		growth, ok := checkResources(c.Resources.Requests, c.Resources.Limits, rec.Requests, rec.Limits)
		if !ok {
			return false
		}
		if growth {
			hasGrowth = true
		}
	}

	if podRec, ok := byName[""]; ok {
		var specReq, specLim corev1.ResourceList
		if pod.Spec.Resources != nil {
			specReq = pod.Spec.Resources.Requests
			specLim = pod.Spec.Resources.Limits
		}
		growth, ok := checkResources(specReq, specLim, podRec.Requests, podRec.Limits)
		if !ok {
			return false
		}
		if growth {
			hasGrowth = true
		}
	} else if pod.Spec.Resources != nil {
		for _, res := range []corev1.ResourceName{corev1.ResourceMemory, corev1.ResourceCPU} {
			if lim, has := pod.Spec.Resources.Limits[res]; has && !lim.IsZero() {
				return false // newly added pod-level limit
			}
		}
	}

	return hasGrowth
}

// resourceListsEqual compares two ResourceLists by quantity value (.Cmp) rather than reflect.DeepEqual (#332).
func resourceListsEqual(a, b corev1.ResourceList) bool {
	if len(a) != len(b) {
		return false
	}
	for k, va := range a {
		vb, ok := b[k]
		if !ok || va.Cmp(vb) != 0 {
			return false
		}
	}
	return true
}

// restoreOriginContainerResources restores the recorded source pod container requests
// and limits onto the replacement pod's matching containers (#332). This guarantees that
// even if downstream mutating webhooks (such as Vertical Pod Autoscaler) size new pods from
// their current recommendations, warm replacement pods preserve the exact resource allocations
// under which their checkpoints were taken.
func restoreOriginContainerResources(pod *corev1.Pod, originResources []pmv1alpha1.ContainerResourceRecord) int {
	if pod == nil || len(originResources) == 0 {
		return 0
	}
	byName := make(map[string]pmv1alpha1.ContainerResourceRecord, len(originResources))
	for _, rec := range originResources {
		byName[rec.Name] = rec
	}
	restored := 0

	applyToContainer := func(c *corev1.Container) {
		rec, ok := byName[c.Name]
		if !ok {
			return
		}
		mutated := false
		if len(rec.Requests) > 0 && !resourceListsEqual(c.Resources.Requests, rec.Requests) {
			c.Resources.Requests = rec.Requests.DeepCopy()
			mutated = true
		}
		if len(rec.Limits) > 0 && !resourceListsEqual(c.Resources.Limits, rec.Limits) {
			c.Resources.Limits = rec.Limits.DeepCopy()
			mutated = true
		}
		if mutated {
			restored++
		}
	}

	for i := range pod.Spec.Containers {
		applyToContainer(&pod.Spec.Containers[i])
	}
	for i := range pod.Spec.InitContainers {
		applyToContainer(&pod.Spec.InitContainers[i])
	}

	if podRec, ok := byName[""]; ok {
		if pod.Spec.Resources == nil && (len(podRec.Requests) > 0 || len(podRec.Limits) > 0) {
			pod.Spec.Resources = &corev1.ResourceRequirements{}
		}
		if pod.Spec.Resources != nil {
			mutated := false
			if len(podRec.Requests) > 0 && !resourceListsEqual(pod.Spec.Resources.Requests, podRec.Requests) {
				pod.Spec.Resources.Requests = podRec.Requests.DeepCopy()
				mutated = true
			}
			if len(podRec.Limits) > 0 && !resourceListsEqual(pod.Spec.Resources.Limits, podRec.Limits) {
				pod.Spec.Resources.Limits = podRec.Limits.DeepCopy()
				mutated = true
			}
			if mutated {
				restored++
			}
		}
	}

	return restored
}

// clearReadinessInitialDelay sets readinessProbe.initialDelaySeconds to 0 on
// containers and restartable init containers (native sidecars) that configure
// a positive readiness initial delay. Liveness and startup probes are never
// modified because they can kill a slow cold-start fallback (#141).
func clearReadinessInitialDelay(pod *corev1.Pod) int {
	cleared := 0
	for i := range pod.Spec.Containers {
		c := &pod.Spec.Containers[i]
		if c.ReadinessProbe != nil && c.ReadinessProbe.InitialDelaySeconds > 0 {
			c.ReadinessProbe.InitialDelaySeconds = 0
			cleared++
		}
	}
	for i := range pod.Spec.InitContainers {
		c := &pod.Spec.InitContainers[i]
		if c.RestartPolicy != nil && *c.RestartPolicy == corev1.ContainerRestartPolicyAlways &&
			c.ReadinessProbe != nil && c.ReadinessProbe.InitialDelaySeconds > 0 {
			c.ReadinessProbe.InitialDelaySeconds = 0
			cleared++
		}
	}
	return cleared
}

// InjectDecoder injects the decoder.
func (a *PodGateInjector) InjectDecoder(d admission.Decoder) error {
	a.decoder = d
	return nil
}

func newPodGateInjector(cl client.Client, apiReader client.Reader, shortenReadinessDelay bool, dec admission.Decoder, engines ...*engine.Registry) *PodGateInjector {
	var reg *engine.Registry
	if len(engines) > 0 {
		reg = engines[0]
	}
	return &PodGateInjector{
		Client:                 cl,
		APIReader:              apiReader,
		Engines:                reg,
		PreserveReadinessDelay: !shortenReadinessDelay,
		decoder:                dec,
	}
}

// SchedulingGatePath is the path of the scheduling gate webhook (mpodgate and
// mpodgate-runc) on the webhook server.
const SchedulingGatePath = "/mutate-v1-pod-scheduling-gate"

// SetupReplacementWebhookWithManager registers the mutating webhook on the manager.
func SetupReplacementWebhookWithManager(mgr ctrl.Manager, apiReader client.Reader, shortenReadinessDelay bool, engines ...*engine.Registry) error {
	dec := admission.NewDecoder(mgr.GetScheme())
	mgr.GetWebhookServer().Register(
		SchedulingGatePath,
		&admission.Webhook{
			Handler: newPodGateInjector(mgr.GetClient(), apiReader, shortenReadinessDelay, dec, engines...),
		},
	)
	return nil
}
