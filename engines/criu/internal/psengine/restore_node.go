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

package psengine

// Node-side restore: when a replacement pod lands on this node carrying a
// non-empty restore order (contract.AnnotationPSName, <group>/ps-name) and
// our webhook's holder wiring, the agent pulls the archive from
// GCS, verifies the manifest's signature and bindings (C10 R2, #244) and then
// the archive against the manifest, and performs the sandbox-sibling runc
// restore into the holder's namespaces. The outcome is stamped back as an
// annotation so the holder wrapper can fall through to a cold start on
// failure, with the failure's reason in a second annotation.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"k8s.io/client-go/tools/record"

	"github.com/gke-labs/pod-migration/engines/criu/internal/psengine/contract"
)

const (
	// defaultMaxMetadataBytes is the maximum size of manifest.json and spec.json
	// enforced on checkpoint upload and restore download (C10 R6).
	defaultMaxMetadataBytes int64 = 4 << 20
)

// Package-level archive size ceilings shared between checkpoint upload and
// restore download; tests may override them with small values.
var (
	maxMetadataBytes      = defaultMaxMetadataBytes
	maxCheckpointTarBytes = contract.MaxCheckpointTarBytes
)

// RestoreInputs carries everything the mechanism layer needs (mirrors
// internal/node/restore.go's restoreInputs).
type RestoreInputs struct {
	SnapshotName  string
	PodNamespace  string
	TargetPod     string
	ContainerName string
	SourcePodUID  string
	TargetPodUID  string
	CheckpointDir string // extracted kubelet tar
	SpecJSON      []byte // source OCI runtime spec
	ImageName     string
}

// RestoreOps is the node agent mechanism seam for the restore half.
type RestoreOps interface {
	// Extract unpacks the kubelet checkpoint tar into dstDir (safe untar).
	Extract(tarPath, dstDir string) error
	// Restore performs the sandbox-sibling runc restore into the target
	// pod's namespaces (the holder keeps the sandbox alive).
	Restore(ctx context.Context, in RestoreInputs) (pid int, durMs int64, err error)
	// Cleanup tears down all restore artifacts (container, mounts, snapshot, bundle, lease)
	// when the restored pod is deleted.
	Cleanup(ctx context.Context, in RestoreInputs) error
	// Signal sends a signal (e.g. 15 / SIGTERM) to the restored runc container.
	Signal(ctx context.Context, in RestoreInputs, sig int) error
	// IsSiblingRunning returns true if the restored runc container is still running.
	IsSiblingRunning(ctx context.Context, in RestoreInputs) (bool, error)
	// SignalHolder sends a signal (e.g. 2 / SIGINT) to the holder container process to wake it early upon cleanup.
	SignalHolder(ctx context.Context, in RestoreInputs, sig int) error
	// RestoredSnapshot returns the snapshot that this node restored into the
	// pod with UID in.TargetPodUID in namespace in.PodNamespace, or "" if it
	// restored none. The answer is the node's own record of the restore.
	RestoredSnapshot(ctx context.Context, in RestoreInputs) (string, error)
}

// NodeRestoreReconciler watches pods on its node and executes restores.
type NodeRestoreReconciler struct {
	client.Client
	NodeName string
	Ops      RestoreOps
	Store    ObjectStore
	WorkDir  string // default /var/lib/pod-migrate/psengine
	Recorder record.EventRecorder
	// CPUFamily is this node's CPU model; a manifest recorded on a different
	// family is refused (cross-family restores can crash glibc-heavy apps).
	// Empty disables the guard (both sides honest-absent).
	CPUFamily string
	// Keyring verifies each archive's signed manifest (C10 R2, #244). Nil
	// refuses every archive, so every restore falls back to a cold start.
	Keyring *Keyring
	// ClusterUID is this cluster's UID (ReadClusterUID); an archive bound to
	// another cluster, or to none, is refused.
	ClusterUID string
	// NodeState reports the agent's verdict on this node's containerd (C10
	// R4): a restore waits until there is one, and is refused, starting the
	// replacement cold, on a node whose containerd has a known unsafe
	// restore path. Nil skips the check (tests).
	NodeState func() NodeState

	ParallelUploadConfig ParallelUploadConfig

	inflight sync.Map
	signaled sync.Map
}

func (r *NodeRestoreReconciler) parallelConfig() ParallelUploadConfig {
	if r.ParallelUploadConfig.ThresholdBytes > 0 {
		return r.ParallelUploadConfig
	}
	return DefaultParallelUploadConfig
}

// Note: engines/criu does not run controller-gen; deploy/deploy.yaml is the RBAC source of truth.
// These kubebuilder markers document contract GVKs and are guarded by TestDeployManifestRBACMatchesContractGVKs.
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=criu.podmigration.gke.io,resources=podsnapshots,verbs=get;list;watch
// +kubebuilder:rbac:groups=criu.podmigration.gke.io,resources=podsnapshots/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=podmigration.gke.io,resources=podmigrationjobs,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;patch
// +kubebuilder:rbac:groups="",resources=nodes/checkpoint,verbs=create
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// The cluster UID that archive manifests bind (ReadClusterUID, #244):
// +kubebuilder:rbac:groups="",resources=namespaces,verbs=get,resourceNames=kube-system

func (r *NodeRestoreReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx).WithValues("pod", req.NamespacedName, "node", r.NodeName)

	pod := &corev1.Pod{}
	if err := r.Get(ctx, req.NamespacedName, pod); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if pod.Spec.NodeName != r.NodeName {
		return ctrl.Result{}, nil
	}

	// 1. Pod deletion teardown: when a restored pod is deleted, send SIGTERM to the
	// sibling container, wait out the grace period (or until the sibling container exits),
	// and then tear down the sibling container, mounts, snapshot, and lease.
	// Which sibling that is comes from the node's record of the restore, by
	// the pod's namespace and UID (RestoredSnapshot), not from the pod's
	// annotations: a pod that this node restored nothing into has nothing
	// torn down.
	// NOTE: We deliberately do NOT use a finalizer here. A node crash, agent failure,
	// or undeployment with a finalizer would wedge StatefulSets in Terminating forever (issue #128, #35).
	// Any missed deletion event is safely cleaned up by the periodic orphan sweep.
	if pod.DeletionTimestamp != nil {
		if pod.Annotations[AnnotationInjected] != "true" || pod.Annotations[contract.AnnotationRestoreStatus] != contract.RestoreStatusRestored {
			return ctrl.Result{}, nil
		}

		container := ""
		if len(pod.Spec.Containers) > 0 {
			container = pod.Spec.Containers[0].Name
		}
		in := RestoreInputs{
			PodNamespace:  pod.Namespace,
			TargetPod:     pod.Name,
			ContainerName: container,
			TargetPodUID:  string(pod.UID),
		}
		snapshot, err := r.Ops.RestoredSnapshot(ctx, in)
		if err != nil {
			// Tried again every second rather than returned as an error: an
			// error's backoff grows while the pod's grace period runs out.
			logger.Info("can't read what this node restored into the deleted pod; tearing nothing down until it can", "err", err)
			return ctrl.Result{RequeueAfter: 1 * time.Second}, nil
		}
		if snapshot == "" {
			logger.V(1).Info("this node has no restore for the deleted pod; nothing to tear down")
			r.signaled.Delete(string(pod.UID))
			return ctrl.Result{}, nil
		}
		in.SnapshotName = snapshot

		// Send SIGTERM once to the sibling container so it gets graceful termination.
		if _, alreadySignaled := r.signaled.Load(string(pod.UID)); !alreadySignaled {
			if err := r.Ops.Signal(ctx, in, 15); err == nil {
				r.signaled.Store(string(pod.UID), true)
			} else {
				logger.V(1).Info("signaling sibling container failed", "pod", pod.Name, "err", err)
			}
		}

		// Check if the sibling container has exited or if the grace period expired.
		siblingRunning := true
		if isRunning, err := r.Ops.IsSiblingRunning(ctx, in); err == nil {
			siblingRunning = isRunning
		} else {
			logger.V(1).Info("checking sibling running state failed", "pod", pod.Name, "err", err)
		}

		gracePeriodExpired := false
		if pod.DeletionGracePeriodSeconds != nil && *pod.DeletionGracePeriodSeconds > 0 {
			if time.Now().After(pod.DeletionTimestamp.Time) {
				gracePeriodExpired = true
			}
		} else {
			gracePeriodExpired = true
		}

		if siblingRunning && !gracePeriodExpired {
			// Sibling received SIGTERM; wait for sibling to exit or grace period to elapse.
			return ctrl.Result{RequeueAfter: 1 * time.Second}, nil
		}

		logger.Info("tearing down restored sibling artifacts after sibling exit/grace period", "pod", pod.Name)
		if err := r.Ops.Cleanup(ctx, in); err != nil {
			return ctrl.Result{}, fmt.Errorf("cleanup restore artifacts for %s: %w", pod.Name, err)
		}
		r.signaled.Delete(string(pod.UID))
		logger.Info("cleaned up restore artifacts on pod deletion", "pod", pod.Name)
		// Wake the holder container if it is waiting out the grace period.
		// This is the one attempt: the restore's record is gone now, so a later
		// reconcile of the pod finds nothing to do. A holder that isn't woken
		// exits when its grace period ends.
		if err := r.Ops.SignalHolder(ctx, in, 2); err != nil {
			logger.V(1).Info("signaling holder container failed", "pod", pod.Name, "err", err)
		}
		return ctrl.Result{}, nil
	}

	psName := pod.Annotations[contract.AnnotationPSName]
	if psName == "" || pod.Annotations[AnnotationInjected] != "true" {
		return ctrl.Result{}, nil // not a restore order for this engine
	}
	if pod.Annotations[contract.AnnotationRestoreStatus] != "" {
		return ctrl.Result{}, nil // already decided
	}
	if pod.Status.Phase != corev1.PodRunning {
		// The holder must be up (sandbox alive) before a sibling restore.
		return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
	}

	if _, busy := r.inflight.LoadOrStore(req.String(), true); busy {
		return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
	}
	defer r.inflight.Delete(req.String())

	// C10 R4: no restore on a node whose containerd has a known unsafe
	// restore path, nor before the agent has checked it. A restore that
	// waited nodeStateWaitLimit for that is refused, before the holder starts
	// the app cold.
	var err error
	if r.NodeState != nil {
		switch st := r.NodeState(); {
		case !st.Decided:
			if holderRunningFor(pod, time.Now()) < nodeStateWaitLimit {
				logger.V(1).Info("waiting for the node agent to check this node's containerd before restoring")
				return ctrl.Result{RequeueAfter: nodeStateWait}, nil
			}
			err = fmt.Errorf("%w on node %s: the node agent didn't confirm in time that its containerd has no known unsafe restore path and CRIU is installed (see the node's pod-migrate.io/criu-reason)",
				errNodePostureUnsafe, r.NodeName)
		case !st.Safe:
			err = fmt.Errorf("%w on node %s: %s", errNodePostureUnsafe, r.NodeName, st.Reason)
		}
	}
	if err == nil {
		err = r.restore(ctx, pod, psName)
	}
	status := contract.RestoreStatusRestored
	reason := ""
	if err != nil {
		if ctx.Err() != nil {
			return ctrl.Result{}, ctx.Err()
		}
		status = contract.RestoreStatusFailed
		reason = restoreFailureReason(err)
		logger.Error(err, "psengine restore failed; holder will cold-start", "reason", reason)
	} else {
		logger.Info("psengine restore complete", "snapshot", psName)
	}

	// Stamp the outcome — the holder wrapper reads it via the downward API.
	// A failure's reason goes in the same write, so nobody sees one without
	// the other (the admission policy also lets the reason be written only
	// with failed, and only once).
	latest := &corev1.Pod{}
	if gerr := r.Get(ctx, req.NamespacedName, latest); gerr != nil {
		return ctrl.Result{}, client.IgnoreNotFound(gerr)
	}
	if latest.Annotations == nil {
		latest.Annotations = map[string]string{}
	}
	latest.Annotations[contract.AnnotationRestoreStatus] = status
	if status == contract.RestoreStatusRestored {
		latest.Annotations[contract.AnnotationSnapshot] = psName
		// A reason is only ever stamped with failed: drop one the pod was
		// created with, which the policy would refuse next to restored.
		delete(latest.Annotations, contract.AnnotationRestoreReason)
	} else {
		latest.Annotations[contract.AnnotationRestoreReason] = reason
	}
	if uerr := r.Update(ctx, latest); uerr != nil {
		return ctrl.Result{}, uerr
	}

	restoreOutcomes.WithLabelValues(status).Inc()
	if status == contract.RestoreStatusFailed && r.Recorder != nil {
		msg := fmt.Sprintf("psengine restore failed (%s); falling back to a cold start: %v", reason, err)
		if len(msg) > 950 {
			cut := 947
			for cut > 0 && !utf8.RuneStart(msg[cut]) {
				cut--
			}
			msg = msg[:cut] + "..."
		}
		r.Recorder.Event(pod, corev1.EventTypeWarning, "RestoreFailed", msg)
	}
	return ctrl.Result{}, nil
}

func (r *NodeRestoreReconciler) restore(ctx context.Context, pod *corev1.Pod, psName string) error {
	if pod.Spec.HostNetwork {
		return fmt.Errorf("pod %s has hostNetwork=true; unsupported by criu engine", pod.Name)
	}
	// Resolve the PodSnapshot work order (bucket/path/source identity).
	ps := contract.New(contract.GVKPodSnapshot)
	if err := r.Get(ctx, types.NamespacedName{Namespace: pod.Namespace, Name: psName}, ps); err != nil {
		return fmt.Errorf("resolve PodSnapshot %s: %w", psName, err)
	}
	spec, err := readSnapshotSpec(ps)
	if err != nil {
		return err
	}

	pmjName := pod.Annotations[contract.AnnotationAssignedPMJ]
	if pmjName == "" {
		return fmt.Errorf("pod %s lacks %s annotation; refusing unverified restore", pod.Name, contract.AnnotationAssignedPMJ)
	}
	pmj := contract.New(contract.GVKPodMigrationJob)
	if err := r.Get(ctx, types.NamespacedName{Namespace: pod.Namespace, Name: pmjName}, pmj); err != nil {
		return fmt.Errorf("resolve assigned PodMigrationJob %s: %w", pmjName, err)
	}
	pmjSrcPod, _, _ := unstructured.NestedString(pmj.Object, "spec", "podRef", "name")
	if pmjSrcPod == "" || pmjSrcPod != spec.SourcePod {
		return fmt.Errorf("PodMigrationJob %s targets spec.podRef.name %q, but PodSnapshot %s is for %q", pmjName, pmjSrcPod, psName, spec.SourcePod)
	}
	pmjPhase, _, _ := unstructured.NestedString(pmj.Object, "status", "phase")
	// Without a readiness probe, the holder container becomes Ready as soon as
	// it starts, and the PMJ controller can transition the job from Restoring
	// to Succeeded on the same pod update that triggers this reconciler.
	// Accepting Succeeded (while still requiring restoredPodUID/restoredPodName
	// to match this exact pod) avoids losing that race.
	if pmjPhase != "Restoring" && pmjPhase != "Succeeded" {
		return fmt.Errorf("PodMigrationJob %s is in phase %q (want Restoring or Succeeded); refusing restore", pmjName, pmjPhase)
	}
	pmjSnap, _, _ := unstructured.NestedString(pmj.Object, "status", "snapshotRef")
	if pmjSnap == "" || pmjSnap != psName {
		return fmt.Errorf("PodMigrationJob %s has status.snapshotRef %q, but PodSnapshot is %q", pmjName, pmjSnap, psName)
	}
	restoredPodUID, _, _ := unstructured.NestedString(pmj.Object, "status", "restoredPodUID")
	if restoredPodUID == "" || restoredPodUID != string(pod.UID) {
		return fmt.Errorf("PodMigrationJob %s is bound to restoredPodUID %q, not pod %s (%q)", pmjName, restoredPodUID, pod.Name, pod.UID)
	}
	restoredPodName, _, _ := unstructured.NestedString(pmj.Object, "status", "restoredPodName")
	if restoredPodName == "" || restoredPodName != pod.Name {
		return fmt.Errorf("PodMigrationJob %s is bound to restoredPodName %q, not pod %s", pmjName, restoredPodName, pod.Name)
	}
	if !contract.IsSnapshotReady(ps) {
		return fmt.Errorf("PodSnapshot %s is not Ready; refusing to restore an unverified archive", psName)
	}
	// Every archive must verify (C10 R2, #244): without keys, refuse it
	// before downloading anything.
	if r.Keyring == nil {
		return fmt.Errorf("%w: the node agent has no archive signing keys (see its log); refusing to restore an unverified archive", ErrSigningKeyUnavailable)
	}

	dir := filepath.Join(r.workDir(), psName)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	// staged copies are scratch; GCS stays authoritative
	defer func() { _ = os.RemoveAll(dir) }()

	prefix := ArchivePrefix(spec.Path, psName)

	// manifest first — it is the upload-complete marker and integrity record.
	// Nothing else is downloaded until its signature and its bindings verify;
	// its fields are used only after that.
	envelope, err := r.fetch(ctx, spec.Bucket, path.Join(prefix, "manifest.json"), filepath.Join(dir, "manifest.json"), "", 0, maxMetadataBytes)
	if err != nil {
		return fmt.Errorf("fetch manifest: %w", err)
	}
	payload, keyID, err := r.Keyring.Open(envelope)
	if err != nil {
		// Key IDs go to the log only: the error reaches an event on the pod.
		log.FromContext(ctx).Info("archive manifest didn't verify", "snapshot", psName,
			"envelopeKeyIDs", EnvelopeKeyIDs(envelope), "agentKeyIDs", r.Keyring.KeyIDs())
		return fmt.Errorf("verify manifest.json: %w", err)
	}
	var mf Manifest
	if err := json.Unmarshal(payload, &mf); err != nil {
		return fmt.Errorf("manifest decode: %w", err)
	}
	want := &Manifest{
		Snapshot: psName, Namespace: pod.Namespace,
		SourcePod: spec.SourcePod, SourcePodUID: spec.SourcePodUID, Container: spec.Container,
		Bucket: spec.Bucket, Path: spec.Path,
		JobUID: string(pmj.GetUID()), ClusterUID: r.ClusterUID,
	}
	if err := checkBindings(&mf, want); err != nil {
		// The cluster UIDs go to the log only, like the key IDs.
		log.FromContext(ctx).Info("archive bindings don't match this restore", "snapshot", psName, "signedWithKey", keyID,
			"manifestClusterUID", mf.ClusterUID, "clusterUID", want.ClusterUID, "manifestJobUID", mf.JobUID, "jobUID", want.JobUID)
		return err
	}
	if mf.SpecSHA256 == "" || mf.TarSHA256 == "" {
		return fmt.Errorf("manifest missing required sha256 digests (specSha256=%q, tarSha256=%q)", mf.SpecSHA256, mf.TarSHA256)
	}
	// CPU-family guard: refuse a cross-family restore before touching runc
	// (the holder then cold-starts — state lost, app correct).
	if mf.CPUFamily != "" && r.CPUFamily != "" && mf.CPUFamily != r.CPUFamily {
		return fmt.Errorf("%w: cpu family mismatch: archive from %q, this node is %q; refusing cross-family restore", errIncompatibleNode, mf.CPUFamily, r.CPUFamily)
	}

	specJSON, err := r.fetch(ctx, spec.Bucket, path.Join(prefix, "spec.json"), filepath.Join(dir, "spec.json"), mf.SpecSHA256, 0, maxMetadataBytes)
	if err != nil {
		return fmt.Errorf("fetch spec.json: %w", err)
	}
	tarPath := filepath.Join(dir, "checkpoint.tar")
	if _, err := r.fetch(ctx, spec.Bucket, path.Join(prefix, "checkpoint.tar"), tarPath, mf.TarSHA256, mf.TarBytes, maxCheckpointTarBytes); err != nil {
		return fmt.Errorf("fetch checkpoint.tar: %w", err)
	}

	extracted := filepath.Join(dir, "extracted")
	if err := r.Ops.Extract(tarPath, extracted); err != nil {
		return fmt.Errorf("extract: %w", err)
	}

	container := spec.Container
	if len(pod.Spec.Containers) > 0 {
		container = pod.Spec.Containers[0].Name // holder keeps the app container's name
	}
	_, _, err = r.Ops.Restore(ctx, RestoreInputs{
		SnapshotName: psName, PodNamespace: pod.Namespace, TargetPod: pod.Name,
		ContainerName: container, SourcePodUID: mf.SourcePodUID, TargetPodUID: string(pod.UID),
		CheckpointDir: extracted, SpecJSON: specJSON, ImageName: mf.ImageName,
	})
	return err
}

// Restore failures with a reason of their own (restoreFailureReason).
var (
	errArchiveBindingMismatch = errors.New("archive is bound to another restore")
	errArchiveDigestMismatch  = errors.New("archive doesn't match its signed manifest")
	// errIncompatibleNode: this node's CPU model isn't the one the archive
	// was checkpointed on (#294).
	errIncompatibleNode = errors.New("node is incompatible with the checkpoint")
)

// checkBindings compares what a verified manifest binds its archive to with
// what this restore expects (C10 R2, #244). The job and cluster UIDs must
// also be set: an archive bound to no job or no cluster is never restored.
// The trigger is recorded but not compared: the job UID already ties the
// archive to its job, and a job that creates its trigger again takes its own
// work order over (#262), which would otherwise refuse its own archive. The
// error doesn't echo cluster UIDs: it reaches an event on the pod.
func checkBindings(got, want *Manifest) error {
	var bad []string
	check := func(field, g, w string, required, redact bool) {
		switch {
		case required && g == "":
			bad = append(bad, field+" missing")
		case g != w && redact:
			bad = append(bad, field+" doesn't match")
		case g != w:
			bad = append(bad, fmt.Sprintf("%s %q (want %q)", field, clip(g), clip(w)))
		}
	}
	check("snapshot", got.Snapshot, want.Snapshot, false, false)
	check("namespace", got.Namespace, want.Namespace, false, false)
	check("sourcePod", got.SourcePod, want.SourcePod, false, false)
	check("sourcePodUID", got.SourcePodUID, want.SourcePodUID, false, false)
	check("container", got.Container, want.Container, false, false)
	check("bucket", got.Bucket, want.Bucket, false, false)
	check("path", got.Path, want.Path, false, false)
	check("jobUID", got.JobUID, want.JobUID, true, false)
	check("clusterUID", got.ClusterUID, want.ClusterUID, true, true)
	if len(bad) > 0 {
		return fmt.Errorf("%w: %s", errArchiveBindingMismatch, strings.Join(bad, ", "))
	}
	return nil
}

// restoreFailureReason is the contract.AnnotationRestoreReason code of a
// failed restore.
func restoreFailureReason(err error) string {
	switch {
	case errors.Is(err, ErrSigningKeyUnavailable):
		return contract.RestoreReasonSigningKeyUnavailable
	case errors.Is(err, ErrSignatureInvalid):
		return contract.RestoreReasonSignatureInvalid
	case errors.Is(err, errArchiveBindingMismatch):
		return contract.RestoreReasonBindingMismatch
	case errors.Is(err, errArchiveDigestMismatch):
		return contract.RestoreReasonDigestMismatch
	case errors.Is(err, errIncompatibleNode):
		return contract.RestoreReasonIncompatibleNode
	case errors.Is(err, contract.ErrArchiveRejected):
		return contract.RestoreReasonArchiveRejected
	case errors.Is(err, errNodePostureUnsafe):
		return contract.RestoreReasonNodePostureUnsafe
	default:
		return contract.RestoreReasonFailed
	}
}

// fetch downloads bucket/object to dst, verifying sha256 when expected != "".
// Returns the content bytes only for small objects (expected use: manifest,
// spec); for the tar the caller reads from dst.
func (r *NodeRestoreReconciler) fetch(ctx context.Context, bucket, object, dst, expectedSHA string, expectedSize, maxBytes int64) ([]byte, error) {
	if maxBytes > 0 && expectedSize > maxBytes {
		return nil, fmt.Errorf("%w: %s exceeds maximum allowed download size (%d bytes)", contract.ErrArchiveRejected, object, maxBytes)
	}
	cfg := r.parallelConfig()
	if rangeStore, ok := r.Store.(RangeObjectStore); ok && expectedSize >= cfg.ThresholdBytes {
		return r.parallelFetch(ctx, rangeStore, bucket, object, dst, expectedSHA, expectedSize, maxBytes, cfg)
	}

	rc, err := r.Store.Get(ctx, bucket, object)
	if err != nil {
		return nil, err
	}
	defer rc.Close()

	f, err := os.OpenFile(dst, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	h := sha256.New()
	small := &boundedBuffer{limit: 4 << 20}
	n, err := io.Copy(io.MultiWriter(f, h, small), io.LimitReader(rc, maxBytes+1))
	cerr := f.Close()
	if err != nil {
		return nil, err
	}
	if cerr != nil {
		return nil, cerr
	}
	if maxBytes > 0 && n > maxBytes {
		return nil, fmt.Errorf("%w: %s exceeds maximum allowed download size (%d bytes)", contract.ErrArchiveRejected, object, maxBytes)
	}
	if expectedSHA != "" {
		if got := hex.EncodeToString(h.Sum(nil)); got != expectedSHA {
			return nil, fmt.Errorf("%w: %s: sha256 %s != manifest %s (%d bytes)", errArchiveDigestMismatch, object, got, expectedSHA, n)
		}
	}
	return small.bytes, nil
}

func (r *NodeRestoreReconciler) parallelFetch(ctx context.Context, s RangeObjectStore, bucket, object, dst, expectedSHA string, totalBytes, maxBytes int64, cfg ParallelUploadConfig) ([]byte, error) {
	if maxBytes > 0 && totalBytes > maxBytes {
		return nil, fmt.Errorf("%w: %s exceeds maximum allowed download size (%d bytes)", contract.ErrArchiveRejected, object, maxBytes)
	}

	f, err := os.OpenFile(dst, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	if err := f.Truncate(totalBytes); err != nil {
		return nil, fmt.Errorf("pre-allocate %s: %w", dst, err)
	}

	numChunks := cfg.MaxConcurrency
	if numChunks <= 0 {
		numChunks = 8
	}
	minPart := cfg.MinPartSize
	if minPart <= 0 {
		minPart = 16 * 1024 * 1024
	}
	chunkSize := totalBytes / int64(numChunks)
	if chunkSize < minPart {
		chunkSize = minPart
		numChunks = int(totalBytes / chunkSize)
		if numChunks < 1 {
			numChunks = 1
		}
	}

	type chunkRange struct {
		offset int64
		size   int64
	}
	chunks := make([]chunkRange, numChunks)
	for i := 0; i < numChunks; i++ {
		offset := int64(i) * chunkSize
		sz := chunkSize
		if i == numChunks-1 {
			sz = totalBytes - offset
		}
		chunks[i] = chunkRange{offset: offset, size: sz}
	}

	var wg sync.WaitGroup
	errCh := make(chan error, numChunks)
	fetchCtx, cancelFetch := context.WithCancel(ctx)
	defer cancelFetch()

	for _, c := range chunks {
		wg.Add(1)
		go func(c chunkRange) {
			defer wg.Done()
			rc, err := s.GetRange(fetchCtx, bucket, object, c.offset, c.offset+c.size-1)
			if err != nil {
				cancelFetch()
				errCh <- fmt.Errorf("fetch range %d-%d: %w", c.offset, c.offset+c.size-1, err)
				return
			}
			defer rc.Close()

			secWriter := io.NewOffsetWriter(f, c.offset)
			lr := io.LimitReader(rc, c.size+1)
			n, err := io.Copy(secWriter, lr)
			if err != nil {
				cancelFetch()
				errCh <- fmt.Errorf("write range %d-%d: %w", c.offset, c.offset+c.size-1, err)
				return
			}
			if n != c.size {
				cancelFetch()
				// The signed manifest's size is authentic: an object of
				// another size isn't the archive it signed.
				errCh <- fmt.Errorf("%w: fetch range %d-%d: expected %d bytes, got %d", errArchiveDigestMismatch, c.offset, c.offset+c.size-1, c.size, n)
				return
			}
		}(c)
	}

	wg.Wait()
	close(errCh)

	if err := <-errCh; err != nil {
		return nil, err
	}

	if expectedSHA != "" {
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			return nil, err
		}
		h := sha256.New()
		if _, err := io.Copy(h, f); err != nil {
			return nil, fmt.Errorf("hash %s: %w", dst, err)
		}
		actualSHA := hex.EncodeToString(h.Sum(nil))
		if actualSHA != expectedSHA {
			return nil, fmt.Errorf("%w: %s: sha256 %s != manifest %s (%d bytes)", errArchiveDigestMismatch, object, actualSHA, expectedSHA, totalBytes)
		}
	}

	return nil, nil
}

type boundedBuffer struct {
	bytes []byte
	limit int
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	if len(b.bytes) < b.limit {
		room := b.limit - len(b.bytes)
		if room > len(p) {
			room = len(p)
		}
		b.bytes = append(b.bytes, p[:room]...)
	}
	return len(p), nil
}

func (r *NodeRestoreReconciler) workDir() string {
	if r.WorkDir != "" {
		return r.WorkDir
	}
	return "/var/lib/pod-migrate/psengine"
}

// SetupWithManager watches pods; the ps-name/injected filter runs in
// Reconcile (annotation predicates on the informer would filter the same
// events at equal cost).
func (r *NodeRestoreReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&corev1.Pod{}).
		Named("psengine-node-restore").
		Complete(r)
}
