// Package invariants implements the stateless, zero-API-call Correctness Guard Rail
// evaluator for GKE Live Pod Migration (LPM).
package invariants

import (
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	pmv1alpha1 "github.com/gke-labs/pod-migration/controller/api/v1alpha1"
)

// Mode controls runtime enforcement when an invariant violation is detected.
type Mode string

const (
	// ModeDisabled (default) turns off invariant evaluation completely.
	ModeDisabled Mode = "disabled"
	// ModeObserve records Prometheus metrics, emits Kubernetes Warning Events
	// (Reason: InvariantViolation), and logs structured ERROR entries without
	// interrupting active migrations.
	ModeObserve Mode = "observe"
	// ModeStrict (enabled in per-merge CI T1/T2 and nightly T3) performs all observe
	// actions and immediately transitions offending PodMigrationJobs to PhaseFailed.
	ModeStrict Mode = "strict"
)

// ParseMode validates and normalizes the --invariant-mode CLI flag.
func ParseMode(raw string) (Mode, error) {
	switch Mode(strings.ToLower(strings.TrimSpace(raw))) {
	case "", ModeDisabled:
		return ModeDisabled, nil
	case ModeObserve:
		return ModeObserve, nil
	case ModeStrict:
		return ModeStrict, nil
	default:
		return "", fmt.Errorf("invalid invariant mode %q (expected disabled, observe, or strict)", raw)
	}
}

// ReconcileSnapshot holds the point-in-time, in-memory state evaluated by pure
// invariant predicates (I1-I9+) at the end of a reconcile cycle without issuing
// any extra Kubernetes API server requests.
type ReconcileSnapshot struct {
	Now        time.Time
	Reconciler string

	// Primary objects under reconciliation in the current step (any may be nil).
	PrimaryPMJ       *pmv1alpha1.PodMigrationJob
	PrimaryPod       *corev1.Pod
	PrimaryMigration *pmv1alpha1.PodMigration

	// Optional contextual slices populated from the informer cache for PMJ reconciles.
	NamespacePMJs []pmv1alpha1.PodMigrationJob
	NamespacePods []corev1.Pod

	// TargetingPMJs holds the jobs that target the primary pod (Spec.TargetPodUID),
	// for reconcilers that don't list the namespace. Only I2 reads it, to tell a
	// replacement that a newer job is migrating again (#151) from one that started cold.
	TargetingPMJs []pmv1alpha1.PodMigrationJob

	// Explicit state signals captured during the reconcile step.
	PodListFailed                bool
	PMJListFailed                bool
	HasOrphanedTrigger           bool
	RestoreCrashSignatureMatched bool

	// PrimarySnapshotConditions holds the status.conditions of the active PodSnapshot
	// (when present in the informer cache) so cross-CRD invariants can inspect
	// Checkpoint / StorageReplicated / Ready sub-conditions without extra API calls.
	PrimarySnapshotConditions []metav1.Condition

	// SnapshotProgress maps "<namespace>/<pmj-name>" to the latest in-memory
	// checkpoint progress observed for active Snapshotting PodMigrationJobs
	// without issuing extra API server requests.
	SnapshotProgress map[string]SnapshotProgress `json:"SnapshotProgress,omitempty"`

	// RestoreOrders optionally inspects a pod's engine-specific restore order or
	// cold-start bypass without mutating the pod (C5). When nil, invariants fall
	// back to the GKE Pod Snapshots podsnapshot.gke.io/ps-name annotation.
	RestoreOrders RestoreOrderFunc `json:"-"`

	// index holds a prebuilt, read-only pointer index over Primary/Namespace pods
	// and PMJs shared across all rules within a single Engine.Evaluate call.
	index *snapshotIndex
}

// snapshotIndex holds a read-only pointer index over Primary/Namespace pods and
// PMJs shared across rules in a single evaluation. It assumes namespaced
// Kubernetes objects with unique UIDs: pods and jobs are deduplicated
// first-seen by "<namespace>/<name>", and podByUID indexes non-empty UIDs
// first-seen.
type snapshotIndex struct {
	pods     []*corev1.Pod
	jobs     []*pmv1alpha1.PodMigrationJob
	podByKey map[string]*corev1.Pod
	podByUID map[types.UID]*corev1.Pod
	jobByKey map[string]*pmv1alpha1.PodMigrationJob
}

func buildSnapshotIndex(s *ReconcileSnapshot) *snapshotIndex {
	if s == nil {
		return &snapshotIndex{}
	}

	jobCap := len(s.NamespacePMJs)
	if s.PrimaryPMJ != nil && s.PrimaryPMJ.Name != "" {
		jobCap++
	}
	jobs := make([]*pmv1alpha1.PodMigrationJob, 0, jobCap)
	jobByKey := make(map[string]*pmv1alpha1.PodMigrationJob, jobCap)
	if s.PrimaryPMJ != nil && s.PrimaryPMJ.Name != "" {
		key := s.PrimaryPMJ.Namespace + "/" + s.PrimaryPMJ.Name
		jobByKey[key] = s.PrimaryPMJ
		jobs = append(jobs, s.PrimaryPMJ)
	}
	for i := range s.NamespacePMJs {
		j := &s.NamespacePMJs[i]
		key := j.Namespace + "/" + j.Name
		if _, ok := jobByKey[key]; !ok {
			jobByKey[key] = j
			jobs = append(jobs, j)
		}
	}

	podCap := len(s.NamespacePods)
	if s.PrimaryPod != nil && s.PrimaryPod.Name != "" {
		podCap++
	}
	pods := make([]*corev1.Pod, 0, podCap)
	podByKey := make(map[string]*corev1.Pod, podCap)
	podByUID := make(map[types.UID]*corev1.Pod, podCap)
	if s.PrimaryPod != nil && s.PrimaryPod.Name != "" {
		key := s.PrimaryPod.Namespace + "/" + s.PrimaryPod.Name
		podByKey[key] = s.PrimaryPod
		pods = append(pods, s.PrimaryPod)
		if s.PrimaryPod.UID != "" {
			podByUID[s.PrimaryPod.UID] = s.PrimaryPod
		}
	}
	for i := range s.NamespacePods {
		p := &s.NamespacePods[i]
		key := p.Namespace + "/" + p.Name
		if _, ok := podByKey[key]; !ok {
			podByKey[key] = p
			pods = append(pods, p)
			if p.UID != "" {
				if _, seenUID := podByUID[p.UID]; !seenUID {
					podByUID[p.UID] = p
				}
			}
		}
	}

	return &snapshotIndex{
		pods:     pods,
		jobs:     jobs,
		podByKey: podByKey,
		podByUID: podByUID,
		jobByKey: jobByKey,
	}
}

func (s *ReconcileSnapshot) getIndex() *snapshotIndex {
	if s == nil {
		return &snapshotIndex{}
	}
	if s.index != nil {
		return s.index
	}
	return buildSnapshotIndex(s)
}

// SnapshotProgress captures the point-in-time checkpoint progress observed for an
// active Snapshotting PodMigrationJob without issuing additional API requests.
type SnapshotProgress struct {
	// Ready is true when the snapshot provider reports the checkpoint is ready
	// to advance to Evicting.
	Ready bool `json:"Ready,omitempty"`
	// Failed is true when the snapshot provider reports a terminal snapshot failure
	// or refusal (PhaseFailed / PhaseRefused).
	Failed bool `json:"Failed,omitempty"`
	// LastProgressTime is the most recent timestamp at which the snapshot made
	// forward progress. For a Ready snapshot, it is when the snapshot became
	// Ready, or zero when the provider doesn't report that (#231).
	LastProgressTime time.Time `json:"LastProgressTime,omitempty"`
}

// RestoreOrderFunc inspects a replacement pod for the restore order of
// engineName (or the default/registered engines when engineName is empty).
// When present is true, either snapshotRef is the non-empty checkpoint
// identifier ordered for restore or coldStartBypass is true.
//
// It must only read the pod (C5). Besides real pods, the invariants pass it
// probe pods, copies of a pod that carry a single annotation or lack one, to
// learn which annotation an engine reads; an engine whose order is not the
// (trimmed) value of one pod annotation therefore has orders of unknown API
// group, which I1 matches against every group.
type RestoreOrderFunc func(engineName string, pod *corev1.Pod) (snapshotRef string, coldStartBypass bool, present bool)

// Violation represents a single detected violation of an invariant (I1-I9).
type Violation struct {
	InvariantID         string
	InvariantName       string
	Reason              string
	Message             string
	Namespace           string
	PMJName             string
	PodName             string
	ConsecutiveRequired int           // Optional per-violation consecutive samples required before strict abort (>0)
	DurationRequired    time.Duration // Optional per-violation minimum duration required before strict abort (>0)
}

// Rule is a pure, stateless predicate over a ReconcileSnapshot.
type Rule interface {
	ID() string
	Name() string
	Evaluate(s *ReconcileSnapshot) []Violation
}

// DebouncedRule is an optional interface implemented by Invariant Rules
// that require multiple consecutive reconcile samples and a minimum elapsed
// duration detecting a violation before escalating to strict mode abort.
type DebouncedRule interface {
	Rule
	ConsecutiveSamples() int
	MinimumDuration() time.Duration
}

type debouncedRule struct {
	Rule
	consecutive     int
	minimumDuration time.Duration
}

func (r debouncedRule) ConsecutiveSamples() int {
	return r.consecutive
}

func (r debouncedRule) MinimumDuration() time.Duration {
	return r.minimumDuration
}

// NewDebouncedRule wraps an existing Rule to require N consecutive reconcile samples
// and a minimum duration since first observation before strict mode triggers failure.
// If consecutive < 1, it defaults to 1. If minDuration < 0, it defaults to 0.
func NewDebouncedRule(r Rule, consecutive int, minDuration time.Duration) DebouncedRule {
	if consecutive < 1 {
		consecutive = 1
	}
	if minDuration < 0 {
		minDuration = 0
	}
	return debouncedRule{
		Rule:            r,
		consecutive:     consecutive,
		minimumDuration: minDuration,
	}
}

type funcRule struct {
	id   string
	name string
	fn   func(s *ReconcileSnapshot) []Violation
}

func (r funcRule) ID() string                                { return r.id }
func (r funcRule) Name() string                              { return r.name }
func (r funcRule) Evaluate(s *ReconcileSnapshot) []Violation { return r.fn(s) }
