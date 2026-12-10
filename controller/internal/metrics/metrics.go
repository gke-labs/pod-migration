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

// Package metrics holds the Prometheus instrumentation for the pod-migration
// controller.  Collectors are registered with the controller-runtime registry
// in init(), so the manager's existing /metrics endpoint serves them with no
// additional wiring beyond importing this package.
package metrics

import (
	"strings"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	pmv1alpha1 "github.com/gke-labs/pod-migration/controller/api/v1alpha1"
)

const (
	OutcomeRestoreVerified = "RestoreVerified"
	OutcomeRestoreInferred = "RestoreInferred"
	OutcomeColdStart       = "ColdStart"
)

var (
	// RestoreCrashFallbackTotal counts cold-start fallbacks triggered because
	// a replacement pod crashed with a recognised gVisor/OCI restore-failure
	// signature.  Counter, not Gauge: each fallback is a discrete destructive
	// action (the replacement pod is deleted) and the rate of those actions is
	// what operators alert on.
	RestoreCrashFallbackTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "pod_migration_restore_crash_fallback_total",
		Help: "Total number of cold-start fallbacks triggered by a matched gVisor/OCI restore crash signature.",
	})

	// RestoreCrashUnmatchedTotal counts StartError/exit-128 container states on
	// a restoring pod whose message matched no known signature.  These take no
	// destructive action; a rising counter means the signature set has drifted
	// from what the runtime actually emits and needs extending.
	RestoreCrashUnmatchedTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "pod_migration_restore_crash_unmatched_total",
		Help: "Total number of StartError/128 restore-pod crashes with no matching restore-failure signature.",
	})

	// OutcomesTotal counts completed pod migration jobs by outcome label.
	// Outcomes: succeeded | failed | timeout | budget_timeout | fallback | succeeded_without_restore | engine_not_registered | restore_lost | deleted
	// (budget_timeout: timed out waiting in Pending for the PodDisruptionBudget, with nothing checkpointed;
	// engine_not_registered: the job names a snapshot engine that the controller doesn't register;
	// restore_lost: a restored replacement's container restarted before the restore was verified;
	// deleted: an active job was deleted before migration completed;
	// succeeded_without_restore includes NoCompatibleNode and PlacementTimeout, #14)
	OutcomesTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "pod_migration_outcomes_total",
		Help: "Total number of completed pod migration jobs by outcome.",
	}, []string{"outcome"})

	// RestoreVerdictsTotal counts restore verdicts on replacement pods (C6),
	// by engine and verdict, so a restore the engine confirmed can be told
	// apart from one that was inferred.
	// Verdicts: confirmed | inferred | cold_start | failed | lost | timeout | no_compatible_node | placement_timeout | snapshot_deleting | snapshot_gone
	// (no_compatible_node: only for a job that an earlier version of the pod
	// gate held, with placement on, because no node met the engine's
	// placement constraints; its replacement started cold;
	// placement_timeout: the replacement released with those constraints
	// wasn't scheduled in time, so it was deleted for its owner to recreate,
	// to start cold; #14; snapshot_deleting: the job's snapshot was being
	// deleted before its replacement was released, so it started cold; #265;
	// snapshot_gone: the same for a snapshot that was already gone; #269)
	RestoreVerdictsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "pod_migration_restore_verdicts_total",
		Help: "Total number of restore verdicts on replacement pods, by engine and verdict.",
	}, []string{"engine", "verdict"})

	// PhaseDurationSeconds tracks duration of pod migration phases in seconds.
	// Phases: pending | snapshotting | evicting | restoring
	PhaseDurationSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "pod_migration_phase_duration_seconds",
		Help:    "Duration of pod migration phases in seconds.",
		Buckets: prometheus.ExponentialBuckets(1, 2, 12),
	}, []string{"phase"})

	// ActiveMigrations tracks the number of currently active pod migrations.
	ActiveMigrations = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "pod_migration_active",
		Help: "Number of currently active pod migrations.",
	})

	// InvariantViolationsTotal counts detected correctness invariant violations by invariant ID.
	InvariantViolationsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "pod_migration_invariant_violations_total",
		Help: "Total number of detected correctness invariant violations by invariant ID.",
	}, []string{"invariant"})

	// SpotPreemptionTriggeredTotal counts pods for which spot preemption migration was initiated.
	SpotPreemptionTriggeredTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "pod_migration_spot_preemption_triggered_total",
		Help: "Total number of pod migrations initiated due to spot VM preemption.",
	})

	// VPAResizeTriggeredTotal counts pods for which a warm live migration was initiated
	// due to a VPA eviction on an infeasible in-place upsize (#349).
	VPAResizeTriggeredTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "pod_migration_vpa_resize_triggered_total",
		Help: "Total number of warm pod migrations initiated due to VPA eviction with an infeasible upsize.",
	})

	// SpotPreemptionSkippedTotal counts pods skipped on spot preemption by reason.
	// Reasons: ineligible | unfenced_engine | no_policy | unknown_memory |
	// no_replica_key | ambiguous_replica_key | budget_exceeded
	SpotPreemptionSkippedTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "pod_migration_spot_preemption_skipped_total",
		Help: "Total number of pods skipped for spot preemption migration by reason.",
	}, []string{"reason"})

	// BudgetChecksTotal counts the dry-run evictions that check a source's
	// disruption budget before its checkpoint (#42), by result.
	// Results: allowed | budget_exhausted | in_flight | check_error
	BudgetChecksTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "pod_migration_budget_checks_total",
		Help: "Total number of disruption budget checks (dry-run evictions) before a checkpoint, by result.",
	}, []string{"result"})

	// FenceWebhookRequestsTotal counts fence webhook requests by action.
	// Actions: fenced | unchanged | not_fenced | skipped | decode_error
	FenceWebhookRequestsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "pod_migration_fence_webhook_requests_total",
		Help: "Total number of pod status updates seen by the fence webhook, by action.",
	}, []string{"action"})

	// SourceFenceTotal counts the controller's fence actions on migration
	// sources (#131), by action.
	// Actions: fenced | unfenced | kept | refenced
	// (fenced: before the checkpoint; unfenced: a failed migration returned
	// the source to service; kept: a failed migration kept it fenced and
	// evicts it; refenced: the source stopped after it was unfenced)
	SourceFenceTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "pod_migration_source_fence_total",
		Help: "Total number of fence actions on migration sources, by action.",
	}, []string{"action"})

	// SourceFencedSeconds tracks how long a migration source was fenced, by
	// outcome.
	// Outcomes: migrated | unfenced
	// (migrated: until the migration moved on to restoring, with the source
	// gone; unfenced: until a failed migration returned it to service)
	SourceFencedSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "pod_migration_source_fenced_seconds",
		Help:    "Time a migration source spent fenced, by outcome.",
		Buckets: prometheus.ExponentialBuckets(1, 2, 12),
	}, []string{"outcome"})

	// SkippedMigrationsTotal counts migration trigger evaluations that skipped
	// live migration by canonical reason and engine (by decision).
	// Reasons: not_opted_in | unsupported_runtime | multi_container | host_network |
	// node_not_ready | no_ready_policy | unfenced_engine | readiness_gates_unsatisfied |
	// pdb_timed_out | owner_unreadable | vpa_resize_eviction | no_replica_key |
	// ambiguous_replica_key | already_restored | missing_command | unknown_memory |
	// budget_exceeded | ineligible | bare_pod_not_draining
	// Engines: gke-pod-snapshots | criu | none
	SkippedMigrationsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "pod_migration_skipped_total",
		Help: "Total number of migration trigger evaluations that skipped live migration (by decision), labeled by canonical reason and engine.",
	}, []string{"reason", "engine"})

	// WebhookRejectedRequestsTotal counts requests to the webhook server that
	// were answered 404. A request whose path is a webhook's path followed by
	// another secret, as a stale webhook configuration sends, counts under
	// that webhook's path; any other path, a webhook's bare path included,
	// counts as "unknown". So the label never records what the caller sent.
	WebhookRejectedRequestsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "pod_migration_webhook_rejected_requests_total",
		Help: "Requests to the webhook server answered 404, by the webhook path they name when another secret follows it (unknown for any other path).",
	}, []string{"webhook"})

	// WebhookPreviousSecretRequestsTotal counts requests to the webhook server
	// that were served using the previous secret during its grace period, by
	// webhook path. Operators can watch this to confirm when callers have moved
	// to the new secret path.
	WebhookPreviousSecretRequestsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "pod_migration_webhook_previous_secret_requests_total",
		Help: "Requests to the webhook server served using the previous secret during its grace period, by webhook path.",
	}, []string{"webhook"})

	// MigratableCoveredRunningPods tracks the number of running pods in a migratable
	// namespace covered by a Ready migration policy and eligible runtime.
	MigratableCoveredRunningPods = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "pod_migration_covered_running_pods",
		Help: "Number of running pods in a migratable namespace covered by a Ready migration policy and eligible runtime.",
	}, []string{"namespace"})

	// MigratableTotalRunningPods tracks the total number of running pods in a migratable namespace.
	MigratableTotalRunningPods = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "pod_migration_total_running_pods",
		Help: "Total number of running pods in a migratable namespace.",
	}, []string{"namespace"})

	// MigratableCoverageRatio tracks the fraction (0.0 to 1.0) of running pods in a
	// migratable namespace covered by a Ready migration policy and eligible runtime.
	MigratableCoverageRatio = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "pod_migration_coverage_ratio",
		Help: "Share of running pods in a migratable namespace covered by a Ready migration policy and eligible runtime (0.0 to 1.0).",
	}, []string{"namespace"})

	// ApplicationDowntimeSeconds tracks the observed application downtime (pause duration)
	// from source pod traffic stop to replacement pod Ready, by engine and outcome.
	// Outcomes: RestoreVerified | RestoreInferred | ColdStart
	ApplicationDowntimeSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "pod_migration_application_downtime_seconds",
		Help:    "Application pause duration (traffic stopped on source until replacement became Ready) in seconds, by engine and restore outcome.",
		Buckets: prometheus.ExponentialBuckets(1, 2, 12),
	}, []string{"engine", "outcome"})

	activeJobsMu sync.Mutex
	activeJobs   = make(map[string]struct{})

	coverageNamespacesMu sync.Mutex
	coverageNamespaces   = make(map[string]struct{})
)

func init() {
	ctrlmetrics.Registry.MustRegister(
		RestoreCrashFallbackTotal,
		RestoreCrashUnmatchedTotal,
		OutcomesTotal,
		PhaseDurationSeconds,
		ActiveMigrations,
		InvariantViolationsTotal,
		SpotPreemptionTriggeredTotal,
		VPAResizeTriggeredTotal,
		SpotPreemptionSkippedTotal,
		BudgetChecksTotal,
		FenceWebhookRequestsTotal,
		SourceFenceTotal,
		SourceFencedSeconds,
		RestoreVerdictsTotal,
		SkippedMigrationsTotal,
		WebhookRejectedRequestsTotal,
		WebhookPreviousSecretRequestsTotal,
		MigratableCoveredRunningPods,
		MigratableTotalRunningPods,
		MigratableCoverageRatio,
		ApplicationDowntimeSeconds,
	)
}

// RecordVPAResizeTriggered increments the counter for warm live migrations initiated
// for VPA evictions with infeasible in-place upsizes (#349).
func RecordVPAResizeTriggered() {
	VPAResizeTriggeredTotal.Inc()
}

// RecordMigrationSkipped increments the counter for skipped pod live migrations.
func RecordMigrationSkipped(reason, engine string) {
	if engine == "" {
		engine = "none"
	}
	if reason != "" {
		SkippedMigrationsTotal.WithLabelValues(reason, engine).Inc()
	}
}

// RecordNamespaceCoverage sets the gauge metrics for running pod coverage in a migratable namespace.
func RecordNamespaceCoverage(namespace string, covered, total int) {
	if namespace == "" {
		return
	}
	coverageNamespacesMu.Lock()
	coverageNamespaces[namespace] = struct{}{}
	coverageNamespacesMu.Unlock()

	MigratableCoveredRunningPods.WithLabelValues(namespace).Set(float64(covered))
	MigratableTotalRunningPods.WithLabelValues(namespace).Set(float64(total))
	ratio := 0.0
	if total > 0 {
		ratio = float64(covered) / float64(total)
	}
	MigratableCoverageRatio.WithLabelValues(namespace).Set(ratio)
}

// ClearNamespaceCoverage removes the gauge metrics for a namespace that is no longer migratable.
func ClearNamespaceCoverage(namespace string) {
	if namespace == "" {
		return
	}
	coverageNamespacesMu.Lock()
	delete(coverageNamespaces, namespace)
	coverageNamespacesMu.Unlock()

	MigratableCoveredRunningPods.DeleteLabelValues(namespace)
	MigratableTotalRunningPods.DeleteLabelValues(namespace)
	MigratableCoverageRatio.DeleteLabelValues(namespace)
}

// CoverageNamespaces returns a slice of all namespaces currently carrying coverage metrics.
func CoverageNamespaces() []string {
	coverageNamespacesMu.Lock()
	defer coverageNamespacesMu.Unlock()
	res := make([]string, 0, len(coverageNamespaces))
	for ns := range coverageNamespaces {
		res = append(res, ns)
	}
	return res
}

// RecordApplicationDowntime records the observed application downtime in seconds
// for a completed migration by engine and restore outcome (RestoreVerified,
// RestoreInferred, ColdStart).
func RecordApplicationDowntime(engine, outcome string, durationSeconds float64) {
	if engine != "" && outcome != "" && durationSeconds >= 0 {
		ApplicationDowntimeSeconds.WithLabelValues(engine, outcome).Observe(durationSeconds)
	}
}

// RecordSourceFence increments the source fence counter for the given action.
func RecordSourceFence(action string) {
	if action != "" {
		SourceFenceTotal.WithLabelValues(action).Inc()
	}
}

// RecordSourceFencedDuration records how long a source was fenced.
func RecordSourceFencedDuration(outcome string, durationSeconds float64) {
	if outcome != "" && durationSeconds >= 0 {
		SourceFencedSeconds.WithLabelValues(outcome).Observe(durationSeconds)
	}
}

// RecordRestoreVerdict increments the restore verdict counter for engine and
// verdict.
func RecordRestoreVerdict(engine, verdict string) {
	if verdict != "" {
		RestoreVerdictsTotal.WithLabelValues(engine, verdict).Inc()
	}
}

// RecordBudgetCheck increments the disruption budget check counter for the given result.
func RecordBudgetCheck(result string) {
	if result != "" {
		BudgetChecksTotal.WithLabelValues(result).Inc()
	}
}

// RecordFenceWebhookRequest increments the fence webhook request counter for the given action.
func RecordFenceWebhookRequest(action string) {
	if action != "" {
		FenceWebhookRequestsTotal.WithLabelValues(action).Inc()
	}
}

// RecordSpotPreemptionTriggered increments the spot preemption triggered counter.
func RecordSpotPreemptionTriggered() {
	SpotPreemptionTriggeredTotal.Inc()
}

// RecordSpotPreemptionSkipped increments the spot preemption skipped counter for the given reason.
func RecordSpotPreemptionSkipped(reason string) {
	if reason != "" {
		SpotPreemptionSkippedTotal.WithLabelValues(reason).Inc()
	}
}

// RecordInvariantViolation increments the invariant violation counter for the given invariant ID (e.g. "I1").
func RecordInvariantViolation(invariant string) {
	if invariant != "" {
		InvariantViolationsTotal.WithLabelValues(invariant).Inc()
	}
}

// MarkPMJActive adds a PMJ key to the active tracking set and updates ActiveMigrations.
func MarkPMJActive(key string) {
	activeJobsMu.Lock()
	defer activeJobsMu.Unlock()
	if _, ok := activeJobs[key]; !ok {
		activeJobs[key] = struct{}{}
		ActiveMigrations.Set(float64(len(activeJobs)))
	}
}

// MarkPMJInactive removes a PMJ key from the active tracking set and updates ActiveMigrations.
func MarkPMJInactive(key string) {
	activeJobsMu.Lock()
	defer activeJobsMu.Unlock()
	if _, ok := activeJobs[key]; ok {
		delete(activeJobs, key)
		ActiveMigrations.Set(float64(len(activeJobs)))
	}
}

// RecordPhaseDuration records the observed duration for a given migration phase.
func RecordPhaseDuration(phase string, durationSeconds float64) {
	if durationSeconds >= 0 {
		PhaseDurationSeconds.WithLabelValues(phase).Observe(durationSeconds)
	}
}

// RecordOutcome increments the counter for a completed migration outcome.
func RecordOutcome(outcome string) {
	OutcomesTotal.WithLabelValues(outcome).Inc()
}

// OutcomeFor derives the Prometheus outcome label for a terminal phase and reason.
func OutcomeFor(phase pmv1alpha1.PodMigrationJobPhase, reason string) string {
	switch phase {
	case pmv1alpha1.PodMigrationJobPhaseSucceeded:
		return "succeeded"
	case pmv1alpha1.PodMigrationJobPhaseSucceededWithoutRestore:
		if reason == "RestoreLost" {
			return "restore_lost"
		}
		// No node took the restore under the snapshot engine's placement
		// constraints (#14). PlacementTimeout says "timeout", but it's about
		// placement, like NoCompatibleNode, not a restore that ran out of
		// time.
		if reason == "NoCompatibleNode" || reason == "PlacementTimeout" {
			return "succeeded_without_restore"
		}
		if strings.Contains(strings.ToLower(reason), "timeout") {
			return "timeout"
		}
		// RestoreIncompatibleNode is a cold start too (#294): the engine
		// refused the restore on an incompatible node.
		if reason == "FallbackToColdStart" || reason == "RestoreIncompatibleNode" || strings.Contains(strings.ToLower(reason), "fallback") {
			return "fallback"
		}
		return "succeeded_without_restore"
	default:
		if strings.Contains(strings.ToLower(reason), "timeout") {
			return "timeout"
		}
		return "failed"
	}
}

// ResetActiveJobsForTest resets active migration tracking state for unit tests.
func ResetActiveJobsForTest() {
	activeJobsMu.Lock()
	defer activeJobsMu.Unlock()
	activeJobs = make(map[string]struct{})
	ActiveMigrations.Set(0)
}

// ResetCoverageForTest resets coverage and skipped metrics for unit tests.
func ResetCoverageForTest() {
	coverageNamespacesMu.Lock()
	coverageNamespaces = make(map[string]struct{})
	coverageNamespacesMu.Unlock()

	MigratableCoveredRunningPods.Reset()
	MigratableTotalRunningPods.Reset()
	MigratableCoverageRatio.Reset()
	SkippedMigrationsTotal.Reset()
}
