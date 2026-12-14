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

package report

// Engine-comparison markdown table (#354): one row per engine x scenario,
// built from analyzed run.json files, plus the publish gate that refuses a
// table with failed trials or the wrong number of trials.

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/gke-labs/pod-migration/tools/pmprofiler/internal/analyze"
)

// NotRecorded marks a cell the collected data doesn't support.
const NotRecorded = "n/r"

// UnknownEngine is the row key for migrations whose engine was not recorded.
const UnknownEngine = "unknown"

// engineLabels are the display names of the engines the controller ships.
var engineLabels = map[string]string{
	"criu":              "CRIU (runc)",
	"gke-pod-snapshots": "GKE Pod Snapshots (gVisor)",
}

// BenchRow is one engine x scenario cell of the comparison table.
type BenchRow struct {
	Engine   string
	Scenario string

	Measured         int // migrations in the measured population
	Restored         int // completed with a restore signal
	InferredRestored int // completed with an inferred restore signal (RestoreInferred)
	ColdStart        int // completed, engine reported the restore failed
	Completed        int // restored + replaced + cold-start
	// Failed counts trials that didn't complete as a verified migration:
	// failed, wedged, no-replacement, in-flight, refused, and replaced
	// (completed with no restore verdict either way).
	Failed       int
	FailedDetail map[string]int

	Checkpoint analyze.Stats // job snapshottingStartTime -> PodSnapshot Ready
	Archive    analyze.Stats // archive bytes (GCS sampling)
	AppPause   analyze.Stats // job status.applicationPauseDuration
	E2E        analyze.Stats // job creation -> replacement Ready

	// App checks recorded with `pmprofiler check` / `pmprofiler continuity`:
	// passing checks over recorded checks (one per trial for the benchmark
	// driver). MixedChecks is set when a run that contributed to the row
	// held more than one engine, so its run-level checks can't be split.
	StatePass, StateN int
	ContPass, ContN   int
	MixedChecks       bool

	// Invariant violations of the runs that contributed to the row, and the
	// /metrics payloads those runs read.
	Invariants     float64
	MetricsSamples int
}

type benchKey struct{ engine, scenario string }

func isFailedOutcome(o string) bool {
	switch o {
	case analyze.OutcomeRestored, analyze.OutcomeColdStart:
		return false
	}
	return true
}

func isContinuityCheck(name string) bool {
	return strings.Contains(strings.ToLower(name), "write continuity")
}

func isStateCheck(name string) bool {
	return strings.Contains(strings.ToLower(name), "state survived") && !isContinuityCheck(name)
}

// BenchmarkRows groups the measured migrations of runs by engine and
// scenario. Rows are sorted by scenario, then engine.
func BenchmarkRows(runs []*analyze.Run) []BenchRow {
	rows := map[benchKey]*BenchRow{}
	migs := map[benchKey][]analyze.Migration{}
	var order []benchKey
	get := func(k benchKey) *BenchRow {
		r, ok := rows[k]
		if !ok {
			r = &BenchRow{Engine: k.engine, Scenario: k.scenario, FailedDetail: map[string]int{}}
			rows[k] = r
			order = append(order, k)
		}
		return r
	}
	for _, run := range runs {
		engines := map[string]bool{}
		for _, m := range run.Migrations {
			if m.Population != "" {
				continue
			}
			eng := m.Engine
			if eng == "" {
				eng = UnknownEngine
			}
			engines[eng] = true
			k := benchKey{eng, run.Scenario}
			r := get(k)
			migs[k] = append(migs[k], m)
			r.Measured++
			switch m.Outcome {
			case analyze.OutcomeRestored:
				r.Restored++
				if m.RestoreEvidence == analyze.EvidenceInferred {
					r.InferredRestored++
				}
				r.Completed++
			case analyze.OutcomeColdStart:
				r.ColdStart++
				r.Completed++
			case analyze.OutcomeReplaced:
				r.Completed++
			}
			if isFailedOutcome(m.Outcome) {
				r.Failed++
				r.FailedDetail[m.Outcome]++
			}
		}
		// Run-level data: checks and invariant counts. A run with one
		// engine attributes them to that engine's row; a mixed run can't.
		for eng := range engines {
			r := get(benchKey{eng, run.Scenario})
			r.Invariants += run.TotalInvariantViolations
			r.MetricsSamples += run.InvariantMetricsSamples
			if len(engines) > 1 {
				r.MixedChecks = true
				continue
			}
			for _, c := range run.Checks {
				switch {
				case isContinuityCheck(c.Name):
					r.ContN++
					if c.Pass {
						r.ContPass++
					}
				case isStateCheck(c.Name):
					r.StateN++
					if c.Pass {
						r.StatePass++
					}
				}
			}
		}
	}
	out := make([]BenchRow, 0, len(order))
	for _, k := range order {
		r := rows[k]
		ms := migs[k]
		r.Checkpoint = analyze.Distribution(ms, func(m analyze.Migration) float64 { return deref(m.CheckpointS) })
		r.AppPause = analyze.Distribution(ms, func(m analyze.Migration) float64 { return deref(m.AppPauseS) })
		r.E2E = analyze.Distribution(ms, func(m analyze.Migration) float64 { return m.E2ES })
		r.Archive = analyze.Distribution(ms, func(m analyze.Migration) float64 {
			if m.SnapshotBytes <= 0 {
				return -1
			}
			return float64(m.SnapshotBytes)
		})
		out = append(out, *r)
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Scenario != out[j].Scenario {
			return out[i].Scenario < out[j].Scenario
		}
		return out[i].Engine < out[j].Engine
	})
	return out
}

func deref(v *float64) float64 {
	if v == nil {
		return -1
	}
	return *v
}

func engineLabel(e string) string {
	if l, ok := engineLabels[e]; ok {
		return l
	}
	return "`" + e + "`"
}

// secCell renders p50 / p95 in whole seconds (Kubernetes timestamps have
// 1 s resolution), with the sample count when fewer than the completed
// trials have the value, so left-out trials are visible.
func secCell(s analyze.Stats, completed int) string {
	if s.N == 0 {
		return NotRecorded
	}
	cell := fmt.Sprintf("%.0f s / %.0f s", s.P50, s.P95)
	if s.N < completed {
		cell += fmt.Sprintf(" (%d of %d)", s.N, completed)
	}
	return cell
}

func bytesCell(s analyze.Stats) string {
	if s.N == 0 {
		return NotRecorded
	}
	return fmtBytes(s.P50)
}

// formatRestoredCell renders the restore count, noting inferred restores
// when present (e.g. "10 (inferred)" or "10 (4 inferred)").
func formatRestoredCell(restored, inferred int) string {
	if inferred > 0 {
		if inferred == restored {
			return fmt.Sprintf("%d (inferred)", restored)
		}
		return fmt.Sprintf("%d (%d inferred)", restored, inferred)
	}
	return fmt.Sprintf("%d", restored)
}

func restoredCell(r BenchRow) string {
	return formatRestoredCell(r.Restored, r.InferredRestored)
}

func continuityCell(r BenchRow) string {
	switch {
	case r.MixedChecks:
		return "n/a (mixed-engine run)"
	case r.ContN == 0:
		if r.Scenario == "B1" || strings.HasPrefix(r.Scenario, "B1 ") {
			return "n/a"
		}
		return NotRecorded
	}
	return fmt.Sprintf("%d/%d", r.ContPass, r.ContN)
}

func ratioCell(pass, n int, mixed bool) string {
	switch {
	case mixed:
		return "n/a (mixed-engine run)"
	case n == 0:
		return NotRecorded
	}
	return fmt.Sprintf("%d/%d", pass, n)
}

func trialsCell(r BenchRow) string {
	if r.Failed == 0 {
		return fmt.Sprintf("%d", r.Measured)
	}
	var parts []string
	for _, o := range sortedKeys(r.FailedDetail) {
		parts = append(parts, fmt.Sprintf("%d %s", r.FailedDetail[o], o))
	}
	return fmt.Sprintf("%d (%s)", r.Measured, strings.Join(parts, ", "))
}

func coldCell(r BenchRow) string {
	if r.Completed == 0 {
		return NotRecorded
	}
	return fmt.Sprintf("%d/%d (%.0f%%)", r.ColdStart, r.Completed, 100*float64(r.ColdStart)/float64(r.Completed))
}

func invCell(r BenchRow) string {
	if r.MetricsSamples == 0 {
		if r.Invariants > 0 {
			return fmt.Sprintf("%g (events only)", r.Invariants)
		}
		return NotRecorded + " (no /metrics scrape)"
	}
	return fmt.Sprintf("%g", r.Invariants)
}

func sortedKeys(m map[string]int) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// WriteBenchmarkMarkdown renders rows as a markdown document for
// docs/benchmarks: the comparison table, the environment the runs recorded,
// and how each column is measured.
func WriteBenchmarkMarkdown(w io.Writer, title string, runs []*analyze.Run, rows []BenchRow, extraEnv []string) error {
	var b bytes.Buffer
	fmt.Fprintf(&b, "# %s\n\n", title)
	b.WriteString("Generated by `pmprofiler report --markdown-out` from the analyzed runs. ")
	b.WriteString("Durations are p50 / p95 (nearest rank) over completed trials, in whole seconds (Kubernetes timestamps have 1 s resolution). ")
	fmt.Fprintf(&b, "`%s` means the runs did not record the data for that cell.\n\n", NotRecorded)

	b.WriteString("| Engine | Scenario | Trials | Restored | Checkpoint + upload | Archive size (p50) | App pause | End-to-end | State survival | Write continuity | Cold fallback | Invariant violations |\n")
	b.WriteString("|---|---|---|---|---|---|---|---|---|---|---|---|\n")
	for _, r := range rows {
		fmt.Fprintf(&b, "| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |\n",
			engineLabel(r.Engine), mdCell(r.Scenario), trialsCell(r), restoredCell(r),
			secCell(r.Checkpoint, r.Completed), bytesCell(r.Archive), secCell(r.AppPause, r.Completed), secCell(r.E2E, r.Completed),
			ratioCell(r.StatePass, r.StateN, r.MixedChecks), continuityCell(r),
			coldCell(r), invCell(r))
	}

	if env := append(environment(runs), extraEnv...); len(env) > 0 {
		b.WriteString("\n## Environment\n\n")
		for _, line := range env {
			b.WriteString("- " + line + "\n")
		}
	}

	b.WriteString(`
## How each column is measured

- **Trials**: migrations in the measured population (warmups excluded). Trials that did not complete as a verified migration are listed by outcome.
- **Restored**: trials with a restore signal: the CRIU engine's ` + "`pod-migrate.io/psengine-restore: restored`" + ` annotation, or the job's ` + "`Restored=True`" + ` condition. GKE Pod Snapshots restores are marked ` + "`(inferred)`" + ` because the engine emits no positive restore signal; the controller infers them after the replacement has stayed Ready, without a restart, for the stabilization window (30 s by default). End-to-end stops at the replacement's ` + "`Ready`" + ` condition, so it does not include that window.
- **Checkpoint + upload**: the job's ` + "`status.snapshottingStartTime`" + ` to the PodSnapshot becoming ready (` + "`Ready`" + `, ` + "`Uploaded`" + ` or ` + "`Finalized`" + ` True), the same way for both engines (trigger, checkpoint and upload: verified for CRIU, best-effort Ready for GKE Pod Snapshots per engine contract C3). The two timestamps come from different clocks (controller and engine).
- **Archive size**: the snapshot's total size in the collector's GCS sampling (` + "`collect --gcs-bucket`" + `): the largest sum, within one sample, of the objects in a folder named after the snapshot, leaving out folder entries and the parts of an upload still in progress. ` + "`n/r`" + ` when no sample had any of those objects.
- **App pause**: the job's ` + "`status.applicationPauseDuration`" + `, recorded by the controller: traffic stopped on the source until the replacement was first Ready.
- **End-to-end**: job creation to the replacement pod's ` + "`Ready`" + ` condition.
- **State survival** and **Write continuity**: passing driver checks over recorded checks (` + "`pmprofiler check`" + `, ` + "`pmprofiler continuity`" + `), one per trial. Write continuity renders ` + "`n/a`" + ` for scenarios without a live write probe (B1). The continuity probe reads only pods that are Running with their Ready condition True, the pods a Service routes to, so a fenced source is skipped even while it runs.
- **Cold fallback**: completed trials whose replacement started cold, over completed trials.
- **Invariant violations**: the sum of ` + "`pod_migration_invariant_violations_total`" + ` across controller pods for each invariant (cumulative since each pod started, across the cluster, not only this row), or InvariantViolation events seen during the run, whichever is higher. A count is only meaningful when the controller runs with ` + "`--invariant-mode=observe`" + ` or ` + "`strict`" + `.
`)
	_, err := w.Write(b.Bytes())
	return err
}

func mdCell(s string) string {
	return strings.ReplaceAll(s, "|", `\|`)
}

// environment lists the distinct server versions and node pools the runs'
// meta.json recorded.
func environment(runs []*analyze.Run) []string {
	versions := map[string]bool{}
	pools := map[string]bool{}
	for _, r := range runs {
		if v, ok := r.Meta["serverVersion"].(string); ok && v != "" {
			versions[v] = true
		}
		nodes, _ := r.Meta["nodes"].([]any)
		for _, n := range nodes {
			nm, _ := n.(map[string]any)
			pool, _ := nm["pool"].(string)
			mt, _ := nm["machineType"].(string)
			rt, _ := nm["runtime"].(string)
			kv, _ := nm["kubelet"].(string)
			if pool == "" && mt == "" {
				continue
			}
			pools[fmt.Sprintf("node pool `%s`: %s, kubelet %s, %s", pool, mt, kv, rt)] = true
		}
	}
	var out []string
	for _, v := range sortedSet(versions) {
		out = append(out, "Kubernetes server "+v)
	}
	return append(out, sortedSet(pools)...)
}

func sortedSet(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// PublishRequirements is what a table must meet before it is published.
type PublishRequirements struct {
	// Trials is the number of measured trials each row must have (> 0).
	Trials int
	// Engines must each have a row for every scenario in the table, and no
	// other engine may have a row. Empty means any engine.
	Engines []string
	// ContinuityScenarios are scenario name prefixes (e.g. "B2") whose rows
	// must have Trials write-continuity checks.
	ContinuityScenarios []string
}

// CheckPublishable returns an error listing every reason rows can't be
// published: a missing or extra trial, a trial that didn't complete as a
// verified migration, a missing engine, an unknown engine, app check counts
// that don't match the trials, or invariant violations (or no /metrics
// evidence that there were none).
func CheckPublishable(rows []BenchRow, req PublishRequirements) error {
	var errs []string
	if req.Trials <= 0 {
		errs = append(errs, "the number of required trials must be positive")
	}
	if len(rows) == 0 {
		errs = append(errs, "no measured migrations")
	}
	scenarios := map[string]map[string]bool{}
	for _, r := range rows {
		if scenarios[r.Scenario] == nil {
			scenarios[r.Scenario] = map[string]bool{}
		}
		scenarios[r.Scenario][r.Engine] = true
		cell := fmt.Sprintf("%s / %s", r.Engine, r.Scenario)
		if r.Engine == UnknownEngine {
			errs = append(errs, fmt.Sprintf("%s: %d trial(s) without a recorded engine", cell, r.Measured))
		}
		if req.Trials > 0 && r.Measured != req.Trials {
			errs = append(errs, fmt.Sprintf("%s: %d measured trials, want %d", cell, r.Measured, req.Trials))
		}
		if r.Failed > 0 {
			var parts []string
			for _, o := range sortedKeys(r.FailedDetail) {
				parts = append(parts, fmt.Sprintf("%d %s", r.FailedDetail[o], o))
			}
			errs = append(errs, fmt.Sprintf("%s: failed trials (%s)", cell, strings.Join(parts, ", ")))
		}
		if r.MixedChecks {
			errs = append(errs, fmt.Sprintf("%s: a run held more than one engine, so its checks can't be attributed", cell))
		}
		if req.Trials > 0 && r.StateN != req.Trials {
			errs = append(errs, fmt.Sprintf("%s: %d state-survival checks, want %d", cell, r.StateN, req.Trials))
		}
		needCont := r.ContN > 0
		for _, p := range req.ContinuityScenarios {
			if strings.HasPrefix(r.Scenario, p) {
				needCont = true
			}
		}
		if needCont && req.Trials > 0 && r.ContN != req.Trials {
			errs = append(errs, fmt.Sprintf("%s: %d write-continuity checks, want %d", cell, r.ContN, req.Trials))
		}
		// A failed app check is a measurement only for a trial whose
		// replacement started cold. More failed checks than cold starts
		// means a migration reported as restored lost its state (I2).
		if fails := r.StateN - r.StatePass; fails > r.ColdStart {
			errs = append(errs, fmt.Sprintf("%s: %d failed state-survival check(s) but %d cold start(s): a restored trial lost its state", cell, fails, r.ColdStart))
		}
		if fails := r.ContN - r.ContPass; fails > r.ColdStart {
			errs = append(errs, fmt.Sprintf("%s: %d failed write-continuity check(s) but %d cold start(s): a restored trial lost writes", cell, fails, r.ColdStart))
		}
		// End-to-end exists for every completed trial. A cold start may
		// have no Ready snapshot, and the controller records the app pause
		// only for some cold starts (not PlacementTimeout, NoCompatibleNode
		// or SnapshotDeleted), so those two are only required for as many
		// trials as were restored; the cell shows the sample count.
		if r.E2E.N != r.Completed {
			errs = append(errs, fmt.Sprintf("%s: end-to-end recorded for %d of %d completed trials", cell, r.E2E.N, r.Completed))
		}
		for _, col := range []struct {
			name string
			n    int
		}{{"checkpoint + upload", r.Checkpoint.N}, {"app pause", r.AppPause.N}} {
			if col.n < r.Restored {
				errs = append(errs, fmt.Sprintf("%s: %s recorded for %d trials, fewer than the %d restored", cell, col.name, col.n, r.Restored))
			}
		}
		if len(req.Engines) > 0 && r.Engine != UnknownEngine && !contains(req.Engines, r.Engine) {
			errs = append(errs, fmt.Sprintf("%s: engine not in the required engines (%s)", cell, strings.Join(req.Engines, ",")))
		}
		if r.MetricsSamples == 0 {
			errs = append(errs, fmt.Sprintf("%s: no controller /metrics scrape, so zero invariant violations isn't shown", cell))
		}
		if r.Invariants > 0 {
			errs = append(errs, fmt.Sprintf("%s: %g invariant violation(s)", cell, r.Invariants))
		}
	}
	for _, s := range sortedScenarioKeys(scenarios) {
		for _, e := range req.Engines {
			if !scenarios[s][e] {
				errs = append(errs, fmt.Sprintf("%s / %s: no trials", e, s))
			}
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("not publishable:\n  - %s", strings.Join(errs, "\n  - "))
	}
	return nil
}

func contains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

func sortedScenarioKeys(m map[string]map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// WriteBenchmarkFile writes the markdown table to path, via a temporary file
// in the same directory so a reader never sees a partial table.
func WriteBenchmarkFile(path, title string, runs []*analyze.Run, rows []BenchRow, extraEnv []string) error {
	var b bytes.Buffer
	if err := WriteBenchmarkMarkdown(&b, title, runs, rows, extraEnv); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".pmprofiler-*.md")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(b.Bytes()); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Chmod(tmp.Name(), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}
