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

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gke-labs/pod-migration/tools/pmprofiler/internal/analyze"
)

func f64(v float64) *float64 { return &v }

// benchRun is one analyzed engine x scenario run with n restored trials:
// checkpoint 1..n s, pause 0.5 s per trial index, and one state check and
// (optionally) one write-continuity check per trial.
func benchRun(engine, scenario string, n int, continuity bool) *analyze.Run {
	r := &analyze.Run{Scenario: scenario, InvariantMetricsSamples: 3, Populations: map[string]int{"measured": n}}
	evidence := analyze.EvidenceEngine
	if engine == "gke-pod-snapshots" {
		evidence = analyze.EvidenceInferred
	}
	for i := 1; i <= n; i++ {
		r.Migrations = append(r.Migrations, analyze.Migration{
			PMJ: "pmj", Pod: "p", Engine: engine, EngineSource: analyze.EngineFromJob,
			Outcome: analyze.OutcomeRestored, Restored: true, RestoreEvidence: evidence,
			CheckpointS: f64(float64(i)), AppPauseS: f64(0.5 * float64(i)), E2ES: 10 * float64(i),
			SnapshotBytes: int64(i) << 20,
		})
		r.Checks = append(r.Checks, analyze.Check{Name: "state survived (token-verified)", Pass: true, Value: 1, Total: 1})
		if continuity {
			r.Checks = append(r.Checks, analyze.Check{Name: "write continuity (no lost acks, empty-source, or rollback)", Pass: true, Value: 40, Total: 40})
		}
	}
	return r
}

func goodRuns(n int) []*analyze.Run {
	return []*analyze.Run{
		benchRun("criu", "B1 busybox counter", n, false),
		benchRun("gke-pod-snapshots", "B1 busybox counter", n, false),
		benchRun("criu", "B2 redis 50k keys, live writes", n, true),
		benchRun("gke-pod-snapshots", "B2 redis 50k keys, live writes", n, true),
	}
}

var bothEngines = PublishRequirements{Trials: 10, Engines: []string{"criu", "gke-pod-snapshots"}}

func TestBenchmarkRowsPerEngineAndScenario(t *testing.T) {
	rows := BenchmarkRows(goodRuns(10))
	if len(rows) != 4 {
		t.Fatalf("got %d rows, want 4", len(rows))
	}
	r := rows[0]
	if r.Engine != "criu" || r.Scenario != "B1 busybox counter" {
		t.Fatalf("first row = %s / %s, want criu / B1 (sorted by scenario, then engine)", r.Engine, r.Scenario)
	}
	if r.Measured != 10 || r.Restored != 10 || r.Failed != 0 || r.StatePass != 10 || r.StateN != 10 || r.ContN != 0 {
		t.Errorf("row counts wrong: %+v", r)
	}
	if r.Checkpoint.N != 10 || r.Checkpoint.P50 != 5 || r.Checkpoint.P95 != 10 {
		t.Errorf("checkpoint stats = %+v, want n=10 p50=5 p95=10", r.Checkpoint)
	}
	if r.AppPause.P50 != 2.5 {
		t.Errorf("app pause p50 = %v, want 2.5", r.AppPause.P50)
	}
	if rows[1].InferredRestored != 10 {
		t.Errorf("gke-pod-snapshots inferred = %d, want 10", rows[1].InferredRestored)
	}
	if b2 := rows[2]; b2.ContPass != 10 || b2.ContN != 10 {
		t.Errorf("B2 continuity = %d/%d, want 10/10", b2.ContPass, b2.ContN)
	}
}

func TestBenchmarkMarkdownTable(t *testing.T) {
	runs := goodRuns(10)
	// A row with no checkpoint, size, pause or checks recorded, one cold
	// start and one wedged trial.
	sparse := &analyze.Run{Scenario: "B3 sparse", Migrations: []analyze.Migration{
		{Engine: "criu", Outcome: analyze.OutcomeColdStart, E2ES: 30},
		{Engine: "criu", Outcome: analyze.OutcomeWedged, E2ES: -1},
	}}
	runs = append(runs, sparse)
	var b bytes.Buffer
	if err := WriteBenchmarkMarkdown(&b, "v0.1.0-alpha benchmark", runs, BenchmarkRows(runs), []string{"images.controller: `ctl@sha256:abc`"}); err != nil {
		t.Fatal(err)
	}
	md := b.String()
	for _, want := range []string{
		"# v0.1.0-alpha benchmark",
		"| Engine | Scenario | Trials | Restored | Checkpoint + upload | Archive size (p50) | App pause | End-to-end | State survival | Write continuity | Cold fallback | Invariant violations |",
		"| CRIU (runc) | B1 busybox counter | 10 | 10 | 5 s / 10 s | 5.0 MiB | 2 s / 5 s | 50 s / 100 s | 10/10 | n/a | 0/10 (0%) | 0 |",
		"| GKE Pod Snapshots (gVisor) | B1 busybox counter | 10 | 10 (inferred) |",
		"| GKE Pod Snapshots (gVisor) | B2 redis 50k keys, live writes | 10 | 10 (inferred) |",
		"| 10/10 | 10/10 | 0/10 (0%) | 0 |",
		"| CRIU (runc) | B3 sparse | 2 (1 wedged) | 0 | n/r | n/r | n/r | 30 s / 30 s | n/r | n/r | 1/1 (100%) | n/r (no /metrics scrape) |",
		"## How each column is measured",
		"- images.controller: `ctl@sha256:abc`",
		"status.applicationPauseDuration",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("markdown missing %q\n---\n%s", want, md)
		}
	}
	// Every table line has the header's 12 columns.
	for _, line := range strings.Split(md, "\n") {
		if strings.HasPrefix(line, "| ") || strings.HasPrefix(line, "|---") {
			if got := strings.Count(strings.ReplaceAll(line, `\|`, ""), "|"); got != 13 {
				t.Errorf("table line has %d separators, want 13: %s", got, line)
			}
		}
	}
}

func TestBenchmarkMixedEngineRunChecksNotAttributed(t *testing.T) {
	r := benchRun("criu", "B1", 2, false)
	r.Migrations[1].Engine = "gke-pod-snapshots"
	rows := BenchmarkRows([]*analyze.Run{r})
	for _, row := range rows {
		if !row.MixedChecks || row.StateN != 0 {
			t.Errorf("%s: mixed run checks attributed: %+v", row.Engine, row)
		}
	}
	if err := CheckPublishable(rows, PublishRequirements{Trials: 1}); err == nil || !strings.Contains(err.Error(), "more than one engine") {
		t.Errorf("mixed run must not publish, got %v", err)
	}
}

func TestCheckPublishable(t *testing.T) {
	if err := CheckPublishable(BenchmarkRows(goodRuns(10)), bothEngines); err != nil {
		t.Fatalf("good runs refused: %v", err)
	}
	cases := map[string]struct {
		mutate func([]*analyze.Run) []*analyze.Run
		want   string
	}{
		"failed trial": {func(rs []*analyze.Run) []*analyze.Run {
			rs[1].Migrations[3].Outcome = analyze.OutcomeFailed
			return rs
		}, "failed trials (1 failed)"},
		"restore unproven": {func(rs []*analyze.Run) []*analyze.Run {
			rs[0].Migrations[0].Outcome = analyze.OutcomeReplaced
			return rs
		}, "failed trials (1 replaced)"},
		"too few trials": {func(rs []*analyze.Run) []*analyze.Run {
			rs[2].Migrations = rs[2].Migrations[:9]
			return rs
		}, "9 measured trials, want 10"},
		"state check count": {func(rs []*analyze.Run) []*analyze.Run {
			rs[3].Checks = rs[3].Checks[2:]
			return rs
		}, "9 state-survival checks, want 10"},
		"continuity check count": {func(rs []*analyze.Run) []*analyze.Run {
			rs[3].Checks = append(rs[3].Checks, analyze.Check{Name: "write continuity", Pass: true})
			return rs
		}, "11 write-continuity checks, want 10"},
		"missing engine": {func(rs []*analyze.Run) []*analyze.Run {
			return rs[:3]
		}, "gke-pod-snapshots / B2 redis 50k keys, live writes: no trials"},
		"unknown engine": {func(rs []*analyze.Run) []*analyze.Run {
			for i := range rs[0].Migrations {
				rs[0].Migrations[i].Engine = ""
			}
			return rs
		}, "without a recorded engine"},
		"invariant violation": {func(rs []*analyze.Run) []*analyze.Run {
			rs[0].TotalInvariantViolations = 1
			return rs
		}, "1 invariant violation(s)"},
		"restored trial lost its state": {func(rs []*analyze.Run) []*analyze.Run {
			rs[0].Checks[4].Pass = false
			return rs
		}, "1 failed state-survival check(s) but 0 cold start(s)"},
		"restored trial lost writes": {func(rs []*analyze.Run) []*analyze.Run {
			rs[2].Checks[1].Pass = false
			return rs
		}, "1 failed write-continuity check(s) but 0 cold start(s)"},
		"missing app pause": {func(rs []*analyze.Run) []*analyze.Run {
			rs[1].Migrations[0].AppPauseS = nil
			return rs
		}, "app pause recorded for 9 trials, fewer than the 10 restored"},
		"missing checkpoint": {func(rs []*analyze.Run) []*analyze.Run {
			rs[1].Migrations[0].CheckpointS = nil
			return rs
		}, "checkpoint + upload recorded for 9 trials, fewer than the 10 restored"},
		"engine not required": {func(rs []*analyze.Run) []*analyze.Run {
			return append(rs, benchRun("other", "B1 busybox counter", 10, false))
		}, "other / B1 busybox counter: engine not in the required engines"},
		"no metrics scrape": {func(rs []*analyze.Run) []*analyze.Run {
			rs[1].InvariantMetricsSamples = 0
			return rs
		}, "no controller /metrics scrape"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			err := CheckPublishable(BenchmarkRows(tc.mutate(goodRuns(10))), bothEngines)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want error containing %q, got %v", tc.want, err)
			}
		})
	}
	// A scenario that requires write continuity can't publish without it.
	rs0 := goodRuns(10)
	for _, r := range rs0[2:] {
		var keep []analyze.Check
		for _, c := range r.Checks {
			if !strings.Contains(c.Name, "continuity") {
				keep = append(keep, c)
			}
		}
		r.Checks = keep
	}
	withCont := bothEngines
	withCont.ContinuityScenarios = []string{"B2"}
	if err := CheckPublishable(BenchmarkRows(rs0), withCont); err == nil || !strings.Contains(err.Error(), "0 write-continuity checks, want 10") {
		t.Errorf("B2 without continuity checks must not publish, got %v", err)
	}
	if err := CheckPublishable(BenchmarkRows(goodRuns(10)), withCont); err != nil {
		t.Errorf("good runs refused with continuity required: %v", err)
	}

	// A failed state check is a measurement, not a failed trial: a cold
	// start shows in the table instead of blocking it.
	rs := goodRuns(10)
	rs[0].Checks[0].Pass = false
	rs[0].Migrations[0].Outcome = analyze.OutcomeColdStart
	rs[0].Migrations[0].Restored = false
	rs[0].Migrations[0].CheckpointS = nil // the snapshot never went Ready
	if err := CheckPublishable(BenchmarkRows(rs), bothEngines); err != nil {
		t.Errorf("cold start with a failed state check refused: %v", err)
	}
}

// A cold start the controller recorded no app pause for (PlacementTimeout,
// NoCompatibleNode, SnapshotDeleted) is a valid trial: it publishes, and the
// cell shows that 9 of the 10 completed trials have a pause.
func TestColdStartWithoutAppPause(t *testing.T) {
	rs := goodRuns(10)
	m := &rs[0].Migrations[0]
	m.Outcome, m.Restored, m.AppPauseS, m.CheckpointS = analyze.OutcomeColdStart, false, nil, nil
	rs[0].Checks[0].Pass = false
	rows := BenchmarkRows(rs)
	if err := CheckPublishable(rows, bothEngines); err != nil {
		t.Fatalf("cold start without an app pause refused: %v", err)
	}
	var b bytes.Buffer
	if err := WriteBenchmarkMarkdown(&b, "t", rs, rows, nil); err != nil {
		t.Fatal(err)
	}
	want := "| CRIU (runc) | B1 busybox counter | 10 | 9 | 6 s / 10 s (9 of 10) | 5.0 MiB | 3 s / 5 s (9 of 10) | 50 s / 100 s | 9/10 | n/a | 1/10 (10%) | 0 |"
	if !strings.Contains(b.String(), want) {
		t.Errorf("markdown missing %q\n---\n%s", want, b.String())
	}
}

func TestRestoredAndContinuityCells(t *testing.T) {
	cases := []struct {
		name     string
		row      BenchRow
		wantRest string
		wantCont string
	}{
		{
			name:     "CRIU verified, B1 scenario",
			row:      BenchRow{Scenario: "B1 busybox counter", Restored: 10, InferredRestored: 0, ContN: 0},
			wantRest: "10",
			wantCont: "n/a",
		},
		{
			name:     "gVisor inferred, B1 scenario",
			row:      BenchRow{Scenario: "B1 busybox counter", Restored: 10, InferredRestored: 10, ContN: 0},
			wantRest: "10 (inferred)",
			wantCont: "n/a",
		},
		{
			name:     "mixed restore evidence",
			row:      BenchRow{Scenario: "B2 redis", Restored: 10, InferredRestored: 4, ContN: 10, ContPass: 10},
			wantRest: "10 (4 inferred)",
			wantCont: "10/10",
		},
		{
			name:     "B2 scenario with missing continuity check",
			row:      BenchRow{Scenario: "B2 redis", Restored: 10, InferredRestored: 0, ContN: 0},
			wantRest: "10",
			wantCont: "n/r",
		},
		{
			name:     "B10 future scenario with missing continuity check",
			row:      BenchRow{Scenario: "B10 future", Restored: 10, InferredRestored: 0, ContN: 0},
			wantRest: "10",
			wantCont: "n/r",
		},
		{
			name:     "mixed-engine run with MixedChecks",
			row:      BenchRow{Scenario: "B2 redis", Restored: 10, InferredRestored: 0, MixedChecks: true},
			wantRest: "10",
			wantCont: "n/a (mixed-engine run)",
		},
		{
			name:     "0 restored",
			row:      BenchRow{Scenario: "B1 busybox counter", Restored: 0, InferredRestored: 0},
			wantRest: "0",
			wantCont: "n/a",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := restoredCell(tc.row); got != tc.wantRest {
				t.Errorf("restoredCell = %q, want %q", got, tc.wantRest)
			}
			if got := continuityCell(tc.row); got != tc.wantCont {
				t.Errorf("continuityCell = %q, want %q", got, tc.wantCont)
			}
		})
	}
}

func TestWriteBenchmarkFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bench.md")
	runs := goodRuns(2)
	if err := WriteBenchmarkFile(path, "t", runs, BenchmarkRows(runs), nil); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), "| CRIU (runc) | B1 busybox counter | 2 | 2 |") {
		t.Errorf("file content wrong:\n%s", raw)
	}
	matches, _ := filepath.Glob(filepath.Join(filepath.Dir(path), ".pmprofiler-*"))
	if len(matches) != 0 {
		t.Errorf("temporary files left behind: %v", matches)
	}
}
