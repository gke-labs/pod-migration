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

// pmprofiler profiles pod-migration activity on a cluster and renders the
// results as machine-readable JSON and a self-contained HTML report.
//
//	pmprofiler collect --run runs/s1 [--gcs-bucket gs://...] [--scenario s1]
//	pmprofiler check   --run runs/s1 --name "nonce survived" --pass --group redis
//	pmprofiler analyze --run runs/s1 --out runs/s1/run.json
//	pmprofiler report  --out report.html --title "Round 2" runs/*/run.json
//	pmprofiler report  --out "" --markdown-out table.md --require-trials 10 runs/*/run.json
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/gke-labs/pod-migration/tools/pmprofiler/internal/analyze"
	"github.com/gke-labs/pod-migration/tools/pmprofiler/internal/collect"
	"github.com/gke-labs/pod-migration/tools/pmprofiler/internal/continuity"
	"github.com/gke-labs/pod-migration/tools/pmprofiler/internal/report"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	var err error
	switch os.Args[1] {
	case "collect":
		err = cmdCollect(os.Args[2:])
	case "check":
		err = cmdCheck(os.Args[2:])
	case "continuity":
		err = cmdContinuity(os.Args[2:])
	case "analyze":
		err = cmdAnalyze(os.Args[2:])
	case "report":
		err = cmdReport(os.Args[2:])
	default:
		usage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "pmprofiler:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: pmprofiler <collect|check|continuity|analyze|report> [flags]")
	os.Exit(2)
}

func cmdCollect(args []string) error {
	fs := flag.NewFlagSet("collect", flag.ExitOnError)
	o := collect.Options{}
	fs.StringVar(&o.RunDir, "run", "", "run directory (required)")
	fs.StringVar(&o.Kubeconfig, "kubeconfig", "", "kubeconfig path (default: standard loading rules)")
	fs.StringVar(&o.Context, "context", "", "kubeconfig context")
	fs.StringVar(&o.Namespace, "namespace", "", "optional workload namespace filter (default: all namespaces)")
	fs.StringVar(&o.PodSelector, "pod-selector", "pod-migration.gke.io/enabled=true", "label selector for workload pods")
	fs.StringVar(&o.ControllerNS, "controller-ns", "pod-migration-system", "controller namespace (logs + metrics)")
	fs.StringVar(&o.GCSBucket, "gcs-bucket", "", "gs:// bucket holding snapshots (optional size sampling)")
	fs.DurationVar(&o.MetricsEvery, "metrics-interval", 15*time.Second, "resource-metrics sampling interval")
	fs.DurationVar(&o.GCSEvery, "gcs-interval", 60*time.Second, "GCS size sampling interval")
	fs.StringVar(&o.Scenario, "scenario", "", "scenario tag stored in meta.json")
	snapshotGroups := fs.String("snapshot-groups", strings.Join(collect.DefaultSnapshotGroups, ","),
		"comma-separated snapshot engine API groups to watch (GKE Pod Snapshots and CRIU by default)")
	_ = fs.Parse(args) // ExitOnError: never returns an error
	if o.RunDir == "" {
		return fmt.Errorf("--run is required")
	}
	o.SnapshotGroups = splitList(*snapshotGroups)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	fmt.Fprintf(os.Stderr, "collecting into %s (ctrl-c to stop)\n", o.RunDir)
	return collect.Run(ctx, o)
}

func cmdCheck(args []string) error {
	fs := flag.NewFlagSet("check", flag.ExitOnError)
	run := fs.String("run", "", "run directory (required)")
	name := fs.String("name", "", "check name (required)")
	group := fs.String("group", "", "grouping key, e.g. app name")
	pass := fs.Bool("pass", false, "check passed")
	detail := fs.String("detail", "", "free-form detail")
	value := fs.Float64("value", 0, "optional numeric value")
	total := fs.Float64("total", 0, "denominator for --value (e.g. verified migrations of total attempts)")
	unit := fs.String("unit", "", "unit for --value")
	series := fs.String("series-file", "", "ingest a timeseries instead: file of '<unix-s> <value>' lines; --name/--unit apply")
	_ = fs.Parse(args) // ExitOnError: never returns an error
	if *run == "" || *name == "" {
		return fmt.Errorf("--run and --name are required")
	}
	f, err := os.OpenFile(filepath.Join(*run, "checks.ndjson"),
		os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	if *series != "" {
		s := analyze.Series{Name: *name, Unit: *unit}
		raw, err := os.ReadFile(*series)
		if err != nil {
			return err
		}
		var t, v float64
		for _, line := range splitLines(string(raw)) {
			if _, err := fmt.Sscanf(line, "%f %f", &t, &v); err == nil {
				s.Points = append(s.Points, [2]float64{t, v})
			}
		}
		return enc.Encode(struct {
			Kind string `json:"kind"`
			analyze.Series
		}{"series", s})
	}
	return enc.Encode(struct {
		Kind string `json:"kind"`
		analyze.Check
	}{"check", analyze.Check{
		TS:   time.Now().UTC().Format(time.RFC3339),
		Name: *name, Group: *group, Pass: *pass, Detail: *detail,
		Value: *value, Total: *total, Unit: *unit,
	}})
}

func splitLines(s string) []string {
	var out []string
	start := 0
	for i := 0; i <= len(s); i++ {
		if i == len(s) || s[i] == '\n' {
			if i > start {
				out = append(out, s[start:i])
			}
			start = i + 1
		}
	}
	return out
}

func cmdContinuity(args []string) error {
	fs := flag.NewFlagSet("continuity", flag.ExitOnError)
	probeMode := fs.Bool("probe", false, "run live continuous write/read probe against a cluster pod")
	run := fs.String("run", "", "optional run directory; when set in verify mode, records a check into <run>/checks.ndjson")
	name := fs.String("name", "write continuity (no lost acks, empty-source, or rollback)", "check name recorded in checks.ndjson")
	group := fs.String("group", "redis", "workload group recorded in checks.ndjson")
	tracePath := fs.String("trace", "", "NDJSON continuity trace file path (required; alias --log)")
	logAlias := fs.String("log", "", "alias for --trace")
	po := continuity.LiveProbeOptions{}
	fs.StringVar(&po.KubectlBin, "kubectl-bin", "kubectl", "kubectl binary for --probe mode")
	fs.StringVar(&po.Namespace, "namespace", "default", "workload namespace for --probe mode")
	fs.StringVar(&po.Workload, "workload", "redis", "workload type for --probe mode (counter|redis|postgres)")
	fs.StringVar(&po.PodSelector, "pod-selector", "", "pod label selector for --probe mode: each step reads the first Running pod whose Ready condition is True (the pods a Service routes to), and drops the step if that pod stops being Ready meanwhile")
	fs.StringVar(&po.PodName, "pod", "", "explicit pod name for --probe mode, used whatever its readiness")
	fs.DurationVar(&po.Interval, "interval", 250*time.Millisecond, "probe sampling interval for --probe mode")
	fs.IntVar(&po.Steps, "steps", 0, "number of probe steps to execute in --probe mode (0 = run until SIGINT/SIGTERM)")
	fs.StringVar(&po.Phase, "phase", "", "phase tag recorded on samples in --probe mode")
	fs.Int64Var(&po.StartSeq, "start-seq", 0, "optional starting sequence number in --probe mode")
	_ = fs.Parse(args) // ExitOnError: never returns an error

	path := *tracePath
	if path == "" {
		path = *logAlias
	}
	if path == "" {
		return fmt.Errorf("--trace (or --log) is required")
	}
	if *probeMode {
		po.OutPath = path
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		return continuity.RunLiveProbe(ctx, po)
	}

	samples, err := continuity.LoadSamples(path)
	if err != nil {
		return err
	}
	res := continuity.Analyze(*group, samples)
	if *run != "" {
		if err := continuity.AppendCheckToRun(*run, res.ToCheck(*name)); err != nil {
			return err
		}
	}
	fmt.Fprintf(os.Stderr, "continuity (%s): pass=%v %s\n", *group, res.Pass, res.Detail)
	if !res.Pass {
		return fmt.Errorf("write continuity assertion failed (%s): %s", *group, res.Detail)
	}
	return nil
}

func cmdAnalyze(args []string) error {
	fs := flag.NewFlagSet("analyze", flag.ExitOnError)
	o := analyze.Options{}
	out := fs.String("out", "", "output path (default <run>/run.json)")
	fs.StringVar(&o.RunDir, "run", "", "run directory (required)")
	fs.StringVar(&o.Scenario, "scenario", "", "scenario name (default: from meta.json)")
	// Default matches `pmprofiler collect` — a mismatch silently drops the
	// controller CPU/mem series from the report.
	fs.StringVar(&o.ControllerNS, "controller-ns", "pod-migration-system", "controller namespace (must match collect)")
	fs.StringVar(&o.PodPrefix, "pod-prefix", "", "only analyze migrations of pods with this name prefix")
	fs.DurationVar(&o.WedgeThreshold, "wedge-threshold", 10*time.Minute, "non-terminal PMJ age counted as wedged")
	fs.StringVar(&o.MetricsURL, "metrics-url", "", "optional HTTP URL to scrape /metrics (e.g. http://localhost:8080/metrics)")
	fs.StringVar(&o.MetricsFile, "metrics-file", "", "optional Prometheus /metrics file path")
	assertZeroInv := fs.Bool("assert-zero-invariants", true, "fail if sum(pod_migration_invariant_violations_total) > 0")
	assertCleanOutcomes := fs.Bool("assert-clean-outcomes", false, "fail on wedged, failed, no-replacement, or unintended cold-start outcomes")
	allowColdStart := fs.Bool("allow-cold-start", false, "permit cold-start outcomes when --assert-clean-outcomes is set (e.g. intentional I9 fallback)")
	maxMigrationsPerPod := fs.Int("max-migrations-per-pod", 0, "fail if any pod or replacement chain migrates more than N times in the run (0 = disabled)")
	assertVerdictMatchesData := fs.Bool("assert-verdict-matches-data", false, "enforce S7: fail if a migration reports RestoreVerified while the app check failed, or the reverse")
	enforceSLO := fs.Bool("enforce-slo", false, "enforce wall-clock latency SLO thresholds (T) on p95 gateHoldS, downtimeS, and e2eS")
	slo := analyze.DefaultSLOThresholds()
	fs.DurationVar(&slo.GateHoldP95, "slo-gate-hold-p95", slo.GateHoldP95, "max p95 scheduling gate hold duration (gateHoldS) when --enforce-slo is set")
	fs.DurationVar(&slo.DowntimeP95, "slo-downtime-p95", slo.DowntimeP95, "max p95 serving blackout duration (downtimeS) when --enforce-slo is set")
	fs.DurationVar(&slo.E2EP95, "slo-e2e-p95", slo.E2EP95, "max p95 end-to-end migration duration (e2eS) when --enforce-slo is set")
	_ = fs.Parse(args) // ExitOnError: never returns an error
	if o.RunDir == "" {
		return fmt.Errorf("--run is required")
	}
	run, err := analyze.Analyze(o)
	if err != nil {
		return err
	}
	if run.Scenario == "" {
		if s, ok := run.Meta["scenario"].(string); ok {
			run.Scenario = s
		}
	}
	if run.Scenario == "" {
		run.Scenario = filepath.Base(o.RunDir)
	}
	path := *out
	if path == "" {
		path = filepath.Join(o.RunDir, "run.json")
	}
	raw, err := json.MarshalIndent(run, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "%s: %d migrations, outcomes %v, invariantViolations=%g\n",
		run.Scenario, len(run.Migrations), run.Outcomes, run.TotalInvariantViolations)
	for k, s := range run.Stats {
		if s.N > 0 {
			fmt.Fprintf(os.Stderr, "  %-12s n=%-4d p50=%.1fs p90=%.1fs p95=%.1fs p99=%.1fs max=%.1fs\n",
				k, s.N, s.P50, s.P90, s.P95, s.P99, s.Max)
		}
	}
	if *assertZeroInv {
		if err := analyze.VerifyInvariants(run); err != nil {
			return err
		}
	}
	if *assertCleanOutcomes {
		if err := analyze.VerifyOutcomes(run, *allowColdStart); err != nil {
			return err
		}
	}
	if *maxMigrationsPerPod > 0 {
		if err := analyze.VerifyMaxMigrationsPerPod(run, *maxMigrationsPerPod); err != nil {
			return err
		}
	}
	if *assertVerdictMatchesData {
		if err := analyze.VerifyVerdictMatchesData(run); err != nil {
			return err
		}
	}
	if *enforceSLO {
		if err := analyze.VerifySLO(run, slo); err != nil {
			return err
		}
	}
	return nil
}

func cmdReport(args []string) error {
	fs := flag.NewFlagSet("report", flag.ExitOnError)
	out := fs.String("out", "report.html", "output HTML path (\"\" = no HTML report)")
	title := fs.String("title", "Pod migration benchmark report", "report title")
	findings := fs.String("findings", "", "markdown file rendered as an Engineering-findings section")
	mdOut := fs.String("markdown-out", "", "also write the engine x scenario comparison table as markdown to this path")
	requireTrials := fs.Int("require-trials", 0, "publish gate: every engine x scenario row must have exactly N measured trials from a recorded engine, none failed, N state checks (N write-continuity checks when any are recorded), no more failed checks than cold starts, checkpoint/pause/end-to-end for every completed trial, no mixed-engine run, and zero invariant violations backed by a /metrics scrape; nothing is written otherwise (0 = off)")
	requireEngines := fs.String("require-engines", "", "publish gate (needs --require-trials): comma-separated engines (e.g. criu,gke-pod-snapshots) that must each have a row for every scenario, and the only engines allowed")
	requireContinuity := fs.String("require-continuity", "", "publish gate (needs --require-trials): comma-separated scenario name prefixes (e.g. B2) whose rows must have N write-continuity checks")
	envFile := fs.String("environment", "", "JSON object of strings or nested objects (e.g. the benchmark's environment.json) listed under Environment in the markdown table")
	_ = fs.Parse(args) // ExitOnError: never returns an error
	if fs.NArg() == 0 {
		return fmt.Errorf("usage: pmprofiler report --out report.html [--markdown-out table.md] <run.json> [more run.json]")
	}
	if *out == "" && *mdOut == "" {
		return fmt.Errorf("nothing to write: set --out and/or --markdown-out")
	}
	engines := splitList(*requireEngines)
	if (*requireTrials > 0 || len(engines) > 0) && *mdOut == "" {
		return fmt.Errorf("--require-trials and --require-engines gate --markdown-out, which is not set")
	}
	continuity := splitList(*requireContinuity)
	if (len(engines) > 0 || len(continuity) > 0) && *requireTrials <= 0 {
		return fmt.Errorf("--require-engines and --require-continuity need --require-trials")
	}
	var extraEnv []string
	if *envFile != "" {
		raw, err := os.ReadFile(*envFile)
		if err != nil {
			return err
		}
		var env map[string]any
		if err := json.Unmarshal(raw, &env); err != nil {
			return fmt.Errorf("%s: %w", *envFile, err)
		}
		extraEnv = flattenEnv("", env)
	}
	var runs []*analyze.Run
	for _, path := range fs.Args() {
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var r analyze.Run
		if err := json.Unmarshal(raw, &r); err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		runs = append(runs, &r)
	}
	rows := report.BenchmarkRows(runs)
	if *requireTrials > 0 {
		if err := report.CheckPublishable(rows, report.PublishRequirements{Trials: *requireTrials, Engines: engines, ContinuityScenarios: continuity}); err != nil {
			return err
		}
	}
	if *out != "" {
		var findingsMD string
		if *findings != "" {
			raw, err := os.ReadFile(*findings)
			if err != nil {
				return err
			}
			findingsMD = string(raw)
		}
		if err := report.Generate(*out, *title, runs, findingsMD); err != nil {
			return err
		}
		fmt.Fprintf(os.Stderr, "wrote %s (%d scenarios)\n", *out, len(runs))
	}
	if *mdOut != "" {
		if err := report.WriteBenchmarkFile(*mdOut, *title, runs, rows, extraEnv); err != nil {
			return err
		}
		fmt.Fprintf(os.Stderr, "wrote %s (%d engine x scenario rows)\n", *mdOut, len(rows))
	}
	return nil
}

// flattenEnv renders a JSON object as sorted "key.path: `value`" lines,
// skipping empty values.
func flattenEnv(prefix string, m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var out []string
	for _, k := range keys {
		name := k
		if prefix != "" {
			name = prefix + "." + k
		}
		switch v := m[k].(type) {
		case map[string]any:
			out = append(out, flattenEnv(name, v)...)
		case nil:
		default:
			if s := fmt.Sprint(v); s != "" {
				out = append(out, fmt.Sprintf("%s: `%s`", name, s))
			}
		}
	}
	return out
}

// splitList splits a comma-separated flag value, dropping empty items.
func splitList(s string) []string {
	var out []string
	for _, item := range strings.Split(s, ",") {
		if item = strings.TrimSpace(item); item != "" {
			out = append(out, item)
		}
	}
	return out
}
