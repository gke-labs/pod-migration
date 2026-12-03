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

package analyze

// Engine comparison (#354): the same reconstruction for a CRIU migration
// (criu.podmigration.gke.io PodSnapshot) and a GKE Pod Snapshots migration
// (podsnapshot.gke.io PodSnapshot), with the engine and application pause
// read from the PodMigrationJob.

import (
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"
)

const (
	criuSnapGVR   = "podsnapshots.v1.criu.podmigration.gke.io"
	gvisorSnapGVR = "podsnapshots.v1.podsnapshot.gke.io"
)

// engineJob is a PodMigrationJob as the current controller writes it: the
// engine annotation, status.snapshottingStartTime and, once the replacement
// is Ready, status.applicationPauseDuration (a metav1.Duration string).
func engineJob(name, pod, uid, phase, snapRef, engine string, snapStart time.Duration, pause string) map[string]any {
	o := pmjObj(name, pod, uid, phase, snapRef)
	md := o["metadata"].(map[string]any)
	md["uid"] = "uid-" + name
	if engine != "" {
		md["annotations"] = map[string]any{"pod-migration.gke.io/engine": engine}
	}
	st := o["status"].(map[string]any)
	if snapStart >= 0 {
		st["snapshottingStartTime"] = ts(snapStart)
	}
	if pause != "" {
		st["applicationPauseDuration"] = pause
	}
	if phase == "Succeeded" {
		st["completionTime"] = ts(40 * time.Second)
		st["conditions"] = []any{map[string]any{"type": "Restored", "status": "True", "reason": "RestoreVerified"}}
	}
	return o
}

func readySnap(name, pod string, created, ready time.Duration, labels map[string]any) map[string]any {
	md := map[string]any{"name": name, "creationTimestamp": ts(created)}
	if labels != nil {
		md["labels"] = labels
	}
	return map[string]any{
		"metadata": md,
		"spec":     map[string]any{"sourcePod": pod},
		"status": map[string]any{"conditions": []any{
			map[string]any{"type": "Ready", "status": "True", "reason": "Succeeded", "lastTransitionTime": ts(ready)},
		}},
	}
}

func readyPod(name, uid string, created, ready time.Duration) map[string]any {
	return podObj(name, uid, created, func(o map[string]any) {
		o["metadata"].(map[string]any)["labels"].(map[string]any)["app"] = name
		o["spec"].(map[string]any)["nodeName"] = "node-b"
		o["status"] = map[string]any{"conditions": []any{
			map[string]any{"type": "Ready", "status": "True", "lastTransitionTime": ts(ready)},
		}}
	})
}

func writeEngineRun(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	f, err := os.Create(filepath.Join(dir, "records.ndjson"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	const pmjGVR = "podmigrationjobs.v1alpha1.podmigration.gke.io"
	const podGVR = "pods.v1"

	// CRIU: snapshotting at +1s, PodSnapshot Ready at +5.5s (4.5s
	// checkpoint + upload), pause 2.25s recorded by the controller.
	rec(t, f, -time.Minute, "list", podGVR, podObj("counter-0", "uid-c-src", -time.Minute, nil))
	rec(t, f, 0, "add", pmjGVR, engineJob("pmj-criu", "counter-0", "uid-c-src", "Pending", "", "criu", -1, ""))
	rec(t, f, time.Second, "update", pmjGVR, engineJob("pmj-criu", "counter-0", "uid-c-src", "Snapshotting", "ps-criu", "criu", time.Second, ""))
	rec(t, f, 2*time.Second, "add", criuSnapGVR, readySnap("ps-criu", "counter-0", 2*time.Second, 5500*time.Millisecond, map[string]any{"pod-migrate.io/engine": "criu"}))
	rec(t, f, 8*time.Second, "delete", podGVR, podObj("counter-0", "uid-c-src", -time.Minute, nil))
	rec(t, f, 9*time.Second, "add", podGVR, readyPod("counter-0", "uid-c-dst", 9*time.Second, 11*time.Second))
	rec(t, f, 12*time.Second, "update", pmjGVR, engineJob("pmj-criu", "counter-0", "uid-c-src", "Succeeded", "ps-criu", "criu", time.Second, "2.25s"))

	// GKE Pod Snapshots: no engine label on the addon's PodSnapshot; the
	// job's annotation names the engine. Snapshotting at +2s, Ready at +9s
	// (7s), pause "1m3.5s".
	rec(t, f, -time.Minute, "list", podGVR, podObj("redis-0", "uid-g-src", -time.Minute, nil))
	rec(t, f, 0, "add", pmjGVR, engineJob("pmj-gvisor", "redis-0", "uid-g-src", "Pending", "", "gke-pod-snapshots", -1, ""))
	rec(t, f, 2*time.Second, "update", pmjGVR, engineJob("pmj-gvisor", "redis-0", "uid-g-src", "Snapshotting", "ps-gvisor", "gke-pod-snapshots", 2*time.Second, ""))
	rec(t, f, 3*time.Second, "add", gvisorSnapGVR, readySnap("ps-gvisor", "redis-0", 3*time.Second, 9*time.Second, nil))
	rec(t, f, 10*time.Second, "delete", podGVR, podObj("redis-0", "uid-g-src", -time.Minute, nil))
	rec(t, f, 11*time.Second, "add", podGVR, readyPod("redis-0", "uid-g-dst", 11*time.Second, 20*time.Second))
	rec(t, f, 21*time.Second, "update", pmjGVR, engineJob("pmj-gvisor", "redis-0", "uid-g-src", "Succeeded", "ps-gvisor", "gke-pod-snapshots", 2*time.Second, "1m3.5s"))

	// A job from a controller that recorded neither the annotation nor the
	// pause: both stay absent.
	rec(t, f, -time.Minute, "list", podGVR, podObj("old-0", "uid-o-src", -time.Minute, nil))
	rec(t, f, 0, "add", pmjGVR, engineJob("pmj-old", "old-0", "uid-o-src", "Pending", "", "", -1, ""))
	rec(t, f, 10*time.Second, "add", podGVR, readyPod("old-0", "uid-o-dst", 10*time.Second, 12*time.Second))
	rec(t, f, 13*time.Second, "update", pmjGVR, engineJob("pmj-old", "old-0", "uid-o-src", "Succeeded", "", "", -1, ""))

	// One controller /metrics scrape with no violations.
	rec(t, f, 30*time.Second, "prommetrics", "metrics.prometheus", map[string]any{
		"pod": "ctrl-0", "body": "# TYPE pod_migration_active gauge\npod_migration_active 0\n",
	})
	return dir
}

func TestAnalyzeComparesCRIUAndGKEPodSnapshots(t *testing.T) {
	run, err := Analyze(Options{RunDir: writeEngineRun(t), WedgeThreshold: 10 * time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	by := map[string]Migration{}
	for _, m := range run.Migrations {
		by[m.PMJ] = m
	}
	approx := func(name string, got *float64, want float64) {
		t.Helper()
		if got == nil {
			t.Errorf("%s = nil, want %v", name, want)
			return
		}
		if math.Abs(*got-want) > 0.01 {
			t.Errorf("%s = %v, want %v", name, *got, want)
		}
	}

	c := by["pmj-criu"]
	if c.Engine != "criu" || c.EngineSource != EngineFromJob {
		t.Errorf("criu engine = %q (%s), want criu from the job annotation", c.Engine, c.EngineSource)
	}
	if c.SnapshotGroup != "criu.podmigration.gke.io" {
		t.Errorf("criu snapshotGroup = %q", c.SnapshotGroup)
	}
	approx("criu checkpointS", c.CheckpointS, 4.5)
	approx("criu appPauseS", c.AppPauseS, 2.25)
	if c.Outcome != OutcomeRestored {
		t.Errorf("criu outcome = %s, want restored", c.Outcome)
	}

	g := by["pmj-gvisor"]
	if g.Engine != "gke-pod-snapshots" || g.EngineSource != EngineFromJob {
		t.Errorf("gvisor engine = %q (%s), want gke-pod-snapshots from the job annotation", g.Engine, g.EngineSource)
	}
	if g.SnapshotGroup != "podsnapshot.gke.io" {
		t.Errorf("gvisor snapshotGroup = %q", g.SnapshotGroup)
	}
	approx("gvisor checkpointS", g.CheckpointS, 7)
	approx("gvisor appPauseS", g.AppPauseS, 63.5)

	o := by["pmj-old"]
	if o.Engine != "" || o.EngineSource != "" || o.CheckpointS != nil || o.AppPauseS != nil {
		t.Errorf("unrecorded fields must stay absent: engine=%q source=%q checkpoint=%v pause=%v",
			o.Engine, o.EngineSource, o.CheckpointS, o.AppPauseS)
	}

	if s := run.Stats["checkpointS"]; s.N != 2 || math.Abs(s.Max-7) > 0.01 {
		t.Errorf("checkpointS stats = %+v, want n=2 max=7", s)
	}
	if s := run.Stats["appPauseS"]; s.N != 2 || math.Abs(s.P50-2.25) > 0.01 {
		t.Errorf("appPauseS stats = %+v, want n=2 p50=2.25", s)
	}
	if run.InvariantMetricsSamples != 1 || run.TotalInvariantViolations != 0 {
		t.Errorf("metrics samples = %d, violations = %g; want 1 and 0", run.InvariantMetricsSamples, run.TotalInvariantViolations)
	}
}

// The job's annotation is the controller's record of the engine, so it wins
// over a snapshot label that disagrees.
func TestJobEngineAnnotationWinsOverSnapshotLabel(t *testing.T) {
	dir := t.TempDir()
	f, err := os.Create(filepath.Join(dir, "records.ndjson"))
	if err != nil {
		t.Fatal(err)
	}
	const pmjGVR = "podmigrationjobs.v1alpha1.podmigration.gke.io"
	rec(t, f, -time.Minute, "list", "pods.v1", podObj("web-0", "uid-src", -time.Minute, nil))
	rec(t, f, 0, "add", pmjGVR, engineJob("pmj-x", "web-0", "uid-src", "Snapshotting", "ps-x", "gke-pod-snapshots", time.Second, ""))
	rec(t, f, time.Second, "add", criuSnapGVR, readySnap("ps-x", "web-0", time.Second, 3*time.Second, map[string]any{"pod-migrate.io/engine": "criu"}))
	f.Close()
	run, err := Analyze(Options{RunDir: dir, WedgeThreshold: 10 * time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	m := run.Migrations[0]
	if m.Engine != "gke-pod-snapshots" || m.EngineSource != EngineFromJob {
		t.Fatalf("engine = %q (%s), want the job's gke-pod-snapshots", m.Engine, m.EngineSource)
	}
}

func TestSnapshotGroup(t *testing.T) {
	for in, want := range map[string]string{
		"podsnapshots.v1.criu.podmigration.gke.io":  "criu.podmigration.gke.io",
		"podsnapshots.v1.podsnapshot.gke.io":        "podsnapshot.gke.io",
		"podsnapshotmanualtriggers.v1.criu.example": "",
		"pods.v1": "",
	} {
		if got := snapshotGroup(in); got != want {
			t.Errorf("snapshotGroup(%q) = %q, want %q", in, got, want)
		}
	}
}
