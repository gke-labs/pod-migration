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

package continuity

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const (
	redisWithData = "case \"$1\" in\nINFO) printf 'run_id:abc\\r\\n' ;;\nDBSIZE) echo 50001 ;;\nGET) echo 6 ;;\nSET) echo OK ;;\n*) exit 1 ;;\nesac\n"
	redisEmpty    = "case \"$1\" in\nINFO) printf 'run_id:cold\\r\\n' ;;\nDBSIZE) echo 0 ;;\n*) exit 1 ;;\nesac\n"
)

func podJSON(name, uid, phase, ready string) string {
	return fmt.Sprintf(`{"metadata":{"name":%q,"uid":%q},"status":{"phase":%q,"conditions":[{"type":"Ready","status":%q}]}}`,
		name, uid, phase, ready)
}

func listJSON(pods ...string) string {
	return `{"items":[` + strings.Join(pods, ",") + `]}`
}

// selectorProbe runs one --pod-selector step against a kubectl that answers
// `get pods` with list and `get pod <name>` with after, records the pod each
// exec targets, and runs the exec'd command locally with the redis-cli stub.
// It returns the sample and the pods exec'd into.
func selectorProbe(t *testing.T, list, after, redisCLI string) (Sample, []string) {
	t.Helper()
	dir := t.TempDir()
	files := map[string]string{
		"list.json": list,
		"pod.json":  after,
		"redis-cli": "#!/bin/sh\n" + redisCLI,
		"kubectl": `#!/bin/sh
d=$(dirname "$0")
if [ "$1" = get ] && [ "$2" = pods ]; then cat "$d/list.json"; exit 0; fi
if [ "$1" = get ] && [ "$2" = pod ]; then cat "$d/pod.json"; exit 0; fi
if [ "$1" = exec ]; then
  echo "$4" >>"$d/exec.log"
  while [ "$#" -gt 0 ] && [ "$1" != "--" ]; do shift; done
  shift
  exec "$@"
fi
exit 1
`,
	}
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	o := LiveProbeOptions{KubectlBin: filepath.Join(dir, "kubectl"), Namespace: "ns", Workload: "redis",
		PodSelector: "app=redis", Phase: "migrating"}
	s := probeOneStep(context.Background(), o, 7)
	var execs []string
	if raw, err := os.ReadFile(filepath.Join(dir, "exec.log")); err == nil {
		execs = strings.Fields(string(raw))
	}
	return s, execs
}

// analyzeAround puts s between two acknowledged reads of the source and its
// restored copy, as in a migration.
func analyzeAround(s Sample) Result {
	return Analyze("redis", []Sample{
		{TS: "2026-12-01T10:00:01Z", Pod: "redis-0", InstanceID: "abc", AckedSeq: 6, ObservedMaxSeq: 6, Phase: "pre-checkpoint"},
		s,
		{TS: "2026-12-01T10:00:03Z", Pod: "redis-0", InstanceID: "abc", AckedSeq: 7, ObservedMaxSeq: 7, Phase: "post-restore"},
	})
}

// A fenced pod (Running, Ready=False) is skipped for the Ready one.
func TestProbeReadsOnlyReadyPods(t *testing.T) {
	list := listJSON(podJSON("redis-0", "u0", "Running", "False"), podJSON("redis-1", "u1", "Running", "True"))
	s, execs := selectorProbe(t, list, podJSON("redis-1", "u1", "Running", "True"), redisWithData)
	if s.Error != "" || s.Pod != "redis-1" || s.AckedSeq != 7 {
		t.Fatalf("sample: %+v", s)
	}
	if len(execs) != 1 || execs[0] != "redis-1" {
		t.Fatalf("exec'd into %v, want only redis-1", execs)
	}
}

// With only a fenced pod, such as a GKE Pod Snapshots source that the kubelet
// restarted cold after the checkpoint, the step is an error, nothing is
// exec'd, and the analysis doesn't count an empty source.
func TestProbeWithoutReadyPodIsAnError(t *testing.T) {
	list := listJSON(podJSON("redis-0", "u0", "Running", "False"))
	s, execs := selectorProbe(t, list, podJSON("redis-0", "u0", "Running", "False"), redisEmpty)
	if s.Error == "" || len(execs) != 0 {
		t.Fatalf("sample %+v, execs %v: want an error and no exec", s, execs)
	}
	if res := analyzeAround(s); res.EmptySourceReads != 0 || !res.Pass {
		t.Errorf("a step with no Ready pod counted against continuity: %+v", res)
	}
}

// A pod that stops being Ready during the step (the fence lands, and the cold
// copy answers the exec) gives an error, not an empty-source read.
func TestProbeDropsStepWhosePodStoppedBeingReady(t *testing.T) {
	list := listJSON(podJSON("redis-0", "u0", "Running", "True"))
	s, _ := selectorProbe(t, list, podJSON("redis-0", "u0", "Running", "False"), redisEmpty)
	if s.Error == "" {
		t.Fatalf("read from a pod that stopped being Ready kept: %+v", s)
	}
	if res := analyzeAround(s); res.EmptySourceReads != 0 || !res.Pass {
		t.Errorf("dropped step counted against continuity: %+v", res)
	}
}

// So does a pod replaced under the same name during the step.
func TestProbeDropsStepWhosePodWasReplaced(t *testing.T) {
	list := listJSON(podJSON("redis-0", "u0", "Running", "True"))
	if s, _ := selectorProbe(t, list, podJSON("redis-0", "u9", "Running", "True"), redisWithData); s.Error == "" {
		t.Fatalf("read across a pod replacement kept: %+v", s)
	}
}

// A cold instance that is Ready, as when the source fence leaks, is still
// read and fails the check.
func TestProbeStillCatchesReadyEmptySource(t *testing.T) {
	ready := podJSON("redis-0", "u0", "Running", "True")
	s, _ := selectorProbe(t, listJSON(ready), ready, redisEmpty)
	if s.Error != "" || s.InstanceID != "cold" || s.ObservedMaxSeq != 0 {
		t.Fatalf("Ready empty redis: %+v", s)
	}
	if res := analyzeAround(s); res.EmptySourceReads != 1 || res.Pass {
		t.Errorf("Ready empty source not caught: %+v", res)
	}
}

// When every post-restore step fails, for example because no pod is Ready,
// the trace can't show that the acknowledged writes survived.
func TestAnalyzeNeedsASuccessfulPostRestoreRead(t *testing.T) {
	res := Analyze("redis", []Sample{
		{TS: "2026-12-01T10:00:01Z", Pod: "redis-0", InstanceID: "abc", AckedSeq: 6, ObservedMaxSeq: 6, Phase: "pre-checkpoint"},
		{TS: "2026-12-01T10:00:02Z", Pod: "redis-0", InstanceID: "abc", AckedSeq: 7, ObservedMaxSeq: 7, Phase: "migrating"},
		{TS: "2026-12-01T10:00:03Z", Phase: "post-restore", Error: "no Running, Ready pod"},
	})
	if res.Pass {
		t.Errorf("a trace without a successful post-restore read passed: %+v", res)
	}
}

func TestFirstReadyPodIgnoresPodsThatArentRunningAndReady(t *testing.T) {
	for _, tc := range []struct {
		name, list, want string
	}{
		{"pending but Ready", listJSON(podJSON("a", "1", "Pending", "True")), ""},
		{"no Ready condition", `{"items":[{"metadata":{"name":"a","uid":"1"},"status":{"phase":"Running"}}]}`, ""},
		{"first Ready wins", listJSON(podJSON("a", "1", "Running", "False"), podJSON("b", "2", "Running", "True"), podJSON("c", "3", "Running", "True")), "b"},
		{"not JSON", "a", ""},
	} {
		if got, _ := firstReadyPod([]byte(tc.list)); got != tc.want {
			t.Errorf("%s: got %q, want %q", tc.name, got, tc.want)
		}
	}
}
