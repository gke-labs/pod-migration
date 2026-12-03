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
	"os"
	"path/filepath"
	"testing"
)

// fakeKubectl writes a kubectl that runs the command after "--" locally,
// and a redis-cli stub with the given body, both on PATH.
func fakeKubectl(t *testing.T, redisCLI string) string {
	t.Helper()
	dir := t.TempDir()
	kubectl := filepath.Join(dir, "kubectl")
	if err := os.WriteFile(kubectl, []byte("#!/bin/sh\nwhile [ \"$#\" -gt 0 ] && [ \"$1\" != \"--\" ]; do shift; done\nshift\nexec \"$@\"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "redis-cli"), []byte("#!/bin/sh\n"+redisCLI), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return kubectl
}

func redisProbe(t *testing.T, redisCLI string) Sample {
	t.Helper()
	o := LiveProbeOptions{KubectlBin: fakeKubectl(t, redisCLI), Namespace: "ns", Workload: "redis", PodName: "redis-0", Phase: "migrating"}
	return probeOneStep(context.Background(), o, 7)
}

// A replacement whose redis-server isn't restored yet (CRIU) refuses
// connections: the probe must report an error, not an empty source.
func TestRedisProbeUnreachableIsAnError(t *testing.T) {
	s := redisProbe(t, "echo 'Could not connect to Redis at 127.0.0.1:6379: Connection refused' >&2\nexit 1\n")
	if s.Error == "" {
		t.Fatalf("unreachable redis read as a sample: %+v", s)
	}
	// And the analysis doesn't count it as an empty-source read.
	res := Analyze("redis", []Sample{
		{TS: "2026-12-01T10:00:01Z", Pod: "redis-0", InstanceID: "run-a", AckedSeq: 6, ObservedMaxSeq: 6, Phase: "pre-checkpoint"},
		s,
		{TS: "2026-12-01T10:00:03Z", Pod: "redis-0", InstanceID: "run-a", AckedSeq: 7, ObservedMaxSeq: 7, Phase: "post-restore"},
	})
	if res.EmptySourceReads != 0 || !res.Pass {
		t.Errorf("unreachable redis counted against continuity: %+v", res)
	}
}

// A reachable but empty redis still reads as empty (observedMaxSeq 0, no
// error), so a real empty-source restart is still caught.
func TestRedisProbeReachableEmptyIsEmpty(t *testing.T) {
	s := redisProbe(t, "case \"$1\" in\nINFO) printf 'run_id:abc\\r\\n' ;;\nDBSIZE) echo 0 ;;\n*) exit 1 ;;\nesac\n")
	if s.Error != "" || s.InstanceID != "abc" || s.ObservedMaxSeq != 0 || s.AckedSeq != 0 {
		t.Fatalf("reachable empty redis: %+v", s)
	}
}

// A reachable redis with data acknowledges the write.
func TestRedisProbeReachableWrites(t *testing.T) {
	s := redisProbe(t, "case \"$1\" in\nINFO) printf 'run_id:abc\\r\\n' ;;\nDBSIZE) echo 50001 ;;\nGET) echo 6 ;;\nSET) echo OK ;;\n*) exit 1 ;;\nesac\n")
	if s.Error != "" || s.AckedSeq != 7 || s.ObservedMaxSeq != 7 {
		t.Fatalf("reachable redis: %+v", s)
	}
}
