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

import "testing"

// The samples below are shaped like `gcloud storage du` output on a
// hierarchical-namespace bucket during the #354 smoke run.
func TestSnapshotBytes(t *testing.T) {
	const gv = "86b3fdf3-7407-4ccc-b056-f310c8c558cd"
	const cr = "ps-bench-criu-b1-0-d75aedd4"
	for _, tc := range []struct {
		name    string
		samples []map[string]int64
		snap    string
		want    int64
	}{{
		// GKE Pod Snapshots: a sample taken mid-upload lists the parallel-upload
		// parts next to pages.img (and the folder total counts both); the
		// final sample has the whole snapshot.
		name: "parts of an upload in progress are left out",
		snap: gv,
		samples: []map[string]int64{{
			"gs://b/ns/":                          1012403,
			"gs://b/ns/" + gv + "/":               1012403,
			"gs://b/ns/" + gv + "/checkpoint.img": 337446,
			"gs://b/ns/" + gv + "/pages.img":      335872,
			"gs://b/ns/" + gv + "/pages.img_51377ae76cbb133c_part_0_00000001": 4096,
			"gs://b/ns/" + gv + "/pages.img_d4db7043ca8e39bf_part_0_00000000": 331776,
			"gs://b/ns/" + gv + "/pages_meta.img":                             3213,
		}, {
			"gs://b/ns/":                          678268,
			"gs://b/ns/" + gv + "/":               678268,
			"gs://b/ns/" + gv + "/checkpoint.img": 337446,
			"gs://b/ns/" + gv + "/metadata":       1737,
			"gs://b/ns/" + gv + "/pages.img":      335872,
			"gs://b/ns/" + gv + "/pages_meta.img": 3213,
		}},
		want: 678268,
	}, {
		// CRIU: the next trial deletes the snapshot, and the bucket keeps its
		// empty folder; the size stays the one the snapshot had.
		name: "a snapshot deleted later keeps its size",
		snap: cr,
		samples: []map[string]int64{{
			"gs://b/ns/" + cr + "/":               459774,
			"gs://b/ns/" + cr + "/checkpoint.tar": 452096,
			"gs://b/ns/" + cr + "/manifest.json":  2932,
			"gs://b/ns/" + cr + "/spec.json":      4746,
		}, {
			"gs://b/ns/" + cr + "/":                           0,
			"gs://b/ns/ps-bench-criu-b1-0-15d317b5/":          455169,
			"gs://b/ns/ps-bench-criu-b1-0-15d317b5/spec.json": 4746,
		}},
		want: 459774,
	}, {
		// CRIU uploads archives of 32 MiB or more in parts, then composes
		// them into checkpoint.tar and deletes the parts.
		name: "CRIU upload parts are left out",
		snap: cr,
		samples: []map[string]int64{{
			"gs://b/ns/" + cr + "/checkpoint.tar":          67108864,
			"gs://b/ns/" + cr + "/checkpoint.tar.part-000": 33554432,
			"gs://b/ns/" + cr + "/checkpoint.tar.part-001": 33554432,
			"gs://b/ns/" + cr + "/manifest.json":           2932,
		}},
		want: 67108864 + 2932,
	}, {
		name:    "other snapshots don't count, even when their names start alike",
		snap:    "snap-1",
		samples: []map[string]int64{{"gs://b/ns/snap-10/mem.img": 9, "gs://b/ns/snap-1/mem.img": 4}},
		want:    4,
	}, {
		name: "no sample",
		snap: "snap-a",
		want: 0,
	}} {
		if got := snapshotBytes(tc.samples, tc.snap); got != tc.want {
			t.Errorf("%s: got %d, want %d", tc.name, got, tc.want)
		}
	}
}
