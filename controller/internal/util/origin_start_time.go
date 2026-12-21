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

package util

import "time"

// AnnotationOriginStartTime holds when a pod that was moved warm was first
// created, counting from the pod it continues: a warm move replaces the pod
// with a new Pod object, which gets a new creationTimestamp even though the
// workload kept running (#298). The value is RFC 3339 in UTC with whole
// seconds, for example 2026-11-01T10:00:00Z.
const AnnotationOriginStartTime = "pod-migration.gke.io/origin-start-time"

// ParseOriginStartTime parses an origin-start-time value. It accepts only RFC
// 3339 in UTC with whole seconds, the form a metav1.Time is written in, and
// reports false for anything else: a time with an offset or fractional
// seconds, the zero time, or a value that doesn't parse. A caller must still
// check that the time isn't later than the pod's own creationTimestamp.
func ParseOriginStartTime(value string) (time.Time, bool) {
	t, err := time.Parse(time.RFC3339, value)
	if err != nil || t.IsZero() || t.UTC().Format(time.RFC3339) != value {
		return time.Time{}, false
	}
	return t.UTC(), true
}
