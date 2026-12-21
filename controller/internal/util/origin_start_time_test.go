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

import (
	"testing"
	"time"
)

func TestParseOriginStartTime(t *testing.T) {
	want := time.Date(2026, time.November, 1, 10, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name  string
		value string
		ok    bool
	}{
		{name: "the form the controller writes", value: "2026-11-01T10:00:00Z", ok: true},
		{name: "empty", value: ""},
		{name: "not a time", value: "yesterday"},
		{name: "an offset, even for the same instant", value: "2026-11-01T18:00:00+08:00"},
		{name: "a zero offset written out", value: "2026-11-01T10:00:00+00:00"},
		{name: "fractional seconds", value: "2026-11-01T10:00:00.5Z"},
		{name: "zero fractional seconds", value: "2026-11-01T10:00:00.000Z"},
		{name: "a space instead of T", value: "2026-11-01 10:00:00Z"},
		{name: "lowercase t and z", value: "2026-11-01t10:00:00z"},
		{name: "surrounding space", value: " 2026-11-01T10:00:00Z"},
		{name: "Unix seconds", value: "1793527200"},
		{name: "the zero time", value: "0001-01-01T00:00:00Z"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := ParseOriginStartTime(tc.value)
			if ok != tc.ok {
				t.Fatalf("ParseOriginStartTime(%q) ok = %v, want %v", tc.value, ok, tc.ok)
			}
			if !ok {
				if !got.IsZero() {
					t.Errorf("ParseOriginStartTime(%q) = %v, want the zero time with ok = false", tc.value, got)
				}
				return
			}
			if !got.Equal(want) || got.Location() != time.UTC {
				t.Errorf("ParseOriginStartTime(%q) = %v, want %v in UTC", tc.value, got, want)
			}
		})
	}
}
