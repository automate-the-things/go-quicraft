// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package config

import (
	"slices"
	"testing"
)

// TestConfig_Validate_ExpiryWarning pins when Validate warns that sessions
// expire later than the log is snapshotted. It only ever warns. The capture
// swaps the default logger, so this test must not run in parallel.
func TestConfig_Validate_ExpiryWarning(t *testing.T) {
	const warning = "SessionExpiryEntries exceeds SnapshotEntries: sessions may never expire between snapshots"
	for _, tc := range []struct {
		name             string
		snapshot, expiry uint64
		want             []string
	}{
		{"expiry above snapshots", 10_000, 20_000, []string{warning}},
		{"expiry equal to snapshots", 10_000, 10_000, nil},
		{"snapshots unset", 0, 20_000, nil},
		{"snapshots disabled", SnapshotsDisabled, 20_000, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := validConfig()
			c.CompactionOverhead = 1000
			c.SnapshotEntries, c.SessionExpiryEntries = tc.snapshot, tc.expiry
			buf := captureSafetyFlagWarnings(t)
			if err := c.Validate(); err != nil {
				t.Fatalf("Validate = %v, want nil", err)
			}
			if got := safetyFlagWarnings(t, buf); !slices.Equal(got, tc.want) {
				t.Fatalf("warnings = %q, want %q", got, tc.want)
			}
		})
	}
}
