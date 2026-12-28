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

package server

import "testing"

// TestInMemRateLimiter_GCFollowsReportInterval: a follower report is kept for
// exactly two report intervals and dropped on the next tick, and an interval
// of 0 selects DefaultReportInterval.
func TestInMemRateLimiter_GCFollowsReportInterval(t *testing.T) {
	tests := map[string]struct {
		interval uint64
		lastKept uint64
	}{
		"configured interval":      {interval: 3, lastKept: 6},
		"zero selects the default": {interval: 0, lastKept: 20},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			rl := NewInMemRateLimiter(100)
			rl.SetReportInterval(tc.interval)
			rl.SetFollowerState(2, 101)
			for tick := uint64(1); tick <= tc.lastKept; tick++ {
				rl.Tick()
				if _, kept := rl.followerSizes[2]; !kept {
					t.Fatalf("the report was dropped at tick %d, want it kept through tick %d", tick, tc.lastKept)
				}
			}
			rl.Tick()
			if _, kept := rl.followerSizes[2]; kept {
				t.Fatalf("the report is still kept at tick %d", tc.lastKept+1)
			}
		})
	}
}
