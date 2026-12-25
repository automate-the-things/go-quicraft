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

// Package leaderwait waits in a test until a host names a shard's leader. The
// integration suites that start real hosts share it instead of each holding a
// copy.
package leaderwait

import (
	"testing"
	"time"
)

// pollInterval is how often ForLeader asks the host.
const pollInterval = 5 * time.Millisecond

// Host is the part of *quicraft.Host the wait reads.
type Host interface {
	LeaderID(shardID uint64) (leaderID uint64, known bool, err error)
}

// ForLeader polls until h knows the leader of the shard, and fails t when
// timeout passes first. It says only that h knew a leader when it was asked:
// observing a leader does not pin it (see package test/proposer).
func ForLeader(t testing.TB, h Host, shardID uint64, timeout time.Duration) {
	t.Helper()
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		leaderID, known, err := h.LeaderID(shardID)
		if err == nil && known && leaderID > 0 {
			return
		}
		select {
		case <-deadline.C:
			t.Fatalf("timed out after %v waiting for leader on shard %d", timeout, shardID)
			return
		case <-ticker.C:
		}
	}
}
