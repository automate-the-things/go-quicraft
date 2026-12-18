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

package quicraft

import (
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// TestLogRange_RestartReadsStoredEnd is the regression for the quorum-loss
// runbook's step 2.1 (docs/multi-group-host/engineering.md), review finding
// #1689 of PR #1628.
//
// The commit worker sends ReplicateResp once SaveState has stored an append,
// and only afterwards registers it with the LogReader in Peer.Commit. Until
// then a running shard's LogRange stays below an entry that is stored,
// acknowledged and possibly committed, so the runbook cannot take the end of
// a survivor's stored log from it. The test stores entries behind the
// running shard's back, which is that window held open: LogRange misses them.
// The runbook's fence, StopShard then StartShard on the same host, rebuilds
// the range from LogDB, and LogRange read after it covers every stored entry.
func TestLogRange_RestartReadsStoredEnd(t *testing.T) {
	const shardID, replicaID uint64 = 7, 1
	h := newTestHost(t)
	// Three voters, one present: the replica never gains quorum, so nothing
	// but this test appends to its log.
	members := map[uint64]string{
		1: "127.0.0.1:5000",
		2: "127.0.0.1:5001",
		3: "127.0.0.1:5002",
	}
	start := func() {
		t.Helper()
		if err := h.StartShard(members, false, testCreateFunc, testShardConfig(shardID, replicaID)); err != nil {
			t.Fatalf("StartShard failed: %v", err)
		}
	}
	storedEnd := func() uint64 {
		t.Helper()
		first, count, err := h.logdb.EntryRange(shardID, replicaID)
		if err != nil {
			t.Fatalf("EntryRange failed: %v", err)
		}
		if count == 0 {
			return 0
		}
		return first + count - 1
	}
	logRangeEnd := func() uint64 {
		t.Helper()
		lr, err := h.LogRange(shardID)
		if err != nil {
			t.Fatalf("LogRange failed: %v", err)
		}
		return lr.LastIndex
	}

	start()
	// Let the start-up writes settle: the registered range reaches the
	// stored one.
	deadline := time.Now().Add(10 * time.Second)
	for logRangeEnd() != storedEnd() {
		if time.Now().After(deadline) {
			t.Fatalf("LogRange end %d never reached the stored end %d", logRangeEnd(), storedEnd())
		}
		time.Sleep(10 * time.Millisecond)
	}
	before := storedEnd()

	// The term of the stored tail, so the appended entries extend it.
	var term uint64 = 1
	if before > 0 {
		lr := logdb.NewLogReader(shardID, replicaID, h.logdb)
		if _, err := h.recoverLogReader(lr, shardID, replicaID); err != nil {
			t.Fatalf("recoverLogReader failed: %v", err)
		}
		tailTerm, err := lr.Term(before)
		if err != nil {
			t.Fatalf("Term(%d) failed: %v", before, err)
		}
		term = max(tailTerm, 1)
	}

	// Stored, not yet registered: the window between SaveState and
	// Peer.Commit.
	if err := h.logdb.SaveState([]logdb.Update{{
		ShardID:   shardID,
		ReplicaID: replicaID,
		Entries: []logdb.Entry{
			{Index: before + 1, Term: term},
			{Index: before + 2, Term: term},
			{Index: before + 3, Term: term},
		},
	}}); err != nil {
		t.Fatalf("SaveState failed: %v", err)
	}
	want := before + 3
	if got := storedEnd(); got != want {
		t.Fatalf("stored end = %d, want %d", got, want)
	}
	if got := logRangeEnd(); got >= want {
		t.Fatalf("running LogRange end = %d already covers the unregistered entries up to %d: "+
			"the test does not hold the window open", got, want)
	}

	// The runbook's fence: restart the shard under its old replica ID.
	if err := h.StopShard(shardID); err != nil {
		t.Fatalf("StopShard failed: %v", err)
	}
	start()
	if got := logRangeEnd(); got < want {
		t.Fatalf("LogRange end after the restart = %d, below the stored end %d", got, want)
	}
}
