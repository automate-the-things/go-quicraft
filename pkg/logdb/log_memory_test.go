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

package logdb_test

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/internal/logmem"
)

// heldEntryBytes sums logmem.EntrySize over every entry the store
// returns for the replica: the figure LogMemory must report.
func heldEntryBytes(t *testing.T, db logdb.LogDB, shardID, replicaID uint64) uint64 {
	t.Helper()
	first, n, err := db.EntryRange(shardID, replicaID)
	if errors.Is(err, logdb.ErrReplicaRetired) {
		return 0
	}
	if err != nil {
		t.Fatalf("EntryRange(%d, %d): %v", shardID, replicaID, err)
	}
	if n == 0 {
		return 0
	}
	got, _, err := db.IterateEntries(nil, 0, shardID, replicaID, first, first+n, 0)
	if err != nil {
		t.Fatalf("IterateEntries(%d, %d): %v", shardID, replicaID, err)
	}
	var sum uint64
	for i := range got {
		sum += 68 + uint64(len(got[i].Cmd))
		if s := logmem.EntrySize(&got[i]); s != 68+uint64(len(got[i].Cmd)) {
			t.Fatalf("logmem.EntrySize = %d, want %d", s, 68+len(got[i].Cmd))
		}
	}
	return sum
}

// saveSized appends count entries from start, each with a cmdSize-byte Cmd,
// at the given term.
func saveSized(t *testing.T, db logdb.LogDB, shardID, replicaID, start, count, term uint64, cmdSize int) {
	t.Helper()
	entries := make([]logdb.Entry, count)
	for i := uint64(0); i < count; i++ {
		entries[i] = logdb.Entry{Index: start + i, Term: term, Cmd: make([]byte, cmdSize)}
	}
	if err := db.SaveState([]logdb.Update{{
		ShardID: shardID, ReplicaID: replicaID, Entries: entries,
	}}); err != nil {
		t.Fatalf("SaveState: %v", err)
	}
}

func TestLogMemory_MatchesHeldEntries(t *testing.T) {
	const shardID = 7
	replicas := []uint64{1, 2}
	forEachReopenableBackend(t, func(t *testing.T, r *reopener) {
		check := func(step string) {
			t.Helper()
			rep, ok := r.DB().(logdb.LogMemoryReporter)
			if !ok {
				t.Fatalf("%T does not implement logdb.LogMemoryReporter", r.DB())
			}
			var total uint64
			for _, rid := range replicas {
				want := heldEntryBytes(t, r.DB(), shardID, rid)
				total += want
				if got := rep.LogMemory(shardID, rid); got != want {
					t.Fatalf("%s: LogMemory(%d, %d) = %d, want %d", step, shardID, rid, got, want)
				}
			}
			if got := rep.TotalLogMemory(); got != total {
				t.Fatalf("%s: TotalLogMemory = %d, want %d", step, got, total)
			}
		}

		check("empty")

		saveSized(t, r.DB(), shardID, 1, 1, 10, 1, 100)
		saveSized(t, r.DB(), shardID, 2, 1, 4, 1, 7)
		check("append")
		if r.DB().(logdb.LogMemoryReporter).LogMemory(shardID, 1) ==
			r.DB().(logdb.LogMemoryReporter).TotalLogMemory() {
			t.Fatal("per-replica and total figures do not differ")
		}

		// Overwrite 6..10 with a shorter suffix of different-size entries.
		saveSized(t, r.DB(), shardID, 1, 6, 2, 2, 30)
		check("overwrite")

		if err := r.DB().RemoveEntriesTo(shardID, 1, 3); err != nil {
			t.Fatalf("RemoveEntriesTo: %v", err)
		}
		check("compact")

		saveSized(t, r.DB(), shardID, 2, 5, 3, 1, 250)
		check("append after compact")

		r.Reopen(t)
		check("reopen")

		if err := r.DB().RemoveNodeData(shardID, 1); err != nil {
			t.Fatalf("RemoveNodeData: %v", err)
		}
		check("remove node")
		if got := r.DB().(logdb.LogMemoryReporter).LogMemory(shardID, 1); got != 0 {
			t.Fatalf("LogMemory after RemoveNodeData = %d, want 0", got)
		}

		r.Reopen(t)
		check("reopen after remove")
	})
}

// TestLogMemory_OverwriteBelowTheFirstEntry pins that an overwrite starting
// below the first stored entry releases the entries it truncates: the log
// 10..20 overwritten from 5 holds 5..6 only, live and after a reopen.
func TestLogMemory_OverwriteBelowTheFirstEntry(t *testing.T) {
	const shardID, replicaID = 9, 1
	forEachReopenableBackend(t, func(t *testing.T, r *reopener) {
		check := func(step string) {
			t.Helper()
			rep, ok := r.DB().(logdb.LogMemoryReporter)
			if !ok {
				t.Fatalf("%T does not implement logdb.LogMemoryReporter", r.DB())
			}
			first, n, err := r.DB().EntryRange(shardID, replicaID)
			if err != nil || first != 5 || n != 2 {
				t.Fatalf("%s: EntryRange = (%d, %d, %v), want (5, 2, nil)", step, first, n, err)
			}
			want := heldEntryBytes(t, r.DB(), shardID, replicaID)
			if got := rep.LogMemory(shardID, replicaID); got != want {
				t.Fatalf("%s: LogMemory = %d, want %d, the bytes of the entries 5..6 held", step, got, want)
			}
			if got := rep.TotalLogMemory(); got != want {
				t.Fatalf("%s: TotalLogMemory = %d, want %d", step, got, want)
			}
		}
		saveSized(t, r.DB(), shardID, replicaID, 10, 11, 1, 100)
		saveSized(t, r.DB(), shardID, replicaID, 5, 2, 2, 30)
		check("overwrite")
		r.Reopen(t)
		check("reopen")
	})
}

// TestLogMemory_TotalSpansWALPartitions writes under shard IDs that waldb
// places in different WAL partitions (shardID % 16), so TotalLogMemory must
// sum every partition's figure, before and after the segments are replayed.
//
// This is a guard test for review finding P1 1 on PR #1485: the store was
// already right (waldb's TotalLogMemory sums every partition), but the only
// test kept both replicas on shard 7, one partition, so a total that read a
// single partition would have passed. It passes before and after this slice.
func TestLogMemory_TotalSpansWALPartitions(t *testing.T) {
	type replica struct{ shardID, replicaID uint64 }
	// 7, 8 and 13 fall in partitions 7, 8 and 13 of waldb's 16.
	replicas := []replica{{7, 1}, {8, 1}, {13, 2}}
	forEachReopenableBackend(t, func(t *testing.T, r *reopener) {
		check := func(step string) {
			t.Helper()
			rep, ok := r.DB().(logdb.LogMemoryReporter)
			if !ok {
				t.Fatalf("%T does not implement logdb.LogMemoryReporter", r.DB())
			}
			var total uint64
			for _, rp := range replicas {
				want := heldEntryBytes(t, r.DB(), rp.shardID, rp.replicaID)
				if want == 0 {
					t.Fatalf("%s: shard %d holds no entries", step, rp.shardID)
				}
				total += want
				if got := rep.LogMemory(rp.shardID, rp.replicaID); got != want {
					t.Fatalf("%s: LogMemory(%d, %d) = %d, want %d",
						step, rp.shardID, rp.replicaID, got, want)
				}
			}
			if got := rep.TotalLogMemory(); got != total {
				t.Fatalf("%s: TotalLogMemory = %d, want %d (sum over partitions)", step, got, total)
			}
		}

		for i, rp := range replicas {
			saveSized(t, r.DB(), rp.shardID, rp.replicaID, 1, uint64(3+i), 1, 40*(i+1))
		}
		check("append")

		r.Reopen(t)
		check("reopen")
	})
}
