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
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// heldEntryBytes reads every entry the store holds for one replica and sums
// their EntryMemSize: what LogMemory must report.
func heldEntryBytes(t *testing.T, db logdb.LogDB, shardID, replicaID uint64) uint64 {
	t.Helper()
	first, span, err := db.EntryRange(shardID, replicaID)
	if err != nil {
		t.Fatalf("EntryRange: %v", err)
	}
	if span == 0 {
		return 0
	}
	got, _, err := db.IterateEntries(nil, 0, shardID, replicaID, first, first+span, 0)
	if err != nil {
		t.Fatalf("IterateEntries: %v", err)
	}
	if uint64(len(got)) != span {
		t.Fatalf("IterateEntries returned %d entries, EntryRange spans %d", len(got), span)
	}
	var n uint64
	for i := range got {
		n += logdb.EntryMemSize(&got[i])
	}
	return n
}

func reporter(t *testing.T, db logdb.LogDB) logdb.LogMemoryReporter {
	t.Helper()
	r, ok := db.(logdb.LogMemoryReporter)
	if !ok {
		t.Fatalf("%s does not implement logdb.LogMemoryReporter", db.Name())
	}
	return r
}

// TestLogMemory_MatchesHeldEntries pins that each store's running count of
// entry bytes equals the bytes of the entries it holds, through append,
// leader overwrite, compaction, reopen and node removal, per replica and in
// total.
func TestLogMemory_MatchesHeldEntries(t *testing.T) {
	forEachReopenableBackend(t, func(t *testing.T, r *reopener) {
		const shardA, shardB, replica = uint64(1), uint64(2), uint64(1)
		check := func(phase string, wantA, wantB uint64) {
			t.Helper()
			rep := reporter(t, r.db)
			for _, c := range []struct {
				shard uint64
				want  uint64
			}{{shardA, wantA}, {shardB, wantB}} {
				held := heldEntryBytes(t, r.db, c.shard, replica)
				if held != c.want {
					t.Fatalf("%s: shard %d holds %d entry bytes, test expects %d", phase, c.shard, held, c.want)
				}
				if got := rep.LogMemory(c.shard, replica); got != held {
					t.Fatalf("%s: LogMemory(%d) = %d, entries held = %d", phase, c.shard, got, held)
				}
			}
			if got := rep.TotalLogMemory(); got != wantA+wantB {
				t.Fatalf("%s: TotalLogMemory = %d, want %d", phase, got, wantA+wantB)
			}
		}
		size := func(cmd int) uint64 { return logdb.EntryMemSize(&logdb.Entry{Cmd: make([]byte, cmd)}) }

		check("empty", 0, 0)

		saveEntries(t, r.db, shardA, replica, 1, 10, 100)
		saveEntries(t, r.db, shardB, replica, 1, 4, 7)
		check("append", 10*size(100), 4*size(7))

		// A leader overwrite at 6 replaces 6..10 with two larger entries.
		saveEntries(t, r.db, shardA, replica, 6, 2, 300)
		wantA := 5*size(100) + 2*size(300)
		check("overwrite", wantA, 4*size(7))

		if err := r.db.RemoveEntriesTo(shardA, replica, 3); err != nil {
			t.Fatalf("RemoveEntriesTo: %v", err)
		}
		wantA -= 3 * size(100)
		check("compact", wantA, 4*size(7))

		r.db = r.reopen(t, r.db)
		check("reopen", wantA, 4*size(7))

		saveEntries(t, r.db, shardA, replica, 8, 1, 50)
		wantA += size(50)
		check("append after reopen", wantA, 4*size(7))

		if err := r.db.RemoveNodeData(shardB, replica); err != nil {
			t.Fatalf("RemoveNodeData: %v", err)
		}
		if got := reporter(t, r.db).LogMemory(shardB, replica); got != 0 {
			t.Fatalf("LogMemory after RemoveNodeData = %d, want 0", got)
		}
		if got := reporter(t, r.db).TotalLogMemory(); got != wantA {
			t.Fatalf("TotalLogMemory after RemoveNodeData = %d, want %d", got, wantA)
		}

		if err := r.db.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if got := reporter(t, r.db).TotalLogMemory(); got != 0 {
			t.Fatalf("TotalLogMemory after Close = %d, want 0", got)
		}
	})
}

// TestEntryMemSize_MatchesProtoEntrySize pins that a store counts an entry at
// the size raft charges it, so the two shares add in one unit.
func TestEntryMemSize_MatchesProtoEntrySize(t *testing.T) {
	for _, n := range []int{0, 1, 4096} {
		le := logdb.Entry{Cmd: make([]byte, n)}
		pe := proto.Entry{Cmd: make([]byte, n)}
		if got, want := logdb.EntryMemSize(&le), uint64(pe.Size()); got != want {
			t.Fatalf("EntryMemSize(cmd %d) = %d, proto.Entry.Size = %d", n, got, want)
		}
	}
}
