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

//go:build quicraft_errfs

package errfs_test

import (
	"errors"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb"
)

// WAL shard 1 carries Raft shards 1 and 17; shard 2 is the control.
const ackedMaxFile = 8 * 1024

var ackedHeld = []uint64{1, 17}

func ackedSegments(t *testing.T, dir string) []string {
	t.Helper()
	shardDir := filepath.Join(dir, "shard-1")
	entries, err := os.ReadDir(shardDir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	var out []string
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".log") {
			out = append(out, filepath.Join(shardDir, e.Name()))
		}
	}
	sort.Strings(out)
	return out
}

// ackedFill writes a first batch for shards 1, 2 and 17, then enough large
// entries for shard 1 alone to rotate its segments several times.
func ackedFill(t *testing.T, dir string) {
	t.Helper()
	db := openDB(t, dir, waldb.WithMaxFileSize(ackedMaxFile))
	var updates []logdb.Update
	for _, sid := range []uint64{1, 2, 17} {
		updates = append(updates, logdb.Update{
			ShardID: sid, ReplicaID: 1,
			State:   testState(1, 1, 2),
			Entries: []logdb.Entry{testEntry(1, 1), testEntry(2, 1)},
		})
	}
	if err := db.SaveState(updates); err != nil {
		t.Fatalf("SaveState: %v", err)
	}
	for i := uint64(3); i < 30; i++ {
		if err := db.SaveEntries(1, 1, []logdb.Entry{testEntryLarge(i, 1)}); err != nil {
			t.Fatalf("SaveEntries(%d): %v", i, err)
		}
	}
	mustClose(t, db)
}

// wantAckedHolds checks every replica of WAL shard 1 is held with cause and
// the control is not.
func wantAckedHolds(t *testing.T, db *waldb.DB, cause uint64) {
	t.Helper()
	want := logdb.LogHold{Index: math.MaxUint64, Cause: cause}
	for _, sid := range ackedHeld {
		got, held, err := db.GetLogHold(sid, 1)
		if err != nil {
			t.Fatalf("GetLogHold(%d): %v", sid, err)
		}
		if !held || got != want {
			t.Fatalf("shard %d: hold %+v held=%v, want %+v", sid, got, held, want)
		}
	}
	if got, held, err := db.GetLogHold(2, 1); err != nil || held {
		t.Fatalf("control shard: hold %+v held=%v err=%v, want none", got, held, err)
	}
}

// TestRepair_HoldsEveryReplicaOfTheShard: Repair cuts acknowledged records,
// so the next Open holds every replica of the repaired WAL shard, and no
// other.
func TestRepair_HoldsEveryReplicaOfTheShard(t *testing.T) {
	dir := t.TempDir()
	ackedFill(t, dir)
	segs := ackedSegments(t, dir)
	if len(segs) < 3 {
		t.Fatalf("shard 1 did not rotate: %v", segs)
	}
	raw, err := os.ReadFile(segs[1])
	if err != nil {
		t.Fatal(err)
	}
	for i := 200; i < 210; i++ {
		raw[i] ^= 0xff
	}
	if err := os.WriteFile(segs[1], raw, 0o600); err != nil {
		t.Fatal(err)
	}

	opts := []waldb.Option{waldb.WithBlockSize(walBlockSize), waldb.WithMaxFileSize(ackedMaxFile)}
	_, err = waldb.Open(dir, opts...)
	var ce *waldb.SegmentCorruptionError
	if !errors.As(err, &ce) {
		t.Fatalf("Open of a corrupt segment = %v, want *SegmentCorruptionError", err)
	}
	if _, err := waldb.Repair(dir, waldb.RepairTarget{
		ShardIndex: ce.ShardIndex, SegmentID: ce.SegmentID, TruncateAt: ce.CleanEnd,
	}, opts...); err != nil {
		t.Fatalf("Repair: %v", err)
	}

	db := openDB(t, dir, waldb.WithMaxFileSize(ackedMaxFile))
	wantAckedHolds(t, db, logdb.LogHoldCauseRepair)
	mustClose(t, db)
	db = openDB(t, dir, waldb.WithMaxFileSize(ackedMaxFile))
	defer mustClose(t, db)
	wantAckedHolds(t, db, logdb.LogHoldCauseRepair)
}

// TestAcked_CrashBeforeHoldIsDurableRepeats fails every flush of the Open
// that finds a lost end, dropping what was not flushed. Whatever the flush
// that failed, the next Open still finds the loss and holds the shard: the
// mark never moves back before the holds are durable.
func TestAcked_CrashBeforeHoldIsDurableRepeats(t *testing.T) {
	src := t.TempDir()
	ackedFill(t, src)
	segs := ackedSegments(t, src)
	last := segs[len(segs)-1]
	if err := os.Truncate(last, walBlockSize/2); err != nil {
		t.Fatal(err)
	}

	failed := 0
	for target := int64(1); target <= maxSweepOps; target++ {
		dir := t.TempDir()
		if err := copyDir(src, dir); err != nil {
			t.Fatalf("copyDir: %v", err)
		}
		efs := injectOnOps(target, walSyncOps).LoseUnsyncedData()
		db, err := openDBWithEFS(t, dir, efs, waldb.WithMaxFileSize(ackedMaxFile))
		if err == nil {
			_ = db.Close()
		}
		if !efs.Injected() {
			if err != nil {
				t.Fatalf("Open without a fault: %v", err)
			}
			break
		}
		if err != nil {
			assertInjectedOn(t, err, walSyncOps)
			failed++
		}
		db = openDB(t, dir, waldb.WithMaxFileSize(ackedMaxFile))
		wantAckedHolds(t, db, logdb.LogHoldCauseLostAcknowledged)
		mustClose(t, db)
	}
	if failed == 0 {
		t.Fatal("no flush of the Open failed; the sweep proves nothing")
	}
}
