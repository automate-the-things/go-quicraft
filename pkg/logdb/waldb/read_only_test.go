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

package waldb

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/fsutil"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

const (
	closedTestBlockSize = 1024
	closedTestShard     = uint64(1)
)

// closedTestState is the last record of every store writeClosedStore writes.
var closedTestState = logdb.State{Term: 7, Vote: 3, Commit: 15}

// closedStoreCases are the stores the read is run on. Each damage function
// gets the path of the segment that holds the entries.
var closedStoreCases = []struct {
	name      string
	encrypted bool
	rotate    bool
	damage    func(t *testing.T, path string)
	refusal   error // what Open refuses the store with, nil when it opens
	whole     bool  // no damage at all
}{
	{name: "healthy", whole: true},
	{name: "healthy encrypted", encrypted: true, whole: true},
	{name: "torn", damage: tearLastRecord},
	{name: "torn encrypted", encrypted: true, damage: tearLastRecord},
	{name: "damaged in the middle", damage: damageSecondBlock, refusal: ErrMidSegmentCorruption},
	{name: "damaged in the middle encrypted", encrypted: true, damage: damageSecondBlock,
		refusal: ErrMidSegmentCorruption},
	{name: "damaged below a higher segment", rotate: true, damage: damageSecondBlock,
		refusal: ErrNonFinalSegmentCorruption},
}

// tearLastRecord leaves the last record as a crash during its write does: it
// does not decode, and no sync mark follows it.
func tearLastRecord(t *testing.T, path string) {
	t.Helper()
	dropSyncMark(t, path, closedTestBlockSize)
	last, _ := lastChunk(t, path, closedTestBlockSize)
	flipByteAt(t, path, last+recordHeaderSize)
}

// damageSecondBlock flips a byte with acknowledged records on both sides.
func damageSecondBlock(t *testing.T, path string) {
	t.Helper()
	flipByteAt(t, path, closedTestBlockSize+100)
}

// writeClosedStore writes 15 entries and a hard state for replica 1, closes
// the store and damages it. With rotate one more entry goes to a second
// segment. It returns the options the store opens with.
func writeClosedStore(t *testing.T, encrypted, rotate bool, damage func(*testing.T, string)) (string, []Option) {
	t.Helper()
	dir := t.TempDir()
	opts := []Option{WithBlockSize(closedTestBlockSize), WithMaxFileSize(64 * 1024)}
	if encrypted {
		opts = append(opts, WithBarrier(newTestBarrier(t)))
	}
	db, err := Open(dir, opts...)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	writeMultiBlockSegment(t, db, closedTestShard)
	if err := db.SaveNodeState(closedTestShard, 1, closedTestState); err != nil {
		t.Fatalf("SaveNodeState: %v", err)
	}
	if rotate {
		rotateShard(t, db, closedTestShard)
		if err := db.SaveEntries(closedTestShard, 1, makeEntries(16, 1, 7)); err != nil {
			t.Fatalf("SaveEntries: %v", err)
		}
	}
	path := segmentPath(db, closedTestShard, 0)
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if damage != nil {
		damage(t, path)
	}
	return dir, opts
}

func readClosed(t *testing.T, dir string, opts ...Option) ClosedReplica {
	t.Helper()
	r, err := ReadClosedReplica(dir, closedTestShard, 1, opts...)
	if err != nil {
		t.Fatalf("ReadClosedReplica: %v", err)
	}
	return r
}

// The evidence on a lost replica's disk must survive the read, whatever state
// the store is in.
func TestReadOnly_ChangesNoByte(t *testing.T) {
	ctx := context.Background()
	for _, tc := range closedStoreCases {
		t.Run(tc.name, func(t *testing.T) {
			dir, opts := writeClosedStore(t, tc.encrypted, tc.rotate, tc.damage)
			before := snapshotWALDir(ctx, t, defaultFS(), dir)
			r := readClosed(t, dir, opts...)
			if len(r.Entries) == 0 {
				t.Fatal("the read returned no entry; the store holds a readable prefix")
			}
			assertSameWALDir(ctx, t, before, snapshotWALDir(ctx, t, defaultFS(), dir))
		})
	}
}

// The read reports the damage where Open reports it, returns every entry below
// it and none from above it.
func TestReadOnly_EndsWhereDamageBegins(t *testing.T) {
	ctx := context.Background()
	for _, tc := range closedStoreCases {
		t.Run(tc.name, func(t *testing.T) {
			var image []byte
			damage := func(t *testing.T, path string) {
				var err error
				if image, err = os.ReadFile(path); err != nil {
					t.Fatalf("read segment: %v", err)
				}
				if tc.damage != nil {
					tc.damage(t, path)
				}
			}
			dir, opts := writeClosedStore(t, tc.encrypted, tc.rotate, damage)
			r := readClosed(t, dir, opts...)

			if tc.whole {
				if r.Damage != nil {
					t.Fatalf("Damage = %+v on an undamaged store", *r.Damage)
				}
				if len(r.Entries) != 15 || !r.HasState || r.State != closedTestState {
					t.Fatalf("read %d entries, state %+v (%v); want 15 and %+v",
						len(r.Entries), r.State, r.HasState, closedTestState)
				}
				return
			}
			if r.Damage == nil {
				t.Fatal("Damage is nil on a damaged store")
			}
			if !errors.Is(r.Damage.Refusal, tc.refusal) {
				t.Fatalf("Refusal = %v, want %v", r.Damage.Refusal, tc.refusal)
			}
			if r.HasState {
				t.Fatalf("read state %+v, which lies above the damage", r.State)
			}
			for i, e := range r.Entries {
				if e.Index != uint64(i)+1 || len(e.Cmd) != 200 || e.Cmd[0] != byte(i+1) {
					t.Fatalf("entry %d read as index %d with %d bytes", i+1, e.Index, len(e.Cmd))
				}
			}
			// The record payloads of an encrypted segment cannot be counted here.
			if !tc.encrypted {
				want := entriesBelow(ctx, t, image, closedTestBlockSize, r.Damage.CleanEnd)
				if uint64(len(r.Entries)) != want {
					t.Fatalf("read %d entries, the segment holds %d below the damage",
						len(r.Entries), want)
				}
			}
			if tc.refusal == nil {
				return
			}
			_, err := Open(dir, opts...)
			var sce *SegmentCorruptionError
			if !errors.As(err, &sce) {
				t.Fatalf("Open = %v, want a *SegmentCorruptionError", err)
			}
			got := SegmentCorruptionError{r.Damage.ShardIndex, r.Damage.SegmentID,
				r.Damage.CleanEnd, r.Damage.Refusal}
			if got != *sce {
				t.Fatalf("the read locates the damage at %+v, Open at %+v", got, *sce)
			}
		})
	}
}

// The export gives the same result before and after a Repair: the read returns
// the prefix that Repair keeps and that the repaired store opens with.
func TestReadOnly_SamePrefixAsRepair(t *testing.T) {
	for _, tc := range closedStoreCases {
		if tc.whole {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			dir, opts := writeClosedStore(t, tc.encrypted, tc.rotate, tc.damage)
			before := readClosed(t, dir, opts...)
			if _, err := Repair(dir, RepairTarget{
				ShardIndex: before.Damage.ShardIndex,
				SegmentID:  before.Damage.SegmentID,
				TruncateAt: before.Damage.CleanEnd,
			}, opts...); err != nil {
				t.Fatalf("Repair where the read ended: %v", err)
			}
			after := readClosed(t, dir, opts...)
			before.Damage = nil
			if !reflect.DeepEqual(before, after) {
				t.Fatalf("read before the repair: %+v\nafter: %+v", before, after)
			}

			db, err := Open(dir, opts...)
			if err != nil {
				t.Fatalf("Open after Repair: %v", err)
			}
			defer db.Close()
			got, err := db.GetEntries(closedTestShard, 1, 1, uint64(len(before.Entries))+1, 1<<30)
			if err != nil {
				t.Fatalf("GetEntries: %v", err)
			}
			if !reflect.DeepEqual(got, before.Entries) {
				t.Fatalf("the repaired store holds %d entries that differ from the %d read",
					len(got), len(before.Entries))
			}
		})
	}
}

func TestReadOnly_RefusesAnOpenDirectory(t *testing.T) {
	db := openTestDB(t)
	if err := db.SaveEntries(closedTestShard, 1, makeEntries(1, 3, 1)); err != nil {
		t.Fatalf("SaveEntries: %v", err)
	}
	r, err := ReadClosedReplica(db.dir, closedTestShard, 1)
	var openErr *DBOpenError
	if !errors.Is(err, fsutil.ErrDirLocked) || !errors.As(err, &openErr) {
		t.Fatalf("ReadClosedReplica on an open store = %v, want a *DBOpenError wrapping ErrDirLocked", err)
	}
	if !reflect.DeepEqual(r, ClosedReplica{}) {
		t.Fatalf("a refused read returned %+v", r)
	}
	// The refused read must not have taken the lock from the open store, and a
	// finished one must have released it.
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := readClosed(t, db.dir); len(got.Entries) != 3 {
		t.Fatalf("read %d entries after the close, want 3", len(got.Entries))
	}
	reopened, err := Open(db.dir, WithNoSync(true), WithBlockSize(1024), WithMaxFileSize(64*1024))
	if err != nil {
		t.Fatalf("Open after the read: %v", err)
	}
	reopened.Close()
}

// A wrong path must not leave a lock file behind in somebody's directory.
func TestReadOnly_RefusesADirectoryThatIsNoStore(t *testing.T) {
	dir := t.TempDir()
	if _, err := ReadClosedReplica(dir, 1, 1); !errors.Is(err, ErrNotWALDirectory) {
		t.Fatalf("empty directory: %v, want ErrNotWALDirectory", err)
	}
	if left, err := os.ReadDir(dir); err != nil || len(left) != 0 {
		t.Fatalf("the refused read left %v (%v)", left, err)
	}
	missing := filepath.Join(dir, "missing")
	if _, err := ReadClosedReplica(missing, 1, 1); !errors.Is(err, ErrNotWALDirectory) {
		t.Fatalf("missing directory: %v, want ErrNotWALDirectory", err)
	}
	if _, err := ReadClosedReplica("", 1, 1); !errors.Is(err, ErrEmptyWALDir) {
		t.Fatalf("no directory: %v, want ErrEmptyWALDir", err)
	}
}

// The read refuses a replica whose directory Open could not know either: its
// relocation record changed a bootstrap record the log no longer holds.
func TestReadOnly_RefusesAnUnresolvedRelocation(t *testing.T) {
	dir := t.TempDir()
	db := openRelocateDB(t, dir)
	if err := db.SaveBootstrap(relocShard, relocReplica, goldenWALBootstrap()); err != nil {
		t.Fatalf("SaveBootstrap: %v", err)
	}
	bootstrap := segmentPath(db, relocShard, db.getShard(relocShard).activeSegmentID)
	rotateShard(t, db, relocShard)
	if err := db.RelocateNode(relocShard, relocReplica, "/new", ""); err != nil {
		t.Fatalf("RelocateNode: %v", err)
	}
	if err := db.SaveEntries(relocShard, relocReplica+1, makeEntries(1, 3, 1)); err != nil {
		t.Fatalf("SaveEntries: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := os.Remove(bootstrap); err != nil {
		t.Fatalf("remove the bootstrap segment: %v", err)
	}
	r, err := ReadClosedReplica(dir, relocShard, relocReplica)
	var relocateErr *RelocateError
	if !errors.Is(err, ErrRelocateRecordUnresolved) || !errors.As(err, &relocateErr) ||
		relocateErr.ShardID != relocShard || relocateErr.ReplicaID != relocReplica {
		t.Fatalf("ReadClosedReplica = %v, want ErrRelocateRecordUnresolved naming the replica", err)
	}
	if !reflect.DeepEqual(r, ClosedReplica{}) {
		t.Fatalf("a refused read returned %+v", r)
	}
	// Another replica of the WAL shard is not affected.
	other, err := ReadClosedReplica(dir, relocShard, relocReplica+1)
	if err != nil || len(other.Entries) != 3 {
		t.Fatalf("the other replica: %d entries, %v; want 3", len(other.Entries), err)
	}
}

func TestReadOnly_ReturnsEveryRecordOfTheReplica(t *testing.T) {
	db := openTestDB(t)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	hold := logdb.LogHold{Index: 9, Term: 2, Cause: logdb.LogHoldCauseCommitAboveLog}
	must(db.SaveBootstrap(1, 1, logdb.Bootstrap{Addresses: map[uint64]string{1: "a:1"}, DataDir: "d"}))
	must(db.SaveEntries(1, 1, makeEntries(1, 8, 2)))
	must(db.SaveSnapshot(1, 1, logdb.Snapshot{Index: 5, Term: 2, Filepath: "p",
		Membership: logdb.Membership{Addresses: map[uint64]string{1: "a:1"}}}))
	must(db.SaveLogHold(1, 1, hold))
	// Replica 2: the log starts above the snapshot with an index missing.
	must(db.SaveSnapshot(1, 2, logdb.Snapshot{Index: 5, Term: 2, Filepath: "p",
		Membership: logdb.Membership{Addresses: map[uint64]string{2: "a:1"}}}))
	must(db.SaveEntries(1, 2, makeEntries(7, 2, 2)))
	// Replica 3 was removed.
	must(db.SaveEntries(1, 3, makeEntries(1, 2, 2)))
	must(db.RemoveNodeData(1, 3))
	must(db.Close())

	r := readClosed(t, db.dir)
	if !r.HasSnapshot || r.Snapshot.Index != 5 || !r.HasBootstrap || r.Bootstrap.DataDir != "d" ||
		!r.HasHold || r.Hold != hold || r.HasState || r.Retired || r.FirstAboveGap != 0 {
		t.Fatalf("read %+v", r)
	}
	if len(r.Entries) != 3 || r.Entries[0].Index != 6 {
		t.Fatalf("read %d entries, want the 3 above the snapshot", len(r.Entries))
	}
	gap, err := ReadClosedReplica(db.dir, 1, 2)
	must(err)
	if len(gap.Entries) != 0 || gap.FirstAboveGap != 7 {
		t.Fatalf("read %d entries and gap end %d, want none and 7", len(gap.Entries), gap.FirstAboveGap)
	}
	retired, err := ReadClosedReplica(db.dir, 1, 3)
	must(err)
	if !reflect.DeepEqual(retired, ClosedReplica{Retired: true}) {
		t.Fatalf("read %+v of a retired replica", retired)
	}
	for _, id := range []uint64{1, 2} { // a replica, then a WAL shard, never written
		none, err := ReadClosedReplica(db.dir, id, 4)
		must(err)
		if !reflect.DeepEqual(none, ClosedReplica{}) {
			t.Fatalf("shard %d replica 4: read %+v, want nothing", id, none)
		}
	}
}

func TestReadOnly_NeedsTheUnsealedBarrier(t *testing.T) {
	barrier, _ := newSealableTestBarrier(t)
	db := openAADTestDB(t, t.TempDir(), barrier)
	if err := db.SaveEntries(closedTestShard, 1, makeEntries(1, 3, 1)); err != nil {
		t.Fatalf("SaveEntries: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := ReadClosedReplica(db.dir, closedTestShard, 1); !errors.Is(err, ErrUnknownPayloadType) {
		t.Fatalf("no barrier: %v, want ErrUnknownPayloadType", err)
	}
	var decryptErr *WALDecryptError
	other := newTestBarrierWithPassphrase(t, "another-passphrase")
	if _, err := ReadClosedReplica(db.dir, closedTestShard, 1, WithBarrier(other)); !errors.As(err, &decryptErr) {
		t.Fatalf("wrong key: %v, want a *WALDecryptError", err)
	}
	if err := barrier.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if _, err := ReadClosedReplica(db.dir, closedTestShard, 1, WithBarrier(barrier)); !errors.Is(err, ErrBarrierContextUnresolved) {
		t.Fatalf("sealed barrier: %v, want ErrBarrierContextUnresolved", err)
	}
}
