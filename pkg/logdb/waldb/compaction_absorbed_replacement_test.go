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
	"errors"
	"path/filepath"
	"testing"
)

// absorbedReplacement is one suffix of replicaA's log that a new leader
// writes over the entries already there.
type absorbedReplacement struct {
	first, count, term uint64
	// rotate starts a new segment after the entries are saved.
	rotate bool
}

// TestCompact_ReplacedSuffixStaysReplacedAfterASecondReplacement replaces a
// replacement at the same or a lower index, so the second note takes over the
// first one. It has to keep the older segment the first note named and the
// highest index either replaced; without them the last segment that hides the
// term 1 entries is reclaimed while those entries are still on disk.
func TestCompact_ReplacedSuffixStaysReplacedAfterASecondReplacement(t *testing.T) {
	for _, tc := range []struct {
		name         string
		replacements []absorbedReplacement
		last         uint64
	}{
		{
			name: "same_first_index",
			replacements: []absorbedReplacement{
				{first: 61, count: 2, term: 2, rotate: true},
				{first: 61, count: 2, term: 3, rotate: true},
			},
			last: 62,
		},
		{
			name: "lower_first_index",
			replacements: []absorbedReplacement{
				{first: 70, count: 3, term: 2, rotate: true},
				{first: 61, count: 20, term: 3, rotate: true},
			},
			last: 80,
		},
		{
			name: "same_segment",
			replacements: []absorbedReplacement{
				{first: 61, count: 2, term: 2},
				{first: 55, count: 16, term: 3, rotate: true},
			},
			last: 70,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			db := openReplacedDB(t, dir)
			defer func() { db.Close() }()

			// replicaB's entries keep the older segment on disk.
			mustSave(t, db, replicaB, makeEntries(1, 10, 1))
			mustSave(t, db, replicaA, makeEntries(50, 51, 1))
			older := segmentOf(t, db, replacedShardID, replicaB, 1)
			for _, index := range []uint64{50, 100} {
				if got := segmentOf(t, db, replacedShardID, replicaA, index); got != older {
					t.Fatalf("entry %d is in segment %d, want the older segment %d", index, got, older)
				}
			}

			active := rotateTo(t, db, replacedShardID)
			for _, r := range tc.replacements {
				mustSave(t, db, replicaA, makeEntries(r.first, r.count, r.term))
				for _, index := range []uint64{r.first, r.first + r.count - 1} {
					if got := segmentOf(t, db, replacedShardID, replicaA, index); got != active {
						t.Fatalf("term %d entry %d is in segment %d, want %d", r.term, index, got, active)
					}
				}
				if got := segmentOf(t, db, replacedShardID, replicaA, r.first-1); got != older {
					t.Fatalf("entry %d is in segment %d, want the older segment %d", r.first-1, got, older)
				}
				if r.rotate {
					active = rotateTo(t, db, replacedShardID)
				}
			}
			mustSaveState(t, db, replicaA, 3, tc.last)
			mustRemoveTo(t, db, replicaA, tc.last)

			for range 3 {
				mustCompact(t, db)
			}
			if !segmentOnDisk(db.getShard(replacedShardID), older) {
				t.Fatalf("segment %d was reclaimed while replica %d has entries in it", older, replicaB)
			}
			db = reopenReplacedDB(t, db, dir)
			assertNoEntries(t, db, replicaA)

			mustRemoveTo(t, db, replicaB, 10)
			for range 3 {
				mustCompact(t, db)
			}
			db = reopenReplacedDB(t, db, dir)
			assertNoEntries(t, db, replicaA)
		})
	}
}

// TestCompact_FailedDirectorySyncDoesNotProveAnUnlink fails the directory
// open of the sync that follows an unlink; a failed flush would stop the
// store instead. Until a later sync succeeds a power cut can bring the
// unlinked segment back, so the segment that replaced its entries has to
// stay, and a later pass has to repeat the sync even when it unlinks nothing
// itself.
func TestCompact_FailedDirectorySyncDoesNotProveAnUnlink(t *testing.T) {
	for _, tc := range []struct {
		name string
		// failedPasses is the number of passes whose directory sync fails.
		failedPasses int
	}{
		// The pass after the failed one unlinks nothing: only the sync the
		// failed pass still owes can make the unlink durable.
		{"one failed pass", 1},
		{"two failed passes", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const root = "/mnt/failed-directory-sync"
			dir := filepath.Join(root, "wal")
			cfs := newCrashFS(root)
			ffs := &unlinkDirFailFS{FS: cfs}
			db, older, replacing, _ := buildReplacedSuffix(t, openReplacedDB(t, dir, WithFS(ffs)), nil)
			mustRemoveTo(t, db, replicaB, 10)
			mustRemoveTo(t, db, replicaC, 10)

			// Compact syncs the same directory when it publishes the floors, and
			// unlinks nothing if that fails. Publish them first, so the sync that
			// fails is the one after the unlink.
			shard := db.getShard(replacedShardID)
			shard.mu.Lock()
			err := shard.publishCompactionFloorsLocked()
			shard.mu.Unlock()
			if err != nil {
				t.Fatalf("publishCompactionFloorsLocked: %v", err)
			}
			onMedium := func(segID uint64) bool {
				_, err := cfs.Stat(segmentPath(db, replacedShardID, segID))
				return err == nil
			}

			ffs.arm(shard.dir)
			for pass := 1; pass <= tc.failedPasses; pass++ {
				if err := db.Compact(replacedShardID, replicaA); err == nil || errors.Is(err, ErrDBPoisoned) {
					t.Fatalf("pass %d: Compact = %v, want the directory failure and a store that still works", pass, err)
				}
				if onMedium(older) {
					t.Fatalf("pass %d: older segment %d is still listed", pass, older)
				}
				if !onMedium(replacing) {
					t.Fatalf("pass %d: segment %d was reclaimed although the unlink of the "+
						"segment it replaced (%d) was never synced", pass, replacing, older)
				}
			}

			ffs.arm("")
			mustCompact(t, db)
			// The DB's handles are dead after the power cut; it is abandoned.
			cfs.Crash()
			if onMedium(older) {
				t.Fatalf("segment %d came back after the power cut: the pass that could "+
					"sync the directory did not", older)
			}
			db = openReplacedDB(t, dir, WithFS(cfs))
			assertNoEntries(t, db, replicaA)
			if err := db.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		})
	}
}
