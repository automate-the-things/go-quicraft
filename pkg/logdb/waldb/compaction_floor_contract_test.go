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
	"io/fs"
	"path/filepath"
	"testing"
)

// floorMarkerPos is where one compaction marker starts on disk.
type floorMarkerPos struct {
	path string
	off  int64
}

// raiseFloorAt raises the floor of a replica and returns the position of the
// marker it wrote. A marker that rotated the segment has another position, so
// the test stops instead of tearing the wrong block.
func raiseFloorAt(t *testing.T, db *DB, shardID, replicaID, floor uint64) floorMarkerPos {
	t.Helper()
	shard := db.getShard(shardID)
	shard.mu.Lock()
	seg := shard.activeSegmentID
	off := shard.activeSegment.fileOffset + int64(shard.activeSegment.blockOffset)
	shard.mu.Unlock()
	if err := db.RemoveEntriesTo(shardID, replicaID, floor); err != nil {
		t.Fatalf("RemoveEntriesTo(%d, %d, %d): %v", shardID, replicaID, floor, err)
	}
	shard.mu.Lock()
	after := shard.activeSegmentID
	shard.mu.Unlock()
	if after != seg {
		t.Fatalf("the marker rotated segment %d to %d: its position is unknown", seg, after)
	}
	return floorMarkerPos{path: filepath.Join(shard.dir, segmentFilename(seg)), off: off}
}

// TestCompactionFloors_TornMarkerTwoReplicas pins that the floor file restores
// the floor of every replica of a shard whose marker is lost, and leaves the
// floor of a replica whose marker survived as it is.
func TestCompactionFloors_TornMarkerTwoReplicas(t *testing.T) {
	const shardID, floor, last = uint64(1), uint64(36), uint64(48)
	for _, tc := range []struct {
		name string
		torn int // the marker the tear starts at
	}{
		{"last marker", 1},
		{"both markers", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			db := floorTestDB(t, dir)
			for replicaID := uint64(1); replicaID <= 2; replicaID++ {
				saveFloorTestEntries(t, db, shardID, replicaID, 1, last)
			}
			shardDir := db.getShard(shardID).dir
			before := countSegments(t, shardDir)
			markers := []floorMarkerPos{
				raiseFloorAt(t, db, shardID, 1, floor),
				raiseFloorAt(t, db, shardID, 2, floor),
			}
			if markers[0].path != markers[1].path || markers[0].off/1024 != markers[1].off/1024 {
				t.Fatalf("the markers are in different blocks: %+v", markers)
			}
			if err := db.Compact(shardID, 1); err != nil {
				t.Fatalf("Compact: %v", err)
			}
			if after := countSegments(t, shardDir); after >= before {
				t.Fatalf("Compact unlinked nothing (%d segments before, %d after)", before, after)
			}
			if err := db.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			tearBlockFrom(t, markers[tc.torn].path, markers[tc.torn].off, 1024)

			db = floorTestDB(t, dir)
			defer func() { _ = db.Close() }()
			for replicaID := uint64(1); replicaID <= 2; replicaID++ {
				if got, err := db.CompactedTo(shardID, replicaID); err != nil || got != floor {
					t.Fatalf("recovered floor of replica %d = %d, %v; want %d", replicaID, got, err, floor)
				}
				assertFloorReads(t, db, shardID, replicaID, floor, last)
			}
		})
	}
}

// TestCompactionFloors_SecondCompactRepublishes pins that a compaction after a
// raised floor writes the floor file again: the first file does not cover the
// entries the second compaction unlinks.
func TestCompactionFloors_SecondCompactRepublishes(t *testing.T) {
	const shardID, replicaID = uint64(1), uint64(1)
	const first, second, last = uint64(20), uint64(36), uint64(48)
	dir := t.TempDir()

	db := floorTestDB(t, dir)
	saveFloorTestEntries(t, db, shardID, replicaID, 1, last)
	shardDir := db.getShard(shardID).dir
	var marker floorMarkerPos
	for _, floor := range []uint64{first, second} {
		marker = raiseFloorAt(t, db, shardID, replicaID, floor)
		if err := db.Compact(shardID, replicaID); err != nil {
			t.Fatalf("Compact at floor %d: %v", floor, err)
		}
		if got := floorFileFloors(t, shardDir)[nodeKey{shardID, replicaID}]; got != floor {
			t.Fatalf("floor file holds %d after the compaction at floor %d", got, floor)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	tearBlockFrom(t, marker.path, marker.off, 1024)

	db = floorTestDB(t, dir)
	defer func() { _ = db.Close() }()
	if got, err := db.CompactedTo(shardID, replicaID); err != nil || got != second {
		t.Fatalf("recovered floor = %d, %v; want %d", got, err, second)
	}
	assertFloorReads(t, db, shardID, replicaID, second, last)
}

// unreadableFloorsFS fails the Open of the COMPACTED file with openErr, or the
// reads of its handle with readErr.
type unreadableFloorsFS struct {
	FS
	openErr error
	readErr error
}

func (f *unreadableFloorsFS) Open(name string) (File, error) {
	if filepath.Base(name) != floorsFilename {
		return f.FS.Open(name)
	}
	if f.openErr != nil {
		return nil, f.openErr
	}
	file, err := f.FS.Open(name)
	if err != nil {
		return nil, err
	}
	return &unreadableFloorsFile{File: file, err: f.readErr}, nil
}

// unreadableFloorsFile fails every Read with err.
type unreadableFloorsFile struct {
	File
	err error
}

func (f *unreadableFloorsFile) Read([]byte) (int, error) { return 0, f.err }

// TestCompactionFloors_UnreadableFileRefusesOpen pins that only an absent
// floor file is an empty one: a file that is there and cannot be read refuses
// the open with the cause, since the floors it holds are unknown.
func TestCompactionFloors_UnreadableFileRefusesOpen(t *testing.T) {
	const shardID, replicaID, floor, last = uint64(1), uint64(1), uint64(36), uint64(48)
	dir := t.TempDir()
	db := floorTestDB(t, dir)
	saveFloorTestEntries(t, db, shardID, replicaID, 1, last)
	if err := db.RemoveEntriesTo(shardID, replicaID, floor); err != nil {
		t.Fatalf("RemoveEntriesTo: %v", err)
	}
	if err := db.Compact(shardID, replicaID); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	readErr := errors.New("simulated EIO on read")
	for _, tc := range []struct {
		name string
		fsys *unreadableFloorsFS
		want error
	}{
		{"open", &unreadableFloorsFS{FS: defaultFS(), openErr: fs.ErrPermission}, fs.ErrPermission},
		{"read", &unreadableFloorsFS{FS: defaultFS(), readErr: readErr}, readErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Open(dir, WithBlockSize(1024), WithMaxFileSize(4096), WithNoSync(true), WithFS(tc.fsys))
			if got != nil {
				_ = got.Close()
				t.Fatal("Open returned a DB although the floor file cannot be read")
			}
			if !errors.Is(err, tc.want) {
				t.Fatalf("Open = %v, want %v in the chain", err, tc.want)
			}
		})
	}

	// The refused opens changed nothing.
	db = floorTestDB(t, dir)
	defer func() { _ = db.Close() }()
	if got, err := db.CompactedTo(shardID, replicaID); err != nil || got != floor {
		t.Fatalf("floor after the refused opens = %d, %v; want %d", got, err, floor)
	}
	assertFloorReads(t, db, shardID, replicaID, floor, last)
}

// TestCompactionFloors_ReclaimSkipsGCWhenPublishFails pins that the reclaim
// after a node is removed unlinks nothing when the floors of the remaining
// nodes cannot be published. The removal itself is done and reports success.
func TestCompactionFloors_ReclaimSkipsGCWhenPublishFails(t *testing.T) {
	const shardID, kept, removed = uint64(1), uint64(1), uint64(2)
	const floor, last = uint64(36), uint64(48)
	for _, tc := range []struct {
		name    string
		fsys    FS
		reclaim bool
	}{
		{"publish fails", &renameFailFS{FS: defaultFS()}, false},
		// The same steps with a working rename unlink segments, so the
		// unchanged count above is the skipped collection.
		{"publish succeeds", defaultFS(), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			db := floorTestDB(t, dir, WithFS(tc.fsys))
			saveFloorTestEntries(t, db, shardID, kept, 1, last)
			saveFloorTestEntries(t, db, shardID, removed, 1, last)
			if err := db.RemoveEntriesTo(shardID, kept, floor); err != nil {
				t.Fatalf("RemoveEntriesTo: %v", err)
			}
			shardDir := db.getShard(shardID).dir
			before := countSegments(t, shardDir)
			if err := db.RemoveNodeData(shardID, removed); err != nil {
				t.Fatalf("RemoveNodeData = %v, want nil: the node is removed", err)
			}
			if after := countSegments(t, shardDir); (after < before) != tc.reclaim || after > before {
				t.Fatalf("segments %d -> %d, want segments unlinked = %v", before, after, tc.reclaim)
			}
			if err := db.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			db = floorTestDB(t, dir)
			defer func() { _ = db.Close() }()
			if got, err := db.CompactedTo(shardID, kept); err != nil || got != floor {
				t.Fatalf("recovered floor = %d, %v; want %d", got, err, floor)
			}
			assertFloorReads(t, db, shardID, kept, floor, last)
		})
	}
}
