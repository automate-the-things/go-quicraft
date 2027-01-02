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
	"encoding/binary"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"path/filepath"
	"slices"
)

// The durable compaction floors.
//
// A compaction marker is a WAL record, so it is exactly as durable as the
// block it lands in, while the segment unlink it licenses is irreversible.
// Tear the marker's block after the unlink and replay comes back with a lower
// floor over a prefix that is gone: reads below the real floor then report
// ErrLogGapDetected instead of ErrCompacted, and raft never falls back to
// InstallSnapshot.
//
// Each shard directory therefore keeps a second, independent copy of its
// floors in COMPACTED, published by temp-fsync-rename-dirsync like the
// retired registry, and every segment unlink (Compact, and the reclaim after
// a node is removed) waits for that publication. The ordering is the whole
// argument:
//
//   - The file only ever holds floors that RemoveEntriesTo already made
//     durable as markers, so it never claims more than the WAL acknowledged.
//   - A segment is unlinked only after the file covering its entries is
//     durable, so a crash between the two leaves the segment on disk under a
//     floor that already covers it, and a crash before the rename leaves the
//     old file and every segment.
//   - Recovery takes the higher of the file's floor and the replayed one, so
//     losing either copy alone cannot lower the floor.
//
// A file that exists but does not parse refuses the open: the floors it held
// cannot be reconstructed, and guessing low would fail open.
//
// Layout (little-endian): magic "QRFLOORS" | count u64 | count x
// (shardID u64, replicaID u64, floor u64) sorted by key | CRC32C of all
// preceding bytes.
const (
	floorsFilename     = "COMPACTED"
	floorsTempFilename = "COMPACTED.tmp"
	floorsMagic        = "QRFLOORS"
	floorsHeaderSize   = nodeFileHeaderSize
	floorsEntrySize    = 8 + 8 + 8
	floorsTrailerSize  = nodeFileTrailerSize
)

// ErrCompactionFloorsMalformed reports a COMPACTED file that does not parse:
// a bad magic, a count that disagrees with the length, or a checksum
// mismatch. The open is refused, since the floors it held are unknown.
var ErrCompactionFloorsMalformed = errors.New("waldb: compaction floor file is malformed")

// loadCompactionFloors reads dir's COMPACTED file. An absent file is an empty
// set: no segment of this directory was ever unlinked below a floor.
func loadCompactionFloors(filesystem FS, dir string) (map[nodeKey]uint64, error) {
	floors := make(map[nodeKey]uint64)
	f, err := filesystem.Open(filepath.Join(dir, floorsFilename))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return floors, nil
		}
		return nil, err
	}
	defer func() {
		if closeErr := f.Close(); closeErr != nil {
			slog.Debug("waldb: closing the compaction floor file failed",
				"dir", dir, "error", closeErr)
		}
	}()
	buf, err := io.ReadAll(f)
	if err != nil {
		return nil, err
	}
	return parseCompactionFloors(buf)
}

// parseCompactionFloors decodes a COMPACTED file image.
func parseCompactionFloors(buf []byte) (map[nodeKey]uint64, error) {
	entries, ok := nodeFileEntries(buf, floorsMagic, floorsEntrySize)
	if !ok {
		return nil, ErrCompactionFloorsMalformed
	}
	floors := make(map[nodeKey]uint64, len(entries)/floorsEntrySize)
	for ; len(entries) > 0; entries = entries[floorsEntrySize:] {
		floors[nodeKey{
			ShardID:   binary.LittleEndian.Uint64(entries),
			ReplicaID: binary.LittleEndian.Uint64(entries[8:]),
		}] = binary.LittleEndian.Uint64(entries[16:])
	}
	return floors, nil
}

// marshalCompactionFloors encodes floors as a COMPACTED file image.
func marshalCompactionFloors(floors map[nodeKey]uint64) []byte {
	keys := slices.SortedFunc(maps.Keys(floors), compareNodeKey)
	buf := newNodeFile(floorsMagic, len(keys), floorsEntrySize)
	for _, k := range keys {
		buf = binary.LittleEndian.AppendUint64(buf, k.ShardID)
		buf = binary.LittleEndian.AppendUint64(buf, k.ReplicaID)
		buf = binary.LittleEndian.AppendUint64(buf, floors[k])
	}
	return sealNodeFile(buf)
}

// publishCompactionFloorsLocked makes the shard's current floors durable in
// COMPACTED before a segment is unlinked. It writes nothing when the file
// already holds them, so a compaction that raised no floor costs no I/O. On
// error nothing may be unlinked: the caller skips garbage collection. A failed
// flush of the directory poisons the DB, which takes no lock, and the error
// then matches ErrDBPoisoned.
//
// Caller holds s.mu, which every mutator of compactedTo holds as well.
func (s *walShard) publishCompactionFloorsLocked() error {
	if maps.Equal(s.compactedTo, s.durableFloors) {
		return nil
	}
	next := maps.Clone(s.compactedTo)
	// A failed flush of the directory is fail-stop: a later flush that succeeds
	// proves neither this rename nor an earlier unlink durable. Any other failure
	// leaves durableFloors as it was, and the next pass publishes again.
	_, flushFailed, err := publishFileFailStop(s.fs, s.dir, floorsFilename, floorsTempFilename, marshalCompactionFloors(next), s.opts.noSync, s.poison)
	if flushFailed {
		return errors.Join(ErrDBPoisoned, err)
	}
	if err != nil {
		return err
	}
	s.durableFloors = next
	return nil
}

// publishFileFailStop is publishFile for a file of a live store, whose failed
// directory flush is fail-stop. poison, when not nil, is called with the error
// of that flush before the directory is closed (syncDirAfterUnlink), and
// flushFailed is then true. Every other failure is only returned: published
// tells whether the rename happened before it.
func publishFileFailStop(filesystem FS, dir, name, tmpName string, data []byte, noSync bool, poison func(error)) (published, flushFailed bool, err error) {
	tmp := filepath.Join(dir, tmpName)
	if err := writeMarkerTemp(filesystem, tmp, data, noSync); err != nil {
		removeMarkerTemp(filesystem, tmp)
		return false, false, err
	}
	if err := filesystem.Rename(tmp, filepath.Join(dir, name)); err != nil {
		removeMarkerTemp(filesystem, tmp)
		return false, false, err
	}
	if noSync {
		return true, false, nil
	}
	flushFailed, err = syncDirAfterUnlink(filesystem, dir, poison)
	return true, flushFailed, err
}

// applyDurableFloors raises every replayed floor the COMPACTED file holds
// higher, and drops the entries the raised floor covers so none is served.
// A higher durable floor means the marker carrying it was lost (a torn
// block): the file was published only after that marker was acknowledged.
//
// Called from recovery, before any reader exists.
func (s *walShard) applyDurableFloors() {
	for key, durable := range s.durableFloors {
		replayed := s.compactedTo[key]
		if durable <= replayed {
			continue
		}
		slog.Warn("waldb: compaction floor marker lost; restoring the floor "+
			"from the durable floor file",
			"shard_id", key.ShardID,
			"replica_id", key.ReplicaID,
			"replayed_floor", replayed,
			"durable_floor", durable)
		s.compactedTo[key] = durable
		if idx, ok := s.indexes[key]; ok {
			idx.Compact(durable)
		}
		for raftIdx := range s.entries[key] {
			if raftIdx <= durable {
				delete(s.entries[key], raftIdx)
			}
		}
	}
}
