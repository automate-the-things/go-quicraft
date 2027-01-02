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
	"cmp"
	"encoding/binary"
	"hash/crc32"
	"path/filepath"
)

// The frame the retired-replica registry and the compaction floor file share
// (little-endian): magic[8] | count:u64 | count fixed-size entries |
// crc32c:u32 of every byte before it. Each file keeps its own entry codec and
// its own malformed error.
const (
	nodeFileHeaderSize  = 8 + 8
	nodeFileTrailerSize = 4
)

// compareNodeKey orders node keys by shard, then replica.
func compareNodeKey(a, b nodeKey) int {
	if c := cmp.Compare(a.ShardID, b.ShardID); c != 0 {
		return c
	}
	return cmp.Compare(a.ReplicaID, b.ReplicaID)
}

// newNodeFile starts a file image of count entries of entrySize bytes. The
// caller appends the entries and ends the image with sealNodeFile.
func newNodeFile(magic string, count, entrySize int) []byte {
	buf := make([]byte, 0, nodeFileHeaderSize+count*entrySize+nodeFileTrailerSize)
	buf = append(buf, magic...)
	return binary.LittleEndian.AppendUint64(buf, uint64(count))
}

// sealNodeFile appends the checksum to a file image.
func sealNodeFile(buf []byte) []byte {
	return binary.LittleEndian.AppendUint32(buf, crc32.Checksum(buf, crc32Table))
}

// nodeFileEntries returns the entry bytes of a file image, a multiple of
// entrySize, or false when the magic, the length or the checksum is wrong.
func nodeFileEntries(buf []byte, magic string, entrySize int) ([]byte, bool) {
	if len(buf) < nodeFileHeaderSize+nodeFileTrailerSize || string(buf[:8]) != magic {
		return nil, false
	}
	end := len(buf) - nodeFileTrailerSize
	entries := buf[nodeFileHeaderSize:end]
	if len(entries)%entrySize != 0 || uint64(len(entries)/entrySize) != binary.LittleEndian.Uint64(buf[8:16]) {
		return nil, false
	}
	if crc32.Checksum(buf[:end], crc32Table) != binary.LittleEndian.Uint32(buf[end:]) {
		return nil, false
	}
	return entries, true
}

// publishFile makes data the durable content of name in dir: it is written to
// tmpName and fsynced, renamed onto name, and the directory is fsynced last.
// A failure up to the rename unlinks the temporary file. published reports
// whether the rename happened, so it is true with an error when only the
// directory fsync failed. noSync skips the fsyncs, not the rename.
//
// The failed directory flush of a live store is fail-stop. poison, when not
// nil, is called with the error of that flush before the directory is closed
// (syncDirAfterUnlink), and flushFailed is then true. Every other failure is
// only returned. A caller that runs before there is a store to stop passes nil.
func publishFile(filesystem FS, dir, name, tmpName string, data []byte, noSync bool, poison func(error)) (published, flushFailed bool, err error) {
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
	// The rename is durable only once the directory it published into is.
	flushFailed, err = syncDirAfterUnlink(filesystem, dir, poison)
	return true, flushFailed, err
}
