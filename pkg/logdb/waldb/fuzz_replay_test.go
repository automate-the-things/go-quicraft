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

//go:build quicraft_fuzz

package waldb

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"testing"
	"unsafe"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/golden"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// The targets in this file feed arbitrary bytes to the production decoders of
// the files and records the WAL reads at open: the replayed record payloads,
// the COMPACTED and RETIRED side files, the WAL format marker and the
// membership maps inside a snapshot record. Every target but
// FuzzReplayMapBounds is seeded from committed golden fixtures of the current
// format and the same bytes cut one short. The other seeds are:
//   - FuzzReplayRecord: each golden record with one trailing byte, a relocation
//     record with an unknown flag bit, an empty record, a record of an unknown
//     type, and an entry batch of many node keys.
//   - FuzzParseCompactionFloors and FuzzParseRetiredRegistry: the fixture with
//     a changed checksum, and an empty file.
//   - FuzzReadWALFormat: the fixture with one trailing byte, with a block size
//     that is not a power of two, with one no larger than the record header and
//     with the next version, and an all-zero marker.
//   - FuzzReplayMapBounds, which has no golden fixture: a hand-built address
//     map and removed map, each also cut one short and with one trailing byte,
//     an oversize entry count, and an oversize address length.

// Allocation bound for a decode of n input bytes: replayAllocFactor bytes per
// input byte plus replayAllocSlack. The factor covers the decoded structures a
// record expands into (a map slot, an index entry and a logdb.Entry per entry
// header, a map entry per membership address); the slack covers the shard's
// first map buckets, error values and the discarded log records.
const (
	replayAllocFactor = 32
	replayAllocSlack  = 64 << 10
)

// replayKeyAlloc is what the first entry of a node key costs on top of the
// per-byte factor: an index with room for 64 entries, the key's entry map
// with its first group of slots, and its byte counter in the shard's
// counter map. An entry batch the WAL writes carries one key, but replay
// does not check that, so a batch of distinct keys pays this once per entry.
const replayKeyAlloc = int(unsafe.Sizeof(index{})) + 64*int(unsafe.Sizeof(indexEntry{})) +
	8*(8+int(unsafe.Sizeof(logdb.Entry{}))) + 1<<10

// entryBatchKeys counts the distinct node keys in the entry headers of rec,
// an entry batch record, up to the first header it cannot read.
func entryBatchKeys(rec []byte) int {
	if len(rec) < 1 || rec[0] != payloadTypeEntries {
		return 0
	}
	keys := map[nodeKey]bool{}
	for data := rec[1:]; len(data) >= entryRecordHeaderSize; {
		keys[nodeKey{ShardID: binary.LittleEndian.Uint64(data[0:]), ReplicaID: binary.LittleEndian.Uint64(data[8:])}] = true
		size := uint64(entryRecordHeaderSize) + uint64(binary.LittleEndian.Uint32(data[80:]))
		if size > uint64(len(data)) {
			break
		}
		data = data[size:]
	}
	return len(keys)
}

// distinctKeyBatch is an entry batch of n entries with no command, each for
// another node key.
func distinctKeyBatch(n int) []byte {
	rec := make([]byte, 1+n*entryRecordHeaderSize)
	rec[0] = payloadTypeEntries
	for i := range n {
		h := rec[1+i*entryRecordHeaderSize:]
		binary.LittleEndian.PutUint64(h[0:], uint64(i+1)) // ShardID
		binary.LittleEndian.PutUint64(h[8:], 1)           // ReplicaID
		binary.LittleEndian.PutUint64(h[16:], 1)          // Index
		binary.LittleEndian.PutUint64(h[24:], 1)          // Term
	}
	return rec
}

// silenceDefaultLogger points the default logger at a discarding handler for
// the rest of the fuzz run and restores the previous one when it ends. The
// replay functions log every refusal, which would otherwise flood the output.
func silenceDefaultLogger(f *testing.F) {
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.DiscardHandler))
	f.Cleanup(func() { slog.SetDefault(prev) })
}

// allocatedBy returns the bytes allocated while fn runs.
func allocatedBy(fn func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// addSeedVariants adds the fixture, the fixture cut one byte short, and the
// fixture with one extra byte.
func addSeedVariants(f *testing.F, fixture []byte) {
	f.Add(fixture)
	if len(fixture) > 0 {
		f.Add(append([]byte(nil), fixture[:len(fixture)-1]...))
	}
	f.Add(append(append([]byte(nil), fixture...), 0))
}

// replayErrors are the typed errors replayRecord may refuse a payload with.
var replayErrors = []error{
	ErrTruncatedEntryRecord,
	ErrCmdTooLarge,
	ErrTruncatedStateRecord,
	ErrTruncatedSnapshotRecord,
	ErrUnsupportedSnapshotCompression,
	ErrUnsupportedMembershipVersion,
	ErrTruncatedBootstrapRecord,
	ErrTruncatedCompactionRecord,
	ErrTruncatedRelocateRecord,
	errMalformedLogHoldRecord,
	ErrUnknownPayloadType,
}

// FuzzReplayRecord feeds arbitrary bytes to replayRecord on an empty shard.
// A refusal must be one of the package's typed errors; an accepted state or
// log-hold record must have exactly its fixed length and be stored with every
// field it carries; and the decode must allocate no more than a fixed
// multiple of the input length.
func FuzzReplayRecord(f *testing.F) {
	silenceDefaultLogger(f)
	for _, name := range []string{
		"record-entries.bin", "record-state.bin", "record-snapshot.bin",
		"record-bootstrap.bin", "record-compact.bin", "record-log-hold.bin",
		"record-relocate.bin",
	} {
		addSeedVariants(f, golden.Load(f, name))
	}
	unknownFlag := slices.Clone(golden.Load(f, "record-relocate.bin"))
	unknownFlag[1+24] |= relocateFlagBootstrap << 1 // the flags byte follows the type and three uint64s
	f.Add(unknownFlag)
	f.Add([]byte{})
	f.Add([]byte{0xFF})
	f.Add(distinctKeyBatch(256))

	f.Fuzz(func(t *testing.T, rec []byte) {
		s := newReplayShard()
		bound := uint64(replayAllocFactor*len(rec) + replayAllocSlack + replayKeyAlloc*entryBatchKeys(rec))
		var (
			skipped int
			err     error
		)
		delta := allocatedBy(func() { skipped, _, err = s.replayRecord(rec, 1) })
		if delta > bound {
			t.Fatalf("replayRecord allocated %d bytes from a %d byte record, bound %d", delta, len(rec), bound)
		}
		if err != nil {
			if !slices.ContainsFunc(replayErrors, func(e error) bool { return errors.Is(err, e) }) {
				t.Fatalf("replayRecord refused with an untyped error: %v", err)
			}
			return
		}
		if len(rec) == 0 {
			if skipped != 1 {
				t.Fatalf("empty record: skipped = %d, want 1", skipped)
			}
			return
		}
		if skipped != 0 {
			t.Fatalf("accepted record skipped %d", skipped)
		}
		data := rec[1:]
		switch rec[0] {
		case payloadTypeState:
			if len(data) != stateRecordSize {
				t.Fatalf("accepted a state record of %d bytes, want exactly %d", len(data), stateRecordSize)
			}
			key := nodeKey{ShardID: binary.LittleEndian.Uint64(data[0:]), ReplicaID: binary.LittleEndian.Uint64(data[8:])}
			want := logdb.State{
				Term:       binary.LittleEndian.Uint64(data[16:]),
				Vote:       binary.LittleEndian.Uint64(data[24:]),
				Commit:     binary.LittleEndian.Uint64(data[32:]),
				VoteWindow: binary.LittleEndian.Uint64(data[40:]),
			}
			if got, ok := s.states[key]; !ok || got != want {
				t.Fatalf("stored state = %+v (present %v), want %+v", got, ok, want)
			}
		case payloadTypeLogHold:
			if len(data) != logHoldRecordSize {
				t.Fatalf("accepted a log hold record of %d bytes, want exactly %d", len(data), logHoldRecordSize)
			}
			key := nodeKey{ShardID: binary.LittleEndian.Uint64(data[0:]), ReplicaID: binary.LittleEndian.Uint64(data[8:])}
			want := logdb.LogHold{
				Index: binary.LittleEndian.Uint64(data[16:]),
				Term:  binary.LittleEndian.Uint64(data[24:]),
				Cause: binary.LittleEndian.Uint64(data[32:]),
			}
			got, ok := s.holds[key]
			if want == (logdb.LogHold{}) {
				if ok {
					t.Fatalf("an ended hold left %+v stored", got)
				}
			} else if !ok || got != want {
				t.Fatalf("stored hold = %+v (present %v), want %+v", got, ok, want)
			}
		}
	})
}

// addChecksumVariants adds the fixture, the fixture cut one byte short, and
// the fixture with its trailing checksum's last byte flipped.
func addChecksumVariants(f *testing.F, fixture []byte) {
	f.Add(fixture)
	f.Add(append([]byte(nil), fixture[:len(fixture)-1]...))
	bad := append([]byte(nil), fixture...)
	bad[len(bad)-1] ^= 0xFF
	f.Add(bad)
}

// checksumCovers reports whether buf's last four bytes are the CRC of the
// bytes before them.
func checksumCovers(buf []byte) bool {
	end := len(buf) - 4
	return end >= 0 && crc32.Checksum(buf[:end], crc32Table) == binary.LittleEndian.Uint32(buf[end:])
}

// FuzzParseCompactionFloors feeds arbitrary bytes to parseCompactionFloors. A
// refusal is ErrCompactionFloorsMalformed with a nil map. An accepted image
// carries a checksum over its contents, holds no more floors than it has room
// for, and, encoded again, parses to the same floors (a repeated key can make
// the bytes differ, so the values are compared).
func FuzzParseCompactionFloors(f *testing.F) {
	silenceDefaultLogger(f)
	addChecksumVariants(f, golden.Load(f, "floors.bin"))
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, buf []byte) {
		got, err := parseCompactionFloors(buf)
		if err != nil {
			if !errors.Is(err, ErrCompactionFloorsMalformed) || got != nil {
				t.Fatalf("refusal = (%v, %v), want (nil, ErrCompactionFloorsMalformed)", got, err)
			}
			return
		}
		if !checksumCovers(buf) {
			t.Fatalf("accepted an image whose checksum does not cover it: %x", buf)
		}
		if room := (len(buf) - floorsHeaderSize - floorsTrailerSize) / floorsEntrySize; len(got) > room {
			t.Fatalf("parsed %d floors from room for %d", len(got), room)
		}
		again, err := parseCompactionFloors(marshalCompactionFloors(got))
		if err != nil {
			t.Fatalf("re-encoded floors refused: %v", err)
		}
		if !reflect.DeepEqual(again, got) {
			t.Fatalf("re-encoded floors = %+v, want %+v", again, got)
		}
	})
}

// sortedKeys returns a sorted copy of keys.
func sortedKeys(keys []nodeKey) []nodeKey {
	out := slices.Clone(keys)
	slices.SortFunc(out, func(a, b nodeKey) int {
		if a.ShardID != b.ShardID {
			if a.ShardID < b.ShardID {
				return -1
			}
			return 1
		}
		switch {
		case a.ReplicaID < b.ReplicaID:
			return -1
		case a.ReplicaID > b.ReplicaID:
			return 1
		}
		return 0
	})
	return out
}

// FuzzParseRetiredRegistry feeds arbitrary bytes to parseRetiredRegistry. A
// refusal is ErrRetiredRegistryMalformed with a nil list. An accepted image
// carries a checksum over its contents, holds exactly as many keys as its
// body has entries, and, encoded again, parses to the same keys in sorted
// order.
func FuzzParseRetiredRegistry(f *testing.F) {
	silenceDefaultLogger(f)
	addChecksumVariants(f, golden.Load(f, "retired.bin"))
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, buf []byte) {
		got, err := parseRetiredRegistry(buf)
		if err != nil {
			if !errors.Is(err, ErrRetiredRegistryMalformed) || got != nil {
				t.Fatalf("refusal = (%v, %v), want (nil, ErrRetiredRegistryMalformed)", got, err)
			}
			return
		}
		if !checksumCovers(buf) {
			t.Fatalf("accepted an image whose checksum does not cover it: %x", buf)
		}
		if n := (len(buf) - retiredHeaderSize - retiredTrailerSize) / retiredEntrySize; len(got) != n {
			t.Fatalf("parsed %d keys from a body of %d entries", len(got), n)
		}
		want := sortedKeys(got)
		again, err := parseRetiredRegistry(marshalRetiredRegistry(slices.Clone(got)))
		if err != nil {
			t.Fatalf("re-encoded registry refused: %v", err)
		}
		if !slices.Equal(again, want) {
			t.Fatalf("re-encoded registry = %+v, want %+v", again, want)
		}
	})
}

// FuzzReadWALFormat writes arbitrary bytes to the WAL format marker and reads
// it with readWALFormat. An accepted block size is a power of two above the
// record header size; an absent marker is all zero bytes; a refusal is
// ErrWALFormatMalformed or a *WALFormatVersionError.
func FuzzReadWALFormat(f *testing.F) {
	silenceDefaultLogger(f)
	fixture := golden.Load(f, "walformat.bin")
	f.Add(fixture)
	f.Add(append([]byte(nil), fixture[:len(fixture)-1]...))
	f.Add(append(append([]byte(nil), fixture...), 0xFF))
	notPow2 := append([]byte(nil), fixture...)
	binary.LittleEndian.PutUint32(notPow2[12:16], 1000)
	f.Add(notPow2)
	tooSmall := append([]byte(nil), fixture...)
	binary.LittleEndian.PutUint32(tooSmall[12:16], recordHeaderSize)
	f.Add(tooSmall)
	otherVersion := append([]byte(nil), fixture...)
	binary.LittleEndian.PutUint32(otherVersion[8:12], walFormatVersion+1)
	f.Add(otherVersion)
	f.Add(make([]byte, walFormatSize))
	dir := f.TempDir()
	path := filepath.Join(dir, walFormatFilename)

	f.Fuzz(func(t *testing.T, raw []byte) {
		// The outcome the marker's bytes call for: only the first
		// walFormatSize bytes are read, all zeroes is no marker, a short
		// read or another magic is damage, a version this build does not
		// read is a version refusal, and the recorded block size must be a
		// power of two above the record header.
		head := raw[:min(len(raw), walFormatSize)]
		var (
			wantAbsent    = isAllZero(head)
			wantMalformed bool
			wantVersion   bool
			wantRecorded  uint32
			wantSize      int
		)
		switch {
		case wantAbsent:
		case len(head) != walFormatSize || string(head[:8]) != walFormatMagic:
			wantMalformed = true
		default:
			wantRecorded = binary.LittleEndian.Uint32(head[8:12])
			if wantRecorded != walFormatVersion && wantRecorded != previousWALFormatVersion {
				wantVersion = true
				break
			}
			wantSize = int(binary.LittleEndian.Uint32(head[12:16]))
			if wantSize <= recordHeaderSize || wantSize&(wantSize-1) != 0 {
				wantMalformed, wantSize = true, 0
			}
		}

		if err := os.WriteFile(path, raw, 0o600); err != nil {
			t.Fatalf("write marker: %v", err)
		}
		blockSize, present, err := readWALFormat(defaultFS(), dir)
		if blockSize != wantSize {
			t.Fatalf("marker %x: block size %d, want %d (err %v)", raw, blockSize, wantSize, err)
		}
		if present == wantAbsent {
			t.Fatalf("marker %x: present = %v, want %v (err %v)", raw, present, !wantAbsent, err)
		}
		var verr *WALFormatVersionError
		switch {
		case wantMalformed:
			if !errors.Is(err, ErrWALFormatMalformed) || errors.As(err, &verr) {
				t.Fatalf("marker %x: err = %v, want ErrWALFormatMalformed", raw, err)
			}
		case wantVersion:
			if !errors.As(err, &verr) || errors.Is(err, ErrWALFormatMalformed) || verr.Recorded != wantRecorded {
				t.Fatalf("marker %x: err = %v, want *WALFormatVersionError recording %d", raw, err, wantRecorded)
			}
		default:
			if err != nil {
				t.Fatalf("marker %x: refused with %v, want accepted", raw, err)
			}
		}
	})
}

// FuzzReplayMapBounds feeds arbitrary bytes to
// unmarshalAddrMap and unmarshalRemovedMap. The end position is -1 with a nil
// map, or within the input; a map holds no more entries than the bytes it
// consumed have room for; and the decode allocates no more than a fixed
// multiple of the input length.
func FuzzReplayMapBounds(f *testing.F) {
	silenceDefaultLogger(f)
	addr := make([]byte, 4+12+5)
	binary.LittleEndian.PutUint32(addr[0:], 1)
	binary.LittleEndian.PutUint64(addr[4:], 42)
	binary.LittleEndian.PutUint32(addr[12:], 5)
	copy(addr[16:], "hello")
	addSeedVariants(f, addr)
	removed := make([]byte, 4+8)
	binary.LittleEndian.PutUint32(removed[0:], 1)
	binary.LittleEndian.PutUint64(removed[4:], 99)
	addSeedVariants(f, removed)
	huge := make([]byte, 4)
	binary.LittleEndian.PutUint32(huge, 0xFFFFFFFF)
	f.Add(huge)
	longAddr := append([]byte(nil), addr...)
	binary.LittleEndian.PutUint32(longAddr[12:], 0xFFFFFFFF)
	f.Add(longAddr)

	f.Fuzz(func(t *testing.T, data []byte) {
		bound := uint64(replayAllocFactor*len(data) + replayAllocSlack)
		check := func(name string, n, end, entryMin int) {
			if end == -1 {
				return
			}
			if end < 4 || end > len(data) {
				t.Fatalf("%s: end %d outside [4, %d]", name, end, len(data))
			}
			if room := (end - 4) / entryMin; n > room {
				t.Fatalf("%s: %d entries from %d bytes, room for %d", name, n, end-4, room)
			}
		}

		var (
			am  map[uint64]string
			end int
		)
		if delta := allocatedBy(func() { am, end = unmarshalAddrMap(data, 0) }); delta > bound {
			t.Fatalf("unmarshalAddrMap allocated %d bytes from %d, bound %d", delta, len(data), bound)
		}
		if end == -1 && am != nil {
			t.Fatalf("unmarshalAddrMap refused with a non-nil map")
		}
		check("unmarshalAddrMap", len(am), end, 12)

		var rm map[uint64]bool
		if delta := allocatedBy(func() { rm, end = unmarshalRemovedMap(data, 0) }); delta > bound {
			t.Fatalf("unmarshalRemovedMap allocated %d bytes from %d, bound %d", delta, len(data), bound)
		}
		if end == -1 && rm != nil {
			t.Fatalf("unmarshalRemovedMap refused with a non-nil map")
		}
		check("unmarshalRemovedMap", len(rm), end, 8)
	})
}
