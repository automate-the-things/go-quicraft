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
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// TestParseSegmentFilename_Uint64Edge pins the overflow check at its edge: the
// largest ID parses, and the next number is refused instead of wrapping to
// segment 0.
func TestParseSegmentFilename_Uint64Edge(t *testing.T) {
	for _, tc := range []struct {
		name   string
		wantID uint64
		wantOK bool
	}{
		{"18446744073709551615.log", math.MaxUint64, true},
		{"18446744073709551616.log", 0, false},
	} {
		if id, ok := parseSegmentFilename(tc.name); id != tc.wantID || ok != tc.wantOK {
			t.Errorf("parseSegmentFilename(%q) = %d, %v; want %d, %v", tc.name, id, ok, tc.wantID, tc.wantOK)
		}
	}
}

// TestIterateEntriesRejectsIndexWithoutEntry pins that an index that names an
// entry the store does not hold fails the read, instead of serving a shorter
// range or an empty entry in its place.
func TestIterateEntriesRejectsIndexWithoutEntry(t *testing.T) {
	db := openTestDB(t)
	if err := db.SaveEntries(1, 1, makeEntries(1, 3, 1)); err != nil {
		t.Fatalf("SaveEntries: %v", err)
	}
	shard := db.getShard(1)
	shard.dataMu.Lock()
	delete(shard.entries[nodeKey{ShardID: 1, ReplicaID: 1}], 2)
	shard.dataMu.Unlock()

	got, _, err := db.IterateEntries(nil, 0, 1, 1, 1, 4, 0)
	if !errors.Is(err, logdb.ErrLogGapDetected) {
		t.Fatalf("IterateEntries = %d entries, %v; want ErrLogGapDetected", len(got), err)
	}
}

// segmentChunk is one chunk of a segment file a test writes by hand.
type segmentChunk struct {
	recType byte
	data    string
}

// TestReadAll_UnfinishedRecordIsDropped pins that a record whose Last chunk is
// missing is not returned and does not leak into the records after it.
func TestReadAll_UnfinishedRecordIsDropped(t *testing.T) {
	const blockSize = 256
	for _, tc := range []struct {
		name   string
		chunks []segmentChunk
		want   []string
	}{
		{"first then full", []segmentChunk{
			{RecordFirst, "lost-"}, {RecordFull, "whole"},
		}, []string{"whole"}},
		// The Full record ends the unfinished one: a Last after it has no
		// record to complete.
		{"first then full then last", []segmentChunk{
			{RecordFirst, "lost-"}, {RecordFull, "whole"}, {RecordLast, "end"},
		}, []string{"whole"}},
		{"first first last", []segmentChunk{
			{RecordFirst, "lost-"}, {RecordFirst, "begin-"}, {RecordLast, "end"},
		}, []string{"begin-end"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			block := make([]byte, blockSize)
			pos := 0
			for _, c := range tc.chunks {
				n, err := encodeRecord(block[pos:], c.recType, 1, 0, []byte(c.data))
				if err != nil {
					t.Fatalf("encodeRecord(%q): %v", c.data, err)
				}
				pos += n
			}
			if err := os.WriteFile(filepath.Join(dir, segmentFilename(1)), block, 0o600); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
			seg := openSegmentForTest(t, dir, 1, blockSize)
			defer func() { _ = seg.Close() }()
			records, _, err := seg.ReadAll()
			if err != nil {
				t.Fatalf("ReadAll: %v", err)
			}
			if seg.stoppedAtCorruption {
				t.Fatal("ReadAll reports corruption in a file whose chunks all decode")
			}
			got := make([]string, 0, len(records))
			for _, r := range records {
				got = append(got, string(r))
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("ReadAll = %q, want %q", got, tc.want)
			}
		})
	}
}
