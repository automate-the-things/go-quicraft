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

package logdb

import (
	"bytes"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// TestLogReaderTermDoesNotOverwriteGetRangeResult verifies that a GetRange
// result, which its caller keeps past the lock, survives the single-entry
// reads Term and Compact make for their own use.
func TestLogReaderTermDoesNotOverwriteGetRangeResult(t *testing.T) {
	db := newMemLogDB()
	const shardID, replicaID uint64 = 1, 1
	lr := NewLogReader(shardID, replicaID, db)
	db.addEntries(shardID, replicaID, makeEntries(1, 10, 3))
	// SetRange caches no terms, so Term and Compact must read the LogDB.
	mustSetRange(t, lr, 1, 10)

	got, err := lr.GetRange(1, 5, 0)
	if err != nil {
		t.Fatalf("GetRange(1, 5) error: %v", err)
	}
	if len(got) != 4 {
		t.Fatalf("GetRange(1, 5) returned %d entries, want 4", len(got))
	}
	want := make([]proto.Entry, len(got))
	for i := range got {
		want[i] = got[i]
		want[i].Cmd = bytes.Clone(got[i].Cmd)
	}

	term, err := lr.Term(8)
	if err != nil || term != 3 {
		t.Fatalf("Term(8) = %d, %v, want 3, nil", term, err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Term(8) changed the GetRange result: got %+v, want %+v", got, want)
	}

	if err := lr.Compact(7); err != nil {
		t.Fatalf("Compact(7) error: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Compact(7) changed the GetRange result: got %+v, want %+v", got, want)
	}
}

// TestLogReaderGetRangeCapsEntryCount verifies that one GetRange call returns
// at most the entry limit, counted from the low index of the request.
func TestLogReaderGetRangeCapsEntryCount(t *testing.T) {
	db := newMemLogDB()
	const shardID, replicaID, stored uint64 = 1, 1, 40000
	const limit = maxEntrySliceSize / entrySize
	lr := NewLogReader(shardID, replicaID, db)
	db.addEntries(shardID, replicaID, makeEntries(1, stored, 1))
	mustSetRange(t, lr, 1, stored)

	for _, low := range []uint64{1, 5001} {
		if stored+1-low <= limit {
			t.Fatalf("fixture: a read from %d does not pass the limit of %d entries", low, limit)
		}
		got, err := lr.GetRange(low, stored+1, 0)
		if err != nil {
			t.Fatalf("GetRange(%d, %d) error: %v", low, stored+1, err)
		}
		if uint64(len(got)) != limit {
			t.Fatalf("GetRange(%d, %d) returned %d entries, want %d", low, stored+1, len(got), limit)
		}
		if got[0].Index != low {
			t.Fatalf("GetRange(%d, %d) starts at index %d", low, stored+1, got[0].Index)
		}
		if last := got[len(got)-1].Index; last != low+limit-1 {
			t.Fatalf("GetRange(%d, %d) ends at index %d, want %d", low, stored+1, last, low+limit-1)
		}
	}
}
