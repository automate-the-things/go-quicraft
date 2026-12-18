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

package memdb

import (
	"errors"
	"math"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

func wantMemLogHold(t *testing.T, db *MemDB, want logdb.LogHold, wantHeld bool) {
	t.Helper()
	got, held, err := db.GetLogHold(1, 1)
	if err != nil {
		t.Fatalf("GetLogHold: %v", err)
	}
	if held != wantHeld || got != want {
		t.Fatalf("GetLogHold = %+v held=%v, want %+v held=%v", got, held, want, wantHeld)
	}
}

func TestMemDBLogHoldRoundTrip(t *testing.T) {
	db := New()
	defer db.Close()
	wantMemLogHold(t, db, logdb.LogHold{}, false)
	if err := db.ClearLogHold(1, 1); err != nil {
		t.Fatalf("ClearLogHold without a hold: %v", err)
	}
	if infos, _ := db.ListNodeInfo(); len(infos) != 0 {
		t.Fatalf("ClearLogHold without a hold created a node: %v", infos)
	}

	first := logdb.LogHold{Index: math.MaxUint64, Cause: logdb.LogHoldCauseEmptyDirectory}
	if err := db.SaveLogHold(1, 1, first); err != nil {
		t.Fatalf("SaveLogHold: %v", err)
	}
	wantMemLogHold(t, db, first, true)
	if infos, _ := db.ListNodeInfo(); len(infos) != 1 {
		t.Fatalf("ListNodeInfo with only a hold = %v", infos)
	}
	second := logdb.LogHold{Index: 8, Term: 2, Cause: logdb.LogHoldCauseCommitAboveLog}
	if err := db.SaveLogHold(1, 1, second); err != nil {
		t.Fatalf("SaveLogHold: %v", err)
	}
	wantMemLogHold(t, db, second, true)
	if err := db.RemoveEntriesTo(1, 1, 100); err != nil {
		t.Fatalf("RemoveEntriesTo: %v", err)
	}
	wantMemLogHold(t, db, second, true)
	if err := db.ClearLogHold(1, 1); err != nil {
		t.Fatalf("ClearLogHold: %v", err)
	}
	wantMemLogHold(t, db, logdb.LogHold{}, false)
}

func TestMemDBSaveLogHoldRefusesInvalidHold(t *testing.T) {
	db := New()
	defer db.Close()
	for _, h := range []logdb.LogHold{
		{},
		{Index: 0, Term: 3, Cause: logdb.LogHoldCauseRepair},
		{Index: 5, Cause: 0},
		{Index: 5, Cause: logdb.LogHoldCauseNewReplica + 1},
	} {
		if err := db.SaveLogHold(1, 1, h); !errors.Is(err, logdb.ErrInvalidLogHold) {
			t.Fatalf("SaveLogHold(%+v) = %v, want ErrInvalidLogHold", h, err)
		}
	}
	wantMemLogHold(t, db, logdb.LogHold{}, false)
}

func TestMemDBLogHoldDroppedByRemoveNodeData(t *testing.T) {
	db := New()
	defer db.Close()
	hold := logdb.LogHold{Index: 3, Cause: logdb.LogHoldCauseNewReplica}
	if err := db.SaveLogHold(1, 1, hold); err != nil {
		t.Fatalf("SaveLogHold: %v", err)
	}
	if err := db.RemoveNodeData(1, 1); err != nil {
		t.Fatalf("RemoveNodeData: %v", err)
	}
	wantMemLogHold(t, db, logdb.LogHold{}, false)
	if err := db.SaveLogHold(1, 1, hold); !errors.Is(err, logdb.ErrReplicaRetired) {
		t.Fatalf("SaveLogHold on a retired replica = %v, want ErrReplicaRetired", err)
	}
}
