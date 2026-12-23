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

package quicraft

import (
	"errors"
	"math"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
)

// TestRecoverLogReader_LogHoldAloneIsRestart: a replica whose log, hard state
// and snapshot are gone but whose log hold survived is restarting, not
// starting for the first time, so StartShard never writes the bootstrap entry
// again over the log it lost.
func TestRecoverLogReader_LogHoldAloneIsRestart(t *testing.T) {
	db := memdb.New()
	hold := logdb.LogHold{Index: math.MaxUint64, Cause: logdb.LogHoldCauseEmptyDirectory}
	if err := db.SaveLogHold(1, 1, hold); err != nil {
		t.Fatalf("SaveLogHold: %v", err)
	}
	h, err := NewHost(testHostConfig(t), WithLogDB(db), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	defer h.Close()

	lr := logdb.NewLogReader(1, 1, db)
	persisted, err := h.recoverLogReader(lr, 1, 1)
	if err != nil {
		t.Fatalf("recoverLogReader: %v", err)
	}
	if !persisted {
		t.Fatal("recoverLogReader read a replica with only a log hold as a first start")
	}
}

// TestRecoverLogReader_ClearedLogHoldIsFirstStart: an ended hold leaves
// nothing behind, so a replica with nothing else stored still starts fresh.
func TestRecoverLogReader_ClearedLogHoldIsFirstStart(t *testing.T) {
	db := memdb.New()
	if err := db.SaveLogHold(1, 1, logdb.LogHold{Index: 4, Cause: logdb.LogHoldCauseRepair}); err != nil {
		t.Fatalf("SaveLogHold: %v", err)
	}
	if err := db.ClearLogHold(1, 1); err != nil {
		t.Fatalf("ClearLogHold: %v", err)
	}
	h, err := NewHost(testHostConfig(t), WithLogDB(db), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	defer h.Close()

	persisted, err := h.recoverLogReader(logdb.NewLogReader(1, 1, db), 1, 1)
	if err != nil {
		t.Fatalf("recoverLogReader: %v", err)
	}
	if persisted {
		t.Fatal("recoverLogReader read an ended hold as a restart")
	}
}

// noLogHoldDB is a LogDB that is no logdb.LogHoldStore: embedding the LogDB
// interface hides the MemDB's hold methods.
type noLogHoldDB struct {
	logdb.LogDB
}

// TestRecoverLogReader_NoLogHoldStoreIsFirstStart: a LogDB without the
// optional hold store holds no hold, so a replica with nothing stored starts
// fresh and recovery does not fail on the missing interface.
func TestRecoverLogReader_NoLogHoldStoreIsFirstStart(t *testing.T) {
	db := noLogHoldDB{LogDB: memdb.New()}
	if _, ok := logdb.LogDB(db).(logdb.LogHoldStore); ok {
		t.Fatal("noLogHoldDB is a logdb.LogHoldStore; the test would not drive the fallback")
	}
	h, err := NewHost(testHostConfig(t), WithLogDB(db), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	defer h.Close()

	persisted, err := h.recoverLogReader(logdb.NewLogReader(1, 1, db), 1, 1)
	if err != nil {
		t.Fatalf("recoverLogReader: %v", err)
	}
	if persisted {
		t.Fatal("recoverLogReader read an empty LogDB without a hold store as a restart")
	}
}

// failingLogHoldDB fails GetLogHold, to show recoverLogReader reports the
// failure instead of reading it as "not held".
type failingLogHoldDB struct {
	*memdb.MemDB
}

var errLogHoldInjected = errors.New("injected GetLogHold failure")

func (failingLogHoldDB) GetLogHold(_, _ uint64) (logdb.LogHold, bool, error) {
	return logdb.LogHold{}, false, errLogHoldInjected
}

func TestRecoverLogReader_LogHoldReadErrorFails(t *testing.T) {
	db := failingLogHoldDB{MemDB: memdb.New()}
	h, err := NewHost(testHostConfig(t), WithLogDB(db), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	defer h.Close()

	if _, err := h.recoverLogReader(logdb.NewLogReader(1, 1, db), 1, 1); !errors.Is(err, errLogHoldInjected) {
		t.Fatalf("recoverLogReader = %v, want the GetLogHold error", err)
	}
}
