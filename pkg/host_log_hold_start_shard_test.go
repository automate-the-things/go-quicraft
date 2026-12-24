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
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
)

// newLogHoldStartHost returns a host on db with no transport.
func newLogHoldStartHost(t *testing.T, db logdb.LogDB) *Host {
	t.Helper()
	h, err := NewHost(testHostConfig(t), WithLogDB(db), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	t.Cleanup(func() { _ = h.Close() })
	return h
}

// startLogHoldReplica starts shard 1 replica 1 as one of three founding
// members. The other two do not exist, so the replica cannot elect itself and
// writes no entry of its own.
func startLogHoldReplica(h *Host) error {
	members := map[uint64]string{1: "127.0.0.1:5000", 2: "127.0.0.1:5001", 3: "127.0.0.1:5002"}
	return h.StartShard(members, false, testCreateFunc, testShardConfig(1, 1))
}

// TestStartShard_LogHoldIsNotAFirstStart: a replica of which only the log
// hold is left lost its log, so StartShard must not write the founding entry
// again. The control shows that the same start without a hold writes it.
func TestStartShard_LogHoldIsNotAFirstStart(t *testing.T) {
	t.Run("hold", func(t *testing.T) {
		db := memdb.New()
		hold := logdb.LogHold{Index: math.MaxUint64, Cause: logdb.LogHoldCauseEmptyDirectory}
		if err := db.SaveLogHold(1, 1, hold); err != nil {
			t.Fatalf("SaveLogHold: %v", err)
		}
		h := newLogHoldStartHost(t, db)
		if err := startLogHoldReplica(h); err != nil {
			t.Fatalf("StartShard: %v", err)
		}
		entries, _, err := db.IterateEntries(nil, 0, 1, 1, 1, math.MaxUint64, 0)
		if len(entries) != 0 {
			t.Fatalf("StartShard wrote %d entries from index %d for a replica with a log hold, want none",
				len(entries), entries[0].Index)
		}
		if !errors.Is(err, logdb.ErrUnavailable) {
			t.Fatalf("IterateEntries from index 1: err = %v, want %v", err, logdb.ErrUnavailable)
		}
		got, held, err := db.GetLogHold(1, 1)
		if err != nil || !held || got != hold {
			t.Fatalf("GetLogHold after the start = %+v, %v, %v, want %+v still recorded", got, held, err, hold)
		}
	})
	t.Run("control without a hold", func(t *testing.T) {
		db := memdb.New()
		h := newLogHoldStartHost(t, db)
		if err := startLogHoldReplica(h); err != nil {
			t.Fatalf("StartShard: %v", err)
		}
		entries, _, err := db.IterateEntries(nil, 0, 1, 1, 1, math.MaxUint64, 0)
		if err != nil {
			t.Fatalf("IterateEntries from index 1: %v", err)
		}
		if len(entries) != 1 || entries[0].Index != 1 {
			t.Fatalf("a first start stored %d entries, want the founding entry at index 1 alone", len(entries))
		}
	})
}

var errStartShardLogHoldRead = errors.New("injected GetLogHold failure during StartShard")

// failOnceLogHoldDB fails the first GetLogHold and passes the later ones on.
type failOnceLogHoldDB struct {
	*memdb.MemDB
	failed atomic.Bool
}

func (d *failOnceLogHoldDB) GetLogHold(shardID, replicaID uint64) (logdb.LogHold, bool, error) {
	if d.failed.CompareAndSwap(false, true) {
		return logdb.LogHold{}, false, errStartShardLogHoldRead
	}
	return d.MemDB.GetLogHold(shardID, replicaID)
}

// TestStartShard_LogHoldReadFailureStopsTheStart: a hold that cannot be read
// may exist, so the start fails before the replica runs or writes anything,
// and the identical call succeeds once the hold can be read.
func TestStartShard_LogHoldReadFailureStopsTheStart(t *testing.T) {
	db := &failOnceLogHoldDB{MemDB: memdb.New()}
	h := newLogHoldStartHost(t, db)

	err := startLogHoldReplica(h)
	var initErr *HostInitError
	if !errors.As(err, &initErr) || initErr.Field != "log_recovery" || !errors.Is(err, errStartShardLogHoldRead) {
		t.Fatalf("StartShard with a failing GetLogHold: err = %v, want a *HostInitError for log_recovery wrapping %v",
			err, errStartShardLogHoldRead)
	}
	if _, loaded := h.nodes.Load(uint64(1)); loaded {
		t.Fatal("the failed StartShard left the shard in the host's node map")
	}
	if first, n, err := db.EntryRange(1, 1); err != nil || n != 0 {
		t.Fatalf("EntryRange after the failed StartShard = %d, %d, %v, want no entry", first, n, err)
	}

	if err := startLogHoldReplica(h); err != nil {
		t.Fatalf("StartShard once the hold can be read: %v", err)
	}
}
