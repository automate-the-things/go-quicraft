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
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
)

// wrappingStoreErrorsDB is an application log store that wraps the errors of
// the store it is built on, as a store adding context to its errors does.
type wrappingStoreErrorsDB struct {
	*memdb.MemDB
}

func (d wrappingStoreErrorsDB) GetSnapshot(shardID, replicaID uint64) (logdb.Snapshot, error) {
	ss, err := d.MemDB.GetSnapshot(shardID, replicaID)
	if err != nil {
		return ss, fmt.Errorf("app store: shard %d: %w", shardID, err)
	}
	return ss, nil
}

func (d wrappingStoreErrorsDB) ReadState(shardID, replicaID uint64) (logdb.State, logdb.Membership, error) {
	st, m, err := d.MemDB.ReadState(shardID, replicaID)
	if err != nil {
		return st, m, fmt.Errorf("app store: shard %d: %w", shardID, err)
	}
	return st, m, nil
}

// TestStartShard_WrappedStoreErrors starts a shard on a store that wraps
// ErrNoSnapshot and ErrNoState: a first start is a first start whether or not
// the store wraps its errors.
func TestStartShard_WrappedStoreErrors(t *testing.T) {
	db := wrappingStoreErrorsDB{MemDB: memdb.New()}
	h, err := NewHost(testHostConfig(t), WithLogDB(db), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	defer h.Close()

	if err := h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false,
		testCreateFunc, testShardConfig(1, 1)); err != nil {
		t.Fatalf("StartShard on a store wrapping its errors: %v", err)
	}
	waitForLeader(t, h, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := h.SyncPropose(ctx, 1, []byte("one")); err != nil {
		t.Fatalf("SyncPropose: %v", err)
	}
}

// noSnapshotWithMetadataDB answers GetSnapshot with metadata AND a wrapped
// ErrNoSnapshot, and EntryRange with a gap, counting RemoveEntriesTo calls.
type noSnapshotWithMetadataDB struct {
	*memdb.MemDB
	removes int
}

func (d *noSnapshotWithMetadataDB) GetSnapshot(shardID, _ uint64) (logdb.Snapshot, error) {
	return logdb.Snapshot{Index: 5, Term: 1},
		fmt.Errorf("app store: shard %d: %w", shardID, logdb.ErrNoSnapshot)
}

func (d *noSnapshotWithMetadataDB) EntryRange(_, _ uint64) (uint64, uint64, error) {
	return 0, 0, logdb.ErrLogGapDetected
}

func (d *noSnapshotWithMetadataDB) RemoveEntriesTo(shardID, replicaID, index uint64) error {
	d.removes++
	return d.MemDB.RemoveEntriesTo(shardID, replicaID, index)
}

// TestRecoverLogReader_NoSnapshotIgnoresReturnedMetadata: a store that says
// "no snapshot" has none, whatever metadata it returned with the error. The
// gap repair must not remove entries on the strength of that index; the gap
// fails recovery as a gap with nothing to cover it. The term floor must not
// use the returned term either: no hard state is written and the reader keeps
// term 0.
func TestRecoverLogReader_NoSnapshotIgnoresReturnedMetadata(t *testing.T) {
	db := &noSnapshotWithMetadataDB{MemDB: memdb.New()}
	h, err := NewHost(testHostConfig(t), WithLogDB(db), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	defer h.Close()

	lr := logdb.NewLogReader(1, 1, db)
	_, err = h.recoverLogReader(lr, 1, 1)
	if !errors.Is(err, logdb.ErrLogGapDetected) {
		t.Fatalf("recoverLogReader = %v, want ErrLogGapDetected", err)
	}
	if db.removes != 0 {
		t.Fatalf("recoverLogReader called RemoveEntriesTo %d times on a store with no snapshot, want 0", db.removes)
	}
	if st, _, err := db.ReadState(1, 1); !errors.Is(err, logdb.ErrNoState) {
		t.Fatalf("ReadState after recovery = %+v, %v, want ErrNoState: the returned snapshot term must not be stored", st, err)
	}
	if st, _ := lr.NodeState(); st.Term != 0 {
		t.Fatalf("reader term after recovery = %d, want 0: the returned snapshot term must not be used", st.Term)
	}
}
