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
	"bytes"
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/engine"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"
)

// TestImportSnapshot_AfterFailedRetirementWithBootstrapRecord: a RemoveData
// whose retirement fails leaves its intent pending and the replica whole,
// bootstrap record included. The record names the tree the import uses and
// the tree a later RemoveData removes, so the replica is started, stopped
// and restored from an export, serves the imported state, and a later
// RemoveData still retires it, deletes that tree and clears the intent.
func TestImportSnapshot_AfterFailedRetirementWithBootstrapRecord(t *testing.T) {
	const shardID, replicaID = exportImportShardID, uint64(1)
	path, srcHash := exportShardWithEntries(t, 64)

	cfg := testHostConfig(t)
	db := &removeDataLogDB{LogDB: memdb.New()}
	h, err := NewHost(cfg, WithLogDB(db), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	defer func() { _ = h.Close() }()
	startStop := func(what string) {
		t.Helper()
		if err := h.StartShard(exportImportMembers, false, kv.NewMemoryCreateFunc(),
			testShardConfig(shardID, replicaID)); err != nil {
			t.Fatalf("StartShard (%s): %v", what, err)
		}
		waitForLeader(t, h, shardID)
		if err := h.StopReplica(shardID, replicaID); err != nil {
			t.Fatalf("StopReplica (%s): %v", what, err)
		}
	}
	startStop("first")

	db.set(1, false)
	if err := h.RemoveData(shardID, replicaID); !errors.Is(err, errInjectedRetire) {
		t.Fatalf("RemoveData with a failing retirement: err = %v, want %v", err, errInjectedRetire)
	}
	snapDir := engine.ReplicaSnapshotDir(
		shardSnapshotBaseDir(cfg.NodeHostDir, "", shardID), shardID, replicaID)
	if p, pending, err := h.readRemoveDataIntent(shardID, replicaID); err != nil || !pending || p != snapDir {
		t.Fatalf("removal intent = %q, %v (err %v), want %q pending", p, pending, err, snapDir)
	}
	startStop("after the failed removal")

	artifact, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read export file: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := h.ImportSnapshot(ctx, shardID, bytes.NewReader(artifact)); err != nil {
		t.Fatalf("ImportSnapshot with a pending intent and a bootstrap record: %v", err)
	}
	ss, err := h.logdb.GetSnapshot(shardID, replicaID)
	if err != nil {
		t.Fatalf("GetSnapshot after the import: %v", err)
	}
	if dir, ok := replicaSnapshotDirFromRecord(ss.Filepath, shardID, replicaID); !ok || dir != snapDir {
		t.Fatalf("imported snapshot recorded at %q, want it in the intent's tree %s", ss.Filepath, snapDir)
	}

	if err := h.StartShard(exportImportMembers, false, kv.NewMemoryCreateFunc(),
		testShardConfig(shardID, replicaID)); err != nil {
		t.Fatalf("StartShard after the import: %v", err)
	}
	var got uint64
	var hashOK bool
	var hashErr error
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		got, _, hashOK, hashErr = h.StateMachineHash(shardID)
		if hashErr == nil && hashOK && got == srcHash {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("imported replica state hash = %#x (ok %v, err %v), want the source's %#x",
				got, hashOK, hashErr, srcHash)
		case <-ticker.C:
		}
	}
	if err := h.StopReplica(shardID, replicaID); err != nil {
		t.Fatalf("StopReplica after serving the import: %v", err)
	}

	if err := h.RemoveData(shardID, replicaID); err != nil {
		t.Fatalf("RemoveData after the import: %v", err)
	}
	if _, err := os.Stat(snapDir); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("RemoveData left the imported snapshot tree (stat err %v): %s", err, snapDir)
	}
	if removed, err := h.logdb.NodeRemoved(shardID, replicaID); err != nil || !removed {
		t.Errorf("NodeRemoved after RemoveData = %v (err %v), want true", removed, err)
	}
	if _, pending, err := h.readRemoveDataIntent(shardID, replicaID); err != nil || pending {
		t.Errorf("removal intent after RemoveData pending = %v (err %v), want cleared", pending, err)
	}
}

// TestImportSnapshot_PendingIntentWithoutBootstrapRecordRefused: with no
// bootstrap record the import's tree comes from the caller, not from a record
// the retry also reads, so a pending intent still refuses the import, even
// one into the intent's own tree, and the recorded snapshot is unchanged.
func TestImportSnapshot_PendingIntentWithoutBootstrapRecordRefused(t *testing.T) {
	const shardID, replicaID uint64 = 7, 3
	dataDirA := t.TempDir()
	h, dirA := newPendingRemovalHost(t, shardID, replicaID, 900, dataDirA)

	newer := buildSnapshotArtifact(t, 1000, 6, 0, proto.Membership{},
		snapshotEnvelope([]byte("TREE-A-NEWER")))
	importErr := h.ImportSnapshot(context.Background(), shardID, bytes.NewReader(newer),
		WithImportDataDir(dataDirA))
	var rpe *removalPendingError
	if !errors.As(importErr, &rpe) || rpe.Dir != dirA {
		t.Fatalf("ImportSnapshot with a pending intent and no bootstrap record = %T %v, want *removalPendingError naming %s",
			importErr, importErr, dirA)
	}
	if ss, err := h.logdb.GetSnapshot(shardID, replicaID); err != nil || ss.Index != 900 {
		t.Fatalf("recorded snapshot after the refused import = %+v (err %v), want index 900", ss, err)
	}
}
