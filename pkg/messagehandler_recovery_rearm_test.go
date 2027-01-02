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
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/engine"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/registry"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// rearmSnapshotter recovers whatever the snapshot holds and counts the
// recoveries; it never saves.
type rearmSnapshotter struct {
	recoveries atomic.Int64
	applied    atomic.Uint64
}

func (s *rearmSnapshotter) SaveSnapshot(context.Context, io.Writer, <-chan struct{}) error {
	return errors.New("rearmSnapshotter does not save")
}

func (s *rearmSnapshotter) RecoverFromSnapshot(_ context.Context, r io.Reader, _ <-chan struct{}) error {
	if _, err := io.Copy(io.Discard, r); err != nil {
		return err
	}
	s.recoveries.Add(1)
	return nil
}

func (s *rearmSnapshotter) LastApplied() uint64 { return s.applied.Load() }

func (s *rearmSnapshotter) SetLastApplied(idx uint64) { s.applied.Store(idx) }

// newRecoveryRearmFixture loads a node with a real raft peer and a
// snapshotter, and returns a handler whose recovery retry budget is about
// 100 ms, so a save that holds the slot outlasts it. The budget is not shorter:
// the receive hands its recovery to the re-drive only once the step worker has
// published the log markers of the adopted snapshot, and a budget of a few
// milliseconds can end before that on a loaded machine.
func newRecoveryRearmFixture(t *testing.T, shardID, localID, fromID uint64) (*Host, *hostMessageHandler, *engine.Node, *rearmSnapshotter) {
	t.Helper()
	eng, h, _ := newRoutingHandlerFixture(t)

	voters := snapshotPathMembership(localID, fromID).Addresses
	lr := logdb.NewLogReader(shardID, localID, memdb.New())
	lr.ApplySnapshot(proto.Snapshot{Membership: proto.Membership{
		Addresses:  voters,
		Identities: fixtureIdentities(voters),
	}})
	cfg := config.Config{ShardID: shardID, ReplicaID: localID}
	cfg.SetDefaults()
	peer, err := raft.NewPeer(cfg, lr, nil)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	ss := &rearmSnapshotter{}
	node := engine.NewNode(peer, nil, lr, cfg, ss, t.TempDir(), nil)
	eng.LoadNode(node)
	t.Cleanup(func() { eng.UnloadNode(shardID) })
	if h.registry == nil {
		h.registry = registry.NewRegistry()
	}
	h.registry.Register(shardID, fromID, snapshotPathSenderAddr)

	handler := &hostMessageHandler{
		engine:                eng,
		host:                  h,
		recoveryRetryAttempts: 20,
		recoveryRetryBackoff:  5 * time.Millisecond,
	}
	return h, handler, node, ss
}

func rearmSnapshotChunks(shardID, localID, fromID, index uint64) []proto.SnapshotChunk {
	payload := []byte("state machine image for the rearm test")
	return []proto.SnapshotChunk{{
		ShardID:    shardID,
		ReplicaID:  localID,
		From:       fromID,
		Index:      index,
		Term:       3,
		ChunkID:    0,
		ChunkCount: 1,
		ChunkSize:  uint64(len(payload)),
		FileSize:   uint64(len(payload)),
		Data:       payload,
		Membership: snapshotPathMembership(localID, fromID),
	}}
}

// waitRearm polls cond until it holds or the deadline passes.
func waitRearm(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after 10s waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestHandleSnapshot_RecoveryRearm_LongSaveLeavesRecoveryOwed pins that a
// snapshot delivered while a save holds the node's snapshotting slot past the
// receive's retry budget is still recovered once the slot frees, with no
// second delivery: raft has acknowledged the install, so the leader would not
// send it again.
func TestHandleSnapshot_RecoveryRearm_LongSaveLeavesRecoveryOwed(t *testing.T) {
	const shardID, localID, fromID, snapIndex = uint64(61), uint64(1), uint64(2), uint64(700)
	_, handler, node, ss := newRecoveryRearmFixture(t, shardID, localID, fromID)

	// A running save holds the slot for the whole receive.
	if !node.TryStartSnapshot() {
		t.Fatal("could not take the snapshotting slot")
	}
	if err := handler.HandleSnapshot(receivedChunks(rearmSnapshotChunks(shardID, localID, fromID, snapIndex)), authorizeAllSenders); err != nil {
		t.Fatalf("HandleSnapshot while a save holds the slot = %v, want nil: the snapshot is "+
			"recorded and its recovery is owed", err)
	}
	if got := node.LastApplied(); got >= snapIndex {
		t.Fatalf("LastApplied = %d before the save released the slot", got)
	}

	// The save ends.
	node.ClearSnapshotting()

	waitRearm(t, "LastApplied to reach the snapshot index after the save released the slot", func() bool {
		return node.LastApplied() >= snapIndex
	})
	if n := ss.recoveries.Load(); n != 1 {
		t.Fatalf("recoveries = %d, want 1", n)
	}
	if node.IsFailed() {
		t.Fatal("the shard failed")
	}
}

// TestHandleSnapshot_RecoveryRearm_StoppedNodeQueuesNothing pins that a node
// stopped while the receive waits for the slot is left alone: nothing is armed
// for it and no recovery runs once the slot frees; the next start recovers
// from the record.
func TestHandleSnapshot_RecoveryRearm_StoppedNodeQueuesNothing(t *testing.T) {
	const shardID, localID, fromID, snapIndex = uint64(62), uint64(1), uint64(2), uint64(700)
	h, handler, node, ss := newRecoveryRearmFixture(t, shardID, localID, fromID)
	// Long enough to stop the node while the receive is still retrying.
	handler.recoveryRetryAttempts = 200
	handler.recoveryRetryBackoff = 5 * time.Millisecond

	if !node.TryStartSnapshot() {
		t.Fatal("could not take the snapshotting slot")
	}
	done := make(chan error, 1)
	idC := make(chan string, 1)
	go func() {
		idC <- currentGoroutineID()
		done <- handler.HandleSnapshot(receivedChunks(rearmSnapshotChunks(shardID, localID, fromID, snapIndex)), authorizeAllSenders)
	}()
	recvID := <-idC
	waitRearm(t, "the snapshot to be recorded", func() bool {
		snap, err := h.logdb.GetSnapshot(shardID, localID)
		return err == nil && snap.Index == snapIndex
	})
	// The node's own commit pipeline can write the record before the receive
	// holds its write lease; a stop in that gap is the receive's "install"
	// refusal, not the recovery retry this test is about. Stop only once the
	// receive is retrying the recovery.
	waitRearm(t, "the receive to retry the recovery", func() bool {
		return strings.Contains(goroutineStacks()[recvID], "(*hostMessageHandler).requestRecoveryWithRetry")
	})
	node.Stop()

	var err error
	select {
	case err = <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("HandleSnapshot did not return within 30s")
	}
	var recvErr *SnapshotReceiveError
	if !errors.As(err, &recvErr) || !errors.Is(err, ErrSnapshotInProgress) {
		t.Fatalf("HandleSnapshot on a stopped node = %v, want a SnapshotReceiveError "+
			"wrapping ErrSnapshotInProgress", err)
	}
	node.ClearSnapshotting()
	if node.IsRecovering() {
		t.Fatal("a recovery is running on a stopped node")
	}
	if n := ss.recoveries.Load(); n != 0 {
		t.Fatalf("recoveries on a stopped node = %d, want 0", n)
	}
}
