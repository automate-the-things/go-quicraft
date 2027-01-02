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
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/golang/snappy"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/engine"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// snapshotRecvSpy records the installs and the recovery requests of a receive,
// and passes them on to the engine where no field below says otherwise. The
// receive makes both calls on the goroutine that called HandleSnapshot, so
// they are read once receiveSnapshotWithin has returned.
type snapshotRecvSpy struct {
	engineDeliverer
	// install answers an install whose verdict the receive awaits.
	install func(node *engine.Node, msg proto.Message) bool
	// keepRedelivery accepts the install of a recorded snapshot and keeps it
	// from raft.
	keepRedelivery bool
	// recovery refuses a recovery request with the error it returns.
	recovery func(call int) error

	// installs are the installs given to a node through DeliverLocalTo;
	// installsByShardID are those that arrived through DeliverLocal.
	// installNodes holds the node of each entry of installs.
	installs          []proto.Message
	installNodes      []*engine.Node
	installsByShardID []proto.Message
	recoveries        int
}

func (s *snapshotRecvSpy) DeliverLocal(shardID uint64, msg proto.Message) bool {
	if msg.Type == proto.InstallSnapshot {
		s.installsByShardID = append(s.installsByShardID, msg)
		if s.keepRedelivery {
			return true
		}
	}
	return s.engineDeliverer.DeliverLocal(shardID, msg)
}

func (s *snapshotRecvSpy) DeliverLocalTo(node *engine.Node, msg proto.Message) bool {
	if msg.Type == proto.InstallSnapshot {
		s.installs = append(s.installs, msg)
		s.installNodes = append(s.installNodes, node)
		if s.install != nil {
			return s.install(node, msg)
		}
		if s.keepRedelivery {
			return true
		}
	}
	return s.engineDeliverer.DeliverLocalTo(node, msg)
}

func (s *snapshotRecvSpy) RequestSnapshotRecovery(shardID, replicaID uint64, node *engine.Node) error {
	s.recoveries++
	if s.recovery != nil {
		if err := s.recovery(s.recoveries); err != nil {
			return err
		}
	}
	return s.engineDeliverer.RequestSnapshotRecovery(shardID, replicaID, node)
}

// receiveSnapshotWithin returns what HandleSnapshot returns for chunks, and
// fails the test when it does not return in time.
func receiveSnapshotWithin(t *testing.T, handler *hostMessageHandler, chunks []proto.SnapshotChunk) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- handler.HandleSnapshot(receivedChunks(chunks), authorizeAllSenders) }()
	select {
	case err := <-done:
		return err
	case <-time.After(30 * time.Second):
		t.Fatal("HandleSnapshot did not return within 30s")
		return nil
	}
}

// assertNothingReceived checks that no snapshot is recorded for the replica and
// that none is on disk at index.
func assertNothingReceived(t *testing.T, h *Host, node *engine.Node, shardID, replicaID, index uint64) {
	t.Helper()
	if ss, err := h.logdb.GetSnapshot(shardID, replicaID); !errors.Is(err, logdb.ErrNoSnapshot) {
		t.Errorf("GetSnapshot = (%+v, %v), want ErrNoSnapshot", ss, err)
	}
	if _, err := os.Lstat(node.SnapshotSaveDir(index)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("stat the directory of snapshot %d = %v, want it not to exist", index, err)
	}
}

// TestHandleSnapshot_RecordsSnappyFromReceivedBytes: the compression is read
// from the received bytes, also when the stream identifier is split between two
// chunks, and is the same in everything that describes the artifact.
func TestHandleSnapshot_RecordsSnappyFromReceivedBytes(t *testing.T) {
	const shardID, localID, fromID, index = uint64(71), uint64(1), uint64(2), uint64(700)
	eng, h, _ := newRoutingHandlerFixture(t)
	authorizeSnapshotPath(t, eng, h, shardID, localID, fromID)
	node := eng.GetNode(shardID)
	spy := &snapshotRecvSpy{engineDeliverer: eng}
	handler := &hostMessageHandler{engine: spy, host: h}

	var stream bytes.Buffer
	w := snappy.NewBufferedWriter(&stream)
	if _, err := w.Write([]byte("a compressed state machine image")); err != nil {
		t.Fatalf("compress: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("compress: %v", err)
	}
	first := verdictTestChunks(shardID, localID, fromID, index)[0]
	first.ChunkCount = 2
	second := first
	second.ChunkID = 1
	first.Data, second.Data = stream.Bytes()[:3], stream.Bytes()[3:]

	if err := receiveSnapshotWithin(t, handler, []proto.SnapshotChunk{first, second}); err != nil {
		t.Fatalf("HandleSnapshot: %v", err)
	}

	ss, err := h.logdb.GetSnapshot(shardID, localID)
	if err != nil {
		t.Fatalf("GetSnapshot: %v", err)
	}
	if ss.Compression != config.Snappy {
		t.Errorf("recorded compression = %v, want Snappy", ss.Compression)
	}
	if len(spy.installs) != 1 {
		t.Fatalf("%d installs delivered, want 1", len(spy.installs))
	}
	if got := spy.installs[0].Snapshot.Compression; got != uint64(config.Snappy) {
		t.Errorf("compression in the install = %d, want %d", got, config.Snappy)
	}
	raw, err := os.ReadFile(filepath.Join(node.SnapshotSaveDir(index), "snapshot.meta"))
	if err != nil {
		t.Fatalf("read snapshot.meta: %v", err)
	}
	meta, err := engine.ParseSnapshotMeta(raw)
	if err != nil {
		t.Fatalf("parse snapshot.meta: %v", err)
	}
	if !meta.CompressionRecorded || meta.Compression != config.Snappy {
		t.Errorf("snapshot.meta compression = (%v, recorded %v), want Snappy recorded",
			meta.Compression, meta.CompressionRecorded)
	}
}

// TestSnapshotChunkPrefix_AcrossChunks: the prefix is the first bytes of the
// reassembled snapshot, however they are divided into chunks.
func TestSnapshotChunkPrefix_AcrossChunks(t *testing.T) {
	const whole = "0123456789abcdef"
	for _, tc := range []struct {
		name string
		data []string
		want string
	}{
		{"no chunk", nil, ""},
		{"shorter than the prefix", []string{"012", "3456"}, "0123456"},
		{"chunks of 0, 3 and 7", []string{"", whole[:3], whole[3:10], whole[10:]}, whole[:10]},
		{"empty chunk in between", []string{whole[:3], "", whole[3:]}, whole[:10]},
		{"one chunk", []string{whole}, whole[:10]},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var chunks []proto.SnapshotChunk
			for _, data := range tc.data {
				chunks = append(chunks, proto.SnapshotChunk{Data: []byte(data)})
			}
			if got := string(snapshotChunkPrefix(receivedChunks(chunks))); got != tc.want {
				t.Errorf("prefix = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestHandleSnapshot_DeclinedAndSupersededRecordNothing: a snapshot raft did
// not adopt leaves no record and no directory. Raft being past it already is
// not an error; an install dropped before raft saw it is one the sender must
// answer by sending again.
func TestHandleSnapshot_DeclinedAndSupersededRecordNothing(t *testing.T) {
	const shardID, localID, fromID, index = uint64(72), uint64(1), uint64(2), uint64(800)

	t.Run("declined", func(t *testing.T) {
		eng, h, _ := newRoutingHandlerFixture(t)
		// Raft starts past the snapshot, which the record store does not know.
		lr := logdb.NewLogReader(shardID, localID, memdb.New())
		if err := lr.ApplySnapshot(proto.Snapshot{
			Index: index + 100, Term: 4, Membership: snapshotPathMembership(localID, fromID),
		}); err != nil {
			t.Fatalf("ApplySnapshot: %v", err)
		}
		cfg := config.Config{ShardID: shardID, ReplicaID: localID}
		cfg.SetDefaults()
		peer, err := raft.NewPeer(cfg, lr, nil)
		if err != nil {
			t.Fatalf("NewPeer: %v", err)
		}
		node := engine.NewNode(peer, nil, lr, cfg, nil, t.TempDir(), nil)
		eng.LoadNode(node)
		t.Cleanup(func() { eng.UnloadNode(shardID) })
		h.registry.Register(shardID, fromID, snapshotPathSenderAddr)
		spy := &snapshotRecvSpy{engineDeliverer: eng}
		handler := &hostMessageHandler{engine: spy, host: h}

		if err := receiveSnapshotWithin(t, handler, verdictTestChunks(shardID, localID, fromID, index)); err != nil {
			t.Errorf("HandleSnapshot = %v, want nil", err)
		}
		if len(spy.installs) != 1 {
			t.Errorf("fixture: %d installs reached raft, want 1", len(spy.installs))
		}
		if spy.recoveries != 0 {
			t.Errorf("%d recovery requests, want 0", spy.recoveries)
		}
		assertNothingReceived(t, h, node, shardID, localID, index)
	})

	t.Run("superseded", func(t *testing.T) {
		eng, h, _ := newRoutingHandlerFixture(t)
		authorizeSnapshotPath(t, eng, h, shardID, localID, fromID)
		node := eng.GetNode(shardID)
		// A second wait on the same index answers the first as superseded.
		spy := &snapshotRecvSpy{engineDeliverer: eng, install: func(node *engine.Node, msg proto.Message) bool {
			node.AwaitInstallVerdict(msg.Snapshot.Index)
			return true
		}}
		handler := &hostMessageHandler{engine: spy, host: h}

		err := receiveSnapshotWithin(t, handler, verdictTestChunks(shardID, localID, fromID, index))
		var recvErr *SnapshotReceiveError
		if !errors.As(err, &recvErr) {
			t.Fatalf("HandleSnapshot = %T (%v), want *SnapshotReceiveError", err, err)
		}
		if recvErr.Op != "install" || !errors.Is(err, ErrSystemBusy) {
			t.Errorf("error = %v (Op %q), want Op \"install\" wrapping ErrSystemBusy", err, recvErr.Op)
		}
		if spy.recoveries != 0 {
			t.Errorf("%d recovery requests, want 0", spy.recoveries)
		}
		assertNothingReceived(t, h, node, shardID, localID, index)
	})
}

// TestHandleSnapshot_RecoveryRetriesAfterPoolFull: a recovery that cannot be
// queued is tried again, and does not hold the node's snapshotting slot until
// then.
func TestHandleSnapshot_RecoveryRetriesAfterPoolFull(t *testing.T) {
	const shardID, localID, fromID, index = uint64(73), uint64(1), uint64(2), uint64(700)
	_, handler, node, ss := newRecoveryRearmFixture(t, shardID, localID, fromID)
	// The spy does not have the engine's DeferSnapshotRecovery, so only a
	// retry can queue the recovery.
	spy := &snapshotRecvSpy{engineDeliverer: handler.engine, recovery: func(call int) error {
		if call <= 2 {
			return ErrSystemBusy
		}
		return nil
	}}
	handler.engine = spy

	if err := receiveSnapshotWithin(t, handler, rearmSnapshotChunks(shardID, localID, fromID, index)); err != nil {
		t.Fatalf("HandleSnapshot = %v, want nil", err)
	}
	if spy.recoveries != 3 {
		t.Errorf("%d recovery requests, want 3", spy.recoveries)
	}
	waitRearm(t, "LastApplied to reach the snapshot index", func() bool { return node.LastApplied() >= index })
	if n := ss.recoveries.Load(); n != 1 {
		t.Errorf("the state machine recovered %d times, want 1", n)
	}
}

// TestHandleSnapshot_DedupRearmsRecoveryWhenBehind: a snapshot that is already
// recorded asks for a recovery only while the state machine is behind it.
func TestHandleSnapshot_DedupRearmsRecoveryWhenBehind(t *testing.T) {
	const shardID, localID, fromID, index = uint64(74), uint64(1), uint64(2), uint64(700)
	for _, tc := range []struct {
		name    string
		applied uint64
		want    int
	}{
		{"behind", 0, 1},
		{"at the snapshot", index, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, handler, node, _ := newRecoveryRearmFixture(t, shardID, localID, fromID)
			seedPersistedSnapshot(t, h.logdb, shardID, localID, index, 3, []byte("persisted"))
			if tc.applied > 0 {
				node.SeedLastApplied(tc.applied, 3)
			}
			spy := &snapshotRecvSpy{engineDeliverer: handler.engine, keepRedelivery: true}
			handler.engine = spy

			if err := receiveSnapshotWithin(t, handler, rearmSnapshotChunks(shardID, localID, fromID, index)); err != nil {
				t.Fatalf("HandleSnapshot = %v, want nil", err)
			}
			if spy.recoveries != tc.want {
				t.Errorf("%d recovery requests with LastApplied %d, want %d", spy.recoveries, tc.applied, tc.want)
			}
		})
	}
}

// TestHandleSnapshot_OlderThanRecordRedeliversTheRecord: a snapshot older than
// the recorded one is not written; raft is given the recorded one instead.
func TestHandleSnapshot_OlderThanRecordRedeliversTheRecord(t *testing.T) {
	const shardID, localID, fromID = uint64(75), uint64(1), uint64(2)
	const recorded, received = uint64(100), uint64(50)
	eng, h, _ := newRoutingHandlerFixture(t)
	authorizeSnapshotPath(t, eng, h, shardID, localID, fromID)
	node := eng.GetNode(shardID)
	dir := seedPersistedSnapshot(t, h.logdb, shardID, localID, recorded, 5, []byte("persisted"))
	spy := &snapshotRecvSpy{engineDeliverer: eng, keepRedelivery: true}
	handler := &hostMessageHandler{engine: spy, host: h}

	if err := receiveSnapshotWithin(t, handler, verdictTestChunks(shardID, localID, fromID, received)); err != nil {
		t.Fatalf("HandleSnapshot = %v, want nil", err)
	}
	if _, err := os.Lstat(node.SnapshotSaveDir(received)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("stat the directory of snapshot %d = %v, want it not to exist", received, err)
	}
	ss, err := h.logdb.GetSnapshot(shardID, localID)
	if err != nil {
		t.Fatalf("GetSnapshot: %v", err)
	}
	if ss.Index != recorded || ss.Filepath != dir {
		t.Errorf("record = index %d at %s, want index %d at %s", ss.Index, ss.Filepath, recorded, dir)
	}
	if n := len(spy.installsByShardID); n != 0 {
		t.Errorf("%d installs delivered by shard ID, want 0: a restarted shard's new node could take them", n)
	}
	if len(spy.installs) != 1 {
		t.Fatalf("%d installs delivered, want 1", len(spy.installs))
	}
	if got := spy.installs[0].Snapshot.Index; got != recorded {
		t.Errorf("installed snapshot index = %d, want the recorded %d", got, recorded)
	}
	if got := spy.installNodes[0]; got != node {
		t.Errorf("install delivered to node %p, want %p, the node that admitted the receive", got, node)
	}
}
