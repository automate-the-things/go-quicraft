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
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/engine"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// These pin that a snapshot receive belongs to the incarnation it was
// admitted on: its install reaches no other node, and its staging directory
// is never created for a node that has stopped.

// freshIncarnation builds a new node for shardID on old's snapshot base, as a
// StartShard after StopShard would, for replicaID.
func freshIncarnation(t *testing.T, old *engine.Node, shardID, replicaID uint64, voters map[uint64]string) *engine.Node {
	t.Helper()
	lr := logdb.NewLogReader(shardID, replicaID, memdb.New())
	if err := lr.ApplySnapshot(proto.Snapshot{Membership: proto.Membership{Addresses: voters, Identities: fixtureIdentities(voters)}}); err != nil {
		t.Fatalf("ApplySnapshot: %v", err)
	}
	cfg := config.Config{ShardID: shardID, ReplicaID: replicaID}
	cfg.SetDefaults()
	peer, err := raft.NewPeer(cfg, lr, nil)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	return engine.NewNode(peer, nil, lr, cfg, nil, old.SnapshotDir(), nil)
}

// swapOnAnyInstall reloads the shard with newNode at the first install it is
// handed, on whichever path the install is addressed: by shard ID or to a node.
type swapOnAnyInstall struct {
	engineDeliverer
	eng     *engine.Engine
	newNode *engine.Node
	once    sync.Once
}

func (d *swapOnAnyInstall) swap(msg proto.Message) {
	if msg.Type == proto.InstallSnapshot {
		d.once.Do(func() {
			d.eng.UnloadNode(msg.ShardID)
			d.eng.LoadNode(d.newNode)
		})
	}
}

func (d *swapOnAnyInstall) DeliverLocal(shardID uint64, msg proto.Message) bool {
	d.swap(msg)
	return d.engineDeliverer.DeliverLocal(shardID, msg)
}

func (d *swapOnAnyInstall) DeliverLocalTo(node *engine.Node, msg proto.Message) bool {
	d.swap(msg)
	return d.engineDeliverer.DeliverLocalTo(node, msg)
}

// TestReceiveIncarnation_RepeatedInstallNeverReachesAnotherReplica: a repeated
// install of a snapshot already recorded was delivered by shard ID, so a
// StopShard/StartShard during the receive handed it to the new incarnation —
// here another replica, which never recorded that snapshot — and that node
// adopted it. It now goes to the node the receive was admitted on.
func TestReceiveIncarnation_RepeatedInstallNeverReachesAnotherReplica(t *testing.T) {
	eng, h, _ := newRoutingHandlerFixture(t)
	const shardID, localReplicaID, fromReplicaID, otherReplicaID = uint64(43), uint64(1), uint64(2), uint64(3)
	const snapIndex = uint64(900)
	authorizeSnapshotPath(t, eng, h, shardID, localReplicaID, fromReplicaID)
	old := eng.GetNode(shardID)

	chunks := verdictTestChunks(shardID, localReplicaID, fromReplicaID, snapIndex)
	if err := (&hostMessageHandler{engine: eng, host: h}).HandleSnapshot(chunks, authorizeAllSenders); err != nil {
		t.Fatalf("first HandleSnapshot: %v", err)
	}
	if _, err := h.logdb.GetSnapshot(shardID, localReplicaID); err != nil {
		t.Fatalf("the first receive recorded no snapshot: %v", err)
	}

	voters := maps.Clone(snapshotPathMembership(localReplicaID, fromReplicaID).Addresses)
	voters[otherReplicaID] = "127.0.0.1:5003"
	fresh := freshIncarnation(t, old, shardID, otherReplicaID, voters)
	handler := &hostMessageHandler{engine: &swapOnAnyInstall{engineDeliverer: eng, eng: eng, newNode: fresh}, host: h}
	// The result is not under test: the old node is gone, so the install may
	// be reported undelivered or the recovery refused.
	_ = handler.HandleSnapshot(chunks, authorizeAllSenders)

	// The step worker steps the fresh node's inbox within a few ticks; an
	// adoption that has not happened by the deadline did not happen.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if got := fresh.CommittedIndex(); got >= snapIndex {
			t.Fatalf("replica %d, loaded in place of replica %d during a repeated install, adopted snapshot %d (committed %d)",
				otherReplicaID, localReplicaID, snapIndex, got)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// mkdirHookFS runs hook once, at the first MkdirAll, before creating anything.
type mkdirHookFS struct {
	osSnapshotFS
	once sync.Once
	hook func(path string)
}

func (f *mkdirHookFS) MkdirAll(path string, perm fs.FileMode) error {
	f.once.Do(func() { f.hook(path) })
	return f.osSnapshotFS.MkdirAll(path, perm)
}

// TestReceiveIncarnation_StopAtStageCreationLeavesNoReplicaDirectory: the
// stage was created without the write lease, so a StopShard plus RemoveData
// that ran between the receive's admission and its MkdirAll had the receive
// re-create the replica's snapshot tree for a shard no longer here. The
// creation now holds the lease, so the unload waits for it and the removal
// takes the stage with it.
func TestReceiveIncarnation_StopAtStageCreationLeavesNoReplicaDirectory(t *testing.T) {
	eng, h, _ := newRoutingHandlerFixture(t)
	const shardID, localReplicaID, fromReplicaID = uint64(43), uint64(1), uint64(2)
	const snapIndex = uint64(900)
	authorizeSnapshotPath(t, eng, h, shardID, localReplicaID, fromReplicaID)
	node := eng.GetNode(shardID)
	replicaDir := node.SnapshotDir()

	removed := make(chan error, 1)
	h.fsys = &mkdirHookFS{hook: func(string) {
		go func() {
			eng.UnloadNode(shardID)
			// Until a removal finds nothing left to race: a receive writing
			// into its stage while the tree goes can leave it non-empty once.
			var err error
			for range 50 {
				if err = os.RemoveAll(replicaDir); err == nil {
					break
				}
			}
			removed <- err
		}()
		stopDeadline := time.Now().Add(10 * time.Second)
		for !node.IsStopped() {
			if time.Now().After(stopDeadline) {
				t.Error("the node did not stop within 10s of StopShard")
				return
			}
			time.Sleep(time.Millisecond)
		}
		// The unload either finishes here (the stage is created without a
		// lease) or waits for the lease this receive holds; the bound only
		// lets an unload that does not wait finish its removal first.
		select {
		case err := <-removed:
			removed <- err
		case <-time.After(time.Second):
		}
	}}

	if err := (&hostMessageHandler{engine: eng, host: h}).HandleSnapshot(
		verdictTestChunks(shardID, localReplicaID, fromReplicaID, snapIndex), authorizeAllSenders); err == nil {
		t.Fatal("HandleSnapshot succeeded on a shard stopped during the receive")
	}
	select {
	case err := <-removed:
		if err != nil {
			t.Fatalf("RemoveAll(%s): %v", replicaDir, err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("StopShard did not finish within 10s of the receive returning")
	}
	if _, err := os.Stat(replicaDir); !os.IsNotExist(err) {
		t.Fatalf("the replica's snapshot directory %s exists after StopShard and its removal (stat: %v)", replicaDir, err)
	}
}

// blockingWriteFS blocks the first write to a receive stage's snapshot.dat
// until release is closed, and closes entered when it does. Only that write
// blocks: a later one, of another receive, goes through while it waits.
type blockingWriteFS struct {
	osSnapshotFS
	entered chan struct{}
	release chan struct{}
	first   atomic.Bool
}

func (f *blockingWriteFS) OpenFile(name string, flag int, perm fs.FileMode) (snapshotFile, error) {
	file, err := f.osSnapshotFS.OpenFile(name, flag, perm)
	if err != nil || filepath.Base(name) != "snapshot.dat" ||
		!strings.HasPrefix(filepath.Base(filepath.Dir(name)), engine.RecvStageDirPrefix) {
		return file, err
	}
	return &blockingWriteFile{SnapshotFile: file, fs: f}, nil
}

type blockingWriteFile struct {
	engine.SnapshotFile
	fs *blockingWriteFS
}

func (b *blockingWriteFile) Write(p []byte) (int, error) {
	if b.fs.first.CompareAndSwap(false, true) {
		close(b.fs.entered)
		<-b.fs.release
	}
	return b.SnapshotFile.Write(p)
}

// TestReceiveIncarnation_StopDuringSlowWriteDoesNotWait: the lease covers the
// creation of the stage, not the write of the snapshot into it, so a
// StopShard during a slow write ends without waiting for the write. The write
// took no lease before the stage's creation did either: this guards that
// behaviour, and fails when the lease is held until the write is done.
func TestReceiveIncarnation_StopDuringSlowWriteDoesNotWait(t *testing.T) {
	eng, h, _ := newRoutingHandlerFixture(t)
	const shardID, localReplicaID, fromReplicaID = uint64(43), uint64(1), uint64(2)
	authorizeSnapshotPath(t, eng, h, shardID, localReplicaID, fromReplicaID)
	stageParent := filepath.Dir(eng.GetNode(shardID).SnapshotSaveDir(900))
	bfs := &blockingWriteFS{entered: make(chan struct{}), release: make(chan struct{})}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(bfs.release) }) }
	t.Cleanup(release)
	h.fsys = bfs

	done := make(chan error, 1)
	go func() {
		done <- (&hostMessageHandler{engine: eng, host: h}).HandleSnapshot(
			verdictTestChunks(shardID, localReplicaID, fromReplicaID, 900), authorizeAllSenders)
	}()
	select {
	case <-bfs.entered:
	case err := <-done:
		t.Fatalf("HandleSnapshot returned (%v) before writing the snapshot", err)
	case <-time.After(10 * time.Second):
		t.Fatal("the receive did not reach its data write within 10s")
	}

	unloaded := make(chan struct{})
	go func() {
		eng.UnloadNode(shardID)
		close(unloaded)
	}()
	select {
	case <-unloaded:
	case <-time.After(5 * time.Second):
		t.Fatal("StopShard was still waiting 5s into a receive's data write")
	}
	release()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("HandleSnapshot succeeded on a shard stopped during its write")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("HandleSnapshot did not return within 10s of its write being released")
	}
	// The failed receive removes the stage it did not publish, although the
	// node has stopped and nothing removed the replica's tree.
	assertNoRecvStage(t, stageParent)
}

// assertNoRecvStage fails when dir holds a receive stage.
func assertNoRecvStage(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil && !os.IsNotExist(err) {
		t.Fatalf("ReadDir(%s): %v", dir, err)
	}
	for _, e := range entries {
		if engine.IsSnapshotRecvStage(e.Name()) {
			t.Fatalf("receive stage %s remains in %s after the failed receive returned", e.Name(), dir)
		}
	}
}

// TestReceiveIncarnation_InFlightGuardNamesTheNode: the in-flight guard was
// keyed by shard, replica and index alone, so a receive still writing for a
// stopped incarnation made the guard drop the same snapshot sent to the
// incarnation StartShard loaded after it. The guard now names the node, and
// the new incarnation records the snapshot while the old write is blocked.
func TestReceiveIncarnation_InFlightGuardNamesTheNode(t *testing.T) {
	eng, h, _ := newRoutingHandlerFixture(t)
	const shardID, localReplicaID, fromReplicaID = uint64(43), uint64(1), uint64(2)
	const snapIndex = uint64(900)
	authorizeSnapshotPath(t, eng, h, shardID, localReplicaID, fromReplicaID)
	old := eng.GetNode(shardID)
	bfs := &blockingWriteFS{entered: make(chan struct{}), release: make(chan struct{})}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(bfs.release) }) }
	t.Cleanup(release)
	h.fsys = bfs

	chunks := verdictTestChunks(shardID, localReplicaID, fromReplicaID, snapIndex)
	// One handler for both receives: the guard is the handler's.
	handler := &hostMessageHandler{engine: eng, host: h}
	done := make(chan error, 1)
	go func() {
		done <- handler.HandleSnapshot(chunks, authorizeAllSenders)
	}()
	select {
	case <-bfs.entered:
	case err := <-done:
		t.Fatalf("HandleSnapshot returned (%v) before writing the snapshot", err)
	case <-time.After(10 * time.Second):
		t.Fatal("the receive did not reach its data write within 10s")
	}

	eng.UnloadNode(shardID)
	fresh := freshIncarnation(t, old, shardID, localReplicaID, snapshotPathMembership(localReplicaID, fromReplicaID).Addresses)
	eng.LoadNode(fresh)

	// The result is not under test: the recovery of a node no step worker
	// has started may be refused. The record is.
	_ = handler.HandleSnapshot(chunks, authorizeAllSenders)
	ss, err := h.logdb.GetSnapshot(shardID, localReplicaID)
	if err != nil {
		t.Fatalf("the snapshot sent to the new incarnation was not recorded while the old receive wrote: %v", err)
	}
	if ss.Index != snapIndex {
		t.Fatalf("recorded snapshot index %d, want %d", ss.Index, snapIndex)
	}

	release()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("the stopped incarnation's receive succeeded")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the old incarnation's receive did not return within 10s of its write being released")
	}
	// The failed receive removed its own stage and nothing of the snapshot
	// the new incarnation recorded.
	if _, err := os.Stat(filepath.Join(ss.Filepath, "snapshot.dat")); err != nil {
		t.Fatalf("the recorded snapshot's data after the old receive failed: %v", err)
	}
	assertNoRecvStage(t, filepath.Dir(ss.Filepath))
	handler.inflightSnapshotRecv.Range(func(key, _ any) bool {
		t.Errorf("in-flight entry %+v remains after both receives returned", key)
		return true
	})
}
