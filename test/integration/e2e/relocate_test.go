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

//go:build integration

package e2e_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/test/applyorder"
)

const relocE2EShard = 1

// relocWriter proposes unique keys to the shard's leader until stopped, and
// keeps the keys whose proposal returned a result: the acknowledged writes.
// A write that fails is retried under the same key, so a write the cluster
// took but did not acknowledge is either acknowledged on the retry or left
// out, never counted twice.
type relocWriter struct {
	cluster *testCluster
	stop    chan struct{}
	done    chan struct{}

	mu    sync.Mutex
	acked map[string]string
}

func startRelocWriter(cluster *testCluster) *relocWriter {
	w := &relocWriter{
		cluster: cluster,
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
		acked:   make(map[string]string),
	}
	go w.run()
	return w
}

func (w *relocWriter) run() {
	defer close(w.done)
	for n := 0; ; n++ {
		key := fmt.Sprintf("reloc-%05d", n)
		value := fmt.Sprintf("v%d", n)
		for !w.put(key, value) {
			select {
			case <-w.stop:
				return
			case <-time.After(20 * time.Millisecond):
			}
		}
		select {
		case <-w.stop:
			return
		default:
		}
	}
}

func (w *relocWriter) put(key, value string) bool {
	h := w.cluster.awaitLeaderHost(relocE2EShard, time.Second)
	if h == nil {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	//quicraft:direct-propose resolved by awaitLeaderHost just above; any error retries the same key
	rs, err := h.Propose(ctx, relocE2EShard, applyorder.EncodeKVPut(key, value))
	if err != nil {
		return false
	}
	_, err = rs.Result()
	rs.Release()
	if err != nil {
		return false
	}
	w.mu.Lock()
	w.acked[key] = value
	w.mu.Unlock()
	return true
}

func (w *relocWriter) count() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.acked)
}

// waitFor blocks until n more writes than now are acknowledged.
func (w *relocWriter) waitFor(t *testing.T, n int) {
	t.Helper()
	target := w.count() + n
	waitForCondition(t, defaultTimeout, fmt.Sprintf("%d acknowledged writes", target),
		func() bool { return w.count() >= target })
}

func (w *relocWriter) finish() map[string]string {
	close(w.stop)
	<-w.done
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make(map[string]string, len(w.acked))
	for k, v := range w.acked {
		out[k] = v
	}
	return out
}

// relocateNode stops node idx, copies its NodeHostDir to dst, and brings it
// back on the same address with NodeHostDir dst. Before the call the start is
// refused and names RelocateReplica; after it the replica starts from dst.
// It returns the call's result.
func relocateNode(t *testing.T, cluster *testCluster, idx int, dst string) quicraft.RelocateResult {
	t.Helper()
	replicaID := uint64(idx + 1)

	// A snapshot on this replica, so its record names a path in the tree
	// that moves and the move is one StartShard has to be told about.
	cluster.hostsMu.RLock()
	h := cluster.hosts[idx]
	cluster.hostsMu.RUnlock()
	runbookSyncRequestSnapshot(t, h, relocE2EShard)

	cluster.stopNode(idx)

	lk := cluster.nodeLock(idx)
	lk.Lock()
	defer lk.Unlock()

	cluster.hostsMu.RLock()
	cfg := cluster.configs[idx]
	addr := cluster.addrs[idx]
	cluster.hostsMu.RUnlock()
	src := cfg.NodeHostDir
	// An independent copy: RelocateReplica compares it with the original,
	// which stays. A destination left by an earlier move is such an original
	// and goes first. Since that move the caller has waited for further
	// acknowledged writes only, not for this replica to catch up.
	if err := os.RemoveAll(dst); err != nil {
		t.Fatalf("clear node[%d] destination %s: %v", idx, dst, err)
	}
	if err := os.CopyFS(dst, os.DirFS(src)); err != nil {
		t.Fatalf("copy node[%d] NodeHostDir %s -> %s: %v", idx, src, dst, err)
	}
	cfg.NodeHostDir = dst
	// The same address the members hold for this replica.
	cfg.RaftAddress = addr
	cfg.ListenAddress = addr

	nh, err := quicraft.NewHost(cfg, quicraft.WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost for node[%d] at %s: %v", idx, dst, err)
	}
	members := make(map[uint64]string, len(cluster.addrs))
	for i, a := range cluster.addrs {
		members[uint64(i+1)] = a
	}
	start := func() (*smTracker, error) {
		createFn, tracker := kvCreateFunc()
		scfg := testShardConfig(relocE2EShard, replicaID)
		scfg.MemberIdentities = cluster.identities()
		return tracker, nh.StartShard(members, false, createFn, scfg)
	}

	if _, err := start(); err == nil || !strings.Contains(err.Error(), "RelocateReplica") {
		nh.Close()
		t.Fatalf("StartShard of node[%d] on the moved directory before RelocateReplica: %v, want a refusal naming RelocateReplica", idx, err)
	}

	res, err := nh.RelocateReplica(relocE2EShard, replicaID, "")
	if err != nil {
		nh.Close()
		t.Fatalf("RelocateReplica for node[%d]: %v", idx, err)
	}
	if !res.Changed {
		nh.Close()
		t.Fatalf("RelocateReplica for node[%d]: Changed=false, want a record written", idx)
	}
	if res.PreviousSnapshotPath == "" || !strings.HasPrefix(res.PreviousSnapshotPath, src+string(filepath.Separator)) {
		nh.Close()
		t.Fatalf("PreviousSnapshotPath = %q, want a path under %s", res.PreviousSnapshotPath, src)
	}
	if !strings.HasPrefix(res.SnapshotPath, dst+string(filepath.Separator)) {
		nh.Close()
		t.Fatalf("SnapshotPath = %q, want a path under %s", res.SnapshotPath, dst)
	}

	tracker, err := start()
	if err != nil {
		nh.Close()
		t.Fatalf("StartShard of node[%d] after RelocateReplica: %v", idx, err)
	}
	cluster.hostsMu.Lock()
	cluster.hosts[idx] = nh
	cluster.configs[idx] = cfg
	cluster.trackers[idx] = tracker
	cluster.stopped[idx].Store(false)
	cluster.hostsMu.Unlock()
	t.Logf("node[%d] replica %d relocated %s -> %s", idx, replicaID, src, dst)
	return res
}

// TestRelocate_ThreeReplicasUnderLoad moves each replica of a three-replica
// shard in turn to a new directory while a writer keeps proposing. A moved
// directory is refused until RelocateReplica records it; after the call the
// replica starts from it, and no acknowledged write is lost on any replica.
func TestRelocate_ThreeReplicasUnderLoad(t *testing.T) {
	cluster := newTestCluster(t, 3)
	defer cluster.close()
	cluster.startShard(relocE2EShard)
	cluster.waitForClusterLeader(relocE2EShard, failoverTimeout)

	w := startRelocWriter(cluster)
	finished := false
	defer func() {
		if !finished {
			w.finish()
		}
	}()
	w.waitFor(t, 30)

	for idx := range 3 {
		relocateNode(t, cluster, idx, filepath.Join(t.TempDir(), fmt.Sprintf("node%d.moved", idx)))
		cluster.waitForClusterLeader(relocE2EShard, failoverTimeout)
		w.waitFor(t, 30)
	}

	acked := w.finish()
	finished = true
	t.Logf("%d acknowledged writes", len(acked))
	verifyAllData(t, cluster, cluster.trackers, relocE2EShard, acked)
}

// TestRelocate_ThereAndBack moves one follower's directory away and then back
// to where it started, each under load. The second call records the original
// path again and the replica starts from it with every acknowledged write.
func TestRelocate_ThereAndBack(t *testing.T) {
	cluster := newTestCluster(t, 3)
	defer cluster.close()
	cluster.startShard(relocE2EShard)
	cluster.waitForClusterLeader(relocE2EShard, failoverTimeout)

	w := startRelocWriter(cluster)
	finished := false
	defer func() {
		if !finished {
			w.finish()
		}
	}()
	w.waitFor(t, 30)

	idx := cluster.findFollower(relocE2EShard)
	if idx < 0 {
		t.Fatal("no follower")
	}
	home := cluster.nodeHostDir(idx)
	relocateNode(t, cluster, idx, filepath.Join(t.TempDir(), "away"))
	w.waitFor(t, 30)
	back := relocateNode(t, cluster, idx, home)
	if !strings.HasPrefix(back.SnapshotPath, home+string(filepath.Separator)) {
		t.Fatalf("SnapshotPath after the move back = %q, want a path under %s", back.SnapshotPath, home)
	}
	w.waitFor(t, 30)

	acked := w.finish()
	finished = true
	verifyAllData(t, cluster, cluster.trackers, relocE2EShard, acked)
}
