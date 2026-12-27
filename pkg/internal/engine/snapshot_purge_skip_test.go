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

package engine

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
)

// TestSnapshotPool_SaveSkipsPurgeWhileLockHeld pins plan 1706, R3: a save's
// own epoch purge is discretionary, so while another shard's purge holds the
// purge lock a second shard's snapshot completes, skipping its purge instead
// of waiting for the lock.
func TestSnapshotPool_SaveSkipsPurgeWhileLockHeld(t *testing.T) {
	stopC := make(chan struct{})
	t.Cleanup(func() { close(stopC) })
	ldb := newSnapshotTestLogDB()
	p := newSnapshotPool(2, ldb, nil, nil, nil, stopC, nil)
	var wg sync.WaitGroup
	p.start(&wg)
	e := &Engine{snapshots: p}

	release, err := e.HoldSnapshotPurge(context.Background())
	if err != nil {
		t.Fatalf("HoldSnapshotPurge: %v", err)
	}
	defer release()

	cfg := config.Config{ShardID: 10, ReplicaID: 1, CompactionOverhead: 50}
	node := NewNode(nil, nil, nil, cfg, newSnapshotTestSnapshotter(100), t.TempDir(), nil)
	if err := p.requestSnapshot(snapshotRequest{shardID: 10, replicaID: 1, node: node, save: true}); err != nil {
		t.Fatalf("requestSnapshot: %v", err)
	}
	select {
	case res := <-p.CompletedC():
		if res.err != nil || res.shardID != 10 {
			t.Fatalf("snapshot result = %+v, want shard 10 without error", res)
		}
	case <-time.After(10 * time.Second):
		release()
		t.Fatal("the save of shard 10 waited for the purge lock another shard holds")
	}
}
