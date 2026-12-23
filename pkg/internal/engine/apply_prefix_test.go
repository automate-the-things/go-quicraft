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
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// prefixApplier applies the entries of a batch up to applyThrough, records
// them as applied, and then fails, as rsm.StateMachine does when an Update
// after its first sub-batch returns an error.
type prefixApplier struct {
	applyThrough uint64
	lastApplied  uint64
}

func (p *prefixApplier) Apply(entries []proto.Entry, results []sm.Result) error {
	for i, e := range entries {
		if e.Index > p.applyThrough {
			return errors.New("update failed")
		}
		results[i] = sm.Result{Value: e.Index}
		p.lastApplied = e.Index
	}
	return nil
}

func (p *prefixApplier) LastApplied() uint64 { return p.lastApplied }

// TestApplyWorker_ApplyError_AppliedPrefixAnswered: entries the state machine
// records as applied before an Apply error are answered with their results
// and recorded as the node's applied index and term; only the rest fail.
func TestApplyWorker_ApplyError_AppliedPrefixAnswered(t *testing.T) {
	applyC := make(chan *applyItem, 64)
	applyPool := &sync.Pool{New: func() interface{} { return &applyItem{} }}
	var wg sync.WaitGroup
	stopC := make(chan struct{})

	cb := newTestCallback()
	aw := newApplyWorker(0, applyC, applyPool, 4, &wg, cb, nil, NewWorkSignal(1), stopC, nil)

	applier := &prefixApplier{applyThrough: 11, lastApplied: 9}
	cfg := config.Config{ShardID: 42, ReplicaID: 7}
	cfg.SetDefaults()
	node := NewNode(nil, applier, nil, cfg, nil, "", nil)
	node.SeedLastApplied(9, 1)

	node.commitPending.Store(true)
	item := applyPool.Get().(*applyItem)
	item.update = proto.Update{
		ShardID:   42,
		ReplicaID: 7,
		CommittedEntries: []proto.Entry{
			{Term: 1, Index: 10, Key: 100, Cmd: []byte("a")},
			{Term: 2, Index: 11, Key: 101, Cmd: []byte("b")},
			{Term: 2, Index: 12, Key: 102, Cmd: []byte("c")},
		},
	}
	item.node = node
	applyC <- item

	runDone := make(chan struct{})
	go func() {
		aw.run()
		close(runDone)
	}()
	waitFor(t, 5*time.Second, time.Millisecond, "timed out waiting for OnProposalFailed callback", func() bool {
		return cb.proposalFailedCount.Load() != 0
	})
	close(stopC)
	<-runDone
	wg.Wait()

	if got := node.lastApplied.Load(); got != 11 {
		t.Errorf("lastApplied = %d, want 11", got)
	}
	if got := node.lastAppliedTerm.Load(); got != 2 {
		t.Errorf("lastAppliedTerm = %d, want 2", got)
	}
	applied := cb.getAppliedCalls()
	if len(applied) != 1 || len(applied[0].entries) != 2 {
		t.Fatalf("OnApplied calls = %+v, want one call with entries 10 and 11", applied)
	}
	for i, want := range []uint64{10, 11} {
		if applied[0].entries[i].Index != want || applied[0].results[i].Value != want {
			t.Errorf("applied entry %d = index %d result %d, want %d", i,
				applied[0].entries[i].Index, applied[0].results[i].Value, want)
		}
	}
	failed := cb.getProposalFailedCalls()
	if len(failed) != 1 || len(failed[0].entries) != 1 || failed[0].entries[0].Index != 12 {
		t.Fatalf("OnProposalFailed calls = %+v, want one call with entry 12", failed)
	}
}
