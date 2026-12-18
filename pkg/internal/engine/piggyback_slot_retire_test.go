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

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// TestCriticalWindow_PiggybackMetricAfterSlotRetired: once a piggyback is
// with the apply worker, the apply worker may finish it during the metric
// callback and the step worker may hand out a newer update. The batch slot is
// retired before that callback runs, so an abnormal exit there does not reach
// the node in recovery and clear the newer update's commitPending. The test
// drives processBatch with a real follower peer, so the slot it checks is the
// one processBatch assigns.
func TestCriticalWindow_PiggybackMetricAfterSlotRetired(t *testing.T) {
	_, restore := captureLogOutput(t)
	t.Cleanup(restore)
	for exitName, exit := range abnormalExits {
		t.Run(exitName, func(t *testing.T) {
			ldb := newTestLogDB()
			applyC := make(chan *applyItem, 16)
			metrics := &hookMetrics{testRaftMetrics: newTestRaftMetrics()}
			cw := newCommitWorker(0, ldb, newTestSender(), make(chan *commitItem, 16), applyC,
				&sync.Pool{New: func() interface{} { return &applyItem{} }}, NewWorkSignal(1), newTestCallback(),
				make(chan struct{}), metrics)
			cw.noRetryDelay = true

			peer, lr := newPiggybackFollower(t, ldb, 1, 1)
			nodeCfg := config.Config{ShardID: 1, ReplicaID: 1}
			nodeCfg.SetDefaults()
			node := NewNode(peer, nil, lr, nodeCfg, nil, "", nil)

			// The leader replicates 1-3 without committing them: this
			// cycle's update saves them and carries no committed entries.
			replicateTo(t, peer, 0, 0, 0, []proto.Entry{
				{Index: 1, Term: 1, Key: 5, Cmd: []byte("a")},
				{Index: 2, Term: 1, Cmd: []byte("b")},
				{Index: 3, Term: 1, Cmd: []byte("c")},
			})
			saveCycle, err := peer.GetUpdate(true, 0)
			if err != nil {
				t.Fatalf("GetUpdate: %v", err)
			}
			if len(saveCycle.EntriesToSave) != 3 || len(saveCycle.CommittedEntries) != 0 {
				t.Fatalf("fixture: update saves %d entries and commits %d, want 3 and 0",
					len(saveCycle.EntriesToSave), len(saveCycle.CommittedEntries))
			}
			// In the commitPending window the leader commits 3, so once the
			// save cycle is committed processBatch takes the piggyback path.
			node.commitPending.Store(true)
			replicateTo(t, peer, 3, 1, 3, nil)
			cw.batch = append(cw.batch[:0], saveCycle)
			cw.batchNodes = []*Node{node}

			hookRan, slotRetired := false, false
			metrics.piggybackHook = func() {
				hookRan = true
				slotRetired = cw.batchNodes[0] == nil
				// The apply worker finished the piggyback and the step
				// worker handed out a newer update.
				node.commitPending.Store(true)
				exit()
			}
			runToAbnormalEnd(cw.processBatch)
			cw.recoverAbnormalExit(errors.New("abnormal exit"), NewWorkSignal(1))

			if !hookRan {
				t.Fatal("fixture: processBatch never reached the piggyback metric")
			}
			if len(applyC) != 1 {
				t.Fatalf("fixture: the piggyback did not reach the apply worker (%d items)", len(applyC))
			}
			if !slotRetired {
				t.Fatal("the batch slot processBatch assigned was still live when the metric callback ran")
			}
			if !node.commitPending.Load() {
				t.Fatal("recovery cleared commitPending of the newer update")
			}
		})
	}
}
