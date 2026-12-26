package engine

import (
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// submitProbeCallback records which read states the peer already holds when
// OnReadIndexBatched runs, and which keys OnReadyToRead delivers.
type submitProbeCallback struct {
	testCallback
	peer      *raft.Peer
	batched   int
	submitted []proto.ReadyToRead
	confirmed []uint64
}

func (c *submitProbeCallback) OnReadIndexBatched(shardID, batchKey uint64, aliasKeys []uint64) {
	c.batched++
	c.submitted = append(c.submitted, c.peer.DrainReadStatesOnly()...)
	c.testCallback.OnReadIndexBatched(shardID, batchKey, aliasKeys)
}

func (c *submitProbeCallback) OnReadyToRead(shardID uint64, readyToRead []proto.ReadyToRead) {
	for _, rtr := range readyToRead {
		c.confirmed = append(c.confirmed, rtr.Key)
	}
	c.testCallback.OnReadyToRead(shardID, readyToRead)
}

// TestReadIndexBatch_AliasesAttachBeforeSubmit checks, on both read paths of
// the step worker, that OnReadIndexBatched runs before the batch key is
// submitted to raft. The host relies on it: when the batch key's own read has
// already ended, it puts an alias under that key to wait for a confirmation
// that must still be coming. A single voter resolves a ReadIndex inside
// Handle, so a submission before the callback leaves a read state the
// callback finds; the key's confirmation in the same cycle shows the batch
// was submitted, and once.
func TestReadIndexBatch_AliasesAttachBeforeSubmit(t *testing.T) {
	for name, commitPending := range map[string]bool{"processReady": false, "commitPending": true} {
		t.Run(name, func(t *testing.T) {
			ws := NewWorkSignal(1)
			commitC := make(chan *commitItem, 16)
			peer, lr := newTestPeer(t, 1, 1)
			cb := &submitProbeCallback{testCallback: *newTestCallback(), peer: peer}
			sw := newStepWorker(0, time.Millisecond, newTestSender(), ws, commitC, cb, make(chan struct{}), nil)
			cfg := config.Config{ShardID: 1, ReplicaID: 1}
			cfg.SetDefaults()
			node := NewNode(peer, nil, lr, cfg, nil, "", nil)
			sw.loadNode(node)
			tickPeerToLeader(peer)

			// Commit the election's entry: a leader serves no read before.
			ws.Notify(1)
			sw.processReady()
			select {
			case item := <-commitC:
				if err := peer.Commit(item.update); err != nil {
					t.Fatalf("initial commit: %v", err)
				}
				node.commitPending.Store(false)
			default:
			}
			node.commitPending.Store(commitPending)

			for key := uint64(700); key < 703; key++ {
				if !node.DeliverReadIndex(key) {
					t.Fatalf("DeliverReadIndex(%d) was refused", key)
				}
			}
			ws.Notify(1)
			sw.processReady()

			if cb.batched != 1 {
				t.Fatalf("OnReadIndexBatched ran %d times, want 1", cb.batched)
			}
			if len(cb.submitted) != 0 {
				t.Errorf("raft already held read states %v when the aliases were attached", cb.submitted)
			}
			if len(cb.confirmed) != 1 || cb.confirmed[0] != 700 {
				t.Errorf("confirmed keys = %v, want the batch key 700 once", cb.confirmed)
			}
		})
	}
}
