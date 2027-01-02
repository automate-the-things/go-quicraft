package engine

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// boundInstall delivers the install at index to node, bound to the wait now
// registered there.
func boundInstall(t *testing.T, node *Node, index uint64) {
	t.Helper()
	token := node.InstallWaitToken(index)
	if token == 0 {
		t.Fatalf("no wait is registered for the install at %d", index)
	}
	if !node.DeliverLocal(proto.Message{
		Type: proto.InstallSnapshot, Hint: token, Snapshot: proto.Snapshot{Index: index},
	}) {
		t.Fatalf("the inbox refused the install at %d", index)
	}
}

// drainedInstalls empties node's inbox and returns the indexes of the installs
// the step worker would get, and how many messages came with them.
func drainedInstalls(node *Node) (installs []uint64, others int) {
	for _, msg := range node.DrainInbox(nil) {
		if msg.Type == proto.InstallSnapshot {
			installs = append(installs, msg.Snapshot.Index)
		} else {
			others++
		}
	}
	return installs, others
}

// TestInstallVerdict_EndedWaitKeepsItsInstallFromRaft: an install bound to a
// wait reaches the step worker only while that wait is registered. The messages
// around it, and an install bound to no wait, are not touched.
func TestInstallVerdict_EndedWaitKeepsItsInstallFromRaft(t *testing.T) {
	const index = uint64(500)
	tests := []struct {
		name string
		end  func(t *testing.T, node *Node)
		want int
	}{
		{name: "still awaited", end: func(*testing.T, *Node) {}, want: 1},
		{name: "cancelled", end: func(_ *testing.T, n *Node) { n.CancelInstallVerdict(index) }},
		{name: "answered", end: func(_ *testing.T, n *Node) {
			n.signalInstallVerdict(index, InstallVerdict{Outcome: InstallSuperseded})
		}},
		{name: "replaced by a wait without an install", end: func(_ *testing.T, n *Node) {
			n.AwaitInstallVerdict(index)
		}},
		{name: "replaced by a wait with an install", end: func(t *testing.T, n *Node) {
			n.AwaitInstallVerdict(index)
			boundInstall(t, n, index)
		}, want: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := newFenceTestNode(1)
			node.Deliver(proto.Message{Type: proto.Heartbeat})
			node.AwaitInstallVerdict(index)
			boundInstall(t, node, index)
			tt.end(t, node)
			node.Deliver(proto.Message{Type: proto.Heartbeat})
			installs, others := drainedInstalls(node)
			if len(installs) != tt.want || others != 2 {
				t.Errorf("drained %d installs and %d other messages, want %d and 2",
					len(installs), others, tt.want)
			}
		})
	}

	t.Run("bound to no wait", func(t *testing.T) {
		node := newFenceTestNode(1)
		node.DeliverLocal(proto.Message{Type: proto.InstallSnapshot, Snapshot: proto.Snapshot{Index: index}})
		if installs, _ := drainedInstalls(node); len(installs) != 1 {
			t.Errorf("drained %d installs, want the re-delivered one", len(installs))
		}
	})
}

// TestWithdrawHeldInstall: an awaited install is withdrawn only while a sealed
// barrier holds the shard's log write, and the receive is then told that raft
// never saw it.
func TestWithdrawHeldInstall(t *testing.T) {
	const index = uint64(500)
	tests := []struct {
		name          string
		commitPending bool
		sealHeld      bool
		want          bool
	}{
		{name: "idle"},
		{name: "write in progress", commitPending: true},
		{name: "write held", commitPending: true, sealHeld: true, want: true},
		// The release clears the hold before commitPending; a hold alone is
		// never enough, since the step worker may be stepping.
		{name: "hold without a pending write", sealHeld: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), installVerdictWait)
			defer cancel()
			node := newFenceTestNode(1)
			node.commitPending.Store(tt.commitPending)
			node.sealHeld.Store(tt.sealHeld)
			ch := node.AwaitInstallVerdict(index)
			boundInstall(t, node, index)

			if got := node.WithdrawHeldInstall(index); got != tt.want {
				t.Fatalf("WithdrawHeldInstall = %v, want %v", got, tt.want)
			}
			installs, _ := drainedInstalls(node)
			if !tt.want {
				requireNoInstallVerdict(ctx, t, ch, "the wait of an install that is not withdrawn")
				if len(installs) != 1 {
					t.Errorf("drained %d installs, want the one still awaited", len(installs))
				}
				return
			}
			requireInstallOutcome(ctx, t, ch, InstallSuperseded, "the withdrawn install")
			if len(installs) != 0 {
				t.Errorf("drained %d installs, want none after the withdrawal", len(installs))
			}
			if node.WithdrawHeldInstall(index) {
				t.Error("a second WithdrawHeldInstall reported an install")
			}
		})
	}
}

// TestWithdrawHeldInstall_DeferredInstall: an install the step worker had
// deferred behind the pending write before the hold is not stepped when the
// worker delivers it again after the release.
func TestWithdrawHeldInstall_DeferredInstall(t *testing.T) {
	const shardID, index = uint64(1), uint64(500)
	node := newFenceTestNode(shardID)
	node.commitPending.Store(true)
	node.AwaitInstallVerdict(index)
	boundInstall(t, node, index)

	w := &stepWorker{deferredSnapshots: make(map[uint64][]proto.Message)}
	w.filterSnapshots(shardID, node, node.DrainInbox(nil))
	if n := len(w.deferredSnapshots[shardID]); n != 1 {
		t.Fatalf("%d installs deferred behind the pending write, want 1", n)
	}

	node.sealHeld.Store(true)
	if !node.WithdrawHeldInstall(index) {
		t.Fatal("the deferred install was not withdrawn")
	}
	node.sealHeld.Store(false)
	node.commitPending.Store(false)
	w.redeliverDeferredSnapshots(shardID, node)
	if installs, _ := drainedInstalls(node); len(installs) != 0 {
		t.Errorf("drained %d installs after the release, want none", len(installs))
	}
}
