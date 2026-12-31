package engine

import (
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// TestStepWorker_Tick_StepsInboxBeforeCheckQuorum is the regression test for
// #309: a tick must never evaluate CheckQuorum while a reply that has already
// reached the leader's inbox sits unprocessed. Before the fix tick() ran
// before processReady drained the inbox, so a starved leader closed its
// CheckQuorum window counting a follower inactive although that follower's
// HeartbeatResp was waiting in the inbox, and stepped down with every replica
// up.
//
// The followers' replies are only ever delivered to the inbox and nothing
// but tick() runs between deliveries, so the only way the leader can see
// them is the tick stepping the inbox before it ticks raft. Both inbox paths
// are covered: the ordinary one, and commitPending, where the commit/apply
// pipeline owns the peer and processCommitPendingInbox steps the inbox.
// A reply on every tick stays green under either order, since the reply of
// the tick before is in the window too; the lateReply cases give the second
// window a single reply, delivered just before the tick that closes it.
func TestStepWorker_Tick_StepsInboxBeforeCheckQuorum(t *testing.T) {
	for _, tc := range []struct {
		name          string
		commitPending bool
		// lateReply: the followers reply on every tick of the first window
		// but its closing one, then in the second window only just before
		// its closing tick. Only a tick that steps the inbox before it
		// ticks raft counts that last reply in the window it closes.
		lateReply bool
	}{
		{name: "idle", commitPending: false},
		{name: "commitPending", commitPending: true},
		{name: "idle/lateReply", commitPending: false, lateReply: true},
		{name: "commitPending/lateReply", commitPending: true, lateReply: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			commitC := make(chan *commitItem, 64)
			stopC := make(chan struct{})
			defer close(stopC)

			sw := newStepWorker(0, time.Millisecond, newTestSender(), NewWorkSignal(1), commitC, newTestCallback(), stopC, nil)
			peer, lr := newTestVoterPeer(t, 1, 1, 3)
			cfg := config.Config{ShardID: 1, ReplicaID: 1}
			cfg.SetDefaults()
			node := NewNode(peer, newTestApplier(newTestSM()), lr, cfg, nil, "", nil)
			sw.loadNode(node)

			driveToLeader(t, peer, 1, 2)
			if tc.commitPending {
				// Hand the leader's first update to the (absent) commit
				// worker: commitPending stays set for the rest of the test.
				sw.processReady()
				drainCommitC(commitC)
				if !node.commitPending.Load() {
					t.Fatal("commitPending not set; test setup is wrong")
				}
			}
			term := peer.Term()

			// Several CheckQuorum windows (ElectionRTT ticks each). Except
			// in the lateReply cases, every tick finds a fresh HeartbeatResp
			// from both followers already in the inbox.
			window := int(cfg.ElectionRTT)
			ticks := 4 * window
			if tc.lateReply {
				ticks = 2 * window
			}
			for i := range ticks {
				// The leader's window starts at zero on becomeLeader and
				// closes on tick window, then on tick 2*window.
				n := i + 1
				if tc.lateReply && (n == window || (n > window && n < 2*window)) {
					sw.tick()
					if peer.LeaderID() != 1 {
						t.Fatalf("leader stepped down at tick %d", n)
					}
					continue
				}
				for _, from := range []uint64{2, 3} {
					node.Deliver(proto.Message{
						Type:    proto.HeartbeatResp,
						ShardID: 1,
						From:    from,
						To:      1,
						Term:    term,
					})
				}
				sw.tick()
				if peer.LeaderID() != 1 {
					t.Fatalf("leader stepped down under CheckQuorum at tick %d "+
						"with both followers' HeartbeatResp in its inbox", i+1)
				}
			}
		})
	}
}

// BenchmarkStepWorker_TickCycle measures one ticker wake on an idle leader:
// tick() (which now steps the inbox first) followed by processReady().
func BenchmarkStepWorker_TickCycle(b *testing.B) {
	commitC := make(chan *commitItem, 64)
	stopC := make(chan struct{})
	defer close(stopC)

	sw := newStepWorker(0, time.Millisecond, newTestSender(), NewWorkSignal(1), commitC, newTestCallback(), stopC, nil)
	peer, lr := newTestVoterPeer(b, 1, 1, 1)
	cfg := config.Config{ShardID: 1, ReplicaID: 1}
	cfg.SetDefaults()
	node := NewNode(peer, newTestApplier(newTestSM()), lr, cfg, nil, "", nil)
	sw.loadNode(node)
	for range 200 {
		if peer.LeaderID() == 1 {
			break
		}
		peer.Tick()
	}
	if peer.LeaderID() != 1 {
		b.Fatal("single-voter peer did not become leader")
	}
	sw.processReady()
	drainCommitC(commitC)

	b.ReportAllocs()
	for b.Loop() {
		sw.tick()
		sw.processReady()
		drainCommitC(commitC)
	}
}
