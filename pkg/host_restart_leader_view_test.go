// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package quicraft

import (
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
)

// restartViewWait bounds every wait of the tests in this file.
const restartViewWait = 20 * time.Second

// updateNodeLeader sets the leadership view of a running shard, as a notice of
// its engine node does. It does nothing for a shard the host does not have.
func (h *Host) updateNodeLeader(shardID, leaderID, term uint64) {
	v, _ := h.nodes.Load(shardID)
	if ns, ok := v.(*nodeState); ok {
		ns.updateNodeLeader(leaderID, term, h.leaderlessNow())
	}
}

// noticeRecorder records the leader and campaign events a host delivers for
// shard 1, in order. The first leader event of any other shard holds the
// listener dispatcher until release is called.
type noticeRecorder struct {
	mu      sync.Mutex
	events  []string
	held    chan struct{}
	release func()
}

func (r *noticeRecorder) add(event string, shardID uint64) {
	if shardID != 1 {
		return
	}
	r.mu.Lock()
	r.events = append(r.events, event)
	r.mu.Unlock()
}

func (r *noticeRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.events)
}

// newNoticeRecorderHost creates a host whose events rec records.
func newNoticeRecorderHost(t *testing.T) (*Host, *noticeRecorder) {
	t.Helper()
	gate := make(chan struct{})
	rec := &noticeRecorder{
		held:    make(chan struct{}),
		release: sync.OnceFunc(func() { close(gate) }),
	}
	hold := sync.OnceFunc(func() {
		close(rec.held)
		<-gate
	})
	cfg := testHostConfig(t)
	cfg.EventListener = &config.EventListener{
		OnLeaderUpdated: func(info config.LeaderInfo) {
			if info.ShardID != 1 {
				hold()
			}
			rec.add("updated", info.ShardID)
		},
		OnLeaderReady:      func(info config.LeaderInfo) { rec.add("ready", info.ShardID) },
		OnLeaderLost:       func(info config.EventShardInfo) { rec.add("lost", info.ShardID) },
		OnCampaignLaunched: func(info config.EventShardInfo) { rec.add("campaign", info.ShardID) },
	}
	h, err := NewHost(cfg, WithMemoryLogDB(), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	t.Cleanup(func() {
		rec.release()
		h.Close()
	})
	return h, rec
}

// TestRestartLeaderView_QueuedNoticeOfStoppedReplica stops a leader whose
// leader notices still wait in the listener dispatcher and starts the shard
// again. The notices are delivered while the new replica is published and not
// yet loaded into the engine, so its raft cannot have a leader: the host must
// not report one, and the listener must not hear of one. The new replica's own
// notices must still arrive.
func TestRestartLeaderView_QueuedNoticeOfStoppedReplica(t *testing.T) {
	h, rec := newNoticeRecorderHost(t)
	start := func(shardID uint64) {
		t.Helper()
		scfg := testShardConfig(shardID, 1)
		scfg.CheckQuorum = config.BoolPtr(false)
		if err := h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false, testCreateFunc, scfg); err != nil {
			t.Fatalf("StartShard(%d): %v", shardID, err)
		}
	}
	start(2)
	select {
	case <-rec.held:
	case <-time.After(restartViewWait):
		t.Fatal("fixture: no leader notice of shard 2 reached the listener")
	}

	// waitForLeader returns once the no-op of the term has applied. The step
	// worker publishes the leader before it hands that entry on, so the
	// notice is in the queue by then.
	start(1)
	waitForLeader(t, h, 1)
	if err := h.StopShard(1); err != nil {
		t.Fatalf("StopShard: %v", err)
	}
	if got := rec.snapshot(); len(got) != 0 {
		t.Fatalf("fixture: events %v delivered while the dispatcher was held", got)
	}

	checked := false
	testHookStartShardBeforeLoad = func(uint64) {
		testHookStartShardBeforeLoad = nil
		checked = true
		rec.release()
		delivered := make(chan struct{})
		if !h.engine.DispatchListener(func() { close(delivered) }) {
			t.Error("fixture: the listener queue is full")
			return
		}
		select {
		case <-delivered:
		case <-time.After(restartViewWait):
			t.Error("the queued notices were not delivered")
			return
		}
		leaderID, term, isLeader, ready := testLoadNode(h, 1).leaderTermReady()
		if leaderID != 0 || term != 0 || isLeader || ready {
			t.Errorf("view of the restarted replica = (leader %d, term %d, isLeader %v, ready %v) before raft ran, want none",
				leaderID, term, isLeader, ready)
		}
		if info, err := h.ShardInfo(1); err != nil || info.IsLeader || info.LeaderID != 0 {
			t.Errorf("ShardInfo before raft ran = %+v, %v, want no leader", info, err)
		}
		if got := rec.snapshot(); len(got) != 0 {
			t.Errorf("events of the stopped replica reached the listener as the new one's: %v", got)
		}
	}
	t.Cleanup(func() { testHookStartShardBeforeLoad = nil })
	start(1)
	if !checked {
		t.Fatal("fixture: the start did not reach the hook")
	}

	want := []string{"updated", "ready"}
	if !waitUntil(restartViewWait, func() bool { return len(rec.snapshot()) >= len(want) }) {
		t.Fatalf("events of the restarted replica = %v, want %v", rec.snapshot(), want)
	}
	if got := rec.snapshot(); !slices.Equal(got, want) {
		t.Errorf("events of the restarted replica = %v, want %v", got, want)
	}
	if info, err := h.ShardInfo(1); err != nil || !info.IsLeader {
		t.Errorf("ShardInfo after the election = %+v, %v, want the leader", info, err)
	}
}

// TestRestartLeaderView_NoticeOfOtherStart delivers every kind of notice made
// for a stopped start of replica 1 while its next start runs, and after the
// shard is gone. None may change the view, reach the listener or fail the
// pending proposal of the running replica. The same notices made for the
// running start are applied.
func TestRestartLeaderView_NoticeOfOtherStart(t *testing.T) {
	stopped, running := &raft.Peer{}, &raft.Peer{}
	for _, tc := range []struct {
		name   string
		notice func(cb *hostEngineCallback, peer *raft.Peer)
		// leader, term and ready are the view after the running start's own
		// notice, events what the listener hears of it.
		leader, term uint64
		ready        bool
		events       []string
		fails        bool
	}{
		{"this replica leads", func(cb *hostEngineCallback, p *raft.Peer) { cb.OnLeaderUpdated(p, 1, 1, 4) },
			1, 4, false, []string{"updated"}, false},
		{"another replica leads", func(cb *hostEngineCallback, p *raft.Peer) { cb.OnLeaderUpdated(p, 1, 3, 4) },
			3, 4, false, []string{"updated"}, true},
		{"no leader", func(cb *hostEngineCallback, p *raft.Peer) { cb.OnLeaderUpdated(p, 1, 0, 4) },
			0, 4, false, []string{"updated"}, true},
		{"read-ready", func(cb *hostEngineCallback, p *raft.Peer) { cb.OnLeaderReady(p, 1, 1, 2, 3) },
			2, 3, true, []string{"ready"}, false},
		{"campaign", func(cb *hostEngineCallback, p *raft.Peer) { cb.OnCampaignLaunched(p, 1, 1, 4) },
			2, 3, false, []string{"campaign"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, rec := newNoticeRecorderHost(t)
			cb := &hostEngineCallback{h: h}
			tc.notice(cb, stopped)
			if got := rec.snapshot(); len(got) != 0 {
				t.Errorf("events %v for a shard the host does not have, want none", got)
			}

			addTestNodeState(h, 1, 1)
			ns := testLoadNode(h, 1)
			ns.peer = running
			t.Cleanup(func() { ns.peer = nil })
			// The running replica follows replica 2 in term 3.
			h.updateNodeLeader(1, 2, 3)
			rs := newRequestState(NewRequestStatePool(), 100, time.Time{}, true)
			ns.pendingProposals.Store(uint64(100), &pendingProposal{rs: rs})
			h.addPendingOp()

			tc.notice(cb, stopped)
			assertMirror(t, ns, 2, 3, false)
			if got := rec.snapshot(); len(got) != 0 {
				t.Errorf("events %v for a notice of the stopped start, want none", got)
			}
			if _, pending := ns.pendingProposals.Load(uint64(100)); !pending {
				t.Error("a notice of the stopped start failed a proposal of the running one")
			}

			tc.notice(cb, running)
			assertMirror(t, ns, tc.leader, tc.term, tc.ready)
			if got := rec.snapshot(); !slices.Equal(got, tc.events) {
				t.Errorf("events %v for a notice of the running start, want %v", got, tc.events)
			}
			if _, pending := ns.pendingProposals.Load(uint64(100)); pending == tc.fails {
				t.Errorf("proposal pending = %v after a notice of the running start, want %v", pending, !tc.fails)
			}
		})
	}
}
