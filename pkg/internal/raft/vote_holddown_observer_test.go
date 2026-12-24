package raft

import (
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// observerHoldDownMembership lists voters 1, 2, 3 and this replica, 4, as an
// observer: the configuration a replica holds before it learns its promotion.
func observerHoldDownMembership() proto.Membership {
	return proto.Membership{
		Addresses: map[uint64]string{1: "addr1", 2: "addr2", 3: "addr3"},
		Observers: map[uint64]string{4: "addr4"},
	}
}

// newHoldDownObserver builds replica 4 as a LeaseRead observer from state,
// with its clock at t0 and its hold-down anchored there. The tick interval is
// not set.
func newHoldDownObserver(t *testing.T, state proto.State, t0 time.Time) *raft {
	t.Helper()
	cfg := raftTestCfgPreVote(1, 4, true)
	cfg.IsObserver = true
	cfg.LeaseRead = true
	lr := newTestLogReader(nil, state)
	lr.membership = observerHoldDownMembership()
	r, err := newRaft(cfg, lr)
	if err != nil {
		t.Fatalf("newRaft: %v", err)
	}
	if !r.isObserver {
		t.Fatal("fixture: replica 4 is not an observer")
	}
	r.now = func() time.Time { return t0 }
	r.voteHoldStart = t0
	return r
}

// observerVoteReply sends r a (pre-)vote request from voter 2 for the next
// term, with a log newer than r's, and returns r's one reply to it.
func observerVoteReply(t *testing.T, r *raft, preVote bool) proto.Message {
	t.Helper()
	req := proto.Message{
		Type:     proto.RequestVote,
		From:     2,
		Term:     r.term + 1,
		LogTerm:  r.term + 1,
		LogIndex: r.log.lastIndex() + 10,
	}
	want := proto.RequestVoteResp
	if preVote {
		req.Type = proto.RequestPreVote
		want = proto.RequestPreVoteResp
	}
	if err := r.step(req); err != nil {
		t.Fatalf("step(%s): %v", proto.MessageTypeName(req.Type), err)
	}
	var replies []proto.Message
	for _, m := range r.drainMessages() {
		if m.Type == want && m.To == 2 {
			replies = append(replies, m)
		}
	}
	if len(replies) != 1 {
		t.Fatalf("expected one %s to candidate 2, got %d", proto.MessageTypeName(want), len(replies))
	}
	return replies[0]
}

// checkObserverVotes asks r for a pre-vote and then a vote, and fails unless
// both are refused (refuse) or both granted.
func checkObserverVotes(t *testing.T, r *raft, refuse bool, when string) {
	t.Helper()
	for _, preVote := range []bool{true, false} {
		resp := observerVoteReply(t, r, preVote)
		if resp.Reject != refuse {
			t.Fatalf("%s: %s reject = %v, want %v", when,
				proto.MessageTypeName(resp.Type), resp.Reject, refuse)
		}
	}
}

// TestVoteHoldDown_LeaseReadObserverEndsAfterElectionSpan: a LeaseRead
// observer promises no vote window, but its hold-down must still end. It
// refuses a known voter with a newer log inside one election span and grants
// it after.
func TestVoteHoldDown_LeaseReadObserverEndsAfterElectionSpan(t *testing.T) {
	quietLogs(t)
	t0 := time.Unix(1_700_000_000, 0)
	r := newHoldDownObserver(t, proto.State{Term: holdDownTestTerm}, t0)
	r.setTickInterval(testLeaseTick)
	span := r.electionSpan
	if span <= 0 {
		t.Fatal("fixture: no election span after setTickInterval")
	}
	if w := r.voteWindow(); w != 0 {
		t.Fatalf("an observer promised a vote window of %d", w)
	}
	if got := r.hardState().VoteWindow; got != 0 {
		t.Fatalf("an observer recorded a vote window of %d", got)
	}

	advanceLeaseClock(r, span-time.Millisecond)
	checkObserverVotes(t, r, true, "inside one election span")

	advanceLeaseClock(r, time.Millisecond)
	checkObserverVotes(t, r, false, "after one election span")
	if got := r.hardState().VoteWindow; got != 0 {
		t.Fatalf("an observer recorded a vote window of %d after its hold-down", got)
	}
}

// TestVoteHoldDown_RestartedObserverHonoursRecordedWindow: an observer that
// restarts with a window recorded from before the restart (it was a voter, or
// was promoted and demoted) holds until that window ends, however much longer
// than one election span it is.
func TestVoteHoldDown_RestartedObserverHonoursRecordedWindow(t *testing.T) {
	quietLogs(t)
	t0 := time.Unix(1_700_000_000, 0)
	probe := newHoldDownObserver(t, proto.State{}, t0)
	probe.setTickInterval(testLeaseTick)
	owed := 3 * probe.electionSpan

	r := newHoldDownObserver(t, proto.State{Term: holdDownTestTerm, VoteWindow: uint64(owed)}, t0)
	r.setTickInterval(testLeaseTick)
	if r.voteHoldDuration != owed {
		t.Fatalf("hold-down lasts %v, want the recorded %v", r.voteHoldDuration, owed)
	}

	advanceLeaseClock(r, owed-time.Millisecond)
	checkObserverVotes(t, r, true, "inside the recorded window")

	advanceLeaseClock(r, time.Millisecond)
	checkObserverVotes(t, r, false, "after the recorded window")
}

// TestVoteHoldDown_ObserverWithShorterRecordedWindowHoldsForElectionSpan
// checks that a restarted LeaseRead observer whose recorded window is shorter
// than one election span still holds votes down for the full span: the hold
// lasts the longer of the recorded window and the span.
func TestVoteHoldDown_ObserverWithShorterRecordedWindowHoldsForElectionSpan(t *testing.T) {
	quietLogs(t)
	t0 := time.Unix(1_700_000_000, 0)
	probe := newHoldDownObserver(t, proto.State{}, t0)
	probe.setTickInterval(testLeaseTick)
	span := probe.electionSpan
	if span <= 0 {
		t.Fatal("fixture: no election span after setTickInterval")
	}
	owed := span / 2

	r := newHoldDownObserver(t, proto.State{Term: holdDownTestTerm, VoteWindow: uint64(owed)}, t0)
	r.setTickInterval(testLeaseTick)
	if r.voteHoldDuration != span {
		t.Fatalf("hold-down lasts %v, want one election span %v", r.voteHoldDuration, span)
	}

	advanceLeaseClock(r, owed)
	checkObserverVotes(t, r, true, "after the recorded window, inside one election span")

	advanceLeaseClock(r, span-owed-time.Millisecond)
	checkObserverVotes(t, r, true, "inside one election span")

	advanceLeaseClock(r, time.Millisecond)
	checkObserverVotes(t, r, false, "after one election span")
	if got := r.hardState().VoteWindow; got != 0 {
		t.Fatalf("an observer recorded a vote window of %d after its hold-down", got)
	}
}

// TestVoteHoldDown_UnpromotedReplicaLetsTheShardElect: voters 1, 2, 3 and
// replica 4, promoted in their configuration but still an observer in its
// own because the promotion has not reached it. Once leader 1 stops, 2 and 3
// need 4's vote for a quorum of the four voters; a hold-down on 4 that never
// ends would leave the shard without a leader.
func TestVoteHoldDown_UnpromotedReplicaLetsTheShardElect(t *testing.T) {
	quietLogs(t)
	clock := &holdDownClock{t: time.Unix(1_700_000_000, 0)}
	s := &holdDownShard{
		t: t, clock: clock, nodes: map[uint64]*raft{}, cut: map[[2]uint64]bool{},
		configure: func(id uint64, cfg *config.Config) { cfg.IsObserver = id == 4 },
	}
	voters := map[uint64]string{1: "addr1", 2: "addr2", 3: "addr3", 4: "addr4"}
	for id := uint64(1); id <= 3; id++ {
		s.nodes[id] = s.construct(id, newTestLogReaderWithMembership(voters))
	}
	lr4 := newTestLogReader(nil, proto.State{})
	lr4.membership = observerHoldDownMembership()
	s.nodes[4] = s.construct(4, lr4)
	if !s.nodes[4].isObserver {
		t.Fatal("fixture: replica 4 is not an observer")
	}

	// The shard has been running longer than the voters' hold-down.
	clock.advance(s.nodes[1].voteHoldDuration)

	s.nodes[1].startElection()
	s.route()
	if got := s.leaders(); len(got) != 1 || got[0] != 1 {
		t.Fatalf("expected replica 1 to lead, leaders = %v", got)
	}

	// Leader 1 stops.
	delete(s.nodes, 1)

	elected := uint64(0)
	for step := 0; step < 400 && elected == 0; step++ {
		clock.advance(testLeaseTick / 4)
		if step%4 == 3 {
			for _, id := range []uint64{2, 3, 4} {
				s.nodes[id].tickFunc(s.nodes[id])
			}
		}
		s.route()
		for _, id := range s.leaders() {
			if id == 4 {
				t.Fatal("replica 4 leads while it is an observer in its own configuration")
			}
			elected = id
		}
	}
	if elected == 0 {
		t.Fatalf("no leader elected %v after leader 1 stopped: replica 4 never ended its hold-down",
			100*testLeaseTick)
	}
	if !s.nodes[4].isObserver {
		t.Fatal("fixture: replica 4 learned its promotion; the test would prove nothing")
	}
}

// TestVoteHoldDown_ObserverWithUnknownTickKeepsHolding: a LeaseRead observer
// whose tick interval is not yet known has no election span to size its
// hold-down by, and owes no recorded window, so it keeps refusing votes
// however long it runs.
func TestVoteHoldDown_ObserverWithUnknownTickKeepsHolding(t *testing.T) {
	quietLogs(t)
	t0 := time.Unix(1_700_000_000, 0)
	r := newHoldDownObserver(t, proto.State{Term: holdDownTestTerm}, t0)
	if r.electionSpan != 0 || r.voteHoldDuration != 0 {
		t.Fatalf("fixture: span %v, hold-down %v, want both unknown", r.electionSpan, r.voteHoldDuration)
	}
	advanceLeaseClock(r, time.Hour)
	checkObserverVotes(t, r, true, "an hour in, tick interval unknown")
}

// TestVoteHoldDown_TransferHintDoesNotPassObserverHoldDown: a vote request
// carrying the leadership-transfer hint (Hint == From) is refused by an
// observer inside its hold-down like any other, and granted after it.
func TestVoteHoldDown_TransferHintDoesNotPassObserverHoldDown(t *testing.T) {
	quietLogs(t)
	t0 := time.Unix(1_700_000_000, 0)
	r := newHoldDownObserver(t, proto.State{Term: holdDownTestTerm}, t0)
	r.setTickInterval(testLeaseTick)
	reply := func(when string) proto.Message {
		t.Helper()
		if err := r.step(proto.Message{
			Type:     proto.RequestVote,
			From:     2,
			Hint:     2,
			Term:     r.term + 1,
			LogTerm:  r.term + 1,
			LogIndex: r.log.lastIndex() + 10,
		}); err != nil {
			t.Fatalf("%s: step(RequestVote): %v", when, err)
		}
		var replies []proto.Message
		for _, m := range r.drainMessages() {
			if m.Type == proto.RequestVoteResp && m.To == 2 {
				replies = append(replies, m)
			}
		}
		if len(replies) != 1 {
			t.Fatalf("%s: expected one RequestVoteResp to 2, got %d", when, len(replies))
		}
		return replies[0]
	}

	advanceLeaseClock(r, r.electionSpan-time.Millisecond)
	if resp := reply("inside the hold-down"); !resp.Reject {
		t.Fatal("a transfer-hinted vote passed the observer's hold-down")
	}
	advanceLeaseClock(r, time.Millisecond)
	if resp := reply("after the hold-down"); resp.Reject {
		t.Fatal("a transfer-hinted vote was refused after the observer's hold-down")
	}
}

// TestVoteHoldDown_ObserverPromotedAfterHoldDownRecordsWindow: an observer
// promoted once its hold-down has ended records the vote window it now
// promises in the hard state before it sends its first ack, so the promise is
// durable before any leader can count it.
func TestVoteHoldDown_ObserverPromotedAfterHoldDownRecordsWindow(t *testing.T) {
	quietLogs(t)
	t0 := time.Unix(1_700_000_000, 0)
	r := newHoldDownObserver(t, proto.State{Term: holdDownTestTerm}, t0)
	r.setTickInterval(testLeaseTick)
	advanceLeaseClock(r, r.electionSpan)
	if r.voteHeldDown() || !r.voteHoldOver {
		t.Fatal("fixture: the observer's hold-down has not ended")
	}
	if got := r.hardState().VoteWindow; got != 0 {
		t.Fatalf("an observer recorded a vote window of %d", got)
	}

	r.setObserver(false)
	want := r.voteWindow()
	if want == 0 {
		t.Fatal("fixture: the promoted voter promises no window")
	}
	if got := r.hardState().VoteWindow; got != want {
		t.Fatalf("hard state VoteWindow = %d after the promotion, before any ack, want %d", got, want)
	}
	// Later ticks do not lower it while it is the current promise.
	advanceLeaseClock(r, 10*r.electionSpan)
	if r.voteHeldDown() {
		t.Fatal("the promoted voter still holds votes down ten election spans after its hold-down ended")
	}
	if got := r.hardState().VoteWindow; got != want {
		t.Fatalf("hard state VoteWindow = %d after the hold-down, want %d", got, want)
	}
}

// TestVoteHoldDown_DemotionKeepsRunningPromiseRecorded: a voter that acks
// late in its own post-restart hold-down and is then demoted to observer
// still owes the window that ack promised when the hold-down ends; the hard
// state must keep carrying it until the promise has run out, or a second
// restart inside it would grant votes the leader's lease still counts on.
func TestVoteHoldDown_DemotionKeepsRunningPromiseRecorded(t *testing.T) {
	quietLogs(t)
	r := newRestartedReplica(t, 3, true, true)
	span := r.electionSpan
	window := r.voteWindow()
	if span <= 0 || window == 0 || r.voteHoldDuration != span {
		t.Fatalf("fixture: span %v, window %d, hold-down %v", span, window, r.voteHoldDuration)
	}

	advanceLeaseClock(r, span-time.Millisecond)
	if err := r.step(proto.Message{Type: proto.Heartbeat, From: 1, Term: r.term}); err != nil {
		t.Fatalf("heartbeat: %v", err)
	}
	acks := collectMessages(r, proto.HeartbeatResp)
	if len(acks) != 1 || acks[0].LogTerm != window {
		t.Fatalf("acks = %+v, want one promising %d", acks, window)
	}
	r.setObserver(true)
	if r.voteWindow() != 0 {
		t.Fatal("fixture: the demoted replica still promises a window")
	}

	advanceLeaseClock(r, 2*time.Millisecond)
	if r.voteHeldDown() {
		t.Fatal("hold-down still running past its end")
	}
	if !r.votePromised() {
		t.Fatal("fixture: the late ack's promise has already run out")
	}
	if got := r.hardState().VoteWindow; got != window {
		t.Fatalf("hard state VoteWindow = %d while the promise runs, want %d", got, window)
	}

	advanceLeaseClock(r, span)
	r.voteHeldDown()
	if r.votePromised() {
		t.Fatal("fixture: the promise still runs")
	}
	if got := r.hardState().VoteWindow; got != 0 {
		t.Fatalf("hard state VoteWindow = %d once the promise has run out, want 0", got)
	}
}

// ackLeaderHeartbeat steps a heartbeat from leader 1 of r's term into r and
// fails the test unless r acks it with one HeartbeatResp promising want.
func ackLeaderHeartbeat(t *testing.T, r *raft, want uint64) {
	t.Helper()
	if err := r.step(proto.Message{Type: proto.Heartbeat, From: 1, Term: r.term}); err != nil {
		t.Fatalf("heartbeat: %v", err)
	}
	acks := collectMessages(r, proto.HeartbeatResp)
	r.msgs = nil
	if len(acks) != 1 || acks[0].LogTerm != want {
		t.Fatalf("acks = %+v, want one promising %d", acks, want)
	}
}

// TestVoteHoldDown_RenewedPromiseLowersLongerRecord pins that a follower
// restarted into a shorter election timeout lowers the longer window an
// earlier incarnation recorded even though its live leader renews its
// promise on every heartbeat, so a later restart waits for the window it
// promises now and not for the old one.
func TestVoteHoldDown_RenewedPromiseLowersLongerRecord(t *testing.T) {
	quietLogs(t)
	owed := 10 * testLeaseTick
	cfg := raftTestCfgPreVote(1, 2, false)
	cfg.LeaseRead = true
	cfg.ElectionRTT = 5
	r := newReplicaOwing(t, cfg, owed)
	window := r.voteWindow()
	if window != uint64(5*testLeaseTick) || r.voteHoldDuration != owed {
		t.Fatalf("fixture: window %d, hold-down %v", window, r.voteHoldDuration)
	}

	advanceLeaseClock(r, owed-time.Millisecond)
	ackLeaderHeartbeat(t, r, window)
	for i := 0; i < 4; i++ {
		advanceLeaseClock(r, testLeaseTick)
		ackLeaderHeartbeat(t, r, window)
		if r.voteHeldDown() {
			t.Fatal("hold-down still running past the owed window")
		}
	}
	if !r.votePromised() {
		t.Fatal("fixture: the renewed promise has run out")
	}
	if got := r.hardState().VoteWindow; got != window {
		t.Fatalf("hard state VoteWindow = %d while promises go on, want %d", got, window)
	}
}

// TestVoteHoldDown_DemotionAfterHoldDownLowersRecord pins that a voter
// demoted to observer after its hold-down has ended keeps the window its
// last ack promised recorded while that promise runs, and lowers the record
// to nothing once it has run out.
func TestVoteHoldDown_DemotionAfterHoldDownLowersRecord(t *testing.T) {
	quietLogs(t)
	r := newRestartedReplica(t, 3, true, true)
	span := r.electionSpan
	window := r.voteWindow()
	if span <= 0 || window == 0 {
		t.Fatalf("fixture: span %v, window %d", span, window)
	}

	advanceLeaseClock(r, r.voteHoldDuration)
	if r.voteHeldDown() {
		t.Fatal("hold-down still running past its end")
	}
	ackLeaderHeartbeat(t, r, window)
	r.setObserver(true)
	if r.voteWindow() != 0 {
		t.Fatal("fixture: the demoted replica still promises a window")
	}

	advanceLeaseClock(r, span-time.Millisecond)
	r.voteHeldDown()
	if !r.votePromised() {
		t.Fatal("fixture: the last ack's promise has already run out")
	}
	if got := r.hardState().VoteWindow; got != window {
		t.Fatalf("hard state VoteWindow = %d while the promise runs, want %d", got, window)
	}

	advanceLeaseClock(r, time.Millisecond)
	r.voteHeldDown()
	if r.votePromised() {
		t.Fatal("fixture: the promise still runs")
	}
	if got := r.hardState().VoteWindow; got != 0 {
		t.Fatalf("hard state VoteWindow = %d once the promise has run out, want 0", got)
	}
}
