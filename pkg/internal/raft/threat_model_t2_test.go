package raft

import (
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// TestThreatModelT2_HonestLeaderCommitsOnAFalseAcknowledgement checks
// docs/threat-model.md T2 against the code (#1605): Raft safety holds against
// members that crash, not against a compromised voter. An honest leader takes a
// follower's replication acknowledgement at face value, refusing only an index
// beyond its own log, so a voter that acknowledges an entry it was never sent
// makes the leader commit that current-term entry with its own durable index
// as the only other member of the quorum.
func TestThreatModelT2_HonestLeaderCommitsOnAFalseAcknowledgement(t *testing.T) {
	r := newTestRaft(1)
	electLeader(r)
	// The leader's own durable index reaches its term-opening entry; replica 2
	// and replica 3 have acknowledged nothing.
	persistLog(r)
	r.drainMessages()
	last := r.log.lastIndex()
	if term, err := r.log.term(last); err != nil || term != r.term {
		t.Fatalf("last entry term = %d, err %v; want the leader's term %d", term, err, r.term)
	}
	if r.log.committed >= last {
		t.Fatalf("committed %d already reaches %d before any follower acknowledged it", r.log.committed, last)
	}

	// Replica 2 never received or stored the entry; it acknowledges it anyway.
	if err := r.step(proto.Message{
		Type:     proto.ReplicateResp,
		From:     2,
		Term:     r.term,
		LogIndex: last,
	}); err != nil {
		t.Fatalf("step ReplicateResp: %v", err)
	}

	if got := r.remotes[2].match; got != last {
		t.Fatalf("leader set replica 2's match index to %d, want the acknowledged %d", got, last)
	}
	if r.log.committed != last {
		t.Fatalf("committed = %d, want %d: the threat model says an honest leader commits on a "+
			"compromised voter's false acknowledgement", r.log.committed, last)
	}
}
