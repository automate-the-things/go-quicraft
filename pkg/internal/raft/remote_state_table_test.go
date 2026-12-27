package raft

import (
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// TestRemoteSnapshotProbeStates is a table over the remote's state after a
// snapshot, the index a successful append response acknowledges (below, at or
// above the index the probe after the snapshot checks) and that probe (empty,
// or with entries). Each row records the remote's state after the
// acknowledgement and what the leader sends the peer when the countdown then
// runs out: the snapshot again, one more probe, or nothing.
//
// An empty probe acknowledged at the index it checks proves nothing: the
// snapshot's own acknowledgement, delayed, carries the same index. It moves
// match but leaves the retry running, and at its end the leader sends one more
// probe rather than the snapshot (#1459).
func TestRemoteSnapshotProbeStates(t *testing.T) {
	const (
		none     = "none"
		snapshot = "snapshot"
		probe    = "probe"
	)
	type setup int
	const (
		inSnapshot  setup = iota // the snapshot wait, its outcome reported
		emptyProbe               // the probe after the snapshot, carrying no entries
		fullProbe                // the probe after the snapshot, carrying entries
		replicating              // no retry at all
	)
	tests := []struct {
		name      string
		setup     setup
		offset    int // acknowledged index relative to the checked index; 3 = the last entry of the probe with entries
		wantState remoteState
		wantMatch int // relative to the checked index; the acknowledged index unless set otherwise
		wantSend  string
	}{
		{"snapshot ack below", inSnapshot, -1, remoteSnapshot, -1, none},
		{"snapshot ack at", inSnapshot, 0, remoteProbe, 0, none},
		{"snapshot ack above", inSnapshot, 1, remoteProbe, 1, none},
		{"empty probe ack below", emptyProbe, -1, remoteProbe, -1, snapshot},
		{"empty probe ack at", emptyProbe, 0, remoteProbe, 0, probe},
		{"empty probe ack above", emptyProbe, 1, remoteReplicate, 1, none},
		{"probe with entries ack below", fullProbe, -1, remoteProbe, -1, snapshot},
		{"probe with entries ack at", fullProbe, 0, remoteProbe, 0, snapshot},
		{"probe with entries ack at its last entry", fullProbe, 3, remoteReplicate, 3, none},
		{"replicate ack below", replicating, -1, remoteReplicate, -1, none},
		{"replicate ack at", replicating, 0, remoteReplicate, 0, none},
		{"replicate ack above", replicating, 1, remoteReplicate, 1, none},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ld, _ := newResendLeader(t)
			ld.checkQuorum = false
			rm := ld.remotes[1]
			wait := snapshotAckWaitMultiplier * ld.electionTimeout
			var checked uint64
			switch tt.setup {
			case inSnapshot:
				checked = 3
				rm.becomeSnapshot(checked, 1)
				rm.snapshotDone(wait)
			case emptyProbe, fullProbe:
				checked = ld.log.lastIndex()
				if tt.setup == fullProbe {
					checked = 3
				}
				rm.becomeSnapshot(checked, 1)
				rm.becomeProbe()
				ld.sendAppend(1)
				var sent []proto.Entry
				for _, m := range ld.drainMessages() {
					if m.To == 1 && m.Type == proto.Replicate {
						sent = m.Entries
					}
				}
				if (len(sent) == 0) != (tt.setup == emptyProbe) {
					t.Fatalf("probe carried %d entries", len(sent))
				}
				if tt.setup == fullProbe && sent[len(sent)-1].Index != checked+3 {
					t.Fatalf("probe ends at %d, want %d", sent[len(sent)-1].Index, checked+3)
				}
			case replicating:
				checked = 3
				rm.match = checked - 2
				rm.becomeReplicate()
			}
			if tt.setup == emptyProbe {
				// An entry beyond the checked index, so that an
				// acknowledgement above it is not beyond the leader's log.
				if err := ld.step(proto.Message{
					Type: proto.Propose, Origin: proto.OriginLocal,
					Entries: []proto.Entry{{Cmd: []byte("x")}},
				}); err != nil {
					t.Fatalf("propose: %v", err)
				}
			}
			ld.drainMessages()

			index := uint64(int(checked) + tt.offset)
			if err := ld.step(proto.Message{
				Type: proto.ReplicateResp, From: 1, To: 2, Term: ld.term, LogIndex: index,
			}); err != nil {
				t.Fatalf("ReplicateResp: %v", err)
			}
			ld.drainMessages()
			if want := uint64(int(checked) + tt.wantMatch); rm.state != tt.wantState || rm.match != want {
				t.Fatalf("after the ack at %d: remote %s, want state %s match %d",
					index, rm, tt.wantState, want)
			}

			got := none
			for range wait + 1 {
				ld.tickSnapshotWaits()
				for _, m := range ld.drainMessages() {
					if m.To != 1 || got != none {
						continue
					}
					switch m.Type {
					case proto.InstallSnapshot:
						got = snapshot
					case proto.Replicate:
						got = probe
					}
				}
			}
			if got != tt.wantSend {
				t.Fatalf("at the end of the countdown the leader sent %s, want %s (remote %s)",
					got, tt.wantSend, rm)
			}
		})
	}
}
