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

package raft

import (
	"bytes"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// limitsLeader returns replica 1 of a three-node shard, elected leader, whose
// config carries the given payload limits and compression setting.
func limitsLeader(t *testing.T, maxProposal, maxEntry uint64, ct config.CompressionType) *raft {
	t.Helper()
	cfg := raftTestCfg(1, 1)
	cfg.MaxProposalPayloadSize = maxProposal
	cfg.MaxEntrySize = maxEntry
	cfg.EntryCompressionType = ct
	r, err := newRaft(cfg, newTestLogReaderWithMembership(map[uint64]string{
		1: "addr1", 2: "addr2", 3: "addr3",
	}))
	if err != nil {
		t.Fatalf("newRaft: %v", err)
	}
	electLeader(r)
	if r.state != leader {
		t.Fatalf("replica 1 is %v, want leader", r.state)
	}
	return r
}

// limitsPropose builds a local or follower-forwarded Propose for r.
func limitsPropose(r *raft, remote bool, entries []proto.Entry) proto.Message {
	msg := proto.Message{
		Type: proto.Propose, From: r.replicaID, To: r.replicaID,
		Origin: proto.OriginLocal, Entries: entries,
	}
	if remote {
		msg.From = 2
		msg.Term = r.term
		msg.Origin = proto.OriginRemote
	}
	return msg
}

// TestLeaderPropose_PayloadLimit pins that the leader validates a proposal's
// payload against min(MaxProposalPayloadSize, MaxEntrySize) (whichever are
// set) before append, as the host validates a local proposal: an entry at the
// limit is appended, an entry one byte over it is refused with
// ErrEntryTooLarge and the whole batch leaves the log unchanged, local or
// follower-forwarded, with and without entry compression.
func TestLeaderPropose_PayloadLimit(t *testing.T) {
	cases := []struct {
		name        string
		maxProposal uint64
		maxEntry    uint64
		limit       int
	}{
		{"proposal-below-entry", 64, 128, 64},
		{"entry-below-proposal", 128, 64, 64},
		{"proposal-only", 64, 0, 64},
		{"entry-only", 0, 64, 64},
	}
	for _, ct := range []config.CompressionType{config.NoCompression, config.Snappy} {
		for _, remote := range []bool{false, true} {
			for _, tc := range cases {
				r := limitsLeader(t, tc.maxProposal, tc.maxEntry, ct)
				last := r.log.lastIndex()
				msgs := len(r.msgs)
				over := bytes.Repeat([]byte("a"), tc.limit+1)
				err := r.step(limitsPropose(r, remote, []proto.Entry{
					{Type: proto.EntryNormal, Cmd: []byte("small")},
					{Type: proto.EntryNormal, Cmd: over},
				}))
				if !errors.Is(err, ErrEntryTooLarge) {
					t.Fatalf("ct=%v remote=%v %s: step returned %v, want ErrEntryTooLarge", ct, remote, tc.name, err)
				}
				if got := r.log.lastIndex(); got != last {
					t.Fatalf("ct=%v remote=%v %s: lastIndex %d -> %d on a refused batch", ct, remote, tc.name, last, got)
				}
				if len(r.msgs) != msgs {
					t.Fatalf("ct=%v remote=%v %s: %d messages queued on a refused batch", ct, remote, tc.name, len(r.msgs)-msgs)
				}

				at := bytes.Repeat([]byte("a"), tc.limit)
				if err := r.step(limitsPropose(r, remote, []proto.Entry{{Type: proto.EntryNormal, Cmd: at}})); err != nil {
					t.Fatalf("ct=%v remote=%v %s: entry at the limit refused: %v", ct, remote, tc.name, err)
				}
				if got := r.log.lastIndex(); got != last+1 {
					t.Fatalf("ct=%v remote=%v %s: lastIndex %d -> %d, want %d", ct, remote, tc.name, last, got, last+1)
				}
			}
		}
	}
}

// TestLeaderPropose_PayloadLimitUnset pins that a config with neither limit
// set leaves the wire maximum as the only bound: a payload far above the
// limits used elsewhere in these tests is appended.
func TestLeaderPropose_PayloadLimitUnset(t *testing.T) {
	r := limitsLeader(t, 0, 0, config.NoCompression)
	last := r.log.lastIndex()
	if err := r.step(limitsPropose(r, true, []proto.Entry{{Type: proto.EntryNormal, Cmd: make([]byte, 4096)}})); err != nil {
		t.Fatalf("step returned %v, want nil", err)
	}
	if got := r.log.lastIndex(); got != last+1 {
		t.Fatalf("lastIndex %d -> %d, want %d", last, got, last+1)
	}
}

// TestLeaderPropose_ConfigChangeNotHeldToPayloadLimit pins that the proposal
// payload limit is an application limit: a membership change, which carries
// its own field limits, is appended under a payload limit smaller than any
// encoded ConfigChange, local or follower-forwarded.
func TestLeaderPropose_ConfigChangeNotHeldToPayloadLimit(t *testing.T) {
	const limit = 63
	for _, remote := range []bool{false, true} {
		r := limitsLeader(t, limit, 0, config.NoCompression)
		cmd := testConfigChangeCmd(4)
		if len(cmd) <= limit {
			t.Fatalf("encoded config change is %d bytes, want more than %d", len(cmd), limit)
		}
		last := r.log.lastIndex()
		if err := r.step(limitsPropose(r, remote, []proto.Entry{{Type: proto.EntryConfigChange, Cmd: cmd}})); err != nil {
			t.Fatalf("remote=%v: config change refused: %v", remote, err)
		}
		if got := r.log.lastIndex(); got != last+1 {
			t.Fatalf("remote=%v: lastIndex %d -> %d, want %d", remote, last, got, last+1)
		}
		if !r.pendingConfigChange {
			t.Fatalf("remote=%v: appended config change did not arm pendingConfigChange", remote)
		}
	}
}
