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
	commitOwnTermEntry(t, r)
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
// limit is appended, an entry one byte over it is refused alone with
// ErrEntryTooLarge while its batch's other entries are appended, local or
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
				over := bytes.Repeat([]byte("a"), tc.limit+1)
				err := r.step(limitsPropose(r, remote, []proto.Entry{
					{Key: 1, Type: proto.EntryNormal, Cmd: []byte("small")},
					{Key: 2, Type: proto.EntryNormal, Cmd: over},
				}))
				var refused *ProposalEntriesRefusedError
				if !errors.As(err, &refused) || !errors.Is(err, ErrEntryTooLarge) {
					t.Fatalf("ct=%v remote=%v %s: step returned %v, want a *ProposalEntriesRefusedError wrapping ErrEntryTooLarge", ct, remote, tc.name, err)
				}
				// The over-limit entry is refused alone; the small one is
				// appended.
				if len(refused.Refused) != 1 || refused.Refused[0].Entry.Key != 2 {
					t.Fatalf("ct=%v remote=%v %s: refused %+v, want only key 2", ct, remote, tc.name, refused.Refused)
				}
				if got := r.log.lastIndex(); got != last+1 {
					t.Fatalf("ct=%v remote=%v %s: lastIndex %d -> %d, want %d: only the over-limit entry is refused", ct, remote, tc.name, last, got, last+1)
				}
				if ents, eerr := r.log.entries(last+1, last+2, ^uint64(0)); eerr != nil || len(ents) != 1 || ents[0].Key != 1 {
					t.Fatalf("ct=%v remote=%v %s: appended %+v (%v), want key 1", ct, remote, tc.name, ents, eerr)
				}
				last++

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

// TestLeaderPropose_InvalidEntryRefusedAlone pins that the leader refuses an
// invalid entry alone: given a batch of three entries whose middle one carries
// a Type bit outside proto.EntryTypeMask or a payload over the limit, it
// appends the first and third, in order, and returns a
// *ProposalEntriesRefusedError naming only the middle entry, with the
// entry's own refusal, local or follower-forwarded.
func TestLeaderPropose_InvalidEntryRefusedAlone(t *testing.T) {
	const limit = 64
	cases := []struct {
		name string
		bad  proto.Entry
		want error
	}{
		{"reserved-type-bit", proto.Entry{Key: 2, Type: proto.EntryNormal | proto.EntryCompressFlag, Cmd: []byte("b")}, ErrReservedEntryType},
		{"over-limit", proto.Entry{Key: 2, Type: proto.EntryNormal, Cmd: bytes.Repeat([]byte("b"), limit+1)}, ErrEntryTooLarge},
	}
	for _, remote := range []bool{false, true} {
		for _, tc := range cases {
			r := limitsLeader(t, limit, 0, config.NoCompression)
			last := r.log.lastIndex()
			err := r.step(limitsPropose(r, remote, []proto.Entry{
				{Key: 1, Type: proto.EntryNormal, Cmd: []byte("a")},
				tc.bad,
				{Key: 3, Type: proto.EntryNormal, Cmd: []byte("c")},
			}))
			var refused *ProposalEntriesRefusedError
			if !errors.As(err, &refused) {
				t.Fatalf("remote=%v %s: step returned %v, want *ProposalEntriesRefusedError", remote, tc.name, err)
			}
			if !errors.Is(err, tc.want) {
				t.Fatalf("remote=%v %s: step returned %v, want it to wrap %v", remote, tc.name, err, tc.want)
			}
			if len(refused.Refused) != 1 || refused.Refused[0].Entry.Key != 2 || !errors.Is(refused.Refused[0].Err, tc.want) {
				t.Fatalf("remote=%v %s: refused %+v, want only key 2 with %v", remote, tc.name, refused.Refused, tc.want)
			}
			if got := r.log.lastIndex(); got != last+2 {
				t.Fatalf("remote=%v %s: lastIndex %d -> %d, want %d", remote, tc.name, last, got, last+2)
			}
			ents, err := r.log.entries(last+1, last+3, ^uint64(0))
			if err != nil {
				t.Fatalf("remote=%v %s: entries: %v", remote, tc.name, err)
			}
			if len(ents) != 2 || ents[0].Key != 1 || ents[1].Key != 3 {
				t.Fatalf("remote=%v %s: appended %+v, want keys 1 and 3", remote, tc.name, ents)
			}
		}
	}
}

// TestLeaderPropose_ConfigChangeTrailingBytesRefused pins (#1547) that the
// payload-limit exemption covers a valid membership encoding only: a
// config change whose Cmd carries bytes past the decoded change is refused
// with ErrConfigChangeUnmarshal, local or follower-forwarded, and nothing is
// appended.
func TestLeaderPropose_ConfigChangeTrailingBytesRefused(t *testing.T) {
	// The limit admits the whole command, so the decoder alone refuses it.
	const limit = 1 << 20
	for _, remote := range []bool{false, true} {
		r := limitsLeader(t, limit, 0, config.NoCompression)
		cmd := append(testConfigChangeCmd(4), bytes.Repeat([]byte("x"), 4096)...)
		last := r.log.lastIndex()
		err := r.step(limitsPropose(r, remote, []proto.Entry{{Key: 1, Type: proto.EntryConfigChange, Cmd: cmd}}))
		if !errors.Is(err, ErrConfigChangeUnmarshal) {
			t.Fatalf("remote=%v: step returned %v, want ErrConfigChangeUnmarshal", remote, err)
		}
		if got := r.log.lastIndex(); got != last {
			t.Fatalf("remote=%v: lastIndex %d -> %d, want unchanged", remote, last, got)
		}
		if r.pendingConfigChange {
			t.Fatalf("remote=%v: a refused config change armed pendingConfigChange", remote)
		}
	}
}

// TestLeaderPropose_ConfigChangeTrailingBytesSizeChecked pins that a
// membership command is exempt from the payload limit only when the
// propose-time decoder consumes all of it: one with trailing bytes is held
// to the limit like an application entry, pending change or not.
func TestLeaderPropose_ConfigChangeTrailingBytesSizeChecked(t *testing.T) {
	const limit = 63
	for _, remote := range []bool{false, true} {
		for _, pending := range []bool{false, true} {
			r := limitsLeader(t, limit, 0, config.NoCompression)
			if pending {
				if err := r.step(limitsPropose(r, remote, []proto.Entry{{Type: proto.EntryConfigChange, Cmd: testConfigChangeCmd(5)}})); err != nil {
					t.Fatalf("remote=%v: first config change refused: %v", remote, err)
				}
			}
			cmd := append(testConfigChangeCmd(4), bytes.Repeat([]byte("x"), 4096)...)
			last := r.log.lastIndex()
			err := r.step(limitsPropose(r, remote, []proto.Entry{{Key: 1, Type: proto.EntryConfigChange, Cmd: cmd}}))
			if !errors.Is(err, ErrEntryTooLarge) {
				t.Fatalf("remote=%v pending=%v: step returned %v, want ErrEntryTooLarge", remote, pending, err)
			}
			if got := r.log.lastIndex(); got != last {
				t.Fatalf("remote=%v pending=%v: lastIndex %d -> %d, want unchanged", remote, pending, last, got)
			}
		}
	}
}

// TestLeaderPropose_ConfigChangeRefusedAlone pins (#1547) that a membership
// change refused because another is pending is refused alone: in a batch of
// an over-limit entry, a reserved-type entry, a valid write and a refused
// change, the valid write is appended and each refused entry carries its own
// error and batch position, local or follower-forwarded.
func TestLeaderPropose_ConfigChangeRefusedAlone(t *testing.T) {
	const limit = 64
	for _, remote := range []bool{false, true} {
		r := limitsLeader(t, limit, 0, config.NoCompression)
		// An appended, unapplied change makes the next one pending.
		if err := r.step(limitsPropose(r, remote, []proto.Entry{{Type: proto.EntryConfigChange, Cmd: testConfigChangeCmd(5)}})); err != nil {
			t.Fatalf("remote=%v: first config change refused: %v", remote, err)
		}
		last := r.log.lastIndex()
		err := r.step(limitsPropose(r, remote, []proto.Entry{
			{Key: 1, Type: proto.EntryNormal, Cmd: bytes.Repeat([]byte("a"), limit+1)},
			{Key: 2, Type: proto.EntryNormal | proto.EntryCompressFlag, Cmd: []byte("b")},
			{Key: 3, Type: proto.EntryNormal, Cmd: []byte("c")},
			{Key: 4, Type: proto.EntryConfigChange, Cmd: testConfigChangeCmd(4)},
		}))
		var refused *ProposalEntriesRefusedError
		if !errors.As(err, &refused) {
			t.Fatalf("remote=%v: step returned %v, want *ProposalEntriesRefusedError", remote, err)
		}
		want := []struct {
			key uint64
			pos int
			err error
		}{{1, 0, ErrEntryTooLarge}, {2, 1, ErrReservedEntryType}, {4, 3, ErrPendingConfigChange}}
		if len(refused.Refused) != len(want) {
			t.Fatalf("remote=%v: refused %+v, want %d entries", remote, refused.Refused, len(want))
		}
		for i, w := range want {
			got := refused.Refused[i]
			if got.Entry.Key != w.key || got.Pos != w.pos || !errors.Is(got.Err, w.err) {
				t.Fatalf("remote=%v: refused[%d] = key %d pos %d %v, want key %d pos %d %v", remote, i, got.Entry.Key, got.Pos, got.Err, w.key, w.pos, w.err)
			}
		}
		if got := r.log.lastIndex(); got != last+1 {
			t.Fatalf("remote=%v: lastIndex %d -> %d, want %d", remote, last, got, last+1)
		}
		if ents, eerr := r.log.entries(last+1, last+2, ^uint64(0)); eerr != nil || len(ents) != 1 || ents[0].Key != 3 {
			t.Fatalf("remote=%v: appended %+v (%v), want key 3", remote, ents, eerr)
		}
	}
}
