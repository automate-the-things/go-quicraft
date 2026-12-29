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
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// memberIDs returns the sorted voter IDs of m.
func memberIDs(m map[uint64]string) []uint64 {
	ids := make([]uint64, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// requireLatest checks the voters of the latest configuration.
func requireLatest(t *testing.T, p *Peer, want ...uint64) {
	t.Helper()
	m, err := p.latest.current()
	if err != nil {
		t.Fatalf("latest configuration: %v, want voters %v", err, want)
	}
	if got := memberIDs(m.addresses); !slices.Equal(got, want) {
		t.Fatalf("latest configuration has voters %v, want %v", got, want)
	}
}

// requireCommitted checks the voters of the committed configuration.
func requireCommitted(t *testing.T, p *Peer, want ...uint64) {
	t.Helper()
	if got := memberIDs(p.GetMembership().Addresses); !slices.Equal(got, want) {
		t.Fatalf("committed configuration has voters %v, want %v", got, want)
	}
}

// changeEntry is a config entry that carries cc.
func changeEntry(t *testing.T, index, term uint64, cc proto.ConfigChange) proto.Entry {
	t.Helper()
	return proto.Entry{Index: index, Term: term, Type: proto.EntryConfigChange,
		Cmd: marshalConfigChange(t, cc)}
}

func normalEntry(index, term uint64) proto.Entry {
	return proto.Entry{Index: index, Term: term, Type: proto.EntryNormal, Cmd: []byte("x")}
}

// followerCase is a follower whose store holds the founding entry of the
// voters 1 to 3, committed and folded.
func followerCase(t *testing.T) *configFoldCase {
	t.Helper()
	c := newConfigFoldCase(t)
	requireLatest(t, c.p, 1, 2, 3)
	return c
}

// receive delivers entries from the leader of term, after the entry at prev.
func receive(t *testing.T, c *configFoldCase, term, prev, prevTerm, commit uint64, entries ...proto.Entry) {
	t.Helper()
	if !c.handle(proto.Message{Type: proto.Replicate, ShardID: 1, From: 2, To: 1,
		Term: term, LogIndex: prev, LogTerm: prevTerm, Commit: commit, Entries: entries}) {
		t.Fatal("replica stopped on an unreadable log")
	}
}

// restartWith starts a replica from a store that holds the founding entry and
// tail, and knows the entries through commit as committed.
func restartWith(t *testing.T, c *configFoldCase, commit uint64, tail ...proto.Entry) {
	t.Helper()
	c.lr.entries = append(slices.Clone(c.leader[:1]), tail...)
	c.lr.state = proto.State{Term: 1, Commit: commit}
	c.restart()
}

// TestLatestConfig_FollowsTheLog checks that a config entry counts for the
// latest configuration from the moment it is in the log, on a leader and on a
// follower, and for the committed one only once it is committed.
func TestLatestConfig_FollowsTheLog(t *testing.T) {
	quietLogs(t)
	t.Run("leader", func(t *testing.T) {
		for name, cc := range ownTermChanges() {
			t.Run(name, func(t *testing.T) {
				p := newOwnTermLeader(t)
				commitOwnTermEntry(t, p.r)
				before := p.GetMembership()
				if err := p.r.step(ownTermProposal(p, false, proto.Entry{
					Type: proto.EntryConfigChange, Key: 7, Cmd: marshalConfigChange(t, cc)})); err != nil {
					t.Fatalf("propose: %v", err)
				}
				want := p.newMembership(p.membership.snapshot().toProto())
				if err := want.apply(cc, p.r.log.lastIndex()); err != nil {
					t.Fatalf("apply: %v", err)
				}
				got, err := p.latest.current()
				if err != nil {
					t.Fatalf("latest configuration: %v", err)
				}
				if g, w := got.snapshot().toProto(), want.snapshot().toProto(); !sameMembership(g, w) {
					t.Fatalf("latest configuration %+v, want %+v", g, w)
				}
				if after := p.GetMembership(); !sameMembership(after, before) {
					t.Fatalf("uncommitted change moved the committed configuration: %+v, was %+v",
						after, before)
				}
			})
		}
	})
	t.Run("follower", func(t *testing.T) {
		c := followerCase(t)
		receive(t, c, 1, 1, 1, 1,
			addNodeEntry(t, 2, 1, 4, ""), normalEntry(3, 1), addNodeEntry(t, 4, 1, 5, ""))
		requireLatest(t, c.p, 1, 2, 3, 4, 5)
		requireCommitted(t, c.p, 1, 2, 3)

		receive(t, c, 1, 4, 1, 1, removeNodeEntry(t, 5, 1, 3))
		requireLatest(t, c.p, 1, 2, 4, 5)
		requireCommitted(t, c.p, 1, 2, 3)

		// The commit moves entries from the tail to the base, once each.
		receive(t, c, 1, 5, 1, 3)
		requireLatest(t, c.p, 1, 2, 4, 5)
		requireCommitted(t, c.p, 1, 2, 3, 4)
		if n := len(c.p.latest.tail); n != 2 {
			t.Fatalf("%d config entries above the marker, want 2", n)
		}
		receive(t, c, 1, 5, 1, 5, normalEntry(6, 1))
		requireLatest(t, c.p, 1, 2, 4, 5)
		requireCommitted(t, c.p, 1, 2, 4, 5)
		if n := len(c.p.latest.tail); n != 0 {
			t.Fatalf("%d config entries above the marker, want none", n)
		}
	})
	t.Run("marker behind the commit index", func(t *testing.T) {
		c := followerCase(t)
		commitInLog(t, c.p, addNodeEntry(t, 2, 1, 4, ""), removeNodeEntry(t, 3, 1, 4),
			addNodeEntry(t, 4, 1, 5, ""))
		c.p.r.log.append([]proto.Entry{addNodeEntry(t, 5, 1, 6, "")})
		requireLatest(t, c.p, 1, 2, 3, 5, 6)
		requireCommitted(t, c.p, 1, 2, 3)

		// The marker moves in two steps; each entry still counts once.
		for _, to := range []uint64{2, 4} {
			if ok, err := c.p.advanceConfigFold(to, nil); !ok || err != nil {
				t.Fatalf("advanceConfigFold(%d) = %v, %v", to, ok, err)
			}
			requireLatest(t, c.p, 1, 2, 3, 5, 6)
		}
		requireCommitted(t, c.p, 1, 2, 3, 5)
	})
	t.Run("ordinary entries allocate nothing", func(t *testing.T) {
		c := followerCase(t)
		batch := []proto.Entry{normalEntry(2, 1), normalEntry(3, 1)}
		if n := testing.AllocsPerRun(100, func() {
			c.p.latest.appended(batch, c.p.r.log.noteConfigChanges(batch))
			batch[0].Index += 2
			batch[1].Index += 2
		}); n != 0 {
			t.Fatalf("%v allocations for a batch without a config entry, want 0", n)
		}
	})
}

// sameMembership compares what the config changes of these tests can move.
func sameMembership(a, b proto.Membership) bool {
	return a.ConfigChangeID == b.ConfigChangeID &&
		a.MaxWitnesses == b.MaxWitnesses &&
		a.WireVersion == b.WireVersion &&
		fmt.Sprint(a.Addresses, a.Observers, a.Witnesses, a.Removed) ==
			fmt.Sprint(b.Addresses, b.Observers, b.Witnesses, b.Removed)
}

// TestLatestConfig_FallsBackOnTruncation checks that a conflict that removes
// config entries returns the replica to the configuration before them (thesis
// 4.1, p. 36), and that a change in the replacement applies after that.
func TestLatestConfig_FallsBackOnTruncation(t *testing.T) {
	quietLogs(t)
	t.Run("one entry", func(t *testing.T) {
		c := followerCase(t)
		receive(t, c, 1, 1, 1, 1, addNodeEntry(t, 2, 1, 4, ""), addNodeEntry(t, 3, 1, 5, ""))
		requireLatest(t, c.p, 1, 2, 3, 4, 5)
		receive(t, c, 2, 2, 1, 1, normalEntry(3, 2))
		requireLatest(t, c.p, 1, 2, 3, 4)
	})
	t.Run("several entries", func(t *testing.T) {
		c := followerCase(t)
		receive(t, c, 1, 1, 1, 1, addNodeEntry(t, 2, 1, 4, ""), normalEntry(3, 1),
			addNodeEntry(t, 4, 1, 5, ""), removeNodeEntry(t, 5, 1, 4), normalEntry(6, 1))
		requireLatest(t, c.p, 1, 2, 3, 5)
		receive(t, c, 2, 3, 1, 1, normalEntry(4, 2))
		requireLatest(t, c.p, 1, 2, 3, 4)
		if m, _ := c.p.latest.current(); m.removed[4] {
			t.Fatal("removal of 4 outlived its entry")
		}
	})
	t.Run("only ordinary entries", func(t *testing.T) {
		c := followerCase(t)
		receive(t, c, 1, 1, 1, 1, addNodeEntry(t, 2, 1, 4, ""), normalEntry(3, 1), normalEntry(4, 1))
		receive(t, c, 2, 2, 1, 1, normalEntry(3, 2))
		requireLatest(t, c.p, 1, 2, 3, 4)
	})
	t.Run("down to the founding entry", func(t *testing.T) {
		c := followerCase(t)
		receive(t, c, 1, 1, 1, 1, addNodeEntry(t, 2, 1, 4, ""), removeNodeEntry(t, 3, 1, 3))
		requireLatest(t, c.p, 1, 2, 4)
		receive(t, c, 2, 1, 1, 1, normalEntry(2, 2))
		requireLatest(t, c.p, 1, 2, 3)
		receive(t, c, 3, 1, 1, 1, normalEntry(2, 3), addNodeEntry(t, 3, 3, 6, ""))
		requireLatest(t, c.p, 1, 2, 3, 6)
	})
	t.Run("the founding entry itself", func(t *testing.T) {
		// A server that joins with no log takes the founding entry from a
		// leader, and can lose it again before it is committed.
		p := newTestPeer(t, testConfigWithID(1, 1), proto.State{}, threeNodeMembership())
		boot := func(term uint64, ids ...uint64) proto.Entry {
			ms := proto.Membership{Addresses: map[uint64]string{}}
			for _, id := range ids {
				ms.Addresses[id] = fmt.Sprintf("a%d", id)
			}
			e, err := BuildInitialMembershipEntry(ms)
			if err != nil {
				t.Fatalf("BuildInitialMembershipEntry: %v", err)
			}
			e.Index, e.Term = BootstrapMembershipIndex, term
			return e
		}
		p.r.log.append([]proto.Entry{boot(1, 1, 2, 3, 4), addNodeEntry(t, 2, 1, 5, "")})
		requireLatest(t, p, 1, 2, 3, 4, 5)
		p.r.log.append([]proto.Entry{boot(2, 1, 2)})
		requireLatest(t, p, 1, 2)
	})
	t.Run("down to a snapshot", func(t *testing.T) {
		c := followerCase(t)
		adoptSnapshot(t, c, 10, 1, 1, 2, 3, 7)
		receive(t, c, 1, 10, 1, 10, addNodeEntry(t, 11, 1, 8, ""), removeNodeEntry(t, 12, 1, 7))
		requireLatest(t, c.p, 1, 2, 3, 8)
		receive(t, c, 2, 10, 1, 10, normalEntry(11, 2))
		requireLatest(t, c.p, 1, 2, 3, 7)
	})
	t.Run("above a marker behind the commit index", func(t *testing.T) {
		c := followerCase(t)
		commitInLog(t, c.p, addNodeEntry(t, 2, 1, 4, ""))
		c.p.r.log.append([]proto.Entry{addNodeEntry(t, 3, 1, 5, "")})
		c.p.r.log.append([]proto.Entry{normalEntry(3, 2)})
		requireLatest(t, c.p, 1, 2, 3, 4)
		requireCommitted(t, c.p, 1, 2, 3)
	})
}

// adoptSnapshot installs a snapshot at index whose voters are ids.
func adoptSnapshot(t *testing.T, c *configFoldCase, index, term uint64, ids ...uint64) {
	t.Helper()
	ms := proto.Membership{ConfigChangeID: index, Addresses: map[uint64]string{}}
	for _, id := range ids {
		ms.Addresses[id] = fmt.Sprintf("a%d", id)
	}
	if !c.handle(proto.Message{Type: proto.InstallSnapshot, ShardID: 1, From: 2, To: 1,
		Origin: proto.OriginLocal, Term: term, Snapshot: proto.Snapshot{
			ShardID: 1, Index: index, Term: term, Membership: ms,
		}}) {
		t.Fatal("replica stopped on an unreadable log")
	}
	if got := c.p.r.log.committed; got != index {
		t.Fatalf("fixture: commit index %d after a snapshot at %d", got, index)
	}
}

// TestLatestConfig_StartReadsTheWholeTail checks that a start takes the
// config entries above the commit index from the recovered log, however many
// reads that takes.
func TestLatestConfig_StartReadsTheWholeTail(t *testing.T) {
	quietLogs(t)
	c := followerCase(t)
	tail := []proto.Entry{addNodeEntry(t, 2, 1, 4, "")}
	for i := uint64(3); i < 40; i++ {
		tail = append(tail, normalEntry(i, 1))
	}
	tail = append(tail, removeNodeEntry(t, 40, 1, 2), normalEntry(41, 1), addNodeEntry(t, 42, 1, 5, ""))
	for _, commit := range []uint64{1, 2, 40, 42} {
		t.Run(fmt.Sprintf("commit %d", commit), func(t *testing.T) {
			restartWith(t, c, commit, tail...)
			requireLatest(t, c.p, 1, 3, 4, 5)
		})
	}
	t.Run("one entry per read", func(t *testing.T) {
		restartWith(t, c, 1, tail...)
		p := c.p
		p.r.maxReplicationPayload = 1
		p.latest = &latestConfig{p: p}
		p.r.log.latest = p.latest
		p.latest.rebase(p.configFoldedThrough)
		p.latest.catchUp()
		requireLatest(t, p, 1, 3, 4, 5)
	})
}

// TestLatestConfig_UnreadTailIsUnknown checks that a replica that cannot read
// its log to the end starts, calls its latest configuration unknown, and
// reads on at an election timeout and not before.
func TestLatestConfig_UnreadTailIsUnknown(t *testing.T) {
	quietLogs(t)
	unknown := func(t *testing.T, p *Peer) {
		t.Helper()
		if m, err := p.latest.current(); m != nil || !errors.Is(err, errLatestConfigUnread) {
			t.Fatalf("latest configuration %v, %v; want unknown", m, err)
		}
	}
	setup := func(t *testing.T) *configFoldCase {
		t.Helper()
		c := followerCase(t)
		c.lr.failing, c.lr.failFrom = true, 3
		restartWith(t, c, 1, addNodeEntry(t, 2, 1, 4, ""), normalEntry(3, 1), addNodeEntry(t, 4, 1, 5, ""))
		unknown(t, c.p)
		return c
	}
	t.Run("read again at the timeout", func(t *testing.T) {
		c := setup(t)
		// The campaign gate refuses on this log, as it does without a latest
		// configuration.
		if targets := tickToCampaign(t, c.p); len(targets) != 0 {
			t.Fatalf("campaign to %v on an unreadable log", targets)
		}
		unknown(t, c.p)
		c.lr.failing = false
		unknown(t, c.p)
		// The campaign still asks the voters of its own view: the entry at 4
		// proves the one at 2 committed, and nothing proves the one at 4.
		if targets := tickToCampaign(t, c.p); !slices.Equal(targets, []uint64{2, 3, 4}) {
			t.Fatalf("campaign to %v, want the voters of the campaign view", targets)
		}
		requireLatest(t, c.p, 1, 2, 3, 4, 5)
	})
	t.Run("entries stored meanwhile", func(t *testing.T) {
		c := setup(t)
		c.p.r.log.append([]proto.Entry{addNodeEntry(t, 5, 1, 6, "")})
		unknown(t, c.p)
		c.lr.failing = false
		c.p.latest.catchUp()
		requireLatest(t, c.p, 1, 2, 3, 4, 5, 6)
	})
	t.Run("the unread entries are replaced", func(t *testing.T) {
		c := setup(t)
		c.p.r.log.append([]proto.Entry{addNodeEntry(t, 2, 2, 7, "")})
		requireLatest(t, c.p, 1, 2, 3, 7)
	})
	t.Run("a snapshot replaces the log", func(t *testing.T) {
		c := setup(t)
		c.lr.failing = false
		adoptSnapshot(t, c, 10, 1, 1, 2, 8)
		requireLatest(t, c.p, 1, 2, 8)
	})
	t.Run("one failed read per pass", func(t *testing.T) {
		p, lr := foldBehindPeer(t)
		unknown(t, p)
		before := lr.reads
		heartbeat(t, p)
		p.latest.catchUp()
		if got := lr.reads - before; got > 2 {
			t.Fatalf("%d reads for a heartbeat and one pass on an unreadable log", got)
		}
		unknown(t, p)
	})
	t.Run("a reader that skips an entry", func(t *testing.T) {
		p, lr := foldBehindPeer(t)
		lr.failing, lr.skipSecond = false, true
		p.latest.catchUp()
		unknown(t, p)
		lr.skipSecond = false
		p.latest.catchUp()
		requireLatest(t, p, 1, 2, 3, 4)
	})
}

// TestLatestConfig_SnapshotReplacesIt checks that an adopted snapshot is the
// new base, without the config entries of the log it replaced and with those
// of a log it left in place.
func TestLatestConfig_SnapshotReplacesIt(t *testing.T) {
	quietLogs(t)
	t.Run("log replaced", func(t *testing.T) {
		c := followerCase(t)
		receive(t, c, 1, 1, 1, 1, addNodeEntry(t, 2, 1, 4, ""), addNodeEntry(t, 3, 1, 5, ""))
		adoptSnapshot(t, c, 10, 1, 1, 2, 9)
		requireLatest(t, c.p, 1, 2, 9)
		requireCommitted(t, c.p, 1, 2, 9)
		receive(t, c, 1, 10, 1, 10, addNodeEntry(t, 11, 1, 6, ""))
		requireLatest(t, c.p, 1, 2, 6, 9)
	})
	t.Run("log kept above it", func(t *testing.T) {
		c := followerCase(t)
		receive(t, c, 1, 1, 1, 1, addNodeEntry(t, 2, 1, 4, ""), addNodeEntry(t, 3, 1, 5, ""))
		adoptSnapshot(t, c, 2, 1, 1, 2, 3, 4)
		requireCommitted(t, c.p, 1, 2, 3, 4)
		requireLatest(t, c.p, 1, 2, 3, 4, 5)
	})
}

// TestLatestConfig_UnusableEntry checks that a config entry that cannot be
// used leaves no latest configuration while it is in the log, and touches
// nothing else.
func TestLatestConfig_UnusableEntry(t *testing.T) {
	quietLogs(t)
	crowd := make([]proto.Entry, 0, maxVotingMembers-2)
	for id := uint64(4); id <= maxVotingMembers+1; id++ {
		crowd = append(crowd, addNodeEntry(t, id-2, 1, id, ""))
	}
	for name, tc := range map[string]struct {
		entries []proto.Entry
		want    error
	}{
		"does not decode": {
			[]proto.Entry{{Index: 2, Term: 1, Type: proto.EntryConfigChange, Cmd: []byte{1}}},
			ErrCorruptConfigEntry,
		},
		"wire version outside the window": {
			[]proto.Entry{changeEntry(t, 2, 1, wireSwitch(proto.WireVersion+1))},
			proto.ErrUnsupportedVersion,
		},
		"too many voting members": {crowd, ErrTooManyVotingMembers},
	} {
		t.Run(name, func(t *testing.T) {
			c := followerCase(t)
			last := tc.entries[len(tc.entries)-1].Index
			c.p.r.log.append(tc.entries)
			c.p.r.log.append([]proto.Entry{addNodeEntry(t, last+1, 1, 100, "")})
			if m, err := c.p.latest.current(); m != nil || !errors.Is(err, tc.want) {
				t.Fatalf("latest configuration %v, %v; want %v", m, err, tc.want)
			}
			requireCommitted(t, c.p, 1, 2, 3)
			if c.p.configFault != nil {
				t.Fatalf("uncommitted entry faulted the shard: %v", c.p.configFault)
			}
			c.p.r.log.append([]proto.Entry{normalEntry(last, 2)})
			if _, err := c.p.latest.current(); err != nil {
				t.Fatalf("latest configuration after the entry was replaced: %v", err)
			}
		})
	}
	t.Run("usable in a wider window", func(t *testing.T) {
		c := followerCase(t)
		c.p.r.log.append([]proto.Entry{changeEntry(t, 2, 1, wireSwitch(proto.WireVersion+1))})
		if err := c.p.SetWireWindow(nextWindow()); err != nil {
			t.Fatalf("SetWireWindow: %v", err)
		}
		m, err := c.p.latest.current()
		if err != nil || m.wireVersion != proto.WireVersion+1 {
			t.Fatalf("latest configuration %v, %v; want wire version %d", m, err, proto.WireVersion+1)
		}
	})
}

// latestConfigSeeds are the config fold seeds and sequences with an election
// timeout (op 1) around starts on an unreadable log.
func latestConfigSeeds() [][]byte {
	return append(configFoldSeeds(),
		// A tail that cannot be read at a start, before and after a timeout.
		[]byte{0, 0x16, 2, 3, 5, 1, 6, 0, 1, 0, 5, 0, 1, 0, 3, 3},
		// The same, with entries stored and a tail replaced in between.
		[]byte{0, 0x16, 2, 3, 5, 2, 6, 0, 0, 0x26, 2, 4, 4, 0x05, 2, 4, 5, 0, 1, 0, 3, 4, 3, 3},
		// A snapshot over a log that was not read to its end.
		[]byte{0, 0x16, 2, 3, 5, 1, 6, 0, 3, 4, 3, 4, 5, 0, 7, 0, 0, 0x16, 2, 3, 1, 0, 3, 3},
	)
}

// runLatestConfigSequence drives one follower as runConfigFoldSequence does,
// with a timeout as op 1, and after every step compares its latest
// configuration with a fold of its whole log.
func runLatestConfigSequence(t *testing.T, data []byte) {
	c := newConfigFoldCase(t)
	// readable is false from a start on an unreadable log until a timeout on
	// a readable one: only then may the latest configuration be unknown.
	readable := true
	checkLatestAgainstLog(c, -1, readable)
	for step := 0; step+1 < len(data) && step < 128; step += 2 {
		op, arg := data[step], data[step+1]
		alive := true
		switch op % 8 {
		case 0:
			for i := range (arg&3)%3 + 1 {
				c.grow(arg >> (2 + 2*i))
			}
		case 1:
			c.p.resolveStaleStartupConfig()
			readable = readable || !c.lr.failing
		case 2:
			alive = c.replicate(arg)
		case 3:
			c.commit = min(uint64(len(c.leader)), c.commit+uint64(arg%3)+1)
			if arg&4 == 0 {
				alive = c.replicate(arg)
			}
		case 4:
			c.replaceTail(arg)
		case 5:
			c.lr.failing = !c.lr.failing
			c.lr.failFrom = uint64(arg)%(uint64(len(c.leader))+1) + 1
		case 6:
			c.restart()
			readable = !c.lr.failing
		case 7:
			alive = c.snapshot()
		}
		c.check(step / 2)
		if !alive {
			return
		}
		checkLatestAgainstLog(c, step/2, readable)
	}
}

// checkLatestAgainstLog folds the replica's own log over the configuration
// its store started from, and compares.
func checkLatestAgainstLog(c *configFoldCase, step int, readable bool) {
	c.t.Helper()
	got, err := c.p.latest.current()
	if err != nil {
		if readable || !errors.Is(err, errLatestConfigUnread) {
			c.t.Fatalf("step %d: latest configuration: %v", step, err)
		}
		return
	}
	failing := c.lr.failing
	c.lr.failing = false
	defer func() { c.lr.failing = failing }()

	want := maps(c.lr.membership.Addresses)
	l := c.p.r.log
	if first, last := l.firstIndex(), l.lastIndex(); first <= last {
		entries, err := l.entries(first, last+1, 0)
		if err != nil || uint64(len(entries)) != last-first+1 {
			c.t.Fatalf("step %d: read log [%d, %d]: %d entries, %v", step, first, last, len(entries), err)
		}
		for _, e := range entries {
			if e.Type != proto.EntryConfigChange {
				continue
			}
			var cc proto.ConfigChange
			if _, err := cc.UnmarshalFrom(e.Cmd); err != nil {
				c.t.Fatalf("step %d: decode entry %d: %v", step, e.Index, err)
			}
			if cc.Type == proto.AddNode {
				want[cc.ReplicaID] = cc.Address
			} else {
				delete(want, cc.ReplicaID)
			}
		}
	}
	if fmt.Sprint(got.addresses) != fmt.Sprint(want) {
		c.t.Fatalf("step %d: latest configuration %v, want the fold of the log %v",
			step, got.addresses, want)
	}
}

// TestLatestConfig_Seeds replays the seeds of FuzzLatestConfig.
func TestLatestConfig_Seeds(t *testing.T) {
	quietLogs(t)
	for i, seed := range latestConfigSeeds() {
		t.Run(fmt.Sprintf("seed%d", i), func(t *testing.T) {
			runLatestConfigSequence(t, seed)
		})
	}
}
