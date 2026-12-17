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
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// TestCampaignGate_ScanFindsOversizedVotingSetInFlight: a committed AddNode
// that makes a 65th voter sits in the batch in flight. The read-only scan
// above processed runs the fold's capacity check, stores the fault, and the
// next GetUpdate after the batch is discarded reports it rather than handing
// the batch out again.
func TestCampaignGate_ScanFindsOversizedVotingSetInFlight(t *testing.T) {
	quietLogs(t)
	voters := make(map[uint64]string, maxVotingMembers)
	for id := uint64(1); id <= uint64(maxVotingMembers); id++ {
		voters[id] = fmt.Sprintf("addr%d", id)
	}
	bootstrap, err := BuildInitialMembershipEntry(proto.Membership{Addresses: maps(voters)})
	if err != nil {
		t.Fatalf("BuildInitialMembershipEntry: %v", err)
	}
	bootstrap.Index, bootstrap.Term = 1, 1
	lr := newTestLogReader([]proto.Entry{bootstrap, {Index: 2, Term: 1, Type: proto.EntryNormal}},
		proto.State{Term: 1, Commit: 2})
	lr.membership = proto.Membership{Addresses: maps(voters)}
	p, err := NewPeer(testConfigWithID(1, 1), lr, nil)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	if _, err := p.SetProcessedIndex(2); err != nil {
		t.Fatalf("SetProcessedIndex(2): %v", err)
	}
	if err := p.Handle(proto.Message{
		Type: proto.Replicate, ShardID: 1, From: 2, To: 1, Term: 1,
		LogIndex: 2, LogTerm: 1, Commit: 3, Origin: proto.OriginRemote,
		Entries: []proto.Entry{{Index: 3, Term: 1, Type: proto.EntryConfigChange,
			Cmd: marshalConfigChange(t, proto.ConfigChange{
				Type: proto.AddNode, ReplicaID: maxVotingMembers + 1, Address: "addr65"})}},
	}); err != nil {
		t.Fatalf("Handle(Replicate): %v", err)
	}
	u, err := p.GetUpdate(true, 0)
	if err != nil {
		t.Fatalf("GetUpdate: %v", err)
	}
	if n := len(u.CommittedEntries); n == 0 || u.CommittedEntries[n-1].Index != 3 {
		t.Fatalf("fixture: committed entries %v, want a batch ending at 3", u.CommittedEntries)
	}

	if p.resolveStaleStartupConfig() {
		t.Fatal("campaign gate passed with a 65-voter membership committed in flight")
	}
	if !errors.Is(p.configFault, ErrTooManyVotingMembers) {
		t.Fatalf("configuration fault %v, want ErrTooManyVotingMembers", p.configFault)
	}
	if got := p.ConfigFoldedThrough(); got != 2 {
		t.Fatalf("fold marker %d, want 2: the read-only scan moved the marker", got)
	}
	p.DiscardCommitInFlight()
	if _, err := p.GetUpdate(true, 0); !errors.Is(err, ErrTooManyVotingMembers) {
		t.Fatalf("GetUpdate after the discard = %v, want ErrTooManyVotingMembers", err)
	}
}
