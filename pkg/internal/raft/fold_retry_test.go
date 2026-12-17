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
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// countingFailingLogReader is rangeFailingLogReader that counts its reads.
type countingFailingLogReader struct {
	*rangeFailingLogReader
	reads int
}

func (lr *countingFailingLogReader) GetRange(low, high, maxSize uint64) ([]proto.Entry, error) {
	lr.reads++
	return lr.rangeFailingLogReader.GetRange(low, high, maxSize)
}

// foldBehindPeer is a follower of leader 2 restarted over a committed log 1-3
// whose config change at 2 (replica 4 added) could not be read at restart: the
// fold marker stays at 0. The reader still fails when it is returned.
func foldBehindPeer(t *testing.T) (*Peer, *countingFailingLogReader) {
	t.Helper()
	base := map[uint64]string{1: "a1", 2: "a2", 3: "a3"}
	bootstrap, err := BuildInitialMembershipEntry(proto.Membership{Addresses: maps(base)})
	if err != nil {
		t.Fatalf("BuildInitialMembershipEntry: %v", err)
	}
	bootstrap.Index, bootstrap.Term = 1, 1
	entries := []proto.Entry{bootstrap,
		{Index: 2, Term: 1, Type: proto.EntryConfigChange, Cmd: marshalConfigChange(t,
			proto.ConfigChange{Type: proto.AddNode, ReplicaID: 4, Address: "a4"})},
		{Index: 3, Term: 1, Type: proto.EntryNormal},
	}
	lr := &countingFailingLogReader{rangeFailingLogReader: &rangeFailingLogReader{
		testLogReader: newTestLogReader(entries, proto.State{Term: 1, Commit: 3}),
		failFrom:      2,
		failing:       true,
	}}
	lr.membership = proto.Membership{Addresses: maps(base)}
	p, err := NewPeer(testConfigWithID(1, 1), lr, nil)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	if _, err := p.SetProcessedIndex(3); err != nil {
		t.Fatalf("SetProcessedIndex(3): %v", err)
	}
	if got := p.ConfigFoldedThrough(); got != 0 {
		t.Fatalf("fixture: fold marker %d after a failed read at restart, want 0", got)
	}
	return p, lr
}

// heartbeat steps a heartbeat of leader 2 that names commit index 3.
func heartbeat(t *testing.T, p *Peer) {
	t.Helper()
	if err := p.Handle(proto.Message{
		Type: proto.Heartbeat, ShardID: 1, From: 2, To: 1, Term: 1, Commit: 3,
		Origin: proto.OriginRemote,
	}); err != nil {
		t.Fatalf("Handle(Heartbeat): %v", err)
	}
}

// TestFoldRetry_HeartbeatFoldsAfterAFailedRead pins that a follower whose fold
// stayed behind after a failed read at restart reads again on a heartbeat, with
// no new entry and no campaign: once the store reads again, the marker reaches
// the commit index and a snapshot at it is no longer refused. While the store
// still fails, a heartbeat costs one read and nothing more.
func TestFoldRetry_HeartbeatFoldsAfterAFailedRead(t *testing.T) {
	quietLogs(t)
	p, lr := foldBehindPeer(t)

	lr.reads = 0
	heartbeat(t, p)
	if lr.reads > 1 {
		t.Fatalf("a heartbeat on a failing store made %d reads, want at most 1", lr.reads)
	}
	if got := p.ConfigFoldedThrough(); got != 0 {
		t.Fatalf("fold marker %d while the store fails, want 0", got)
	}

	// The store reads again; no entry is added.
	lr.failing = false
	heartbeat(t, p)
	if got := p.ConfigFoldedThrough(); got != 3 {
		t.Fatalf("fold marker %d after a heartbeat on a readable store, want 3: a "+
			"snapshot at the commit index stays refused", got)
	}
	if _, ok := p.GetMembership().Addresses[4]; !ok {
		t.Fatal("the change at 2 did not reach the membership")
	}

	// Caught up: a further heartbeat reads nothing.
	lr.reads = 0
	heartbeat(t, p)
	if lr.reads != 0 {
		t.Fatalf("a heartbeat with the fold caught up made %d reads, want 0", lr.reads)
	}
}

// TestFoldRetry_RequestFoldsOnceAtTheNextTick pins the snapshot pool's path: a
// refused save asks for a fold, and the next Tick reads once, whatever the
// store answers. Without a request a Tick reads nothing.
func TestFoldRetry_RequestFoldsOnceAtTheNextTick(t *testing.T) {
	quietLogs(t)
	p, lr := foldBehindPeer(t)

	lr.reads = 0
	p.Tick()
	if lr.reads != 0 {
		t.Fatalf("a Tick without a request made %d reads, want 0", lr.reads)
	}

	// Two requests before the tick are one request; the store still fails.
	p.RequestConfigFold()
	p.RequestConfigFold()
	p.Tick()
	if lr.reads != 1 {
		t.Fatalf("a requested Tick on a failing store made %d reads, want 1", lr.reads)
	}
	p.Tick()
	if lr.reads != 1 {
		t.Fatalf("a Tick after the request was taken made %d more reads, want 0", lr.reads-1)
	}

	// The store reads again; the next request folds through the commit index.
	lr.failing = false
	p.RequestConfigFold()
	p.Tick()
	if got := p.ConfigFoldedThrough(); got != 3 {
		t.Fatalf("fold marker %d after a requested Tick on a readable store, want 3", got)
	}
}
