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
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// reservedTypeLeader returns replica 1 of a three-node shard elected leader,
// with the election's messages drained.
func reservedTypeLeader(ctx context.Context, t *testing.T) *raft {
	t.Helper()
	if err := ctx.Err(); err != nil {
		t.Fatalf("context done before the leader was built: %v", err)
	}
	r := newTestRaft(1)
	electLeader(r)
	if r.state != leader {
		t.Fatalf("replica 1 is %v, want leader", r.state)
	}
	return r
}

// reservedTypeSnapshot is the leader state a refused Propose must leave
// untouched.
type reservedTypeSnapshot struct {
	lastIndex       uint64
	msgs            int
	confChangeIndex uint64
}

// takeReservedTypeSnapshot records the leader state a refused batch must not
// move.
func takeReservedTypeSnapshot(ctx context.Context, t *testing.T, r *raft) reservedTypeSnapshot {
	t.Helper()
	if err := ctx.Err(); err != nil {
		t.Fatalf("context done before the snapshot: %v", err)
	}
	return reservedTypeSnapshot{
		lastIndex:       r.log.lastIndex(),
		msgs:            len(r.msgs),
		confChangeIndex: r.log.confChangeIndex,
	}
}

// reservedTypeConfigChange encodes an AddNode change the default policy
// admits.
func reservedTypeConfigChange(ctx context.Context, t *testing.T) []byte {
	t.Helper()
	if err := ctx.Err(); err != nil {
		t.Fatalf("context done before the change was encoded: %v", err)
	}
	return marshalConfigChange(t, proto.ConfigChange{
		Type:         proto.AddNode,
		ReplicaID:    4,
		Address:      "addr4",
		NodeIdentity: "spki:4",
	})
}

// reservedTypePropose builds a Propose for r: local (OriginLocal, From the leader) or
// follower-forwarded (OriginRemote, From replica 2, at the leader's term).
func reservedTypePropose(ctx context.Context, t *testing.T, r *raft, remote bool, entries []proto.Entry) proto.Message {
	t.Helper()
	if err := ctx.Err(); err != nil {
		t.Fatalf("context done before the Propose was built: %v", err)
	}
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

// TestReservedEntryType_SingleEntryRefused pins that a leader refuses a
// Propose whose only entry is EntryInitialMembership or EntryMetadata with
// ErrReservedEntryType, whether it is local or follower-forwarded.
func TestReservedEntryType_SingleEntryRefused(t *testing.T) {
	ctx := context.Background()
	for _, remote := range []bool{false, true} {
		for _, typ := range []uint64{proto.EntryInitialMembership, proto.EntryMetadata} {
			r := reservedTypeLeader(ctx, t)
			before := takeReservedTypeSnapshot(ctx, t, r)
			err := r.step(reservedTypePropose(ctx, t, r, remote, []proto.Entry{{Type: typ, Cmd: []byte("x")}}))
			if !errors.Is(err, ErrReservedEntryType) {
				t.Fatalf("remote=%v type=%d: step returned %v, want ErrReservedEntryType", remote, typ, err)
			}
			if after := takeReservedTypeSnapshot(ctx, t, r); after != before {
				t.Fatalf("remote=%v type=%d: leader state moved %+v -> %+v on a refused Propose",
					remote, typ, before, after)
			}
		}
	}
}

// TestReservedEntryType_RefusedAloneInBatch pins that a three-entry batch
// whose last entry is reserved refuses that entry alone: the error names only
// it, the normal entry and the valid config change ahead of it are appended,
// and the config-change bound and pendingConfigChange follow the appended
// change, local or follower-forwarded.
func TestReservedEntryType_RefusedAloneInBatch(t *testing.T) {
	ctx := context.Background()
	for _, remote := range []bool{false, true} {
		for _, typ := range []uint64{proto.EntryInitialMembership, proto.EntryMetadata} {
			r := reservedTypeLeader(ctx, t)
			commitOwnTermEntry(t, r)
			before := takeReservedTypeSnapshot(ctx, t, r)
			err := r.step(reservedTypePropose(ctx, t, r, remote, []proto.Entry{
				{Key: 1, Type: proto.EntryNormal, Cmd: []byte("a")},
				{Key: 2, Type: proto.EntryConfigChange, Cmd: reservedTypeConfigChange(ctx, t)},
				{Key: 3, Type: typ, Cmd: []byte("c")},
			}))
			var refused *ProposalEntriesRefusedError
			if !errors.As(err, &refused) || !errors.Is(err, ErrReservedEntryType) {
				t.Fatalf("remote=%v type=%d: step returned %v, want a *ProposalEntriesRefusedError wrapping ErrReservedEntryType", remote, typ, err)
			}
			if len(refused.Refused) != 1 || refused.Refused[0].Entry.Key != 3 {
				t.Fatalf("remote=%v type=%d: refused %+v, want only key 3", remote, typ, refused.Refused)
			}
			after := takeReservedTypeSnapshot(ctx, t, r)
			if after.lastIndex != before.lastIndex+2 || after.confChangeIndex != before.lastIndex+2 {
				t.Fatalf("remote=%v type=%d: leader state moved %+v -> %+v, want the normal entry and the config change appended",
					remote, typ, before, after)
			}
			if !r.pendingConfigChange {
				t.Fatalf("remote=%v type=%d: pendingConfigChange false after the config change was appended", remote, typ)
			}
		}
	}
}

// TestReservedEntryType_ProposableTypesAccepted is the positive control:
// EntryNormal, EntryConfigChange with a valid encoded change and
// EntryEncodedEntry are each appended, local or follower-forwarded.
func TestReservedEntryType_ProposableTypesAccepted(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name  string
		entry func() proto.Entry
	}{
		{"normal", func() proto.Entry { return proto.Entry{Type: proto.EntryNormal, Cmd: []byte("n")} }},
		{"config-change", func() proto.Entry {
			return proto.Entry{Type: proto.EntryConfigChange, Cmd: reservedTypeConfigChange(ctx, t)}
		}},
		{"encoded", func() proto.Entry { return proto.Entry{Type: proto.EntryEncodedEntry, Cmd: []byte("e")} }},
	}
	for _, remote := range []bool{false, true} {
		for _, tc := range cases {
			r := reservedTypeLeader(ctx, t)
			commitOwnTermEntry(t, r)
			last := r.log.lastIndex()
			if err := r.step(reservedTypePropose(ctx, t, r, remote, []proto.Entry{tc.entry()})); err != nil {
				t.Fatalf("remote=%v %s: step returned %v, want nil", remote, tc.name, err)
			}
			if got := r.log.lastIndex(); got != last+1 {
				t.Fatalf("remote=%v %s: lastIndex %d -> %d, want %d", remote, tc.name, last, got, last+1)
			}
		}
	}
}

// TestReservedEntryType_BitsOutsideTypeMaskRefused pins that the leader
// accepts a proposed Type only within proto.EntryTypeMask: the bits above it
// are the leader's to set after validation, so a Propose that already carries
// one is refused alone with ErrReservedEntryType, local or follower-forwarded,
// and only the valid entry ahead of it is appended.
func TestReservedEntryType_BitsOutsideTypeMaskRefused(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name string
		typ  uint64
	}{
		{"normal-compress-flag", proto.EntryNormal | proto.EntryCompressFlag},
		{"encoded-compress-flag", proto.EntryEncodedEntry | proto.EntryCompressFlag},
		{"normal-high-bit", proto.EntryNormal | 1<<63},
	}
	for _, remote := range []bool{false, true} {
		for _, tc := range cases {
			r := reservedTypeLeader(ctx, t)
			before := takeReservedTypeSnapshot(ctx, t, r)
			err := r.step(reservedTypePropose(ctx, t, r, remote, []proto.Entry{
				{Key: 1, Type: proto.EntryNormal, Cmd: []byte("a")},
				{Key: 2, Type: tc.typ, Cmd: []byte("z")},
			}))
			var refused *ProposalEntriesRefusedError
			if !errors.As(err, &refused) || !errors.Is(err, ErrReservedEntryType) {
				t.Fatalf("remote=%v %s: step returned %v, want a *ProposalEntriesRefusedError wrapping ErrReservedEntryType", remote, tc.name, err)
			}
			if len(refused.Refused) != 1 || refused.Refused[0].Entry.Key != 2 {
				t.Fatalf("remote=%v %s: refused %+v, want only key 2", remote, tc.name, refused.Refused)
			}
			// Only the normal entry ahead of the refused one is appended.
			want := before
			want.lastIndex++
			if after := takeReservedTypeSnapshot(ctx, t, r); after != want {
				t.Fatalf("remote=%v %s: leader state moved %+v -> %+v, want %+v",
					remote, tc.name, before, after, want)
			}
		}
	}
}
