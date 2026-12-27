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

package quicraft

import (
	"bytes"
	"context"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// ---------------------------------------------------------------------------
// A new member list is imported on one replica, which holds nothing past it
// ---------------------------------------------------------------------------

const (
	memberListShard   uint64 = 41
	memberListReplica uint64 = 1
	memberListIndex   uint64 = 900
	memberListAddr           = "127.0.0.1:5000"
)

// memberListFixture is a stopped replica whose LogDB holds a bootstrap record
// and the entries 1..lastIndex, ready to import a snapshot.
type memberListFixture struct {
	h  *Host
	db logdb.LogDB
}

func newMemberListFixture(t *testing.T, lastIndex uint64) *memberListFixture {
	t.Helper()
	db := memdb.New()
	h, err := NewHost(testHostConfig(t), WithLogDB(db), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	t.Cleanup(func() { _ = h.Close() })
	if err := db.SaveBootstrap(memberListShard, memberListReplica, logdb.Bootstrap{
		Addresses: map[uint64]string{memberListReplica: memberListAddr},
	}); err != nil {
		t.Fatalf("SaveBootstrap: %v", err)
	}
	entries := make([]logdb.Entry, 0, lastIndex)
	for i := uint64(1); i <= lastIndex; i++ {
		entries = append(entries, logdb.Entry{Index: i, Term: 1})
	}
	if err := db.SaveState([]logdb.Update{{
		ShardID:   memberListShard,
		ReplicaID: memberListReplica,
		State:     logdb.State{Term: 1, Vote: memberListReplica, Commit: lastIndex},
		Entries:   entries,
	}}); err != nil {
		t.Fatalf("SaveState: %v", err)
	}
	return &memberListFixture{h: h, db: db}
}

// memberListRecord is everything an import may write for the replica.
type memberListRecord struct {
	State      logdb.State
	Membership logdb.Membership
	First      uint64
	Count      uint64
	SnapErr    error
	DirExists  bool
}

func (f *memberListFixture) record(t *testing.T) memberListRecord {
	t.Helper()
	st, ms, err := f.db.ReadState(memberListShard, memberListReplica)
	if err != nil {
		t.Fatalf("ReadState: %v", err)
	}
	first, count, err := f.db.EntryRange(memberListShard, memberListReplica)
	if err != nil {
		t.Fatalf("EntryRange: %v", err)
	}
	_, snapErr := f.db.GetSnapshot(memberListShard, memberListReplica)
	_, snapDir, err := f.h.importSnapshotDir(memberListShard, memberListReplica, memberListIndex, importOptions{})
	if err != nil {
		t.Fatalf("importSnapshotDir: %v", err)
	}
	_, statErr := os.Stat(snapDir)
	return memberListRecord{
		State: st, Membership: ms, First: first, Count: count,
		SnapErr: snapErr, DirExists: statErr == nil,
	}
}

func memberListArtifact(t *testing.T) []byte {
	t.Helper()
	return buildSnapshotArtifact(t, memberListIndex, 5, 0, proto.Membership{},
		snapshotEnvelope([]byte("MEMBER-LIST-RESTORE")))
}

// TestImportSnapshot_NewMemberListRefusals checks that an import with a new
// member list is refused, before anything is written, when the list names
// more than the importing replica or when the replica's log goes past the
// snapshot, and that the one error names the remedy.
func TestImportSnapshot_NewMemberListRefusals(t *testing.T) {
	cases := []struct {
		name      string
		lastIndex uint64
		members   map[uint64]string
	}{
		{
			name:      "member list names another replica",
			lastIndex: 1,
			members: map[uint64]string{
				memberListReplica: memberListAddr,
				2:                 "127.0.0.1:5001",
			},
		},
		{
			name:      "member list names every survivor",
			lastIndex: 1,
			members: map[uint64]string{
				memberListReplica: memberListAddr,
				2:                 "127.0.0.1:5001",
				3:                 "127.0.0.1:5002",
			},
		},
		{
			name:      "log goes past the snapshot",
			lastIndex: memberListIndex + 1,
			members:   map[uint64]string{memberListReplica: memberListAddr},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newMemberListFixture(t, tc.lastIndex)
			before := f.record(t)
			if !errors.Is(before.SnapErr, logdb.ErrNoSnapshot) || before.DirExists {
				t.Fatalf("fixture already holds a snapshot: %+v", before)
			}

			err := f.h.ImportSnapshot(context.Background(), memberListShard,
				bytes.NewReader(memberListArtifact(t)), WithImportMembership(tc.members))

			var unsafe *ImportMembershipUnsafeError
			if !errors.As(err, &unsafe) {
				t.Fatalf("ImportSnapshot = %v, want *ImportMembershipUnsafeError", err)
			}
			if !errors.Is(err, ErrImportMembershipUnsafe) {
				t.Fatalf("errors.Is(%v, ErrImportMembershipUnsafe) = false", err)
			}
			if unsafe.ShardID != memberListShard || unsafe.ReplicaID != memberListReplica {
				t.Fatalf("error names shard %d replica %d, want %d/%d",
					unsafe.ShardID, unsafe.ReplicaID, memberListShard, memberListReplica)
			}
			for _, want := range []string{
				"new replica ID",
				"on a host holding no data for the shard",
				"keep every surviving replica's data",
			} {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("error %q does not name the remedy (%q)", err, want)
				}
			}
			if after := f.record(t); !reflect.DeepEqual(after, before) {
				t.Fatalf("refused import wrote: %+v, was %+v", after, before)
			}
		})
	}
}

// TestImportSnapshot_NewMemberListOneReplicaAtTheSnapshot checks that the
// refusals leave the recovery itself possible: one replica, as the only
// member, whose log ends at or before the snapshot, imports.
func TestImportSnapshot_NewMemberListOneReplicaAtTheSnapshot(t *testing.T) {
	for _, lastIndex := range []uint64{1, memberListIndex} {
		f := newMemberListFixture(t, lastIndex)
		if err := f.h.ImportSnapshot(context.Background(), memberListShard,
			bytes.NewReader(memberListArtifact(t)),
			WithImportMembership(map[uint64]string{memberListReplica: memberListAddr})); err != nil {
			t.Fatalf("ImportSnapshot (log ends at %d): %v", lastIndex, err)
		}
		ss, err := f.db.GetSnapshot(memberListShard, memberListReplica)
		if err != nil {
			t.Fatalf("GetSnapshot: %v", err)
		}
		if ss.Index != memberListIndex {
			t.Fatalf("recorded snapshot index = %d, want %d", ss.Index, memberListIndex)
		}
	}
}

// TestImportSnapshot_ArtifactMembershipIsNotAMemberList checks that the
// refusals are about a NEW member list only: an import that keeps the
// artifact's membership is not asked whether it names one replica.
func TestImportSnapshot_ArtifactMembershipIsNotAMemberList(t *testing.T) {
	f := newMemberListFixture(t, 1)
	if err := f.h.ImportSnapshot(context.Background(), memberListShard,
		bytes.NewReader(memberListArtifact(t))); err != nil {
		t.Fatalf("ImportSnapshot without WithImportMembership: %v", err)
	}
}

// TestImportSnapshot_NewMemberListCheckedIsStored checks that the member list
// the one-replica rule is asked of is the list the import records: the
// options are resolved once, so an option that would yield a different list
// on a later application cannot have one list checked and another stored.
func TestImportSnapshot_NewMemberListCheckedIsStored(t *testing.T) {
	f := newMemberListFixture(t, 1)
	before := f.record(t)
	one := map[uint64]string{memberListReplica: memberListAddr}
	three := map[uint64]string{
		memberListReplica: memberListAddr,
		2:                 "127.0.0.1:5001",
		3:                 "127.0.0.1:5002",
	}
	applied := 0
	shifting := ImportOption(func(o *importOptions) {
		applied++
		list := one
		if applied == 1 {
			list = three
		}
		WithImportMembership(list)(o)
	})

	err := f.h.ImportSnapshot(context.Background(), memberListShard,
		bytes.NewReader(memberListArtifact(t)), shifting)

	if err != nil {
		if !errors.Is(err, ErrImportMembershipUnsafe) {
			t.Fatalf("ImportSnapshot = %v, want nil or ErrImportMembershipUnsafe", err)
		}
		if after := f.record(t); !reflect.DeepEqual(after, before) {
			t.Fatalf("refused import wrote: %+v, was %+v", after, before)
		}
	} else {
		ss, err := f.db.GetSnapshot(memberListShard, memberListReplica)
		if err != nil {
			t.Fatalf("GetSnapshot: %v", err)
		}
		if len(ss.Membership.Addresses) != 1 {
			t.Fatalf("stored member list %v is not the one-replica list that was checked",
				ss.Membership.Addresses)
		}
	}
	if applied != 1 {
		t.Fatalf("the import options were applied %d times, want once", applied)
	}
}
