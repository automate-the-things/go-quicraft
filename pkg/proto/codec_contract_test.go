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

package proto

import (
	"bytes"
	"errors"
	"reflect"
	"strings"
	"testing"
)

// codecContractMembership returns a membership with every field set. tag
// makes two values differ in every string.
func codecContractMembership(id uint64, tag string) Membership {
	m := Membership{
		ConfigChangeID:             id,
		MaxWitnesses:               id + 1,
		RequireFullReplicaMajority: true,
		WireVersion:                id + 2,
		Addresses:                  map[uint64]string{id: tag + "-a:1"},
		Observers:                  map[uint64]string{id + 1: tag + "-b:2"},
		Witnesses:                  map[uint64]string{id + 2: tag + "-c:3"},
		Removed:                    map[uint64]bool{id + 3: true},
		Identities:                 map[uint64]string{id: "spki:" + tag},
		RemovedIdentities:          map[uint64]string{id + 3: "spki:removed-" + tag},
	}
	m.SetSessionPolicy(SessionPolicy{
		ExpiryEntries: id + 4, MaxTotalSessions: id + 5,
		MaxResponsesPerSession: id + 6, MaxSessionsPerOwner: id + 7,
	})
	return m
}

// TestConfigChangeUnmarshalRefusesOversizedIdentity checks that a node
// identity one byte over the limit is refused when all of its bytes are
// present, and that the receiver keeps its value.
func TestConfigChangeUnmarshalRefusesOversizedIdentity(t *testing.T) {
	src := ConfigChange{ConfigChangeID: 5, Type: AddNode, ReplicaID: 4, Address: "new:1"}
	buf := make([]byte, src.Size())
	n, err := src.MarshalTo(buf)
	if err != nil {
		t.Fatalf("MarshalTo: %v", err)
	}
	// An empty identity is the four-byte length prefix at the end.
	putUint32(buf[n-4:], MaxNodeIdentityLength+1)
	buf = append(buf[:n], bytes.Repeat([]byte("x"), MaxNodeIdentityLength+1)...)

	prior := ConfigChange{
		ConfigChangeID: 9, Type: AddWitness, ReplicaID: 8, Address: "old:1",
		Initialize: true, MaxWitnesses: 7, RequireFullReplicaMajority: true,
		WireVersion: 6, NodeIdentity: "spki:old", MustMatchConfigChangeID: true,
	}
	got := prior
	if _, err := got.UnmarshalFrom(buf); !errors.Is(err, ErrNodeIdentityTooLong) {
		t.Fatalf("UnmarshalFrom error = %v, want ErrNodeIdentityTooLong", err)
	}
	if got != prior {
		t.Fatalf("receiver = %+v after a refused decode, want %+v", got, prior)
	}
}

// TestSnapshotChunkAtExactLimitsRoundTrips checks that a chunk whose path and
// data are exactly at their limits is written and read back unchanged, and
// that a short buffer is reported before a path over its limit.
func TestSnapshotChunkAtExactLimitsRoundTrips(t *testing.T) {
	data := bytes.Repeat([]byte{0xA5}, int(MaxSnapshotChunkDataLen))
	want := SnapshotChunk{
		ShardID: 1, ReplicaID: 2, From: 3, Index: 4, Term: 5,
		ChunkID: 6, ChunkCount: 7, ChunkSize: uint64(len(data)), FileSize: 8,
		Filepath:    strings.Repeat("p", MaxFilepathLen),
		FileChunkID: 9, FileChunkCount: 10,
		Membership:  codecContractMembership(11, "chunk"),
		OnDiskIndex: 12, DeploymentID: 13, BinVer: WireVersion, Epoch: 14,
		Data: data,
	}

	t.Run("at the limits", func(t *testing.T) {
		buf := make([]byte, want.Size())
		n, err := want.MarshalTo(buf)
		if err != nil {
			t.Fatalf("MarshalTo at the limits: %v", err)
		}
		if n != len(buf) {
			t.Fatalf("MarshalTo wrote %d bytes, want Size() = %d", n, len(buf))
		}
		var got SnapshotChunk
		consumed, err := got.UnmarshalFrom(buf)
		if err != nil {
			t.Fatalf("UnmarshalFrom at the limits: %v", err)
		}
		if consumed != n {
			t.Fatalf("UnmarshalFrom consumed %d bytes, want %d", consumed, n)
		}
		if !bytes.Equal(got.Data, want.Data) {
			t.Fatal("Data differs after the round trip")
		}
		gotHead, wantHead := got, want
		gotHead.Data, wantHead.Data = nil, nil
		if !reflect.DeepEqual(gotHead, wantHead) {
			t.Fatal("a field other than Data differs after the round trip")
		}
	})

	t.Run("short buffer before long path", func(t *testing.T) {
		over := SnapshotChunk{BinVer: WireVersion, Filepath: strings.Repeat("p", MaxFilepathLen+1)}
		if _, err := over.MarshalTo(make([]byte, over.Size()-1)); !errors.Is(err, ErrBufferTooSmall) {
			t.Fatalf("MarshalTo error = %v, want ErrBufferTooSmall", err)
		}
	})
}

// TestEntryCmdExactlyMaxEntrySize checks that a command of exactly
// MaxEntrySize bytes is accepted by both sides of the codec.
func TestEntryCmdExactlyMaxEntrySize(t *testing.T) {
	want := Entry{
		Term: 1, Index: 2, Type: EntryNormal,
		Cmd: bytes.Repeat([]byte{0x5A}, int(MaxEntrySize)),
	}
	buf := make([]byte, want.Size())
	n, err := want.MarshalTo(buf)
	if err != nil {
		t.Fatalf("MarshalTo with a command of MaxEntrySize: %v", err)
	}
	if n != want.Size() {
		t.Fatalf("MarshalTo wrote %d bytes, want Size() = %d", n, want.Size())
	}
	var got Entry
	consumed, err := got.UnmarshalFrom(buf)
	if err != nil {
		t.Fatalf("UnmarshalFrom with a command of MaxEntrySize: %v", err)
	}
	if consumed != want.Size() {
		t.Fatalf("UnmarshalFrom consumed %d bytes, want Size() = %d", consumed, want.Size())
	}
	if got.Term != want.Term || got.Index != want.Index || !bytes.Equal(got.Cmd, want.Cmd) {
		t.Fatal("the entry differs after the round trip")
	}
}

// TestMembershipUnmarshalFailureLeavesReceiverUntouched checks that a decode
// that fails at the first byte or in the last map leaves every field of a
// filled receiver as it was.
func TestMembershipUnmarshalFailureLeavesReceiverUntouched(t *testing.T) {
	src := codecContractMembership(100, "new")
	encoded := make([]byte, src.Size())
	if _, err := src.MarshalTo(encoded); err != nil {
		t.Fatalf("MarshalTo: %v", err)
	}
	lastMap := len(encoded) - mapSize(src.RemovedIdentities)

	cases := []struct {
		name  string
		spoil func(buf []byte) []byte
		want  error
	}{
		{"cut inside the sixth map", func(buf []byte) []byte { return buf[:len(buf)-3] }, ErrBufferTooSmall},
		{"bad version byte", func(buf []byte) []byte {
			buf[0] = membershipFormatVersion + 1
			return buf
		}, ErrUnsupportedVersion},
		{"count over the limit in the sixth map", func(buf []byte) []byte {
			putUint32(buf[lastMap:], MaxMembershipEntries+1)
			return buf
		}, ErrTooManyMembershipEntries},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := codecContractMembership(1, "old")
			if _, err := got.UnmarshalFrom(tc.spoil(bytes.Clone(encoded))); !errors.Is(err, tc.want) {
				t.Fatalf("UnmarshalFrom error = %v, want %v", err, tc.want)
			}
			if prior := codecContractMembership(1, "old"); !reflect.DeepEqual(got, prior) {
				t.Fatalf("receiver = %+v after a failed decode, want %+v", got, prior)
			}
		})
	}
}

// TestUpdateResetClearsReadOnlyAndCommit checks that a reused Update carries
// neither the read-only mark nor the commit progress of its last use.
func TestUpdateResetClearsReadOnlyAndCommit(t *testing.T) {
	u := Update{
		ReadOnly: true,
		UpdateCommit: UpdateCommit{
			StableLogTo: 1, StableLogTerm: 2, StableSnapshotTo: 3,
			Processed: true, LastApplied: 4, ReadyToRead: 5,
		},
	}
	u.Reset()
	if u.ReadOnly {
		t.Error("ReadOnly is still set after Reset")
	}
	if u.UpdateCommit != (UpdateCommit{}) {
		t.Errorf("UpdateCommit = %+v after Reset, want the zero value", u.UpdateCommit)
	}
}
