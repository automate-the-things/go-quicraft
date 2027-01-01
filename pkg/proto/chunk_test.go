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
	"fmt"
	"reflect"
	"strings"
	"testing"
)

func TestSnapshotChunkMarshalUnmarshalNoFileInfo(t *testing.T) {
	sc := SnapshotChunk{
		ShardID:        1,
		ReplicaID:      1,
		From:           1,
		Index:          10,
		Term:           1,
		ChunkID:        0,
		ChunkCount:     1,
		ChunkSize:      3,
		FileSize:       100,
		Filepath:       "snap.dat",
		FileChunkID:    0,
		FileChunkCount: 1,
		HasFileInfo:    false,
		Membership: Membership{
			Addresses: map[uint64]string{1: "a"},
			Observers: map[uint64]string{},
			Witnesses: map[uint64]string{},
			Removed:   map[uint64]bool{},
		},
		OnDiskIndex:  9,
		DeploymentID: 1,
		BinVer:       WireVersion,
		Data:         []byte{0x01, 0x02, 0x03},
	}
	buf := make([]byte, sc.Size())
	sc.MarshalTo(buf)
	var sc2 SnapshotChunk
	_, err := sc2.UnmarshalFrom(buf)
	if err != nil {
		t.Fatalf("UnmarshalFrom: %v", err)
	}
	assertSnapshotChunkEqual(t, &sc, &sc2)
}

func TestSnapshotChunkMarshalUnmarshalEmptyData(t *testing.T) {
	sc := SnapshotChunk{
		ShardID:    1,
		ReplicaID:  1,
		From:       1,
		Index:      10,
		Term:       1,
		ChunkCount: 1,
		Filepath:   "s",
		Membership: Membership{
			Addresses: map[uint64]string{},
			Observers: map[uint64]string{},
			Witnesses: map[uint64]string{},
			Removed:   map[uint64]bool{},
		},
		BinVer: WireVersion,
	}
	buf := make([]byte, sc.Size())
	sc.MarshalTo(buf)
	var sc2 SnapshotChunk
	_, err := sc2.UnmarshalFrom(buf)
	if err != nil {
		t.Fatalf("UnmarshalFrom: %v", err)
	}
	if sc2.Data != nil {
		t.Fatalf("Data: got %v, want nil", sc2.Data)
	}
}

func TestSnapshotChunkBufferTooSmallMarshal(t *testing.T) {
	sc := SnapshotChunk{
		Filepath: "x",
		Membership: Membership{
			Addresses: map[uint64]string{},
			Observers: map[uint64]string{},
			Witnesses: map[uint64]string{},
			Removed:   map[uint64]bool{},
		},
	}
	buf := make([]byte, sc.Size()-1)
	_, err := sc.MarshalTo(buf)
	if !errors.Is(err, ErrBufferTooSmall) {
		t.Fatalf("MarshalTo: got %v, want ErrBufferTooSmall", err)
	}
}

func TestSnapshotChunkBufferTooSmallUnmarshal(t *testing.T) {
	buf := make([]byte, 32)
	var sc SnapshotChunk
	_, err := sc.UnmarshalFrom(buf)
	if !errors.Is(err, ErrBufferTooSmall) {
		t.Fatalf("UnmarshalFrom: got %v, want ErrBufferTooSmall", err)
	}
}

func TestSnapshotChunkReset(t *testing.T) {
	sc := SnapshotChunk{
		ShardID:        100,
		ReplicaID:      2,
		From:           1,
		Index:          500,
		Term:           10,
		ChunkID:        1,
		ChunkCount:     5,
		ChunkSize:      1024,
		FileSize:       5120,
		Filepath:       "/path",
		FileChunkID:    1,
		FileChunkCount: 5,
		HasFileInfo:    true,
		FileInfo:       SnapshotFile{Filepath: "f"},
		OnDiskIndex:    499,
		DeploymentID:   12345,
		BinVer:         WireVersion,
		Epoch:          9,
		Data:           []byte("data"),
	}
	sc.Reset()
	if sc.ShardID != 0 || sc.ReplicaID != 0 || sc.From != 0 ||
		sc.Index != 0 || sc.Term != 0 || sc.ChunkID != 0 ||
		sc.ChunkCount != 0 || sc.ChunkSize != 0 || sc.FileSize != 0 ||
		sc.Filepath != "" || sc.FileChunkID != 0 || sc.FileChunkCount != 0 ||
		sc.HasFileInfo || sc.OnDiskIndex != 0 || sc.DeploymentID != 0 ||
		sc.BinVer != 0 || sc.Epoch != 0 || sc.Data != nil {
		t.Fatal("Reset did not clear all fields")
	}
}

func assertSnapshotChunkEqual(t *testing.T, want, got *SnapshotChunk) {
	t.Helper()
	if got.ShardID != want.ShardID {
		t.Fatalf("ShardID: got %d, want %d", got.ShardID, want.ShardID)
	}
	if got.ReplicaID != want.ReplicaID {
		t.Fatalf("ReplicaID: got %d, want %d", got.ReplicaID, want.ReplicaID)
	}
	if got.From != want.From {
		t.Fatalf("From: got %d, want %d", got.From, want.From)
	}
	if got.Index != want.Index {
		t.Fatalf("Index: got %d, want %d", got.Index, want.Index)
	}
	if got.Term != want.Term {
		t.Fatalf("Term: got %d, want %d", got.Term, want.Term)
	}
	if got.ChunkID != want.ChunkID {
		t.Fatalf("ChunkID: got %d, want %d", got.ChunkID, want.ChunkID)
	}
	if got.ChunkCount != want.ChunkCount {
		t.Fatalf("ChunkCount: got %d, want %d", got.ChunkCount, want.ChunkCount)
	}
	if got.ChunkSize != want.ChunkSize {
		t.Fatalf("ChunkSize: got %d, want %d", got.ChunkSize, want.ChunkSize)
	}
	if got.FileSize != want.FileSize {
		t.Fatalf("FileSize: got %d, want %d", got.FileSize, want.FileSize)
	}
	if got.Filepath != want.Filepath {
		t.Fatalf("Filepath: got %q, want %q", got.Filepath, want.Filepath)
	}
	if got.FileChunkID != want.FileChunkID {
		t.Fatalf("FileChunkID: got %d, want %d", got.FileChunkID, want.FileChunkID)
	}
	if got.FileChunkCount != want.FileChunkCount {
		t.Fatalf("FileChunkCount: got %d, want %d", got.FileChunkCount, want.FileChunkCount)
	}
	if got.HasFileInfo != want.HasFileInfo {
		t.Fatalf("HasFileInfo: got %v, want %v", got.HasFileInfo, want.HasFileInfo)
	}
	if want.HasFileInfo {
		assertSnapshotFileEqual(t, &want.FileInfo, &got.FileInfo)
	}
	assertMembershipEqual(t, &want.Membership, &got.Membership)
	if got.OnDiskIndex != want.OnDiskIndex {
		t.Fatalf("OnDiskIndex: got %d, want %d", got.OnDiskIndex, want.OnDiskIndex)
	}
	if got.DeploymentID != want.DeploymentID {
		t.Fatalf("DeploymentID: got %d, want %d", got.DeploymentID, want.DeploymentID)
	}
	if got.BinVer != want.BinVer {
		t.Fatalf("BinVer: got %d, want %d", got.BinVer, want.BinVer)
	}
	if got.Epoch != want.Epoch {
		t.Fatalf("Epoch: got %d, want %d", got.Epoch, want.Epoch)
	}
	if !bytes.Equal(got.Data, want.Data) {
		t.Fatalf("Data: got %v, want %v", got.Data, want.Data)
	}
}

// frontTestChunk returns a chunk that uses every field, with n addresses.
func frontTestChunk(n int) SnapshotChunk {
	addresses := make(map[uint64]string, n)
	for i := range n {
		addresses[uint64(i+1)] = fmt.Sprintf("node-%d.example:7000", i)
	}
	return SnapshotChunk{
		ShardID: 1, ReplicaID: 2, From: 3, Index: 4, Term: 5,
		ChunkID: 6, ChunkCount: 7, ChunkSize: 5, FileSize: 9,
		Filepath: "snapshot.dat", FileChunkID: 10, FileChunkCount: 11,
		HasFileInfo: true,
		FileInfo:    SnapshotFile{Filepath: "external", FileSize: 12, FileID: 13, Metadata: []byte("meta")},
		Membership: Membership{
			ConfigChangeID: 14,
			Addresses:      addresses,
			Observers:      map[uint64]string{100001: "o"},
			Witnesses:      map[uint64]string{100002: ""},
			Removed:        map[uint64]bool{100003: true, 100004: true},
			Identities:     map[uint64]string{1: "id"},
			RemovedIdentities: map[uint64]string{
				100003: "gone",
			},
		},
		OnDiskIndex: 15, DeploymentID: 16, BinVer: WireVersion, Epoch: 17,
		Data: []byte("12345"),
	}
}

func marshalFrontTestChunk(t *testing.T, sc *SnapshotChunk) []byte {
	t.Helper()
	buf := make([]byte, sc.Size())
	if _, err := sc.MarshalTo(buf); err != nil {
		t.Fatalf("MarshalTo: %v", err)
	}
	return buf
}

// decodeFront decodes a whole frame through the front, the way a reader of a
// stream does, and returns the error UnmarshalFrom would.
func decodeFront(sc *SnapshotChunk, frame []byte) error {
	var front SnapshotChunkFront
	more, err := front.Scan(frame, DefaultWireWindow())
	if err != nil {
		return err
	}
	if more > 0 || front.DataLen() > len(frame)-front.Len() {
		return ErrBufferTooSmall
	}
	sc.UnmarshalFront(frame, &front)
	if err := sc.UnmarshalFrontMetadata(frame, &front); err != nil {
		return err
	}
	if n := front.DataLen(); n > 0 {
		sc.Data = frame[front.Len():][:n]
	}
	return nil
}

// A reader that takes exactly the bytes Scan asks for holds the front and not
// one byte of the data, and decodes from it what UnmarshalFrom decodes.
func TestSnapshotChunkFront_StopsBeforeTheData(t *testing.T) {
	plain := frontTestChunk(0)
	plain.HasFileInfo, plain.FileInfo = false, SnapshotFile{}
	empty := frontTestChunk(3)
	empty.ChunkSize, empty.Data = 0, nil
	for name, sc := range map[string]SnapshotChunk{
		"no file record": plain, "no data": empty,
		"few members": frontTestChunk(3), "many members": frontTestChunk(2000),
	} {
		t.Run(name, func(t *testing.T) {
			frame := marshalFrontTestChunk(t, &sc)
			var front SnapshotChunkFront
			held, reads := 0, 0
			for {
				more, err := front.Scan(frame[:held], DefaultWireWindow())
				if err != nil {
					t.Fatalf("Scan: %v", err)
				}
				if more == 0 {
					break
				}
				held += more
				reads++
				if held > len(frame)-len(sc.Data) {
					t.Fatalf("Scan asked for %d bytes, the front has %d", held, len(frame)-len(sc.Data))
				}
			}
			if held != front.Len() || held != len(frame)-len(sc.Data) || front.DataLen() != len(sc.Data) {
				t.Fatalf("held %d, Len %d, DataLen %d; the frame has %d bytes and %d of data",
					held, front.Len(), front.DataLen(), len(frame), len(sc.Data))
			}
			if reads > 200 {
				t.Errorf("the front took %d reads", reads)
			}
			var want, got SnapshotChunk
			if _, err := want.UnmarshalFrom(frame); err != nil {
				t.Fatalf("UnmarshalFrom: %v", err)
			}
			if err := decodeFront(&got, frame); err != nil {
				t.Fatalf("decode: %v", err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("got %+v, want %+v", got, want)
			}
		})
	}
}

// What UnmarshalFrom refuses, the front refuses with the same error: for every
// length a frame can be cut to, and for a wrong value at every position.
func TestSnapshotChunkFront_RefusesWhatTheDecoderRefuses(t *testing.T) {
	sc := frontTestChunk(2)
	frame := marshalFrontTestChunk(t, &sc)
	check := func(t *testing.T, name string, frame []byte) {
		t.Helper()
		var want, got SnapshotChunk
		_, wantErr := want.UnmarshalFrom(frame)
		err := decodeFront(&got, frame)
		if errors.Is(err, ErrChunkSizeMismatch) && errors.Is(wantErr, ErrBufferTooSmall) {
			return // the front names the wrong length before the data is missed
		}
		if (err == nil) != (wantErr == nil) || (err != nil && err.Error() != wantErr.Error()) {
			t.Errorf("%s: got %v, want %v", name, err, wantErr)
		} else if err == nil && !reflect.DeepEqual(got, want) {
			t.Errorf("%s: got %+v, want %+v", name, got, want)
		}
	}
	for n := range frame {
		check(t, fmt.Sprintf("cut to %d", n), frame[:n])
	}
	for at := range frame {
		for _, v := range []byte{0, 1, 2, 0x7f, 0xff} {
			changed := bytes.Clone(frame)
			changed[at] = v
			check(t, fmt.Sprintf("byte %d = %d", at, v), changed)
		}
		if at+4 <= len(frame) {
			for _, v := range []uint32{5, 300, 5000, 10001, 1 << 17, 1<<31 - 1, 1 << 31, 1<<32 - 1} {
				changed := bytes.Clone(frame)
				putUint32(changed[at:], v)
				check(t, fmt.Sprintf("word %d = %d", at, v), changed)
			}
		}
	}
}

// A second frame with the same path, file record and membership has equal
// metadata, whatever its own numbers are; a change in any of the three does
// not. Scan and the comparison allocate nothing.
func TestSnapshotChunkFront_ComparesMetadataOnly(t *testing.T) {
	first := frontTestChunk(3)
	frame := marshalFrontTestChunk(t, &first)
	var front SnapshotChunkFront
	if _, err := front.Scan(frame, DefaultWireWindow()); err != nil {
		t.Fatal(err)
	}
	kept := front.AppendMetadata(nil, frame)
	if len(kept) != front.MetadataLen() {
		t.Fatalf("metadata has %d bytes, MetadataLen says %d", len(kept), front.MetadataLen())
	}

	for name, tc := range map[string]struct {
		change func(*SnapshotChunk)
		equal  bool
	}{
		"own numbers": {func(sc *SnapshotChunk) {
			sc.ShardID, sc.ReplicaID, sc.From, sc.Index, sc.Term = 90, 91, 92, 93, 94
			sc.ChunkID, sc.ChunkCount, sc.ChunkSize, sc.FileSize = 95, 96, 1, 97
			sc.FileChunkID, sc.FileChunkCount = 98, 99
			sc.OnDiskIndex, sc.DeploymentID, sc.Epoch, sc.Data = 90, 91, 92, []byte("x")
		}, true},
		"path":        {func(sc *SnapshotChunk) { sc.Filepath = "snapshot.daT" }, false},
		"longer path": {func(sc *SnapshotChunk) { sc.Filepath += "x" }, false},
		"no record":   {func(sc *SnapshotChunk) { sc.HasFileInfo = false }, false},
		"record":      {func(sc *SnapshotChunk) { sc.FileInfo.FileID++ }, false},
		"membership":  {func(sc *SnapshotChunk) { sc.Membership.ConfigChangeID++ }, false},
		"address":     {func(sc *SnapshotChunk) { sc.Membership.Addresses[3] = "node-9.example:7000" }, false},
		"last entry":  {func(sc *SnapshotChunk) { sc.Membership.RemovedIdentities[100003] = "gonE" }, false},
	} {
		t.Run(name, func(t *testing.T) {
			sc := frontTestChunk(3)
			tc.change(&sc)
			next := marshalFrontTestChunk(t, &sc)
			var equal bool
			allocs := testing.AllocsPerRun(10, func() {
				var front SnapshotChunkFront
				_, _ = front.Scan(next, DefaultWireWindow())
				equal = front.MetadataEqual(next, kept)
			})
			if equal != tc.equal {
				t.Errorf("MetadataEqual = %v, want %v", equal, tc.equal)
			}
			if allocs != 0 {
				t.Errorf("scan and comparison made %v allocations", allocs)
			}
		})
	}
}

// DecodedSize is known before anything is decoded and is never under what
// decoding the metadata allocates.
func TestSnapshotChunkFront_DecodedSizeCoversTheCopy(t *testing.T) {
	membership := func(n, valueLen int, all bool) Membership {
		values := make(map[uint64]string, n)
		removed := make(map[uint64]bool, n)
		for i := range n {
			values[uint64(i)] = strings.Repeat("v", valueLen)
			removed[uint64(i)] = true
		}
		m := Membership{Addresses: values}
		if all {
			m.Observers, m.Witnesses, m.Removed = values, values, removed
			m.Identities, m.RemovedIdentities = values, values
		}
		return m
	}
	for _, n := range []int{0, 1, 2, 7, 8, 9, 14, 15, 28, 29, 57, 113, 400, 897, 1793, 10000} {
		for _, valueLen := range []int{0, 1, 17, 200, 256} {
			for _, all := range []bool{false, true} {
				sc := frontTestChunk(0)
				sc.Membership = membership(n, valueLen, all)
				sc.FileInfo.Metadata = make([]byte, 4096)
				frame := marshalFrontTestChunk(t, &sc)
				var front SnapshotChunkFront
				if _, err := front.Scan(frame, DefaultWireWindow()); err != nil {
					t.Fatal(err)
				}
				var got SnapshotChunk
				used := allocBytesPerOp(t, 3, func() {
					if err := got.UnmarshalFrontMetadata(frame, &front); err != nil {
						t.Fatal(err)
					}
				})
				if used > uint64(front.DecodedSize()) {
					t.Errorf("%d entries of %d bytes, in all maps %v: decoding took %d bytes, DecodedSize says %d",
						n, valueLen, all, used, front.DecodedSize())
				}
			}
		}
	}
}

// Nothing the decoded metadata holds is part of the buffer it came from: a
// reader uses that buffer again for the next frame.
func TestSnapshotChunkFront_DecodedMetadataIsItsOwn(t *testing.T) {
	sc := frontTestChunk(3)
	frame := marshalFrontTestChunk(t, &sc)
	var got SnapshotChunk
	if err := decodeFront(&got, frame); err != nil {
		t.Fatal(err)
	}
	got.Data = nil
	clear(frame)
	sc.Data = nil
	if !reflect.DeepEqual(got, sc) {
		t.Fatalf("the decoded chunk changed with its buffer: got %+v, want %+v", got, sc)
	}
}
