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
	"io"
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

// readerTestChunk returns a chunk that uses every field, with n addresses.
func readerTestChunk(n int) SnapshotChunk {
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

func marshalReaderTestChunk(t *testing.T, sc *SnapshotChunk) []byte {
	t.Helper()
	buf := make([]byte, sc.Size())
	if _, err := sc.MarshalTo(buf); err != nil {
		t.Fatalf("MarshalTo: %v", err)
	}
	return buf
}

// reserveAll admits everything a reader asks for.
func reserveAll(int64) error { return nil }

// readOneChunk reads the first chunk of a snapshot from its frame.
func readOneChunk(frame []byte) (SnapshotChunk, error) {
	sc, _, err := NewSnapshotChunkReader(bytes.NewReader(frame), DefaultWireWindow(), reserveAll).ReadChunk(len(frame))
	return sc, err
}

// fencedReader gives a frame and remembers a read that begins before the fence
// and asks for bytes behind it.
type fencedReader struct {
	frame       []byte
	at, fence   int
	reads, over int
}

func (r *fencedReader) Read(p []byte) (int, error) {
	r.reads++
	if r.at < r.fence {
		r.over = max(r.over, r.at+len(p)-r.fence)
	}
	n := copy(p, r.frame[r.at:])
	r.at += n
	if n == 0 && len(p) > 0 {
		return 0, io.EOF
	}
	return n, nil
}

// The reader decodes what UnmarshalFrom decodes, and no read that takes what
// stands before the data takes a byte of the data too.
func TestSnapshotChunkReader_ReadsNoDataAhead(t *testing.T) {
	plain := readerTestChunk(0)
	plain.HasFileInfo, plain.FileInfo = false, SnapshotFile{}
	empty := readerTestChunk(3)
	empty.ChunkSize, empty.Data = 0, nil
	metadata := readerTestChunk(3)
	metadata.FileInfo.Metadata = bytes.Repeat([]byte("m"), int(MaxMetadataLen))
	long := readerTestChunk(3)
	long.Filepath = strings.Repeat("p", MaxFilepathLen)
	long.FileInfo.Filepath = strings.Repeat("q", MaxFilepathLen)
	for name, sc := range map[string]SnapshotChunk{
		"no file record": plain, "no data": empty, "much metadata": metadata, "long paths": long,
		"few members": readerTestChunk(3), "many members": readerTestChunk(MaxMembershipEntries),
	} {
		t.Run(name, func(t *testing.T) {
			frame := marshalReaderTestChunk(t, &sc)
			fence := len(frame) - len(sc.Data)
			r := &fencedReader{frame: frame, fence: fence}
			d := NewSnapshotChunkReader(r, DefaultWireWindow(), reserveAll)
			got, trailer, err := d.ReadChunk(len(frame))
			if err != nil {
				t.Fatalf("ReadChunk: %v", err)
			}
			if r.over > 0 {
				t.Errorf("a read went %d bytes into the data", r.over)
			}
			if r.at != len(frame) || trailer != nil {
				t.Errorf("read %d of %d bytes, trailer of %d", r.at, len(frame), len(trailer))
			}
			if most := 20 + fence/8192; r.reads > most {
				t.Errorf("%d bytes before the data took %d reads, want at most %d", fence, r.reads, most)
			}
			var want SnapshotChunk
			if _, err := want.UnmarshalFrom(frame); err != nil {
				t.Fatalf("UnmarshalFrom: %v", err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("ReadChunk and UnmarshalFrom differ")
			}
		})
	}
}

// What UnmarshalFrom refuses, the reader refuses with the same error: for every
// length a frame can have, and for a wrong value at every position.
func TestSnapshotChunkReader_RefusesWhatTheDecoderRefuses(t *testing.T) {
	sc := readerTestChunk(2)
	frame := marshalReaderTestChunk(t, &sc)
	check := func(t *testing.T, name string, frame []byte) {
		t.Helper()
		var want SnapshotChunk
		_, wantErr := want.UnmarshalFrom(frame)
		got, err := readOneChunk(frame)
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

// A stream that ends inside a frame is a failure of the stream, wherever it
// ends, in the first chunk and in a further one.
func TestSnapshotChunkReader_NamesAFailureOfTheStream(t *testing.T) {
	sc := readerTestChunk(2)
	frame := marshalReaderTestChunk(t, &sc)
	for n := range frame {
		for _, before := range []int{0, 1} {
			stream := append(bytes.Repeat(frame, before), frame[:n]...)
			d := NewSnapshotChunkReader(bytes.NewReader(stream), DefaultWireWindow(), reserveAll)
			for range before {
				if _, _, err := d.ReadChunk(len(frame)); err != nil {
					t.Fatal(err)
				}
			}
			_, _, err := d.ReadChunk(len(frame))
			var failed *SnapshotChunkReadError
			if !errors.As(err, &failed) || (!errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF)) {
				t.Errorf("chunk %d cut at %d: got %v, want a failure of the stream", before, n, err)
			}
		}
	}
}

// A further chunk has to have the membership of the first one, to the byte. Its
// own numbers and its data are free.
func TestSnapshotChunkReader_RefusesAnotherMembership(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(*SnapshotChunk)
		want   error
	}{
		"own numbers": {func(sc *SnapshotChunk) {
			sc.ShardID, sc.ReplicaID, sc.From, sc.Index, sc.Term = 90, 91, 92, 93, 94
			sc.ChunkID, sc.ChunkCount, sc.ChunkSize, sc.FileSize = 95, 96, 1, 97
			sc.FileChunkID, sc.FileChunkCount = 98, 99
			sc.OnDiskIndex, sc.DeploymentID, sc.Epoch, sc.Data = 90, 91, 92, []byte("x")
		}, nil},
		"number":     {func(sc *SnapshotChunk) { sc.Membership.ConfigChangeID++ }, ErrSnapshotMembershipChanged},
		"address":    {func(sc *SnapshotChunk) { sc.Membership.Addresses[3] = "node-9.example:7000" }, ErrSnapshotMembershipChanged},
		"last entry": {func(sc *SnapshotChunk) { sc.Membership.RemovedIdentities[100003] = "gonE" }, ErrSnapshotMembershipChanged},
		"longer":     {func(sc *SnapshotChunk) { sc.Membership.Addresses[4] = "node-4.example:7000" }, ErrSnapshotMembershipChanged},
		"shorter":    {func(sc *SnapshotChunk) { delete(sc.Membership.Addresses, 3) }, ErrSnapshotMembershipChanged},
		"none":       {func(sc *SnapshotChunk) { sc.Membership = Membership{} }, ErrSnapshotMembershipChanged},
	} {
		t.Run(name, func(t *testing.T) {
			first, next := readerTestChunk(3), readerTestChunk(3)
			tc.change(&next)
			frames := [][]byte{marshalReaderTestChunk(t, &first), marshalReaderTestChunk(t, &next)}
			d := NewSnapshotChunkReader(bytes.NewReader(bytes.Join(frames, nil)), DefaultWireWindow(), reserveAll)
			if _, _, err := d.ReadChunk(len(frames[0])); err != nil {
				t.Fatal(err)
			}
			got, _, err := d.ReadChunk(len(frames[1]))
			if !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
			if err == nil && !reflect.DeepEqual(got, next) {
				t.Errorf("got %+v, want %+v", got, next)
			}
		})
	}
}

// The chunks of one file get the path and the file record its first chunk has,
// and the first chunk of the next file brings new ones. Nothing a chunk holds
// is part of the window: all are as they were when the last one is read.
func TestSnapshotChunkReader_KeepsTheRecordOfEachFile(t *testing.T) {
	var frames [][]byte
	var want []SnapshotChunk
	for file := range 3 {
		for part := range 4 {
			sc := readerTestChunk(3)
			sc.FileChunkID = uint64(part)
			sc.Filepath = fmt.Sprintf("file-%d", file)
			sc.HasFileInfo = file != 1
			sc.FileInfo.FileID, sc.FileInfo.Metadata = uint64(file), []byte{byte(file), 1, 2}
			sc.Data = []byte{byte(file), byte(part), 0, 0, 0}
			if !sc.HasFileInfo {
				sc.FileInfo = SnapshotFile{}
			}
			want = append(want, sc)
			if part > 0 {
				sc.Filepath, sc.FileInfo.FileID, sc.FileInfo.Metadata = "another", 99, []byte("another")
			}
			frames = append(frames, marshalReaderTestChunk(t, &sc))
		}
	}
	d := NewSnapshotChunkReader(bytes.NewReader(bytes.Join(frames, nil)), DefaultWireWindow(), reserveAll)
	var got []SnapshotChunk
	for i, frame := range frames {
		sc, _, err := d.ReadChunk(len(frame))
		if err != nil {
			t.Fatalf("chunk %d: %v", i, err)
		}
		got = append(got, sc)
	}
	clear(d.window)
	for i := range want {
		if !reflect.DeepEqual(got[i], want[i]) {
			t.Errorf("chunk %d: got %+v, want %+v", i, got[i], want[i])
		}
	}
}

// reserve is asked for the variable length of the first chunk, for the data of
// a further one, and for the path and the record of a new file. What it refuses
// ends the read with its own error.
func TestSnapshotChunkReader_AsksForWhatItKeeps(t *testing.T) {
	first, further, file := readerTestChunk(30), readerTestChunk(30), readerTestChunk(30)
	first.FileChunkID, file.FileChunkID = 0, 0
	frame := marshalReaderTestChunk(t, &first)
	stream := bytes.Join([][]byte{
		frame, marshalReaderTestChunk(t, &further), marshalReaderTestChunk(t, &file),
	}, nil)
	record := len(file.Filepath) + file.FileInfo.Size()
	want := []int64{int64(len(frame) - snapshotChunkFixedBytes), 5, int64(5 + record)}

	refused := errors.New("refused")
	for call := 0; ; call++ {
		calls, asked := 0, make([]int64, len(want))
		var err error
		chunk := 0
		d := NewSnapshotChunkReader(bytes.NewReader(stream), DefaultWireWindow(), func(n int64) error {
			if calls++; calls == call {
				return refused
			}
			asked[chunk] += n
			return nil
		})
		for ; chunk < len(want) && err == nil; chunk++ {
			_, _, err = d.ReadChunk(len(frame))
		}
		if call > 0 && calls >= call {
			if !errors.Is(err, refused) || calls != call {
				t.Fatalf("call %d of %d refused: got %v", call, calls, err)
			}
			continue
		}
		if err != nil || !reflect.DeepEqual(asked, want) {
			t.Fatalf("asked for %v, want %v: %v", asked, want, err)
		}
		if call > 0 {
			return
		}
	}
}

// A chunk takes no more memory than it was asked for and the constant reserve,
// whatever the members are like, and a repeated membership takes none.
func TestSnapshotChunkReader_TakesNoMoreThanItsReserve(t *testing.T) {
	for _, n := range []int{0, 1, 2, 8, 9, 15, 29, 113, 400, 897, 1793, MaxMembershipEntries} {
		for _, valueLen := range []int{0, 1, 17, 200, MaxAddressLength} {
			for _, all := range []bool{false, true} {
				values := make(map[uint64]string, n)
				removed := make(map[uint64]bool, n)
				for i := range n {
					values[uint64(i)] = strings.Repeat("v", valueLen)
					removed[uint64(i)] = true
				}
				sc := readerTestChunk(0)
				sc.Membership = Membership{Addresses: values}
				if all {
					sc.Membership = Membership{
						Addresses: values, Observers: values, Witnesses: values,
						Removed: removed, Identities: values, RemovedIdentities: values,
					}
				}
				sc.FileInfo.Metadata = make([]byte, 4096)
				sc.ChunkSize, sc.Data = 0, nil
				frame := marshalReaderTestChunk(t, &sc)
				stream := bytes.NewReader(frame)
				var asked int64
				var d *SnapshotChunkReader
				used := allocBytesPerOp(t, 1, func() {
					asked = 0
					stream.Reset(frame)
					d = NewSnapshotChunkReader(stream, DefaultWireWindow(), func(n int64) error { asked += n; return nil })
					if _, _, err := d.ReadChunk(len(frame)); err != nil {
						t.Fatal(err)
					}
				})
				if most := uint64(asked) + SnapshotChunkReserveBytes; used > most {
					t.Errorf("%d entries of %d bytes, in all maps %v: reading took %d bytes, asked for %d and a reserve of %d",
						n, valueLen, all, used, asked, SnapshotChunkReserveBytes)
				}
				if again := testing.AllocsPerRun(1, func() {
					stream.Reset(frame)
					if _, _, err := d.ReadChunk(len(frame)); err != nil {
						t.Fatal(err)
					}
				}); again != 0 {
					t.Errorf("%d entries of %d bytes, in all maps %v: the same membership again made %v allocations",
						n, valueLen, all, again)
				}
			}
		}
	}
}

// What a frame has after its chunk is given back when it fits the window and
// passed by otherwise. The next frame is read from its first byte either way.
func TestSnapshotChunkReader_PassesWhatFollowsTheChunk(t *testing.T) {
	sc := readerTestChunk(3)
	frame := marshalReaderTestChunk(t, &sc)
	for _, n := range []int{0, 1, 8, SnapshotChunkWindowBytes, SnapshotChunkWindowBytes + 1, 3*SnapshotChunkWindowBytes + 5} {
		rest := bytes.Repeat([]byte("r"), n)
		stream := bytes.NewReader(bytes.Join([][]byte{frame, rest, frame}, nil))
		d := NewSnapshotChunkReader(stream, DefaultWireWindow(), reserveAll)
		_, trailer, err := d.ReadChunk(len(frame) + n)
		if err != nil {
			t.Fatalf("%d bytes after the chunk: %v", n, err)
		}
		want := rest
		if n > SnapshotChunkWindowBytes {
			want = nil
		}
		if !bytes.Equal(trailer, want) {
			t.Errorf("%d bytes after the chunk: the trailer has %d, want %d", n, len(trailer), len(want))
		}
		if got, _, err := d.ReadChunk(len(frame)); err != nil || !reflect.DeepEqual(got, sc) {
			t.Errorf("%d bytes after the chunk: the next chunk is %+v, %v", n, got, err)
		}
	}
}
