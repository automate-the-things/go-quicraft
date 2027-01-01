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

package transport

import (
	"bytes"
	"encoding/binary"
	"errors"
	"runtime"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// fuzzSnapshotMemory is the receive memory budget the chunk fuzz targets run
// under: small enough that fuzzed frame lengths reach the budget rejection.
const fuzzSnapshotMemory = 1 << 20

// fuzzSnapshotPeer is the peer key the chunk fuzz targets charge, so the
// per-peer accounting is exercised alongside the global budget.
const fuzzSnapshotPeer = "fuzz-peer"

// encodeSnapshotChunkFrames frames chunks the way the sender does: each chunk
// marshalled by the encoder and written as one frame.
func encodeSnapshotChunkFrames(tb testing.TB, chunks []proto.SnapshotChunk) ([]byte, error) {
	tb.Helper()
	var buf bytes.Buffer
	for i := range chunks {
		payload := make([]byte, chunks[i].Size())
		n, err := chunks[i].MarshalTo(payload)
		if err != nil {
			return nil, err
		}
		if err := WriteFrame(&buf, payload[:n], FlagNone); err != nil {
			return nil, err
		}
	}
	return buf.Bytes(), nil
}

// seedSnapshotHeader is a valid header the seeds are built from.
func seedSnapshotHeader() SnapshotHeader {
	return SnapshotHeader{ShardID: 1, ReplicaID: 2, Index: 100, Term: 5, ChunkCount: 2, Epoch: 7, From: 3}
}

// seedSnapshotChunks returns valid chunks matching hdr.
func seedSnapshotChunks(hdr SnapshotHeader) []proto.SnapshotChunk {
	chunks := make([]proto.SnapshotChunk, 0, hdr.ChunkCount)
	for i := uint64(0); i < hdr.ChunkCount; i++ {
		data := []byte("chunk-data")
		chunks = append(chunks, proto.SnapshotChunk{
			BinVer:     proto.WireVersion,
			ShardID:    hdr.ShardID,
			ReplicaID:  hdr.ReplicaID,
			From:       hdr.From,
			Index:      hdr.Index,
			Term:       hdr.Term,
			Epoch:      hdr.Epoch,
			ChunkID:    i,
			ChunkCount: hdr.ChunkCount,
			ChunkSize:  uint64(len(data)),
			Filepath:   "/var/lib/snap",
			Data:       data,
		})
	}
	return chunks
}

// denseSnapshotMembership returns a Membership whose five string maps each
// hold n zero-length entries: the shape that costs the decoder the most heap
// per wire byte (pkg/proto getMap; MaxDecodeMemoryFactor).
func denseSnapshotMembership(n int) proto.Membership {
	mk := func() map[uint64]string {
		m := make(map[uint64]string, n)
		for i := 0; i < n; i++ {
			m[uint64(i+1)] = ""
		}
		return m
	}
	return proto.Membership{
		Addresses:         mk(),
		Observers:         mk(),
		Witnesses:         mk(),
		Identities:        mk(),
		RemovedIdentities: mk(),
	}
}

// denseMembershipEntries is the per-map entry count of the membership-dense
// seed.
const denseMembershipEntries = 650

// FuzzSnapshotHeaderUnmarshalCrash feeds arbitrary bytes to the snapshot
// header decoder. It must never panic, must refuse input shorter than
// SnapshotHeaderSize, and a decoded header must re-encode to exactly the bytes
// it was decoded from.
func FuzzSnapshotHeaderUnmarshalCrash(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{0x00})
	f.Add(make([]byte, SnapshotHeaderSize-1))
	f.Add(make([]byte, SnapshotHeaderSize))
	f.Add(bytes.Repeat([]byte{0xFF}, SnapshotHeaderSize+8))
	hdr := seedSnapshotHeader()
	valid := make([]byte, SnapshotHeaderSize)
	if _, err := hdr.MarshalTo(valid); err != nil {
		f.Fatalf("seed MarshalTo: %v", err)
	}
	f.Add(valid)
	f.Add(append(append([]byte{}, valid...), 0xAA, 0xBB))

	f.Fuzz(func(t *testing.T, data []byte) {
		// The header is fixed-size: decoding it, valid or not, allocates
		// nothing.
		if allocs := testing.AllocsPerRun(1, func() {
			var h SnapshotHeader
			_, _ = h.UnmarshalFrom(data)
		}); allocs != 0 {
			t.Fatalf("UnmarshalFrom of %d bytes allocated %v times, want 0", len(data), allocs)
		}
		var h SnapshotHeader
		n, err := h.UnmarshalFrom(data)
		if len(data) < SnapshotHeaderSize {
			if !errors.Is(err, ErrBufferTooSmall) || n != 0 {
				t.Fatalf("short input (%d bytes): n=%d err=%v, want 0 and ErrBufferTooSmall", len(data), n, err)
			}
			return
		}
		if err != nil || n != SnapshotHeaderSize {
			t.Fatalf("full input (%d bytes): n=%d err=%v", len(data), n, err)
		}
		out := make([]byte, SnapshotHeaderSize)
		if m, err := h.MarshalTo(out); err != nil || m != SnapshotHeaderSize {
			t.Fatalf("re-encode: n=%d err=%v", m, err)
		}
		if !bytes.Equal(out, data[:SnapshotHeaderSize]) {
			t.Fatalf("re-encode differs:\n got %x\nwant %x", out, data[:SnapshotHeaderSize])
		}
	})
}

// FuzzSnapshotHeaderRoundTrip encodes a header built from fuzzed fields and
// decodes it again: the decoded header must equal the input.
func FuzzSnapshotHeaderRoundTrip(f *testing.F) {
	h := seedSnapshotHeader()
	f.Add(h.ShardID, h.ReplicaID, h.Index, h.Term, h.ChunkCount, h.Epoch, h.From)
	f.Add(uint64(0), uint64(0), uint64(0), uint64(0), uint64(0), uint64(0), uint64(0))
	m := ^uint64(0)
	f.Add(m, m, m, m, m, m, m)

	f.Fuzz(func(t *testing.T, shardID, replicaID, index, term, chunkCount, epoch, from uint64) {
		in := SnapshotHeader{
			ShardID: shardID, ReplicaID: replicaID, Index: index, Term: term,
			ChunkCount: chunkCount, Epoch: epoch, From: from,
		}
		short := make([]byte, SnapshotHeaderSize-1)
		if _, err := in.MarshalTo(short); !errors.Is(err, ErrBufferTooSmall) {
			t.Fatalf("MarshalTo short buffer: err=%v, want ErrBufferTooSmall", err)
		}
		buf := make([]byte, SnapshotHeaderSize)
		if n, err := in.MarshalTo(buf); err != nil || n != SnapshotHeaderSize {
			t.Fatalf("MarshalTo: n=%d err=%v", n, err)
		}
		var out SnapshotHeader
		if n, err := out.UnmarshalFrom(buf); err != nil || n != SnapshotHeaderSize {
			t.Fatalf("UnmarshalFrom: n=%d err=%v", n, err)
		}
		if out != in {
			t.Fatalf("round trip differs: got %+v want %+v", out, in)
		}
	})
}

// FuzzSnapshotChunkStreamCrash feeds arbitrary bytes, as the chunk stream that
// follows a snapshot header, to the receiver's chunk decoding loop (frame
// header, chunk unmarshal, chunk validation). It must never panic, must return
// every byte it reserved from the global and per-peer memory budgets, and may
// deliver a snapshot only when exactly the declared number of valid chunks
// arrived, each within the chunk data cap and consistent with the header.
func FuzzSnapshotChunkStreamCrash(f *testing.F) {
	hdr := seedSnapshotHeader()
	valid, err := encodeSnapshotChunkFrames(f, seedSnapshotChunks(hdr))
	if err != nil {
		f.Fatalf("seed frames: %v", err)
	}
	f.Add(uint8(hdr.ChunkCount), valid)
	f.Add(uint8(hdr.ChunkCount+1), valid)
	f.Add(uint8(1), valid)
	f.Add(uint8(0), valid)
	f.Add(uint8(2), valid[:len(valid)/2])
	f.Add(uint8(2), []byte{})
	f.Add(uint8(4), bytes.Repeat([]byte{0xFF}, 64))
	oversize := make([]byte, FrameHeaderSize)
	copy(oversize, valid[:FrameHeaderSize])
	oversize[4], oversize[5], oversize[6], oversize[7] = 0x7F, 0xFF, 0xFF, 0xFF
	f.Add(uint8(1), oversize)

	// Frames rejected before delivery. Each declares its length in a frame
	// header copied from a valid frame, with no body or a short one.
	frameWithLength := func(length uint32, body []byte) []byte {
		fr := make([]byte, FrameHeaderSize, FrameHeaderSize+len(body))
		copy(fr, valid[:FrameHeaderSize])
		binary.BigEndian.PutUint32(fr[4:8], length)
		return append(fr, body...)
	}
	// Past the per-frame cap: refused by the frame header check.
	f.Add(uint8(1), frameWithLength(MaxFrameSize+1, nil))
	// Within the per-frame cap but past the per-peer budget
	// (fuzzSnapshotMemory/2), with nothing or little of the frame sent: memory
	// for the length of a frame would be past allocBound.
	f.Add(uint8(1), frameWithLength(MaxFrameSize, []byte{1, 2, 3}))
	f.Add(uint8(1), frameWithLength(MaxFrameSize, valid[FrameHeaderSize:]))
	f.Add(uint8(2), frameWithLength(fuzzSnapshotMemory/2+1, nil))
	// A valid frame followed by a truncated one.
	firstLen := FrameHeaderSize + int(binary.BigEndian.Uint32(valid[4:8]))
	truncated := append([]byte{}, valid[:firstLen]...)
	truncated = append(truncated, valid[firstLen:firstLen+FrameHeaderSize+1]...)
	f.Add(uint8(2), truncated)
	// A valid one-chunk stream whose Membership holds five dense maps of
	// zero-length entries: decoded into far more heap than its wire length,
	// which is all the budget is charged.
	denseChunk := seedSnapshotChunks(hdr)[0]
	denseChunk.ChunkCount = 1
	denseChunk.Membership = denseSnapshotMembership(denseMembershipEntries)
	dense, err := encodeSnapshotChunkFrames(f, []proto.SnapshotChunk{denseChunk})
	if err != nil {
		f.Fatalf("dense membership seed: %v", err)
	}
	f.Add(uint8(1), dense)
	// The same frame cut 8 bytes short, its length field to match: the
	// membership is whole and what follows it is not.
	denseShort := append([]byte{}, dense[:len(dense)-8]...)
	binary.BigEndian.PutUint32(denseShort[4:8], binary.BigEndian.Uint32(dense[4:8])-8)
	f.Add(uint8(1), denseShort)
	// The same membership before data that fits the per-peer budget alone, and
	// not with the membership.
	refusedChunk := denseChunk
	refusedChunk.Data = make([]byte, fuzzSnapshotMemory/2)
	refusedChunk.ChunkSize = uint64(len(refusedChunk.Data))
	refused, err := encodeSnapshotChunkFrames(f, []proto.SnapshotChunk{refusedChunk})
	if err != nil {
		f.Fatalf("refused data seed: %v", err)
	}
	f.Add(uint8(1), refused)
	// The first map counts more entries than the rest of the frame can hold.
	counts := append([]byte{}, dense...)
	count := binary.LittleEndian.AppendUint32(nil, denseMembershipEntries)
	at := bytes.Index(counts, count)
	if at < 0 {
		f.Fatal("the count of the first map is not in the dense seed")
	}
	binary.LittleEndian.PutUint32(counts[at:], 8*denseMembershipEntries)
	f.Add(uint8(1), counts)
	// The second chunk has another membership than the first, of another length
	// and of the same.
	for _, members := range []proto.Membership{denseSnapshotMembership(20), {ConfigChangeID: 1}} {
		changed := seedSnapshotChunks(hdr)
		changed[1].Membership = members
		changedFrames, err := encodeSnapshotChunkFrames(f, changed)
		if err != nil {
			f.Fatalf("changed membership seed: %v", err)
		}
		f.Add(uint8(len(changed)), changedFrames)
	}
	// The second chunk is the first of another file, with a file record.
	differing := seedSnapshotChunks(hdr)
	differing[1].Filepath += "-other"
	differing[1].HasFileInfo = true
	differing[1].FileInfo = proto.SnapshotFile{Filepath: "side", Metadata: []byte("m")}
	differingFrames, err := encodeSnapshotChunkFrames(f, differing)
	if err != nil {
		f.Fatalf("second file seed: %v", err)
	}
	f.Add(uint8(len(differing)), differingFrames)
	// Data longer than what is left of the frame, and longer than the budget.
	empty := seedSnapshotChunks(hdr)[0]
	empty.ChunkCount, empty.ChunkSize, empty.Data = 1, 0, nil
	emptyFrame, err := encodeSnapshotChunkFrames(f, []proto.SnapshotChunk{empty})
	if err != nil {
		f.Fatalf("data length seed: %v", err)
	}
	for _, declared := range []uint32{1, fuzzSnapshotMemory / 4, fuzzSnapshotMemory} {
		longer := append([]byte{}, emptyFrame...)
		binary.LittleEndian.PutUint32(longer[len(longer)-4:], declared)
		f.Add(uint8(1), longer)
	}
	// Two chunks whose data is most of the per-peer budget. One copy of the
	// data, or a buffer for the frame, lands past allocBound.
	large := seedSnapshotChunks(hdr)
	for i := range large {
		large[i].Data = bytes.Repeat([]byte{0x5A}, 200<<10)
		large[i].ChunkSize = uint64(len(large[i].Data))
	}
	largeFrames, err := encodeSnapshotChunkFrames(f, large)
	if err != nil {
		f.Fatalf("large data seed: %v", err)
	}
	f.Add(uint8(len(large)), largeFrames)

	f.Fuzz(func(t *testing.T, chunkCount uint8, data []byte) {
		handler := newTestHandler()
		sr := newSnapshotReceiver(4, fuzzSnapshotMemory, 0, 0, handler)
		sr.maxPerPeerMemory = fuzzSnapshotMemory / 2
		h := seedSnapshotHeader()
		h.ChunkCount = uint64(chunkCount % 8)
		stopC := make(chan struct{})

		// What the receiver allocates (proto.SnapshotChunkReader):
		//
		//   - one window, which every frame is read through;
		//   - the membership of the first chunk, decoded, and for another
		//     chunk none;
		//   - the path and the file record of the first chunk of each file;
		//   - the data of each chunk, at its own length.
		//
		// fuzzAllocations adds these up from the encoding alone. Memory for a
		// length or a count that the frame does not hold or the budget refuses,
		// or for a second copy of anything, lands past allocBound. allocSlack
		// covers what does not grow with a frame, the chunk slice, the timer,
		// digests, errors and log records.
		const allocSlack = 64 << 10
		kept := fuzzAllocations(int(sr.maxPerPeerMemory), h.ChunkCount, data)
		allocBound := uint64(proto.SnapshotChunkWindowBytes + kept + allocSlack)
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		sr.receiveChunks(&testChunkReader{data: data}, &h, fuzzSnapshotPeer, PeerAuth{}, stopC)
		runtime.ReadMemStats(&after)
		if delta := after.TotalAlloc - before.TotalAlloc; delta > allocBound {
			t.Fatalf("receiveChunks allocated %d bytes from a %d byte stream, bound %d: %d of it is kept",
				delta, len(data), allocBound, kept)
		}

		if got := sr.memoryBudget.Load(); got != fuzzSnapshotMemory {
			t.Fatalf("memory budget not restored: %d, want %d", got, fuzzSnapshotMemory)
		}
		if got := sr.recordsUsed.Load(); got != 0 {
			t.Fatalf("the allowance for records still holds %d bytes", got)
		}
		sr.peerMu.Lock()
		leftover := len(sr.peerUse)
		sr.peerMu.Unlock()
		if leftover != 0 {
			t.Fatalf("per-peer reservations left behind: %d peers", leftover)
		}

		snaps := handler.getSnapshots()
		if len(snaps) > 1 {
			t.Fatalf("one stream delivered %d snapshots", len(snaps))
		}
		if len(snaps) == 0 {
			return
		}
		if uint64(len(snaps[0])) != h.ChunkCount || h.ChunkCount == 0 {
			t.Fatalf("delivered %d chunks, header declared %d", len(snaps[0]), h.ChunkCount)
		}
		var total int
		for i := range snaps[0] {
			c := &snaps[0][i]
			total += len(c.Data)
			if len(c.Data) > maxSnapshotChunkDataLen || len(c.Filepath) > maxSnapshotFilepathLen {
				t.Fatalf("chunk %d past caps: data %d filepath %d", i, len(c.Data), len(c.Filepath))
			}
			if c.ShardID != h.ShardID || c.ReplicaID != h.ReplicaID || c.From != h.From ||
				c.Index != h.Index || c.Epoch != h.Epoch {
				t.Fatalf("chunk %d inconsistent with header: %+v vs %+v", i, c, h)
			}
		}
		if total > len(data) {
			t.Fatalf("delivered %d data bytes from a %d byte stream", total, len(data))
		}
	})
}

// allocatedFor is what the runtime allocates for a slice of n bytes, n rounded
// up to its size class: append gives the whole of it as capacity.
func allocatedFor(n int) int {
	return cap(append([]byte(nil), make([]byte, n)...))
}

// fuzzAllocations returns the most receiveChunks may allocate for the fields of
// the first count frames in data, beside its window: what allocatedFor gives
// for each field that is kept, and for the first membership what its entries
// take decoded.
//
// It walks the stream by the encoding alone, with none of the receiver's
// reading, and ends at a frame that is cut short, at a length or a count that
// is more than what is left of the frame, and where room, the per-peer budget,
// does not hold a field. Other reasons to refuse a chunk are left out, and only
// make the sum larger.
func fuzzAllocations(room int, count uint64, data []byte) int {
	w := fuzzWalk{room: room}
	for range count {
		if len(data) < FrameHeaderSize {
			break
		}
		length := int(binary.BigEndian.Uint32(data[4:8]))
		data = data[FrameHeaderSize:]
		if length == 0 {
			continue
		}
		w.frame, w.left = data[:min(len(data), length)], length
		if !w.chunk() || len(data) < length {
			break
		}
		data = data[length:]
	}
	return w.kept
}

// fuzzWalk is the state of fuzzAllocations.
type fuzzWalk struct {
	// frame is what the stream has of the frame from here on, and left how
	// long the frame says it is.
	frame      []byte
	left       int
	room, kept int
	// membership is the encoded one of the first chunk.
	membership []byte
}

// next returns the next n bytes of the frame, and false when it or the stream
// ends before.
func (w *fuzzWalk) next(n int) ([]byte, bool) {
	if n > len(w.frame) {
		return nil, false
	}
	b := w.frame[:n]
	w.frame, w.left = w.frame[n:], w.left-n
	return b, true
}

// count reads a length, or the count of entries of size bytes, and returns how
// many bytes it stands for when the frame can hold them.
func (w *fuzzWalk) count(size int) (int, bool) {
	b, ok := w.next(4)
	if !ok {
		return 0, false
	}
	n := int(binary.LittleEndian.Uint32(b)) * size
	return n, n <= w.left
}

// keep takes the memory for n bytes of the frame.
func (w *fuzzWalk) keep(n int) bool {
	if n > w.room {
		return false
	}
	w.room -= n
	w.kept += allocatedFor(n)
	return true
}

// field reads a length and the field after it, and takes memory for it when it
// is kept.
func (w *fuzzWalk) field(kept bool) bool {
	n, ok := w.count(1)
	if !ok || kept && !w.keep(n) {
		return false
	}
	_, ok = w.next(n)
	return ok
}

// chunk walks one chunk and reports whether the next one may follow.
func (w *fuzzWalk) chunk() bool {
	if _, ok := w.next(9 * 8); !ok {
		return false
	}
	path := w.frame
	if !w.field(false) {
		return false
	}
	path = path[4 : len(path)-len(w.frame)]
	numbers, ok := w.next(3 * 8)
	if !ok {
		return false
	}
	first := w.membership == nil || binary.LittleEndian.Uint64(numbers) == 0
	if first && !w.keep(len(path)) {
		return false
	}
	if binary.LittleEndian.Uint64(numbers[16:]) != 0 {
		if !w.field(first) {
			return false
		}
		if _, ok := w.next(2 * 8); !ok || !w.field(first) {
			return false
		}
	}
	if w.membership == nil {
		start := w.frame
		if !w.decoded() {
			return false
		}
		w.membership = start[:len(start)-len(w.frame)]
	} else if again, ok := w.next(len(w.membership)); !ok || !bytes.Equal(again, w.membership) {
		return false
	}
	if _, ok := w.next(4 * 8); !ok {
		return false
	}
	return w.field(true)
}

// decoded walks the membership that is decoded: numbers and six maps, of which
// the fourth has numbers for values and the others strings.
func (w *fuzzWalk) decoded() bool {
	const maps = 6
	const perEntry = (proto.SnapshotChunkReserveBytes - proto.SnapshotChunkWindowBytes) / (maps * proto.MaxMembershipEntries)
	if _, ok := w.next((&proto.Membership{}).Size() - maps*4); !ok {
		return false
	}
	for i := range maps {
		size := 8 + 4
		if i == 3 {
			size = 8 + 8
		}
		n, ok := w.count(size)
		if !ok || n > w.room || n/size > proto.MaxMembershipEntries {
			return false
		}
		w.room -= n
		w.kept += n / size * perEntry
		for range n / size {
			if i == 3 {
				if _, ok := w.next(size); !ok {
					return false
				}
				continue
			}
			if _, ok := w.next(8); !ok || !w.field(true) {
				return false
			}
		}
	}
	return true
}

// FuzzSnapshotChunkRoundTrip builds a chunk from fuzzed fields, frames it with
// the encoder, and passes it through the receiver's chunk decoding loop: a
// chunk the receiver's validation admits must be delivered equal to the input.
func FuzzSnapshotChunkRoundTrip(f *testing.F) {
	hdr := seedSnapshotHeader()
	c := seedSnapshotChunks(hdr)[0]
	f.Add(c.ShardID, c.ReplicaID, c.From, c.Index, c.Term, c.ChunkID, c.FileSize,
		c.OnDiskIndex, c.Epoch, c.Filepath, c.Data)
	f.Add(uint64(0), uint64(0), uint64(0), uint64(0), uint64(0), uint64(0), uint64(0),
		uint64(0), uint64(0), "", []byte{})
	m := ^uint64(0)
	f.Add(m, m, m, m, m, m, m, m, m, "relative/path", bytes.Repeat([]byte{0x5A}, 4096))

	f.Fuzz(func(t *testing.T, shardID, replicaID, from, index, term, chunkID, fileSize,
		onDiskIndex, epoch uint64, filepath string, data []byte,
	) {
		in := proto.SnapshotChunk{
			BinVer:      proto.WireVersion,
			ShardID:     shardID,
			ReplicaID:   replicaID,
			From:        from,
			Index:       index,
			Term:        term,
			ChunkID:     chunkID,
			ChunkCount:  1,
			ChunkSize:   uint64(len(data)),
			FileSize:    fileSize,
			Filepath:    filepath,
			OnDiskIndex: onDiskIndex,
			Epoch:       epoch,
			Data:        data,
		}
		h := SnapshotHeader{
			ShardID: shardID, ReplicaID: replicaID, Index: index, Term: term,
			ChunkCount: 1, Epoch: epoch, From: from,
		}
		handler := newTestHandler()
		sr := newSnapshotReceiver(4, 1<<30, 0, 0, handler)
		if err := sr.validateChunk(&in, &h); err != nil {
			t.Skipf("receiver refuses this chunk by policy: %v", err)
		}
		frames, err := encodeSnapshotChunkFrames(t, []proto.SnapshotChunk{in})
		if err != nil {
			t.Skipf("encoder refuses this chunk: %v", err)
		}

		sr.receiveChunks(&testChunkReader{data: frames}, &h, fuzzSnapshotPeer, PeerAuth{}, make(chan struct{}))

		snaps := handler.getSnapshots()
		if len(snaps) != 1 || len(snaps[0]) != 1 {
			t.Fatalf("valid chunk not delivered: %d snapshots", len(snaps))
		}
		got := snaps[0][0]
		if !bytes.Equal(got.Data, in.Data) {
			t.Fatalf("data differs: got %d bytes want %d", len(got.Data), len(in.Data))
		}
		if !snapshotChunksEqual(&got, &in) {
			t.Fatalf("round trip differs:\n got %+v\nwant %+v", got, in)
		}
		if b := sr.memoryBudget.Load(); b != 1<<30 {
			t.Fatalf("memory budget not restored: %d", b)
		}
	})
}

// snapshotChunksEqual compares the scalar fields of two chunks; the caller
// compares Data, and the round-trip target leaves Membership and FileInfo zero.
func snapshotChunksEqual(a, b *proto.SnapshotChunk) bool {
	return a.ShardID == b.ShardID && a.ReplicaID == b.ReplicaID && a.From == b.From &&
		a.Index == b.Index && a.Term == b.Term && a.ChunkID == b.ChunkID &&
		a.ChunkCount == b.ChunkCount && a.ChunkSize == b.ChunkSize && a.FileSize == b.FileSize &&
		a.Filepath == b.Filepath && a.FileChunkID == b.FileChunkID &&
		a.FileChunkCount == b.FileChunkCount && a.HasFileInfo == b.HasFileInfo &&
		a.OnDiskIndex == b.OnDiskIndex && a.DeploymentID == b.DeploymentID &&
		a.BinVer == b.BinVer && a.Epoch == b.Epoch
}
