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
	"context"
	"testing"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/registry"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// streamRecvBound ends a wait of these tests that will not succeed.
const streamRecvBound = 10 * time.Second

// streamRecvChunk is chunk id of a snapshot of count chunks with every field
// the receiver checks against the stream header.
func streamRecvChunk(id, count, epoch uint64) *proto.SnapshotChunk {
	return &proto.SnapshotChunk{
		BinVer:       proto.WireVersion,
		DeploymentID: 42,
		ShardID:      1,
		ReplicaID:    2,
		From:         1,
		Index:        10,
		Term:         1,
		Epoch:        epoch,
		ChunkID:      id,
		ChunkCount:   count,
		ChunkSize:    5,
		Data:         []byte("chunk"),
	}
}

// openSnapshotRecvStream opens a snapshot stream from sender to receiver and
// writes the header that first implies.
func openSnapshotRecvStream(t *testing.T, sender, receiver *QUICTransport, first *proto.SnapshotChunk) *quic.Stream {
	t.Helper()
	conn, err := sender.getConnection(receiver.Addr().String(), "")
	if err != nil {
		t.Fatalf("getConnection: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), streamRecvBound)
	defer cancel()
	stream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		t.Fatalf("OpenStreamSync: %v", err)
	}
	t.Cleanup(func() { stream.CancelWrite(0) })
	if err := writeSnapshotHeader(stream, first, WireVersion); err != nil {
		t.Fatalf("writeSnapshotHeader: %v", err)
	}
	return stream
}

// sendStreamRecvChunk writes chunk to stream as one frame.
func sendStreamRecvChunk(t *testing.T, stream *quic.Stream, chunk *proto.SnapshotChunk) {
	t.Helper()
	buf := make([]byte, chunk.Size())
	n, err := chunk.MarshalTo(buf)
	if err != nil {
		t.Fatalf("MarshalTo: %v", err)
	}
	if err := writeSnapshotChunkFrame(stream, buf[:n], WireVersion, chunk.ShardID, chunk.ReplicaID, chunk.ChunkID); err != nil {
		t.Fatalf("writeSnapshotChunkFrame(%d): %v", chunk.ChunkID, err)
	}
}

// sendStreamRecvChunkHeader writes the frame header of chunk to stream and
// returns the body that is still to be sent.
func sendStreamRecvChunkHeader(t *testing.T, stream *quic.Stream, chunk *proto.SnapshotChunk) []byte {
	t.Helper()
	body := make([]byte, chunk.Size())
	n, err := chunk.MarshalTo(body)
	if err != nil {
		t.Fatalf("MarshalTo: %v", err)
	}
	var frame bytes.Buffer
	if err := writeFrameAt(&frame, body[:n], FlagNone, WireVersion); err != nil {
		t.Fatalf("writeFrameAt(%d): %v", chunk.ChunkID, err)
	}
	writeStreamRecv(t, stream, frame.Next(FrameHeaderSize))
	return frame.Bytes()
}

// writeStreamRecv writes raw bytes to stream.
func writeStreamRecv(t *testing.T, stream *quic.Stream, raw []byte) {
	t.Helper()
	if err := stream.SetWriteDeadline(time.Now().Add(streamRecvBound)); err != nil {
		t.Fatalf("SetWriteDeadline: %v", err)
	}
	if _, err := stream.Write(raw); err != nil {
		t.Fatalf("stream write: %v", err)
	}
}

// awaitChargedSnapshotChunks waits until tr has charged exactly chunks to its
// snapshot memory budget. The receiver charges a chunk when it has read the
// frame header and before it reads the body, so a charge for a chunk whose
// body was not sent shows that the receiver has finished every earlier chunk
// and has nothing left to do but wait for that body.
func awaitChargedSnapshotChunks(t *testing.T, tr *QUICTransport, chunks ...*proto.SnapshotChunk) {
	t.Helper()
	var want int64
	for _, chunk := range chunks {
		want += int64(chunk.Size()) + snapshotChunkStructBytes
	}
	pollUntil(t, streamRecvBound, time.Millisecond, "the receiver never charged the chunks sent to it",
		func() bool { return tr.snapshotRecv.maxMemory-tr.snapshotRecv.AvailableMemory() == want })
}

// snapshotPeerUse sums the slots and the memory in use over all peers.
func snapshotPeerUse(sr *snapshotReceiver) (slots int, reserved int64) {
	sr.peerMu.Lock()
	defer sr.peerMu.Unlock()
	for _, use := range sr.peerUse {
		slots += use.slots
		reserved += use.reserved
	}
	return slots, reserved
}

// TestSnapshotReceiver_EpochPinnedForTheTransfer verifies on a real stream
// that the epoch a snapshot header names stays registered as in flight while
// the receiver waits for the body of a later chunk, and is released once when
// the transfer has ended.
func TestSnapshotReceiver_EpochPinnedForTheTransfer(t *testing.T) {
	const epoch = 42
	mtls := testMTLSConfig(t)
	handler := newTestHandler()
	receiver, err := NewQUICTransport(Config{
		ListenAddress: "127.0.0.1:0",
		DeploymentID:  42,
		MTLSConfig:    mtls,
	}, handler, registry.NewRegistry())
	if err != nil {
		t.Fatalf("NewQUICTransport: %v", err)
	}
	tracker := newTestEpochTracker()
	receiver.SetEpochTracker(tracker)
	if err := receiver.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = receiver.Stop() })
	sender := newStartedTransport(t, mtls, registry.NewRegistry(), newTestHandler())

	first, second := streamRecvChunk(0, 2, epoch), streamRecvChunk(1, 2, epoch)
	stream := openSnapshotRecvStream(t, sender, receiver, first)
	sendStreamRecvChunk(t, stream, first)
	pollUntil(t, streamRecvBound, time.Millisecond, "the epoch of the arriving snapshot was never in flight",
		func() bool { return tracker.registeredCount(epoch)-tracker.deregisteredCount(epoch) == 1 })
	body := sendStreamRecvChunkHeader(t, stream, second)
	awaitChargedSnapshotChunks(t, receiver, first, second)
	if reg, dereg := tracker.registeredCount(epoch), tracker.deregisteredCount(epoch); reg != 1 || dereg != 0 {
		t.Fatalf("with the second chunk's body outstanding the epoch was registered %d and released %d times, want 1 and 0", reg, dereg)
	}

	writeStreamRecv(t, stream, body)
	if err := stream.Close(); err != nil {
		t.Fatalf("close stream: %v", err)
	}
	handler.waitSnapshot(t, streamRecvBound)
	pollUntil(t, streamRecvBound, time.Millisecond, "the epoch was not released after the transfer",
		func() bool { return tracker.deregisteredCount(epoch) == 1 })
	pollUntil(t, streamRecvBound, time.Millisecond, "the receive never ended",
		func() bool { return receiver.snapshotTracker.InFlight() == 0 })
	if reg, dereg := tracker.totalReg.Load(), tracker.totalDereg.Load(); reg != 1 || dereg != 1 {
		t.Fatalf("epochs registered %d and released %d times in all, want 1 and 1", reg, dereg)
	}
	if got := handler.snapshotCount.Load(); got != 1 {
		t.Fatalf("HandleSnapshot was called %d times, want 1", got)
	}
}

// TestSnapshotReceiver_StopEndsStalledStream verifies that Stop ends a
// receive that is blocked in the read of a chunk body, because its sender went
// silent after the second frame header, well before the per-frame read
// deadline: the transfer is counted once, as a shutdown, is not handed on, and
// gives its memory back.
func TestSnapshotReceiver_StopEndsStalledStream(t *testing.T) {
	mtls := testMTLSConfig(t)
	handler := newTestHandler()
	rec := &dropRecorder{}
	receiver := newStartedTransport(t, mtls, registry.NewRegistry(), handler,
		func(c *Config) { c.Metrics = rec })
	sender := newStartedTransport(t, mtls, registry.NewRegistry(), newTestHandler())

	first, second := streamRecvChunk(0, 3, 0), streamRecvChunk(1, 3, 0)
	stream := openSnapshotRecvStream(t, sender, receiver, first)
	sendStreamRecvChunk(t, stream, first)
	sendStreamRecvChunkHeader(t, stream, second)
	awaitChargedSnapshotChunks(t, receiver, first, second)

	stopWithin(context.Background(), t, receiver, "receiver")
	if t.Failed() {
		return
	}

	rejects := rec.rejects()
	if len(rejects) != 1 || rejects[0].reason != string(snapshotRejectShutdown) || rejects[0].shardID != 1 {
		t.Fatalf("rejections = %+v, want one of shard 1 with reason %q", rejects, snapshotRejectShutdown)
	}
	if got := handler.snapshotCount.Load(); got != 0 {
		t.Fatalf("HandleSnapshot was called %d times for a partial transfer, want 0", got)
	}
	if got, want := receiver.snapshotRecv.AvailableMemory(), receiver.snapshotRecv.maxMemory; got != want {
		t.Fatalf("available memory = %d after Stop, want %d", got, want)
	}
}

// gatedSnapshotHandler holds each HandleSnapshot call until release is closed.
type gatedSnapshotHandler struct {
	*testHandler
	entered chan struct{}
	release chan struct{}
}

func (h *gatedSnapshotHandler) HandleSnapshot(chunks []proto.SnapshotChunk, peer PeerAuth) error {
	h.entered <- struct{}{}
	<-h.release
	return h.testHandler.HandleSnapshot(chunks, peer)
}

// TestSnapshotReceiver_ReceiverBudgetReturnsToFull reads the budget of the
// transport that receives a snapshot: it is in use while the handler has the
// chunks, and full again, with nothing left to the peer's account, once the
// snapshot has been delivered.
func TestSnapshotReceiver_ReceiverBudgetReturnsToFull(t *testing.T) {
	handler := &gatedSnapshotHandler{
		testHandler: newTestHandler(),
		entered:     make(chan struct{}, 1),
		release:     make(chan struct{}),
	}
	sender, receiver, cleanup := transportPairWith(t, 42, newTestHandler(), handler)
	t.Cleanup(cleanup)
	released := false
	release := func() {
		if !released {
			released = true
			close(handler.release)
		}
	}
	// Runs before cleanup, so a failed test does not leave Stop waiting.
	t.Cleanup(release)

	sent := make(chan error, 1)
	go func() { sent <- sender.SendSnapshot([]proto.SnapshotChunk{*streamRecvChunk(0, 1, 0)}) }()
	waitForChan(t, handler.entered, testDialTimeout, "the snapshot never reached the handler")

	sr := receiver.snapshotRecv
	used := sr.maxMemory - sr.AvailableMemory()
	if used <= 0 {
		t.Fatalf("memory in use = %d while the handler holds the snapshot, want more than 0", used)
	}
	if slots, reserved := snapshotPeerUse(sr); slots != 1 || reserved != used {
		t.Fatalf("the peer's use = %d slots and %d bytes, want 1 and %d", slots, reserved, used)
	}

	release()
	handler.waitSnapshot(t, streamRecvBound)
	pollUntil(t, streamRecvBound, time.Millisecond, "the receive never ended",
		func() bool { return receiver.snapshotTracker.InFlight() == 0 })
	if got := sr.AvailableMemory(); got != sr.maxMemory {
		t.Fatalf("available memory = %d after the delivery, want %d", got, sr.maxMemory)
	}
	if slots, reserved := snapshotPeerUse(sr); slots != 0 || reserved != 0 {
		t.Fatalf("the peer's use = %d slots and %d bytes after the delivery, want none", slots, reserved)
	}
	select {
	case err := <-sent:
		if err != nil {
			t.Fatalf("SendSnapshot: %v", err)
		}
	case <-time.After(streamRecvBound):
		t.Fatal("SendSnapshot did not return after the delivery")
	}
}
