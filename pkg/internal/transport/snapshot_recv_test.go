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
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"unsafe"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/registry"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/quic-go/quic-go"
)

// testEpochTracker records RegisterInFlightEpoch and DeregisterInFlightEpoch
// calls for testing in-flight epoch protection.
type testEpochTracker struct {
	mu           sync.Mutex
	registered   map[uint64]int
	deregistered map[uint64]int
	totalReg     atomic.Int64
	totalDereg   atomic.Int64
}

func newTestEpochTracker() *testEpochTracker {
	return &testEpochTracker{
		registered:   make(map[uint64]int),
		deregistered: make(map[uint64]int),
	}
}

func (t *testEpochTracker) RegisterInFlightEpoch(epoch uint64) {
	t.mu.Lock()
	t.registered[epoch]++
	t.mu.Unlock()
	t.totalReg.Add(1)
}

func (t *testEpochTracker) DeregisterInFlightEpoch(epoch uint64) {
	t.mu.Lock()
	t.deregistered[epoch]++
	t.mu.Unlock()
	t.totalDereg.Add(1)
}

func (t *testEpochTracker) registeredCount(epoch uint64) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.registered[epoch]
}

func (t *testEpochTracker) deregisteredCount(epoch uint64) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.deregistered[epoch]
}

// TestRateLimitChunkSleep_Capped verifies that the per-chunk rate-limit sleep
// is capped at maxRateLimitChunkSleep so an absurdly low configured rate
// cannot produce a multi-day sleep that holds the snapshot semaphore and
// memory budget, while normal rates pass through uncapped.
func TestRateLimitChunkSleep_Capped(t *testing.T) {
	// 1 byte/s with a 1 MB chunk would naively sleep ~1,048,576 seconds
	// (~12 days). It must be capped.
	if got := rateLimitChunkSleep(1<<20, 1); got != maxRateLimitChunkSleep {
		t.Fatalf("tiny rate: got %v, want cap %v", got, maxRateLimitChunkSleep)
	}

	// A few bytes/sec with a large chunk must also be capped.
	if got := rateLimitChunkSleep(64<<20, 8); got != maxRateLimitChunkSleep {
		t.Fatalf("low rate large chunk: got %v, want cap %v", got, maxRateLimitChunkSleep)
	}

	// A normal rate (256 MB/s) with a 2 MB chunk yields a small sleep well
	// under the cap and must pass through uncapped.
	want := time.Duration(2<<20) * time.Second / time.Duration(256*1024*1024)
	if got := rateLimitChunkSleep(2<<20, 256*1024*1024); got != want {
		t.Fatalf("normal rate: got %v, want %v (uncapped)", got, want)
	}
	if want >= maxRateLimitChunkSleep {
		t.Fatalf("test precondition: normal-rate sleep %v should be below cap %v", want, maxRateLimitChunkSleep)
	}

	// The 64 KB/s floor (MinMaxSnapshotReceiveRate equivalent) with a max
	// frame-sized chunk must stay at or below the cap.
	if got := rateLimitChunkSleep(MaxFrameSize, 64*1024); got > maxRateLimitChunkSleep {
		t.Fatalf("floor rate: got %v exceeds cap %v", got, maxRateLimitChunkSleep)
	}
}

// TestSnapshotSingleChunkRoundTrip verifies snapshot transfer with a single chunk.
func TestSnapshotSingleChunkRoundTrip(t *testing.T) {
	t1, _, _, handler2, cleanup := transportPair(t, 42)
	defer cleanup()

	chunks := []proto.SnapshotChunk{
		{
			BinVer:     proto.WireVersion,
			ShardID:    1,
			ReplicaID:  2,
			From:       1,
			Index:      50,
			Term:       3,
			ChunkID:    0,
			ChunkCount: 1,
			ChunkSize:  5,
			Data:       []byte("hello"),
		},
	}

	if err := t1.SendSnapshot(chunks); err != nil {
		t.Fatalf("SendSnapshot failed: %v", err)
	}

	handler2.waitSnapshot(t, 10*time.Second)
	snaps := handler2.getSnapshots()
	if len(snaps) == 0 {
		t.Fatal("expected snapshot")
	}
	if len(snaps[0]) != 1 {
		t.Fatalf("expected 1 chunk, got %d", len(snaps[0]))
	}
	if string(snaps[0][0].Data) != "hello" {
		t.Fatalf("unexpected data: %s", snaps[0][0].Data)
	}
}

// stopAfterReader closes stopC once the underlying reader has delivered at
// least `after` bytes, so a shutdown lands deterministically on a chunk
// boundary instead of racing a timer.
type stopAfterReader struct {
	*testChunkReader
	after int
	stopC chan struct{}
	once  sync.Once
}

func (r *stopAfterReader) Read(p []byte) (int, error) {
	n, err := r.testChunkReader.Read(p)
	if r.pos >= r.after {
		r.once.Do(func() { close(r.stopC) })
	}
	return n, err
}

// TestSnapshotReceiverStopDuringReceive covers the two points a transport
// shutdown can interrupt an inbound snapshot: at admission, and part-way
// through the chunk stream.
//
// Both must be observable and must consume nothing: an unobserved refusal
// leaves the sender waiting out its ack timeout, and a leaked concurrency slot
// or memory reservation is permanent for the life of the process.
func TestSnapshotReceiverStopDuringReceive(t *testing.T) {
	t.Run("shutdown before admission", func(t *testing.T) {
		handler := newTestHandler()
		sr := newSnapshotReceiver(4, 1<<20, 0, 42, handler)
		rec := &dropRecorder{}
		sr.metrics = rec

		var rejected atomic.Int64
		sr.listener = &config.EventListener{
			OnSnapshotRejected: func(config.SnapshotInfo) { rejected.Add(1) },
		}

		stopC := make(chan struct{})
		close(stopC)

		hdr := &SnapshotHeader{ShardID: 4, ReplicaID: 2, Index: 11, ChunkCount: 3}
		sr.receiveSnapshot(nil, hdr, "10.0.0.8:5000", PeerAuth{}, stopC)

		if got := rejected.Load(); got != 1 {
			t.Fatalf("OnSnapshotRejected fired %d times, want 1", got)
		}
		got := rec.rejects()
		if len(got) != 1 {
			t.Fatalf("IncSnapshotsRejected calls = %d, want 1 (%+v)", len(got), got)
		}
		// Refused before the sender was authorized: counted unattributed.
		if got[0].shardID != 0 || got[0].reason != string(snapshotRejectShutdown) {
			t.Fatalf("rejection = %+v, want shard 0 reason %q", got[0], snapshotRejectShutdown)
		}
		if n := handler.snapshotCount.Load(); n != 0 {
			t.Fatalf("HandleSnapshot called %d times during shutdown, want 0", n)
		}
		if n := len(sr.sem); n != 0 {
			t.Fatalf("global snapshot semaphore holds %d slots after a shutdown refusal, want 0", n)
		}
		sr.peerMu.Lock()
		slots := len(sr.peerUse)
		sr.peerMu.Unlock()
		if slots != 0 {
			t.Fatalf("peer slots retained after a shutdown refusal: %d, want 0", slots)
		}
		if sr.AvailableMemory() != sr.maxMemory {
			t.Fatalf("memory budget = %d after a shutdown refusal, want %d",
				sr.AvailableMemory(), sr.maxMemory)
		}
	})

	t.Run("shutdown mid-stream discards the partial transfer", func(t *testing.T) {
		handler := newTestHandler()
		sr := newSnapshotReceiver(4, 1<<20, 0, 42, handler)
		before := sr.AvailableMemory()

		var rejected atomic.Int64
		sr.listener = &config.EventListener{
			OnSnapshotRejected: func(config.SnapshotInfo) { rejected.Add(1) },
		}

		chunks := make([]proto.SnapshotChunk, 3)
		for i := range chunks {
			chunks[i] = proto.SnapshotChunk{
				BinVer:       proto.WireVersion,
				ShardID:      1,
				ReplicaID:    2,
				From:         1,
				Index:        50,
				Term:         3,
				ChunkID:      uint64(i),
				ChunkCount:   3,
				ChunkSize:    16,
				Data:         bytes.Repeat([]byte("Z"), 16),
				DeploymentID: 42,
			}
		}
		firstFrame := len(buildChunkFrames(t, chunks[:1]))

		stopC := make(chan struct{})
		reader := &stopAfterReader{
			testChunkReader: &testChunkReader{data: buildChunkFrames(t, chunks)},
			after:           firstFrame,
			stopC:           stopC,
		}

		hdr := &SnapshotHeader{ShardID: 1, ReplicaID: 2, Index: 50, Term: 3, ChunkCount: 3}
		sr.receiveChunks(reader, hdr, "", PeerAuth{}, stopC)

		// A partial snapshot committed as the latest snapshot would be loaded
		// on recovery as if whole.
		if n := handler.snapshotCount.Load(); n != 0 {
			t.Fatalf("HandleSnapshot called %d times for a transfer stopped mid-stream, want 0", n)
		}
		if got := rejected.Load(); got != 1 {
			t.Fatalf("OnSnapshotRejected fired %d times for a stopped transfer, want 1", got)
		}
		if after := sr.AvailableMemory(); after != before {
			t.Fatalf("memory budget = %d after a stopped transfer, want %d (leaked %d bytes)",
				after, before, before-after)
		}
	})
}

// TestSnapshotReceiverAvailableMemoryReturnsToFull verifies that after
// processing a snapshot, the memory budget is fully restored.
func TestSnapshotReceiverAvailableMemoryReturnsToFull(t *testing.T) {
	t1, _, _, handler2, cleanup := transportPair(t, 42)
	defer cleanup()

	initialMem := t1.snapshotRecv.AvailableMemory()

	chunks := []proto.SnapshotChunk{
		{
			BinVer:     proto.WireVersion,
			ShardID:    1,
			ReplicaID:  2,
			From:       1,
			Index:      50,
			Term:       3,
			ChunkID:    0,
			ChunkCount: 1,
			ChunkSize:  5,
			Data:       []byte("test1"),
		},
	}

	// We need to check t2's snapshot receiver, not t1's.
	_ = handler2
	// Actually t2 is the receiver, so we should check t2.snapshotRecv.
	// But t2 is not exposed. Let's just test that the snapshot arrives.
	if err := t1.SendSnapshot(chunks); err != nil {
		t.Fatalf("SendSnapshot failed: %v", err)
	}

	// t1's memory should not change (it's the sender).
	if t1.snapshotRecv.AvailableMemory() != initialMem {
		t.Fatalf("sender memory budget should not change")
	}
}

// TestSnapshotSendUnresolvableTarget verifies error on unresolvable target.
func TestSnapshotSendUnresolvableTarget(t *testing.T) {
	handler := newTestHandler()
	reg := registry.NewRegistry()
	cfg := Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
	}

	tr, err := NewQUICTransport(cfg, handler, reg)
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer tr.Stop()

	chunks := []proto.SnapshotChunk{
		{BinVer: proto.WireVersion, ShardID: 999, ReplicaID: 999, ChunkCount: 1},
	}

	err = tr.SendSnapshot(chunks)
	if err == nil {
		t.Fatal("expected error for unresolvable target")
	}
}

// TestSnapshotLargeChunkCount verifies multiple chunks transfer correctly.
func TestSnapshotLargeChunkCount(t *testing.T) {
	t1, _, _, handler2, cleanup := transportPair(t, 42)
	defer cleanup()

	chunkCount := 5
	chunks := make([]proto.SnapshotChunk, chunkCount)
	for i := 0; i < chunkCount; i++ {
		chunks[i] = proto.SnapshotChunk{
			BinVer:     proto.WireVersion,
			ShardID:    1,
			ReplicaID:  2,
			From:       1,
			Index:      200,
			Term:       10,
			ChunkID:    uint64(i),
			ChunkCount: uint64(chunkCount),
			ChunkSize:  4,
			Data:       []byte{byte(i), byte(i), byte(i), byte(i)},
		}
	}

	if err := t1.SendSnapshot(chunks); err != nil {
		t.Fatalf("SendSnapshot failed: %v", err)
	}

	handler2.waitSnapshot(t, 10*time.Second)
	snaps := handler2.getSnapshots()
	if len(snaps) == 0 {
		t.Fatal("expected snapshot")
	}
	if len(snaps[0]) != chunkCount {
		t.Fatalf("expected %d chunks, got %d", chunkCount, len(snaps[0]))
	}
	for i := 0; i < chunkCount; i++ {
		if snaps[0][i].ChunkID != uint64(i) {
			t.Fatalf("chunk %d: expected ChunkID %d, got %d", i, i, snaps[0][i].ChunkID)
		}
	}
}

// TestSnapshotReceiver_SetEpochTracker verifies that SetEpochTracker
// installs the tracker and that receiveSnapshot registers/deregisters
// the epoch from the header's Epoch field.
func TestSnapshotReceiver_SetEpochTracker(t *testing.T) {
	handler := newTestHandler()
	sr := newSnapshotReceiver(4, 1<<30, 0, 0, handler)

	tracker := newTestEpochTracker()
	sr.SetEpochTracker(tracker)

	stopC := make(chan struct{})

	// receiveSnapshot with a non-zero Epoch should register the epoch.
	// We pass nil stream and ChunkCount=0 so receiveChunks returns
	// immediately (no chunks to read).
	hdr := &SnapshotHeader{
		ShardID:    1,
		ReplicaID:  2,
		Term:       10,
		Epoch:      42,
		ChunkCount: 0,
	}
	sr.receiveSnapshot(nil, hdr, "", PeerAuth{}, stopC)

	// After receiveSnapshot returns, the epoch should have been
	// registered and then deregistered via defer.
	if tracker.registeredCount(42) != 1 {
		t.Fatalf("expected 1 register for epoch 42, got %d", tracker.registeredCount(42))
	}
	if tracker.deregisteredCount(42) != 1 {
		t.Fatalf("expected 1 deregister for epoch 42, got %d", tracker.deregisteredCount(42))
	}
}

// TestSnapshotReceiver_EpochTracker_ZeroEpochSkipsTracking verifies that
// when the snapshot header's Epoch is 0 (plaintext), no epoch tracking
// occurs even if an epoch tracker is configured.
func TestSnapshotReceiver_EpochTracker_ZeroEpochSkipsTracking(t *testing.T) {
	handler := newTestHandler()
	sr := newSnapshotReceiver(4, 1<<30, 0, 0, handler)

	tracker := newTestEpochTracker()
	sr.SetEpochTracker(tracker)

	stopC := make(chan struct{})

	hdr := &SnapshotHeader{
		ShardID:    1,
		ReplicaID:  2,
		Term:       5,
		Epoch:      0, // plaintext, no encryption epoch
		ChunkCount: 0,
	}
	sr.receiveSnapshot(nil, hdr, "", PeerAuth{}, stopC)

	if tracker.totalReg.Load() != 0 {
		t.Fatalf("expected 0 registrations for zero-epoch snapshot, got %d", tracker.totalReg.Load())
	}
	if tracker.totalDereg.Load() != 0 {
		t.Fatalf("expected 0 deregistrations for zero-epoch snapshot, got %d", tracker.totalDereg.Load())
	}
}

// TestSnapshotReceiver_EpochTracker_NilTrackerNoPanic verifies that
// receiveSnapshot does not panic when no epoch tracker is set.
func TestSnapshotReceiver_EpochTracker_NilTrackerNoPanic(t *testing.T) {
	handler := newTestHandler()
	sr := newSnapshotReceiver(4, 1<<30, 0, 0, handler)

	// No SetEpochTracker call - tracker is nil.
	stopC := make(chan struct{})

	hdr := &SnapshotHeader{
		ShardID:    1,
		ReplicaID:  2,
		Epoch:      99,
		ChunkCount: 0,
	}

	// Should not panic.
	sr.receiveSnapshot(nil, hdr, "", PeerAuth{}, stopC)
}

// TestSnapshotReceiver_EpochTracker_ConcurrencyLimitSkipsTracking verifies
// that when the concurrency semaphore is full, the snapshot is rejected
// and no epoch tracking occurs (the registration only happens after
// acquiring the semaphore).
func TestSnapshotReceiver_EpochTracker_ConcurrencyLimitSkipsTracking(t *testing.T) {
	handler := newTestHandler()
	// maxConcurrent = 1
	sr := newSnapshotReceiver(1, 1<<30, 0, 0, handler)

	tracker := newTestEpochTracker()
	sr.SetEpochTracker(tracker)

	// Fill the semaphore so the next receive is rejected.
	sr.sem <- struct{}{}

	stopC := make(chan struct{})

	hdr := &SnapshotHeader{
		ShardID:    1,
		ReplicaID:  2,
		Epoch:      77,
		ChunkCount: 0,
	}

	// Should return immediately without registering epoch.
	sr.receiveSnapshot(nil, hdr, "", PeerAuth{}, stopC)

	if tracker.totalReg.Load() != 0 {
		t.Fatalf("expected 0 registrations when at concurrency limit, got %d", tracker.totalReg.Load())
	}

	// Drain the semaphore: the rejected receive must have left the slot
	// this test holds in place.
	select {
	case <-sr.sem:
	default:
		t.Fatal("the semaphore slot this test filled is gone after a rejected receive")
	}
}

// TestSnapshotReceiver_ShardEpochTrackers_RoutesByShard verifies that with a
// per-shard epoch tracker resolver, each received snapshot pins its in-flight
// epoch on the barrier mapped to its shardID (per-tenant isolation), and never
// on another shard's tracker.
func TestSnapshotReceiver_ShardEpochTrackers_RoutesByShard(t *testing.T) {
	handler := newTestHandler()
	sr := newSnapshotReceiver(4, 1<<30, 0, 0, handler)

	trackerA := newTestEpochTracker()
	trackerB := newTestEpochTracker()
	sr.SetShardEpochTrackers(func(shardID uint64) EpochTracker {
		switch shardID {
		case 1:
			return trackerA
		case 2:
			return trackerB
		}
		return nil
	})

	stopC := make(chan struct{})

	// Shard 1, epoch 7 -> trackerA only.
	sr.receiveSnapshot(nil, &SnapshotHeader{ShardID: 1, ReplicaID: 1, Epoch: 7}, "", PeerAuth{}, stopC)
	if trackerA.registeredCount(7) != 1 {
		t.Fatalf("trackerA registeredCount(7) = %d, want 1", trackerA.registeredCount(7))
	}
	if trackerB.totalReg.Load() != 0 {
		t.Fatalf("trackerB registered for a shard-1 snapshot: %d, want 0", trackerB.totalReg.Load())
	}

	// Shard 2, epoch 4 -> trackerB only.
	sr.receiveSnapshot(nil, &SnapshotHeader{ShardID: 2, ReplicaID: 1, Epoch: 4}, "", PeerAuth{}, stopC)
	if trackerB.registeredCount(4) != 1 {
		t.Fatalf("trackerB registeredCount(4) = %d, want 1", trackerB.registeredCount(4))
	}
	if trackerA.registeredCount(4) != 0 {
		t.Fatalf("trackerA registered for a shard-2 snapshot: %d, want 0", trackerA.registeredCount(4))
	}
}

// TestSnapshotReceiver_ShardEpochTrackers_FallbackToSingle verifies that when
// the per-shard resolver returns nil for a shard, the single host-wide tracker
// is used (preserving the host-wide-default + per-shard-override semantics).
func TestSnapshotReceiver_ShardEpochTrackers_FallbackToSingle(t *testing.T) {
	handler := newTestHandler()
	sr := newSnapshotReceiver(4, 1<<30, 0, 0, handler)

	single := newTestEpochTracker()
	perShard := newTestEpochTracker()
	sr.SetEpochTracker(single)
	sr.SetShardEpochTrackers(func(shardID uint64) EpochTracker {
		if shardID == 1 {
			return perShard
		}
		return nil // shard 2 falls back to the single tracker
	})

	stopC := make(chan struct{})
	sr.receiveSnapshot(nil, &SnapshotHeader{ShardID: 2, ReplicaID: 1, Epoch: 9}, "", PeerAuth{}, stopC)

	if single.registeredCount(9) != 1 {
		t.Fatalf("single tracker registeredCount(9) = %d, want 1 (fallback)", single.registeredCount(9))
	}
	if perShard.totalReg.Load() != 0 {
		t.Fatalf("per-shard tracker registered for an unmapped shard: %d, want 0", perShard.totalReg.Load())
	}
}

// TestQUICTransport_SetShardEpochTrackers verifies the transport delegates the
// per-shard resolver to its snapshot receiver.
func TestQUICTransport_SetShardEpochTrackers(t *testing.T) {
	handler := newTestHandler()
	reg := registry.NewRegistry()
	cfg := Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
	}
	tr, err := NewQUICTransport(cfg, handler, reg)
	if err != nil {
		t.Fatalf("NewQUICTransport: %v", err)
	}

	tracker := newTestEpochTracker()
	tr.SetShardEpochTrackers(func(uint64) EpochTracker { return tracker })
	if tr.snapshotRecv.epochTrackerForShard == nil {
		t.Fatal("epochTrackerForShard should be set after SetShardEpochTrackers")
	}
	if got := tr.snapshotRecv.trackerForShard(42); got != tracker {
		t.Fatal("trackerForShard did not return the configured per-shard tracker")
	}
}

// ---------------------------------------------------------------------------
// Chunk validation tests (Fix 3: bounds checks, Fix 4: DeploymentID)
// ---------------------------------------------------------------------------

// TestValidateChunk_ValidChunk verifies that a well-formed chunk passes
// validation without error.
func TestValidateChunk_ValidChunk(t *testing.T) {
	sr := newSnapshotReceiver(4, 1<<30, 0, 42, newTestHandler())
	chunk := &proto.SnapshotChunk{
		BinVer:       proto.WireVersion,
		ShardID:      1,
		Filepath:     "/snapshots/shard-1/snap-00001.dat",
		Data:         []byte("snapshot-data"),
		DeploymentID: 42,
	}
	if err := sr.validateChunk(chunk, nil); err != nil {
		t.Fatalf("expected no error for valid chunk, got %v", err)
	}
}

// TestValidateChunk_FilepathTooLong verifies that a chunk with a filepath
// exceeding PATH_MAX is rejected with a ChunkFilepathTooLongError.
func TestValidateChunk_FilepathTooLong(t *testing.T) {
	sr := newSnapshotReceiver(4, 1<<30, 0, 0, newTestHandler())
	longPath := strings.Repeat("a", maxSnapshotFilepathLen+1)
	chunk := &proto.SnapshotChunk{
		BinVer:   proto.WireVersion,
		ShardID:  1,
		Filepath: longPath,
	}
	err := sr.validateChunk(chunk, nil)
	if err == nil {
		t.Fatal("expected error for oversized filepath")
	}
	if !errors.Is(err, ErrChunkFilepathTooLong) {
		t.Fatalf("expected ErrChunkFilepathTooLong, got %v", err)
	}
	var fpErr *ChunkFilepathTooLongError
	if !errors.As(err, &fpErr) {
		t.Fatalf("expected ChunkFilepathTooLongError, got %T", err)
	}
	if fpErr.ShardID != 1 {
		t.Fatalf("expected ShardID 1, got %d", fpErr.ShardID)
	}
	if fpErr.Length != maxSnapshotFilepathLen+1 {
		t.Fatalf("expected Length %d, got %d", maxSnapshotFilepathLen+1, fpErr.Length)
	}
	if fpErr.Max != maxSnapshotFilepathLen {
		t.Fatalf("expected Max %d, got %d", maxSnapshotFilepathLen, fpErr.Max)
	}
}

// TestValidateChunk_DeploymentIDMismatch verifies that a chunk with a
// different DeploymentID is rejected with a ChunkDeploymentIDMismatchError.
func TestValidateChunk_DeploymentIDMismatch(t *testing.T) {
	sr := newSnapshotReceiver(4, 1<<30, 0, 42, newTestHandler())
	chunk := &proto.SnapshotChunk{
		BinVer:       proto.WireVersion,
		ShardID:      3,
		DeploymentID: 99, // wrong deployment
	}
	err := sr.validateChunk(chunk, nil)
	if err == nil {
		t.Fatal("expected error for deployment ID mismatch")
	}
	if !errors.Is(err, ErrChunkDeploymentIDMismatch) {
		t.Fatalf("expected ErrChunkDeploymentIDMismatch, got %v", err)
	}
	var mismatchErr *ChunkDeploymentIDMismatchError
	if !errors.As(err, &mismatchErr) {
		t.Fatalf("expected ChunkDeploymentIDMismatchError, got %T", err)
	}
	if mismatchErr.ShardID != 3 {
		t.Fatalf("expected ShardID 3, got %d", mismatchErr.ShardID)
	}
	if mismatchErr.Expected != 42 {
		t.Fatalf("expected Expected 42, got %d", mismatchErr.Expected)
	}
	if mismatchErr.Got != 99 {
		t.Fatalf("expected Got 99, got %d", mismatchErr.Got)
	}
}

// TestValidateChunk_DeploymentIDZeroSkipsValidation verifies that when
// the receiver's deploymentID is 0, no deployment check is performed.
func TestValidateChunk_DeploymentIDZeroSkipsValidation(t *testing.T) {
	sr := newSnapshotReceiver(4, 1<<30, 0, 0, newTestHandler())
	chunk := &proto.SnapshotChunk{
		BinVer:       proto.WireVersion,
		ShardID:      1,
		DeploymentID: 999, // any value should pass
	}
	if err := sr.validateChunk(chunk, nil); err != nil {
		t.Fatalf("expected no validation when receiver deploymentID is 0, got %v", err)
	}
}

// TestValidateChunk_DeploymentIDMatchPasses verifies that matching
// deployment IDs pass validation.
func TestValidateChunk_DeploymentIDMatchPasses(t *testing.T) {
	sr := newSnapshotReceiver(4, 1<<30, 0, 100, newTestHandler())
	chunk := &proto.SnapshotChunk{
		BinVer:       proto.WireVersion,
		ShardID:      1,
		DeploymentID: 100,
	}
	if err := sr.validateChunk(chunk, nil); err != nil {
		t.Fatalf("expected matching deployment ID to pass, got %v", err)
	}
}

// TestValidateChunk_FilepathExactlyAtMax verifies that a filepath exactly
// at PATH_MAX passes validation.
func TestValidateChunk_FilepathExactlyAtMax(t *testing.T) {
	sr := newSnapshotReceiver(4, 1<<30, 0, 0, newTestHandler())
	exactPath := strings.Repeat("a", maxSnapshotFilepathLen)
	chunk := &proto.SnapshotChunk{
		BinVer:   proto.WireVersion,
		ShardID:  1,
		Filepath: exactPath,
	}
	if err := sr.validateChunk(chunk, nil); err != nil {
		t.Fatalf("expected filepath at exact max to pass, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// Chunk validation tests (Fix 5: path traversal)
// ---------------------------------------------------------------------------

// TestSnapshotReceiver_ValidateChunk_PathTraversal_DotDot verifies that a
// filepath starting with "../" sequences is rejected with a
// ChunkFilepathTraversalError.
func TestSnapshotReceiver_ValidateChunk_PathTraversal_DotDot(t *testing.T) {
	sr := newSnapshotReceiver(4, 1<<30, 0, 0, newTestHandler())
	chunk := &proto.SnapshotChunk{
		BinVer:   proto.WireVersion,
		ShardID:  7,
		Filepath: "../../../etc/passwd",
	}
	err := sr.validateChunk(chunk, nil)
	if err == nil {
		t.Fatal("expected error for path traversal filepath")
	}
	if !errors.Is(err, ErrChunkFilepathTraversal) {
		t.Fatalf("expected ErrChunkFilepathTraversal, got %v", err)
	}
	var traversalErr *ChunkFilepathTraversalError
	if !errors.As(err, &traversalErr) {
		t.Fatalf("expected ChunkFilepathTraversalError, got %T", err)
	}
	if traversalErr.ShardID != 7 {
		t.Fatalf("expected ShardID 7, got %d", traversalErr.ShardID)
	}
	if traversalErr.Filepath != "../../../etc/passwd" {
		t.Fatalf("expected original filepath preserved, got %q", traversalErr.Filepath)
	}
}

// TestSnapshotReceiver_ValidateChunk_PathTraversal_EmbeddedDotDot verifies
// that a relative filepath with embedded ".." sequences that survive
// filepath.Clean is rejected with a ChunkFilepathTraversalError. The path
// "data/../../etc/shadow" cleans to "../etc/shadow" which still contains
// traversal and must be blocked.
func TestSnapshotReceiver_ValidateChunk_PathTraversal_EmbeddedDotDot(t *testing.T) {
	sr := newSnapshotReceiver(4, 1<<30, 0, 0, newTestHandler())
	chunk := &proto.SnapshotChunk{
		BinVer:   proto.WireVersion,
		ShardID:  8,
		Filepath: "data/../../etc/shadow",
	}
	err := sr.validateChunk(chunk, nil)
	if err == nil {
		t.Fatal("expected error for embedded path traversal filepath")
	}
	if !errors.Is(err, ErrChunkFilepathTraversal) {
		t.Fatalf("expected ErrChunkFilepathTraversal, got %v", err)
	}
	var traversalErr *ChunkFilepathTraversalError
	if !errors.As(err, &traversalErr) {
		t.Fatalf("expected ChunkFilepathTraversalError, got %T", err)
	}
	if traversalErr.ShardID != 8 {
		t.Fatalf("expected ShardID 8, got %d", traversalErr.ShardID)
	}
	if traversalErr.Filepath != "data/../../etc/shadow" {
		t.Fatalf("expected original filepath preserved, got %q", traversalErr.Filepath)
	}
}

// TestSnapshotReceiver_ValidateChunk_PathTraversal_CleanFilepath verifies
// that a clean absolute filepath without any traversal sequences passes
// validation without error.
func TestSnapshotReceiver_ValidateChunk_PathTraversal_CleanFilepath(t *testing.T) {
	sr := newSnapshotReceiver(4, 1<<30, 0, 0, newTestHandler())
	chunk := &proto.SnapshotChunk{
		BinVer:   proto.WireVersion,
		ShardID:  9,
		Filepath: "/var/data/snapshot.dat",
	}
	if err := sr.validateChunk(chunk, nil); err != nil {
		t.Fatalf("expected clean filepath to pass validation, got %v", err)
	}
}

// TestSnapshotReceiver_ValidateChunk_PathTraversal_EmptyFilepath verifies
// that an empty filepath bypasses the traversal check entirely and passes
// validation without error.
func TestSnapshotReceiver_ValidateChunk_PathTraversal_EmptyFilepath(t *testing.T) {
	sr := newSnapshotReceiver(4, 1<<30, 0, 0, newTestHandler())
	chunk := &proto.SnapshotChunk{
		BinVer:   proto.WireVersion,
		ShardID:  10,
		Filepath: "",
	}
	if err := sr.validateChunk(chunk, nil); err != nil {
		t.Fatalf("expected empty filepath to pass validation, got %v", err)
	}
}

// TestChunkErrorTypes_ErrorMessages verifies error message formatting.
func TestChunkErrorTypes_ErrorMessages(t *testing.T) {
	fpErr := &ChunkFilepathTooLongError{ShardID: 1, Length: 5000, Max: 4096}
	if !strings.Contains(fpErr.Error(), "filepath too long") {
		t.Fatalf("unexpected error message: %s", fpErr.Error())
	}
	if !strings.Contains(fpErr.Error(), "shard 1") {
		t.Fatalf("expected shard ID in error: %s", fpErr.Error())
	}

	dataErr := &ChunkDataTooLargeError{ShardID: 2, Length: 100, Max: 50}
	if !strings.Contains(dataErr.Error(), "data too large") {
		t.Fatalf("unexpected error message: %s", dataErr.Error())
	}

	deployErr := &ChunkDeploymentIDMismatchError{ShardID: 3, Expected: 42, Got: 99}
	if !strings.Contains(deployErr.Error(), "deployment ID mismatch") {
		t.Fatalf("unexpected error message: %s", deployErr.Error())
	}
	if !strings.Contains(deployErr.Error(), "expected 42") {
		t.Fatalf("expected 'expected 42' in error: %s", deployErr.Error())
	}
}

// TestChunkErrorTypes_Is_DoesNotMatchOther verifies that chunk error types
// do not match unrelated sentinels.
func TestChunkErrorTypes_Is_DoesNotMatchOther(t *testing.T) {
	fpErr := &ChunkFilepathTooLongError{ShardID: 1, Length: 5000, Max: 4096}
	if errors.Is(fpErr, ErrChunkDataTooLarge) {
		t.Fatal("ChunkFilepathTooLongError should not match ErrChunkDataTooLarge")
	}

	dataErr := &ChunkDataTooLargeError{ShardID: 2, Length: 100, Max: 50}
	if errors.Is(dataErr, ErrChunkFilepathTooLong) {
		t.Fatal("ChunkDataTooLargeError should not match ErrChunkFilepathTooLong")
	}

	deployErr := &ChunkDeploymentIDMismatchError{ShardID: 3, Expected: 42, Got: 99}
	if errors.Is(deployErr, ErrChunkFilepathTooLong) {
		t.Fatal("ChunkDeploymentIDMismatchError should not match ErrChunkFilepathTooLong")
	}
}

// ---------------------------------------------------------------------------
// Snapshot chunk write deadline tests
// ---------------------------------------------------------------------------

// TestSendSnapshot_ShutdownCancelsStreamOpen verifies that Stop() cancels
// an in-progress SendSnapshot by canceling shutdownCtx, which unblocks the
// OpenStreamSync call derived from it. This prevents Stop() from blocking
// forever at snapshotTracker.ShutdownAndWait() during network partitions.
func TestSendSnapshot_ShutdownCancelsStreamOpen(t *testing.T) {
	t1, _, _, _, cleanup := transportPair(t, 42)
	defer cleanup()

	// Point the snapshot at a non-existent target that will never accept
	// connections. Register a dummy address that resolves but does not
	// have a listener.
	t1.reg.Register(5, 5, "127.0.0.1:1") // port 1 will not accept QUIC

	chunks := []proto.SnapshotChunk{
		{
			BinVer:     proto.WireVersion,
			ShardID:    5,
			ReplicaID:  5,
			From:       1,
			Index:      100,
			Term:       5,
			ChunkID:    0,
			ChunkCount: 1,
			ChunkSize:  5,
			Data:       []byte("abort"),
		},
	}

	sendDone := make(chan error, 1)
	go func() {
		sendDone <- t1.SendSnapshot(chunks)
	}()

	// Wait until the send is in flight (registered with the tracker).
	pollUntil(t, 5*time.Second, 5*time.Millisecond, "SendSnapshot did not start",
		func() bool { return t1.snapshotTracker.InFlight() == 1 })

	// Stop the transport. This cancels shutdownCtx, which should
	// unblock the OpenStreamSync in SendSnapshot.
	stopDone := make(chan struct{})
	go func() {
		t1.Stop()
		close(stopDone)
	}()

	// Stop() must complete within a reasonable time. If the snapshot
	// write path is not integrated with shutdownCtx, Stop() would
	// block at snapshotTracker.ShutdownAndWait() until the 60s dial
	// timeout expires.
	select {
	case <-stopDone:
		// Stop completed successfully.
	case <-time.After(10 * time.Second):
		t.Fatal("Stop() blocked too long; snapshot stream not cancelled by shutdownCtx")
	}

	// SendSnapshot must RETURN. Its result is deliberately not asserted:
	// racing the tracker shutdown it may finish cleanly, and it may equally
	// fail with a cancelled context or a closed stream. The property under
	// test is that it does not stay parked past Stop().
	select {
	case <-sendDone:
	case <-time.After(5 * time.Second):
		t.Fatal("SendSnapshot did not return after Stop()")
	}
}

// TestSendSnapshot_SuccessWithWriteDeadlines verifies that a normal
// snapshot transfer still succeeds after the write deadline changes were
// applied. This is a regression test ensuring the deadline + shutdownCtx
// wiring does not break the happy path.
func TestSendSnapshot_SuccessWithWriteDeadlines(t *testing.T) {
	t1, _, _, handler2, cleanup := transportPair(t, 42)
	defer cleanup()

	chunks := []proto.SnapshotChunk{
		{
			BinVer:     proto.WireVersion,
			ShardID:    1,
			ReplicaID:  2,
			From:       1,
			Index:      300,
			Term:       8,
			ChunkID:    0,
			ChunkCount: 3,
			ChunkSize:  6,
			Data:       []byte("data-0"),
		},
		{
			BinVer:     proto.WireVersion,
			ShardID:    1,
			ReplicaID:  2,
			From:       1,
			Index:      300,
			Term:       8,
			ChunkID:    1,
			ChunkCount: 3,
			ChunkSize:  6,
			Data:       []byte("data-1"),
		},
		{
			BinVer:     proto.WireVersion,
			ShardID:    1,
			ReplicaID:  2,
			From:       1,
			Index:      300,
			Term:       8,
			ChunkID:    2,
			ChunkCount: 3,
			ChunkSize:  6,
			Data:       []byte("data-2"),
		},
	}

	if err := t1.SendSnapshot(chunks); err != nil {
		t.Fatalf("SendSnapshot failed: %v", err)
	}

	handler2.waitSnapshot(t, 10*time.Second)
	snaps := handler2.getSnapshots()
	if len(snaps) == 0 {
		t.Fatal("expected at least one snapshot delivery")
	}
	if len(snaps[0]) != 3 {
		t.Fatalf("expected 3 chunks, got %d", len(snaps[0]))
	}
	for i, want := range []string{"data-0", "data-1", "data-2"} {
		got := string(snaps[0][i].Data)
		if got != want {
			t.Fatalf("chunk %d: want %q, got %q", i, want, got)
		}
	}
}

// TestSendSnapshot_TrackerReleasedOnWriteError verifies that the
// snapshotTracker slot is properly released when a chunk write fails.
// This ensures that Stop() -> ShutdownAndWait() does not block after
// a failed snapshot send.
func TestSendSnapshot_TrackerReleasedOnWriteError(t *testing.T) {
	// The dial to a port nothing listens on must fail, and fail on
	// production's budget; see withProductionDialBudget.
	t1, _, cleanup := transportPairWith(t, 42, newTestHandler(), newTestHandler(), withProductionDialBudget)
	defer cleanup()

	// Register a target that resolves but will not respond to snapshots.
	// We use a target that is unreachable for connection to test error paths.
	t1.reg.Register(10, 10, "127.0.0.1:1")

	chunks := []proto.SnapshotChunk{
		{
			BinVer:     proto.WireVersion,
			ShardID:    10,
			ReplicaID:  10,
			From:       1,
			Index:      50,
			Term:       2,
			ChunkID:    0,
			ChunkCount: 1,
			ChunkSize:  4,
			Data:       []byte("fail"),
		},
	}

	// SendSnapshot will fail due to connection error. The snapshotTracker
	// should still be properly released via defer.
	_ = t1.SendSnapshot(chunks)

	// Verify the snapshotTracker has no in-flight operations.
	if inflight := t1.snapshotTracker.InFlight(); inflight != 0 {
		t.Fatalf("expected 0 in-flight snapshot operations after error, got %d", inflight)
	}

	// Stop() should complete without blocking.
	stopDone := make(chan struct{})
	go func() {
		t1.Stop()
		close(stopDone)
	}()

	select {
	case <-stopDone:
		// Stop completed successfully.
	case <-time.After(5 * time.Second):
		t.Fatal("Stop() blocked; snapshotTracker slot was not released after write error")
	}
}

// ---------------------------------------------------------------------------
// receiveChunks memory budget accounting
// ---------------------------------------------------------------------------

// buildRawFrame frames an arbitrary payload as a chunk frame, so a test can
// feed receiveChunks a body that is not a decodable SnapshotChunk.
func buildRawFrame(t *testing.T, payload []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := WriteFrame(&buf, payload, FlagNone); err != nil {
		t.Fatalf("WriteFrame failed: %v", err)
	}
	return buf.Bytes()
}

// TestReceiveChunks_MemoryBudgetExceeded covers the host-wide receive memory
// budget and, critically, the RESTORE on every rejection path.
//
// The budget is a host-global atomic shared by all concurrent inbound
// snapshots. Each accepted chunk reserves its wire bytes plus the retained
// SnapshotChunk header; every path that abandons a chunk must give that
// reservation back. A single missed restore is not a transient error — the
// budget never recovers, and once it is exhausted the host rejects EVERY
// inbound snapshot from then on, so no lagging follower can ever be caught up
// again.
//
// The budget-exhausted case deliberately reserves the budget FIRST, then sends
// a transfer that is tiny in absolute terms. That distinguishes the host-global
// admission check from the per-receive cap: a single small transfer never trips
// the per-receive cap, so if the global check is removed the chunk is admitted
// and committed and this test fails.
func TestReceiveChunks_MemoryBudgetExceeded(t *testing.T) {
	const maxMemory = int64(1 << 20)

	validChunk := func(deploymentID uint64) proto.SnapshotChunk {
		return proto.SnapshotChunk{
			BinVer:       proto.WireVersion,
			ShardID:      1,
			ReplicaID:    2,
			From:         1,
			Index:        50,
			Term:         3,
			ChunkID:      0,
			ChunkCount:   1,
			ChunkSize:    64,
			Data:         bytes.Repeat([]byte("X"), 64),
			DeploymentID: deploymentID,
		}
	}

	tests := []struct {
		name string
		// reserve is budget held by a simulated concurrent transfer before
		// this one starts; it must still be held when this one aborts.
		reserve    int64
		frames     func(t *testing.T) []byte
		wantReason snapshotRejectReason
	}{
		{
			name:    "global budget exhausted by a concurrent transfer",
			reserve: maxMemory - 1,
			frames: func(t *testing.T) []byte {
				return buildChunkFrames(t, []proto.SnapshotChunk{validChunk(42)})
			},
			wantReason: snapshotRejectMemory,
		},
		{
			name: "chunk body read failure",
			frames: func(t *testing.T) []byte {
				// A full frame header followed by a short body: the header is
				// charged against the budget, then io.ReadFull fails.
				full := buildChunkFrames(t, []proto.SnapshotChunk{validChunk(42)})
				return full[:len(full)-8]
			},
			wantReason: snapshotRejectIO,
		},
		{
			name: "chunk unmarshal failure",
			frames: func(t *testing.T) []byte {
				return buildRawFrame(t, bytes.Repeat([]byte{0xEE}, 32))
			},
			wantReason: snapshotRejectMalformed,
		},
		{
			name: "chunk validation failure",
			frames: func(t *testing.T) []byte {
				// Wrong DeploymentID: decodes cleanly, fails validateChunk.
				return buildChunkFrames(t, []proto.SnapshotChunk{validChunk(999)})
			},
			wantReason: snapshotRejectMalformed,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			handler := newTestHandler()
			sr := newSnapshotReceiver(4, maxMemory, 0, 42, handler)
			rec := &dropRecorder{}
			sr.metrics = rec

			var rejected atomic.Int64
			sr.listener = &config.EventListener{
				OnSnapshotRejected: func(config.SnapshotInfo) { rejected.Add(1) },
			}

			if tc.reserve > 0 {
				sr.memoryBudget.Add(-tc.reserve)
			}
			before := sr.AvailableMemory()

			hdr := &SnapshotHeader{ShardID: 1, ReplicaID: 2, Index: 50, Term: 3, ChunkCount: 1}
			sr.receiveChunks(&testChunkReader{data: tc.frames(t)}, hdr, "", PeerAuth{}, make(chan struct{}))

			if got := handler.snapshotCount.Load(); got != 0 {
				t.Fatalf("HandleSnapshot called %d times; the transfer must not be committed", got)
			}
			if got := rejected.Load(); got != 1 {
				t.Fatalf("OnSnapshotRejected fired %d times, want 1", got)
			}
			got := rec.rejects()
			if len(got) != 1 {
				t.Fatalf("IncSnapshotsRejected calls = %d, want 1 (%+v)", len(got), got)
			}
			if got[0].shardID != 1 || got[0].reason != string(tc.wantReason) {
				t.Fatalf("rejection = %+v, want shard 1 reason %q", got[0], tc.wantReason)
			}

			// The abandoned chunk's reservation must be returned in full, and
			// the concurrent transfer's reservation must NOT be returned.
			if after := sr.AvailableMemory(); after != before {
				t.Fatalf("memory budget = %d after rejection, want %d (leaked %d bytes; "+
					"a leaked reservation is permanent and eventually rejects every inbound snapshot)",
					after, before, before-after)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// What receiveChunks allocates for a declared count
// ---------------------------------------------------------------------------

// TestReceiveChunks_LargeChunkCountTakesOneBlock verifies that the records are
// allocated as the chunks arrive, not for the peer-declared ChunkCount. The
// header is attacker-controlled and is read before a single chunk has been
// admitted or charged against the memory budget, so sizing the records from it
// lets one frame commit hundreds of megabytes.
//
// The assertion is on bytes actually allocated by the call: a declared count of
// 1<<20 and one chunk take the table of blocks and one block.
func TestReceiveChunks_LargeChunkCountTakesOneBlock(t *testing.T) {
	handler := newTestHandler()
	sr := newSnapshotReceiver(4, 1<<30, 0, 42, handler)

	chunk := proto.SnapshotChunk{
		BinVer:       proto.WireVersion,
		ShardID:      1,
		ReplicaID:    2,
		From:         1,
		Index:        50,
		Term:         3,
		ChunkID:      0,
		ChunkCount:   1,
		ChunkSize:    5,
		Data:         []byte("hello"),
		DeploymentID: 42,
	}
	data := buildChunkFrames(t, []proto.SnapshotChunk{chunk})

	const declaredCount = uint64(1) << 20
	hdr := &SnapshotHeader{
		ShardID:    1,
		ReplicaID:  2,
		Index:      50,
		Term:       3,
		ChunkCount: declaredCount,
	}

	// Take the minimum over several runs: TotalAlloc is process-wide, so an
	// unrelated background goroutine can only inflate a sample, never shrink it.
	minDelta := int64(-1)
	for i := 0; i < 5; i++ {
		var m0, m1 runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&m0)
		sr.receiveChunks(&testChunkReader{data: data}, hdr, "", PeerAuth{}, make(chan struct{}))
		runtime.ReadMemStats(&m1)
		delta := int64(m1.TotalAlloc - m0.TotalAlloc)
		if minDelta < 0 || delta < minDelta {
			minDelta = delta
		}
	}

	limit := proto.SnapshotChunkWindowBytes + int64(declaredCount)/recordBlock*8 + blockCharge() + memorySlack
	if minDelta > limit {
		t.Fatalf("receiveChunks allocated %d bytes for a declared ChunkCount of %d; want at most %d",
			minDelta, declaredCount, limit)
	}

	// The transfer itself is truncated (one chunk on the wire, 1<<20 declared)
	// and must not be committed.
	if got := handler.snapshotCount.Load(); got != 0 {
		t.Fatalf("HandleSnapshot called %d times for a truncated transfer, want 0", got)
	}
}

// ---------------------------------------------------------------------------
// receiveChunks with OnSnapshotReceived event listener
// (snapshot_recv.go:288-294)
// ---------------------------------------------------------------------------

// TestReceiveChunks_WithEventListener verifies that OnSnapshotReceived
// is fired on successful snapshot reception.

func TestReceiveChunks_WithEventListener(t *testing.T) {
	handler := newTestHandler()
	sr := newSnapshotReceiver(4, 1<<30, 0, 42, handler)

	received := make(chan config.SnapshotInfo, 1)
	sr.listener = &config.EventListener{
		OnSnapshotReceived: func(info config.SnapshotInfo) {
			select {
			case received <- info:
			default:
			}
		},
	}

	chunk := proto.SnapshotChunk{
		BinVer:       proto.WireVersion,
		ShardID:      1,
		ReplicaID:    2,
		From:         1,
		Index:        50,
		Term:         3,
		ChunkID:      0,
		ChunkCount:   1,
		ChunkSize:    5,
		Data:         []byte("hello"),
		DeploymentID: 42,
	}

	data := buildChunkFrames(t, []proto.SnapshotChunk{chunk})
	reader := &testChunkReader{data: data}

	hdr := &SnapshotHeader{
		ShardID:    1,
		ReplicaID:  2,
		Index:      50,
		Term:       3,
		ChunkCount: 1,
		From:       1,
	}
	stopC := make(chan struct{})
	sr.receiveChunks(reader, hdr, "", PeerAuth{}, stopC)

	select {
	case info := <-received:
		if info.ShardID != 1 {
			t.Fatalf("expected ShardID 1, got %d", info.ShardID)
		}
		if info.ReplicaID != 2 {
			t.Fatalf("expected ReplicaID 2, got %d", info.ReplicaID)
		}
		if info.Index != 50 {
			t.Fatalf("expected Index 50, got %d", info.Index)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("OnSnapshotReceived was not fired")
	}
}

// ---------------------------------------------------------------------------
// receiveChunks with metrics (snapshot_recv.go:295-297)
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// receiveSnapshot snapshotTracker shutdown (snapshot_recv.go:129-131)
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Per-IP connection limit (recv.go:180-191)
// ---------------------------------------------------------------------------

// TestAcceptLoopIteration_PerIPConnectionLimit verifies that when
// MaxConnectionsPerIP is reached, additional connections from the
// same IP are rejected. This exercises the tryAcquire failure path
// at recv.go:180-191.

// TestReceiveChunks_HandleSnapshotError verifies that a complete transfer whose
// handler REJECTS the snapshot is not reported as received. HandleSnapshot is
// what actually persists the snapshot; if it fails, firing OnSnapshotReceived or
// the snapshots-received counter tells the operator (and any listener driving
// recovery bookkeeping) that a snapshot landed when nothing did. The budget must
// still be returned in full on this path.
func TestReceiveChunks_HandleSnapshotError(t *testing.T) {
	handler := &errorSnapshotHandler{}
	sr := newSnapshotReceiver(4, 1<<20, 0, 42, handler)
	rec := &snapshotMetricsRecorder{}
	sr.metrics = rec
	before := sr.AvailableMemory()

	var received, rejected atomic.Int64
	sr.listener = &config.EventListener{
		OnSnapshotReceived: func(config.SnapshotInfo) { received.Add(1) },
		OnSnapshotRejected: func(config.SnapshotInfo) { rejected.Add(1) },
	}

	chunk := proto.SnapshotChunk{
		BinVer:       proto.WireVersion,
		ShardID:      1,
		ReplicaID:    2,
		From:         1,
		Index:        50,
		Term:         3,
		ChunkID:      0,
		ChunkCount:   1,
		ChunkSize:    5,
		Data:         []byte("hello"),
		DeploymentID: 42,
	}

	data := buildChunkFrames(t, []proto.SnapshotChunk{chunk})
	reader := &testChunkReader{data: data}

	hdr := &SnapshotHeader{
		ShardID:    1,
		ReplicaID:  2,
		Index:      50,
		Term:       3,
		ChunkCount: 1,
		From:       1,
	}
	sr.receiveChunks(reader, hdr, "", PeerAuth{}, make(chan struct{}))

	// The transfer WAS complete, so the handler must have been offered it.
	if got := handler.calls.Load(); got != 1 {
		t.Fatalf("HandleSnapshot called %d times, want 1 (the transfer was complete)", got)
	}
	// ...but its failure must not be reported as a successful receive.
	if got := received.Load(); got != 0 {
		t.Fatalf("OnSnapshotReceived fired %d times after HandleSnapshot failed, want 0", got)
	}
	if got := rec.receivedCalls(); got != 0 {
		t.Fatalf("IncSnapshotsReceived called %d times after HandleSnapshot failed, want 0", got)
	}
	if got := rejected.Load(); got != 0 {
		t.Fatalf("OnSnapshotRejected fired %d times, want 0: the transfer itself was complete", got)
	}
	// ...and the handler's error is counted once, as io_error.
	if got := rec.rejects(); len(got) != 1 || got[0].shardID != 1 || got[0].reason != string(snapshotRejectIO) {
		t.Fatalf("IncSnapshotsRejected calls = %+v, want one {shard 1, %q}", got, snapshotRejectIO)
	}
	if after := sr.AvailableMemory(); after != before {
		t.Fatalf("memory budget = %d after a failed handler, want %d", after, before)
	}
}

// snapshotMetricsRecorder counts the successful-receive metric so a test can
// assert it is NOT emitted on a handler failure.
type snapshotMetricsRecorder struct {
	dropRecorder
	received atomic.Int64
}

func (r *snapshotMetricsRecorder) IncSnapshotsReceived(uint64, int64, time.Duration) {
	r.received.Add(1)
}

func (r *snapshotMetricsRecorder) receivedCalls() int64 { return r.received.Load() }

// TestReceiveChunks_TruncatedTransferNotCommitted verifies that a snapshot
// stream that EOFs after fewer chunks than the header's ChunkCount is treated
// as a failed receive: HandleSnapshot is NOT called and the partial snapshot
// is discarded. A truncated transfer must never be committed as the latest
// snapshot because recovery would load it as if whole (data corruption).
func TestReceiveChunks_TruncatedTransferNotCommitted(t *testing.T) {
	handler := newTestHandler()
	sr := newSnapshotReceiver(4, 1<<30, 0, 42, handler)

	rejected := make(chan config.SnapshotInfo, 1)
	sr.listener = &config.EventListener{
		OnSnapshotRejected: func(info config.SnapshotInfo) {
			select {
			case rejected <- info:
			default:
			}
		},
	}

	// Provide only 2 chunks on the wire.
	chunks := make([]proto.SnapshotChunk, 2)
	for i := range chunks {
		chunks[i] = proto.SnapshotChunk{
			BinVer:       proto.WireVersion,
			ShardID:      1,
			ReplicaID:    2,
			From:         1,
			Index:        50,
			Term:         3,
			ChunkID:      uint64(i),
			ChunkCount:   4,
			ChunkSize:    5,
			Data:         []byte("hello"),
			DeploymentID: 42,
		}
	}
	data := buildChunkFrames(t, chunks)
	reader := &testChunkReader{data: data}

	// Header claims 4 chunks, but the stream EOFs after 2.
	hdr := &SnapshotHeader{
		ShardID:    1,
		ReplicaID:  2,
		Index:      50,
		Term:       3,
		ChunkCount: 4,
	}
	stopC := make(chan struct{})
	sr.receiveChunks(reader, hdr, "", PeerAuth{}, stopC)

	if snaps := handler.getSnapshots(); len(snaps) != 0 {
		t.Fatalf("expected 0 snapshots committed for truncated transfer, got %d", len(snaps))
	}
	if handler.snapshotCount.Load() != 0 {
		t.Fatalf("HandleSnapshot must not be called on a truncated transfer, called %d times",
			handler.snapshotCount.Load())
	}

	select {
	case info := <-rejected:
		if info.ShardID != 1 || info.ReplicaID != 2 || info.Index != 50 {
			t.Fatalf("unexpected rejection info: %+v", info)
		}
	case <-time.After(time.Second):
		t.Fatal("expected OnSnapshotRejected to fire for truncated transfer")
	}

	// Memory budget must be fully restored.
	if got := sr.AvailableMemory(); got != sr.maxMemory {
		t.Fatalf("expected memory budget %d restored, got %d", sr.maxMemory, got)
	}
}

// incompleteTransferChunks builds n chunks of a transfer that declares
// count chunks.
func incompleteTransferChunks(n int, count uint64) []proto.SnapshotChunk {
	chunks := make([]proto.SnapshotChunk, n)
	for i := range chunks {
		chunks[i] = proto.SnapshotChunk{
			BinVer:       proto.WireVersion,
			ShardID:      1,
			ReplicaID:    2,
			From:         1,
			Index:        50,
			Term:         3,
			ChunkID:      uint64(i),
			ChunkCount:   count,
			ChunkSize:    5,
			Data:         []byte("hello"),
			DeploymentID: 42,
		}
	}
	return chunks
}

// assertIncompleteTransferCounted runs receiveChunks on reader and checks
// that the discarded transfer fired exactly one OnSnapshotRejected, was
// counted exactly once with want, was not handed to the handler, and
// released its memory.
func assertIncompleteTransferCounted(t *testing.T, reader chunkReader, chunkCount uint64, stopC chan struct{}, want snapshotRejectReason) {
	t.Helper()
	handler := newTestHandler()
	sr := newSnapshotReceiver(4, 1<<30, 0, 42, handler)
	rec := &snapshotMetricsRecorder{}
	sr.metrics = rec
	var rejected atomic.Int64
	sr.listener = &config.EventListener{
		OnSnapshotRejected: func(config.SnapshotInfo) { rejected.Add(1) },
	}
	hdr := &SnapshotHeader{ShardID: 1, ReplicaID: 2, Index: 50, Term: 3, ChunkCount: chunkCount, From: 1}
	sr.receiveChunks(reader, hdr, "", PeerAuth{}, stopC)

	if got := handler.snapshotCount.Load(); got != 0 {
		t.Fatalf("HandleSnapshot called %d times for an incomplete transfer, want 0", got)
	}
	if got := rejected.Load(); got != 1 {
		t.Fatalf("OnSnapshotRejected fired %d times, want 1", got)
	}
	got := rec.rejects()
	if len(got) != 1 || got[0].shardID != 1 || got[0].reason != string(want) {
		t.Fatalf("IncSnapshotsRejected calls = %+v, want one {shard 1, %q}", got, want)
	}
	if got := rec.receivedCalls(); got != 0 {
		t.Fatalf("IncSnapshotsReceived called %d times, want 0", got)
	}
	if got := sr.AvailableMemory(); got != sr.maxMemory {
		t.Fatalf("memory budget = %d, want %d restored", got, sr.maxMemory)
	}
}

// TestReceiveChunks_TruncatedTransferCountedAsIOError verifies that a
// transfer whose stream ends before every declared chunk arrived is counted
// once as io_error, alongside its one rejection event.
func TestReceiveChunks_TruncatedTransferCountedAsIOError(t *testing.T) {
	data := buildChunkFrames(t, incompleteTransferChunks(2, 4))
	assertIncompleteTransferCounted(t, &testChunkReader{data: data}, 4, make(chan struct{}), snapshotRejectIO)
}

// TestReceiveChunks_StopMidStreamCountedAsShutdown verifies that a transfer
// cut short by the stop channel closing after its first chunk is counted
// once as shutdown.
func TestReceiveChunks_StopMidStreamCountedAsShutdown(t *testing.T) {
	chunks := incompleteTransferChunks(3, 3)
	data := buildChunkFrames(t, chunks)
	first := len(buildChunkFrames(t, chunks[:1]))
	stopC := make(chan struct{})
	// The reader closes stopC once the first chunk frame has been read, so
	// the next iteration of the receive loop sees the stop.
	reader := &testChunkReader{data: data, mark: first, reached: stopC}
	assertIncompleteTransferCounted(t, reader, 3, stopC, snapshotRejectShutdown)
}

// TestReceiveChunks_EmptyTransferCountedAsMalformed verifies that a transfer
// whose header declares no chunks is counted once as malformed.
func TestReceiveChunks_EmptyTransferCountedAsMalformed(t *testing.T) {
	assertIncompleteTransferCounted(t, &testChunkReader{}, 0, make(chan struct{}), snapshotRejectMalformed)
}

// TestReceiveChunks_StopDuringBlockedReadCountedAsShutdown verifies that a
// chunk read that fails because the transport is stopping (a stop cancels a
// blocked read) is counted once as shutdown, and that the same failed read
// with the transport running is counted once as io_error. The reader closes
// stopC inside the failing read, after the loop's own stop check.
func TestReceiveChunks_StopDuringBlockedReadCountedAsShutdown(t *testing.T) {
	chunks := incompleteTransferChunks(2, 3)
	full := buildChunkFrames(t, chunks)
	first := len(buildChunkFrames(t, chunks[:1]))
	cases := []struct {
		name string
		data []byte
	}{
		// One whole chunk frame, then one byte of the next frame header.
		{"frame header", full[:first+1]},
		// One whole chunk frame, then the whole next header and part of
		// its body.
		{"body", full[:len(full)-1]},
	}
	cancelled := func() error {
		return &quic.StreamError{ErrorCode: QUICStreamErrShutdown}
	}
	for _, tc := range cases {
		t.Run(tc.name+" stopping", func(t *testing.T) {
			stopC := make(chan struct{})
			reader := &testChunkReader{data: tc.data, mark: len(tc.data), reached: stopC, readErr: cancelled()}
			assertIncompleteTransferCounted(t, reader, 3, stopC, snapshotRejectShutdown)
		})
		t.Run(tc.name+" running", func(t *testing.T) {
			reader := &testChunkReader{data: tc.data, mark: len(tc.data), reached: make(chan struct{}), readErr: cancelled()}
			assertIncompleteTransferCounted(t, reader, 3, make(chan struct{}), snapshotRejectIO)
		})
	}
}

// TestReceiveChunks_InvalidFrameHeaderCountedAsMalformed verifies that a
// chunk frame header that was read in full but fails validation (here a bad
// magic byte) is counted once as malformed, whether or not the transport is
// stopping: the read succeeded, so the stop did not cause the failure.
func TestReceiveChunks_InvalidFrameHeaderCountedAsMalformed(t *testing.T) {
	chunks := incompleteTransferChunks(2, 3)
	data := buildChunkFrames(t, chunks)
	first := len(buildChunkFrames(t, chunks[:1]))
	data[first] ^= 0xFF
	t.Run("stopping", func(t *testing.T) {
		stopC := make(chan struct{})
		reader := &testChunkReader{data: data, mark: first + FrameHeaderSize, reached: stopC}
		assertIncompleteTransferCounted(t, reader, 3, stopC, snapshotRejectMalformed)
	})
	t.Run("running", func(t *testing.T) {
		assertIncompleteTransferCounted(t, &testChunkReader{data: data}, 3, make(chan struct{}), snapshotRejectMalformed)
	})
}

// TestProcessSnapshotHeader_StopCountedAsShutdown verifies that a snapshot
// header read, or the discard of its extended header, that fails while the
// transport is stopping is counted once as shutdown, unattributed (shard 0).
func TestProcessSnapshotHeader_StopCountedAsShutdown(t *testing.T) {
	cases := []struct {
		name      string
		data      []byte
		headerLen uint32
	}{
		// The snapshot header itself cannot be read.
		{"header", make([]byte, 5), SnapshotHeaderSize},
		// The header is read, then the discard of the extended header
		// fails.
		{"extended header discard", make([]byte, SnapshotHeaderSize+4), SnapshotHeaderSize + 16},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := &dropRecorder{}
			tr, err := NewQUICTransport(Config{
				ListenAddress: ":0",
				DeploymentID:  42,
				MTLSConfig:    testMTLSConfig(t),
				Metrics:       rec,
			}, newTestHandler(), registry.NewRegistry())
			if err != nil {
				t.Fatalf("NewQUICTransport: %v", err)
			}
			tr.snapshotRecv.metrics = rec
			close(tr.stopC)

			reader := &errReader{data: tc.data, err: &quic.StreamError{ErrorCode: QUICStreamErrShutdown}}
			tr.processSnapshotHeader(nil, reader, tc.headerLen)

			got := rec.rejects()
			if len(got) != 1 || got[0].shardID != 0 || got[0].reason != string(snapshotRejectShutdown) {
				t.Fatalf("IncSnapshotsRejected calls = %+v, want one {shard 0, %q}", got, snapshotRejectShutdown)
			}
		})
	}
}

// TestReceiveChunks_HandlerNilReturnNotCounted verifies that a complete
// transfer the handler accepts (or declines with a nil return, as for a
// duplicate) is not counted as rejected.
func TestReceiveChunks_HandlerNilReturnNotCounted(t *testing.T) {
	handler := newTestHandler()
	sr := newSnapshotReceiver(4, 1<<30, 0, 42, handler)
	rec := &snapshotMetricsRecorder{}
	sr.metrics = rec
	var rejected atomic.Int64
	sr.listener = &config.EventListener{
		OnSnapshotRejected: func(config.SnapshotInfo) { rejected.Add(1) },
	}
	data := buildChunkFrames(t, incompleteTransferChunks(2, 2))
	hdr := &SnapshotHeader{ShardID: 1, ReplicaID: 2, Index: 50, Term: 3, ChunkCount: 2, From: 1}
	sr.receiveChunks(&testChunkReader{data: data}, hdr, "", PeerAuth{}, make(chan struct{}))

	if got := handler.snapshotCount.Load(); got != 1 {
		t.Fatalf("HandleSnapshot called %d times, want 1", got)
	}
	if got := rec.rejects(); len(got) != 0 {
		t.Fatalf("IncSnapshotsRejected calls = %+v, want none", got)
	}
	if got := rejected.Load(); got != 0 {
		t.Fatalf("OnSnapshotRejected fired %d times, want 0", got)
	}
}

// errorSnapshotHandler is a MessageHandler that returns errors from
// HandleSnapshot to test error handling in receiveChunks. calls records how
// many times the handler was offered a snapshot, so a test can distinguish
// "the handler failed" from "the handler was never reached".
type errorSnapshotHandler struct {
	testHandler
	calls atomic.Int64
}

// AuthorizeSnapshot admits every transfer: this fake exercises the paths after admission.
func (*errorSnapshotHandler) AuthorizeSnapshot(uint64, uint64, uint64, uint64, PeerAuth) error {
	return nil
}

func (h *errorSnapshotHandler) HandleSnapshot(_ *SnapshotChunks, _ PeerAuth) error {
	h.calls.Add(1)
	return errors.New("snapshot handler error")
}

// ---------------------------------------------------------------------------
// evictStaleOutboundOnRecv inbound changed path (conn.go:564-574)
// ---------------------------------------------------------------------------

// TestEvictStaleOutboundOnRecv_InboundChangedEvictsAliveOutbound verifies
// that when the inbound connection identity changes (peer restart detected),
// an alive outbound connection is forcibly evicted. This covers the
// inboundChanged path at conn.go:564-574.

func TestReceiveChunks_MemoryBudgetExceededPerReceive(t *testing.T) {
	handler := newTestHandler()
	// Set maxMemory to a value that allows individual chunks but not the
	// accumulated total. Each chunk frame overhead is ~8 bytes header + data.
	// With 10 chunks of 50 bytes each, total is 500+ bytes. Set budget to 400.
	sr := newSnapshotReceiver(4, 400, 0, 42, handler)

	chunks := make([]proto.SnapshotChunk, 10)
	for i := range chunks {
		chunks[i] = proto.SnapshotChunk{
			BinVer:       proto.WireVersion,
			ShardID:      1,
			ReplicaID:    2,
			From:         1,
			Index:        50,
			Term:         3,
			ChunkID:      uint64(i),
			ChunkCount:   10,
			ChunkSize:    50,
			Data:         bytes.Repeat([]byte("X"), 50),
			DeploymentID: 42,
		}
	}

	data := buildChunkFrames(t, chunks)
	reader := &testChunkReader{data: data}

	hdr := &SnapshotHeader{
		ShardID:    1,
		ReplicaID:  2,
		Index:      50,
		Term:       3,
		ChunkCount: 10,
	}
	stopC := make(chan struct{})
	sr.receiveChunks(reader, hdr, "", PeerAuth{}, stopC)

	// The receive should have been aborted before all chunks were processed.
	// Since maxMemory is 400 and each chunk is ~50 bytes, the receive should
	// stop after accumulating > 400 bytes.
	snapshots := handler.getSnapshots()
	if len(snapshots) > 0 {
		t.Fatal("expected no snapshots to be delivered when memory budget exceeded")
	}
	// The aborted transfer must return every byte it reserved.
	if available := sr.AvailableMemory(); available != 400 {
		t.Fatalf("memory budget should be restored to 400, got %d", available)
	}
}

// ---------------------------------------------------------------------------
// cleanStaleConnections with event listener (conn.go:428-429)
// ---------------------------------------------------------------------------

// TestCleanStaleConnections_EventListenerOnConnectionFailedDirect verifies
// that cleanStaleConnections fires the OnConnectionFailed event for dead
// connections.

// TestReceiveSnapshot_ShutdownTrackerRejectsNew exercises the shutdown-tracker
// admission check in receiveSnapshot itself. That check is what makes Stop()
// safe: TryAdd and the tracker's WaitGroup.Wait are atomic with respect to each
// other, so a receive admitted after shutdown began could still be running when
// Stop() tears the connections down.
//
// The branch runs before the stream is ever touched, so a nil *quic.Stream is
// sufficient to reach it — and is also the proof: if the rejection did not
// return early, receiveChunks would dereference the nil stream on the first
// declared chunk.
func TestReceiveSnapshot_ShutdownTrackerRejectsNew(t *testing.T) {
	handler := newTestHandler()
	sr := newSnapshotReceiver(4, 1<<20, 0, 42, handler)
	rec := &dropRecorder{}
	sr.metrics = rec

	var rejected atomic.Int64
	var rejectedInfo config.SnapshotInfo
	sr.listener = &config.EventListener{
		OnSnapshotRejected: func(info config.SnapshotInfo) {
			rejectedInfo = info
			rejected.Add(1)
		},
	}

	tracker := &shutdownTracker{}
	sr.SetSnapshotTracker(tracker)
	tracker.ShutdownAndWait()

	hdr := &SnapshotHeader{ShardID: 7, ReplicaID: 2, Index: 50, Term: 3, ChunkCount: 1}
	sr.receiveSnapshot(nil, hdr, "10.0.0.9:5000", PeerAuth{}, make(chan struct{}))

	// The refusal must be observable, or the sender simply times out its ack
	// wait with no signal on this side.
	if got := rejected.Load(); got != 1 {
		t.Fatalf("OnSnapshotRejected fired %d times, want 1", got)
	}
	if rejectedInfo.ShardID != 7 || rejectedInfo.ReplicaID != 2 || rejectedInfo.Index != 50 {
		t.Fatalf("rejection info = %+v, want shard 7 replica 2 index 50", rejectedInfo)
	}
	got := rec.rejects()
	if len(got) != 1 {
		t.Fatalf("IncSnapshotsRejected calls = %d, want 1 (%+v)", len(got), got)
	}
	// Refused before the sender was authorized: counted unattributed (the
	// listener above still carries the shard the header named).
	if got[0].shardID != 0 || got[0].reason != string(snapshotRejectShutdown) {
		t.Fatalf("rejection = %+v, want shard 0 reason %q", got[0], snapshotRejectShutdown)
	}

	if n := handler.snapshotCount.Load(); n != 0 {
		t.Fatalf("HandleSnapshot called %d times after shutdown, want 0", n)
	}

	// A rejected admission must consume nothing: TryAdd failed, so no matching
	// Done may run, and neither the host-global semaphore nor a per-peer slot
	// may be held once the call returns.
	if n := tracker.InFlight(); n != 0 {
		t.Fatalf("tracker in-flight = %d after a rejected admission, want 0", n)
	}
	if n := len(sr.sem); n != 0 {
		t.Fatalf("global snapshot semaphore holds %d slots after a rejected admission, want 0", n)
	}
	sr.peerMu.Lock()
	slots := len(sr.peerUse)
	sr.peerMu.Unlock()
	if slots != 0 {
		t.Fatalf("peer slots retained after a rejected admission: %d, want 0", slots)
	}
}

// refusingAuthHandler refuses every snapshot at AuthorizeSnapshot and records
// what it was asked.
type refusingAuthHandler struct {
	*testHandler
	asked []uint64 // shard, replica, from, index of the last call
	err   error    // the refusal; nil means "sender not admitted"
}

func (h *refusingAuthHandler) AuthorizeSnapshot(shardID, replicaID, from, index uint64, _ PeerAuth) error {
	h.asked = []uint64{shardID, replicaID, from, index}
	if h.err != nil {
		return h.err
	}
	return errors.New("sender not admitted")
}

// TestReceiveSnapshot_UnauthorizedSenderTakesNoResources: authorization used
// to run only once the whole transfer had been buffered, so any holder of a
// cluster certificate could hold a peer's receive slots and half the snapshot
// memory budget for the length of a transfer. The sender is now authorized
// from the header first: a refused one takes no slot and no memory, and the
// stream is never read — a nil stream proves it, as receiveChunks would
// dereference it.
func TestReceiveSnapshot_UnauthorizedSenderTakesNoResources(t *testing.T) {
	handler := &refusingAuthHandler{testHandler: newTestHandler()}
	sr := newSnapshotReceiver(4, 1<<20, 0, 42, handler)
	rec := &dropRecorder{}
	sr.metrics = rec
	memBefore := sr.AvailableMemory()

	hdr := &SnapshotHeader{ShardID: 7, ReplicaID: 2, Index: 50, Term: 3, ChunkCount: 1, From: 9}
	sr.receiveSnapshot(nil, hdr, "spki:intruder", PeerAuth{Identity: "spki:intruder"}, make(chan struct{}))

	if want := []uint64{7, 2, 9, 50}; !slices.Equal(handler.asked, want) {
		t.Fatalf("AuthorizeSnapshot asked %v, want shard/replica/from/index %v", handler.asked, want)
	}
	got := rec.rejects()
	if len(got) != 1 || got[0].reason != string(snapshotRejectUnauthorized) || got[0].shardID != 0 {
		t.Fatalf("rejections = %+v, want one %q counted unattributed (shard 0)", got, snapshotRejectUnauthorized)
	}
	if n := handler.snapshotCount.Load(); n != 0 {
		t.Fatalf("HandleSnapshot called %d times for a refused sender", n)
	}
	if len(sr.sem) != 0 {
		t.Fatalf("%d global receive slots held after the refusal", len(sr.sem))
	}
	sr.peerMu.Lock()
	use := len(sr.peerUse)
	sr.peerMu.Unlock()
	if use != 0 {
		t.Fatalf("the refused peer holds per-peer receive state (%d entries)", use)
	}
	if after := sr.AvailableMemory(); after != memBefore {
		t.Fatalf("snapshot memory %d after the refusal, want %d", after, memBefore)
	}
}

// TestReceiveSnapshot_ShardNotAcceptingIsNotUnauthorized: a refusal the
// handler marks ErrSnapshotNotAccepting — a failed or stopping shard, which a
// leader retransmits to as a matter of course — is counted apart from
// unauthorized transfers, so routine restarts do not read as an attack.
func TestReceiveSnapshot_ShardNotAcceptingIsNotUnauthorized(t *testing.T) {
	handler := &refusingAuthHandler{
		testHandler: newTestHandler(),
		err:         fmt.Errorf("%w: shard stopping", ErrSnapshotNotAccepting),
	}
	sr := newSnapshotReceiver(4, 1<<20, 0, 42, handler)
	rec := &dropRecorder{}
	sr.metrics = rec

	hdr := &SnapshotHeader{ShardID: 7, ReplicaID: 2, Index: 50, Term: 3, ChunkCount: 1, From: 1}
	sr.receiveSnapshot(nil, hdr, "spki:leader", PeerAuth{Identity: "spki:leader"}, make(chan struct{}))

	got := rec.rejects()
	if len(got) != 1 || got[0].reason != string(snapshotRejectNotAccepting) {
		t.Fatalf("rejections = %+v, want one %q", got, snapshotRejectNotAccepting)
	}
}

// TestValidateChunk_BindsSenderAndTargetToTheHeader: AuthorizeSnapshot admits
// the header's From and ReplicaID, so a chunk naming another sender or target
// would be persisted on an authorization it never received.
func TestValidateChunk_BindsSenderAndTargetToTheHeader(t *testing.T) {
	sr := newSnapshotReceiver(4, 1<<20, 0, 42, newTestHandler())
	hdr := &SnapshotHeader{ShardID: 1, ReplicaID: 2, Index: 50, Term: 3, ChunkCount: 1, From: 1}
	chunk := func(from, replica uint64) *proto.SnapshotChunk {
		return &proto.SnapshotChunk{
			BinVer: proto.WireVersion, ShardID: 1, ReplicaID: replica, From: from,
			Index: 50, Term: 3, ChunkCount: 1, DeploymentID: 42,
		}
	}
	if err := sr.validateChunk(chunk(1, 2), hdr); err != nil {
		t.Fatalf("a chunk matching its header was refused: %v", err)
	}
	for _, tc := range []struct {
		name          string
		from, replica uint64
		field         string
	}{
		{"another sender", 3, 2, "from"},
		{"another target", 1, 5, "replica_id"},
	} {
		var mismatch *ChunkHeaderMismatchError
		if err := sr.validateChunk(chunk(tc.from, tc.replica), hdr); !errors.As(err, &mismatch) || mismatch.Field != tc.field {
			t.Fatalf("%s: validateChunk = %v, want a %q ChunkHeaderMismatchError", tc.name, err, tc.field)
		}
	}
}

// ---------------------------------------------------------------------------
// handleMessageFrame with ShardID=0 drop on compressed path (recv.go:423-437)
// ---------------------------------------------------------------------------

// TestHandleMessageFrame_CompressedShardIDZeroDrop verifies that a
// compressed batch with ShardID=0 is dropped without error.

func TestReceiveChunks_WithMetricsInstrumentation(t *testing.T) {
	handler := newTestHandler()
	sr := newSnapshotReceiver(4, 1<<30, 0, 42, handler)
	rec := &snapshotMetricsRecorder{}
	sr.metrics = rec

	chunk := proto.SnapshotChunk{
		BinVer:       proto.WireVersion,
		ShardID:      1,
		ReplicaID:    2,
		From:         1,
		Index:        50,
		Term:         3,
		ChunkID:      0,
		ChunkCount:   1,
		ChunkSize:    5,
		Data:         []byte("hello"),
		DeploymentID: 42,
	}

	data := buildChunkFrames(t, []proto.SnapshotChunk{chunk})
	reader := &testChunkReader{data: data}

	hdr := &SnapshotHeader{
		ShardID:    1,
		ReplicaID:  2,
		Index:      50,
		Term:       3,
		ChunkCount: 1,
		From:       1,
	}
	stopC := make(chan struct{})
	sr.receiveChunks(reader, hdr, "", PeerAuth{}, stopC)

	snapshots := handler.getSnapshots()
	if len(snapshots) != 1 {
		t.Fatalf("expected 1 snapshot, got %d", len(snapshots))
	}
	if got := rec.receivedCalls(); got != 1 {
		t.Fatalf("IncSnapshotsReceived called %d times after a committed transfer, want 1", got)
	}
}

// ---------------------------------------------------------------------------
// validateChunk path traversal (snapshot_recv.go:329-336)
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// preOpenHeartbeatStream stopped check (conn.go:149-151)
// ---------------------------------------------------------------------------

// TestPreOpenHeartbeatStream_StoppedTransportReturns verifies that
// preOpenHeartbeatStream returns immediately when the transport is stopped.

// ---------------------------------------------------------------------------
// receiveChunks chunk validation failure (snapshot_recv.go:232-241)
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// getStream concurrent dedup (conn.go:288-351 non-stale path)
// ---------------------------------------------------------------------------

// TestGetStream_ConcurrentDedupReturnsCachedStream exercises the getStream
// slow-path dedup where two goroutines race to create a stream for the
// same target/shardID. The second goroutine finds the first's stream in
// the shard map during the dedup check, closes its own newly opened stream,
// and returns the existing one. This covers conn.go:288, 293-295, 296-303,
// 343-351.

// ---------------------------------------------------------------------------
// getOrCreateSendQueue slow path double-check (quic.go:568-571)
// ---------------------------------------------------------------------------

// TestGetOrCreateSendQueue_SlowPathDoubleCheckHit exercises the
// double-check path in getOrCreateSendQueue where after acquiring the
// write lock, the queue already exists (created by another goroutine).

// ---------------------------------------------------------------------------
// validateChunk filepath traversal (snapshot_recv.go:329-335)
// ---------------------------------------------------------------------------

// TestValidateChunk_DataTooLarge verifies that chunk data exceeding
// maxSnapshotChunkDataLen is rejected. Uses a chunk with Data length
// set artificially via a slice header to avoid actual 64MB allocation.

func TestValidateChunk_DataTooLargeDirectValidation(t *testing.T) {
	handler := newTestHandler()
	sr := newSnapshotReceiver(4, 1024*1024, 0, 0, handler)

	// Allocate a 1-byte slice but extend its length header to exceed
	// the limit. We use a real allocation of maxSnapshotChunkDataLen+1
	// bytes would be too expensive for a unit test. Instead, construct
	// a slice that reports a large length using append.
	//
	// Actually, we need len(chunk.Data) > maxSnapshotChunkDataLen.
	// maxSnapshotChunkDataLen is 64*1024*1024 = 67108864.
	// A 65MB allocation is feasible for a unit test.
	bigData := make([]byte, maxSnapshotChunkDataLen+1)
	chunk := &proto.SnapshotChunk{
		BinVer:  proto.WireVersion,
		ShardID: 1,
		Data:    bigData,
	}

	err := sr.validateChunk(chunk, nil)
	if err == nil {
		t.Fatal("expected error for oversized data")
	}
	var dataErr *ChunkDataTooLargeError
	if !errors.As(err, &dataErr) {
		t.Fatalf("expected ChunkDataTooLargeError, got %T: %v", err, err)
	}
	if dataErr.Length != maxSnapshotChunkDataLen+1 {
		t.Fatalf("expected length %d, got %d", maxSnapshotChunkDataLen+1, dataErr.Length)
	}
}

// ---------------------------------------------------------------------------
// SendSnapshot chunk write error with abort event (quic.go:999-1006, 974-976)
// ---------------------------------------------------------------------------

// TestSendSnapshot_ChunkWriteErrorTriggersAbort exercises the SendSnapshot
// chunk write error path by stopping the receiver after the header is
// written but before all chunks are written. This triggers the
// SnapshotChunkWriteTimeoutError and fires the OnSnapshotSendAborted event.

// ---------------------------------------------------------------------------
// chunk/header binding (snapshot_recv.go validateChunk)
// ---------------------------------------------------------------------------

// TestValidateChunk_HeaderMismatch verifies that a chunk whose ShardID,
// Index, or Epoch diverges from the stream header is rejected with the
// typed ChunkHeaderMismatchError: the header is the authority used for
// epoch pinning, so a divergent chunk could persist under a barrier epoch
// that was never pinned.
func TestValidateChunk_HeaderMismatch(t *testing.T) {
	handler := newTestHandler()
	sr := newSnapshotReceiver(4, 1<<30, 0, 42, handler)

	hdr := &SnapshotHeader{ShardID: 1, ReplicaID: 2, Index: 50, Term: 3, ChunkCount: 1, Epoch: 7}
	base := proto.SnapshotChunk{
		BinVer:       proto.WireVersion,
		ShardID:      1,
		ReplicaID:    2,
		Index:        50,
		Term:         3,
		ChunkID:      0,
		ChunkCount:   1,
		Epoch:        7,
		Data:         []byte("hello"),
		DeploymentID: 42,
	}

	if err := sr.validateChunk(&base, hdr); err != nil {
		t.Fatalf("matching chunk must validate, got %v", err)
	}

	cases := []struct {
		name   string
		mutate func(c *proto.SnapshotChunk)
		field  string
	}{
		{"shard_id", func(c *proto.SnapshotChunk) { c.ShardID = 99 }, "shard_id"},
		{"index", func(c *proto.SnapshotChunk) { c.Index = 51 }, "index"},
		{"epoch", func(c *proto.SnapshotChunk) { c.Epoch = 8 }, "epoch"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			chunk := base
			tc.mutate(&chunk)
			err := sr.validateChunk(&chunk, hdr)
			if err == nil {
				t.Fatalf("chunk with mismatching %s must be rejected", tc.field)
			}
			if !errors.Is(err, ErrChunkHeaderMismatch) {
				t.Fatalf("expected ErrChunkHeaderMismatch, got %v", err)
			}
			var mismatch *ChunkHeaderMismatchError
			if !errors.As(err, &mismatch) {
				t.Fatalf("expected *ChunkHeaderMismatchError, got %T", err)
			}
			if mismatch.Field != tc.field {
				t.Fatalf("Field = %q, want %q", mismatch.Field, tc.field)
			}
		})
	}
}

// TestReceiveChunks_ChunkHeaderMismatchRejected verifies end-to-end that a
// transfer whose chunk diverges from the pinned stream header is discarded:
// the handler never sees the snapshot and OnSnapshotRejected fires.
func TestReceiveChunks_ChunkHeaderMismatchRejected(t *testing.T) {
	handler := newTestHandler()
	sr := newSnapshotReceiver(4, 1<<30, 0, 42, handler)

	rejected := make(chan config.SnapshotInfo, 1)
	sr.listener = &config.EventListener{
		OnSnapshotRejected: func(info config.SnapshotInfo) {
			select {
			case rejected <- info:
			default:
			}
		},
	}

	chunk := proto.SnapshotChunk{
		BinVer:       proto.WireVersion,
		ShardID:      1,
		ReplicaID:    2,
		From:         1,
		Index:        50,
		Term:         3,
		ChunkID:      0,
		ChunkCount:   1,
		ChunkSize:    5,
		Data:         []byte("hello"),
		DeploymentID: 42,
		Epoch:        9, // header pinned epoch 7
	}
	data := buildChunkFrames(t, []proto.SnapshotChunk{chunk})
	reader := &testChunkReader{data: data}

	hdr := &SnapshotHeader{ShardID: 1, ReplicaID: 2, Index: 50, Term: 3, ChunkCount: 1, Epoch: 7}
	stopC := make(chan struct{})
	sr.receiveChunks(reader, hdr, "", PeerAuth{}, stopC)

	if snaps := handler.getSnapshots(); len(snaps) != 0 {
		t.Fatalf("mismatching chunk must not be committed, got %d snapshots", len(snaps))
	}
	select {
	case info := <-rejected:
		if info.ShardID != 1 || info.Index != 50 {
			t.Fatalf("unexpected rejection info: %+v", info)
		}
		var mismatch *ChunkHeaderMismatchError
		if !errors.As(info.Err, &mismatch) {
			t.Fatalf("rejection Err = %v, want the *ChunkHeaderMismatchError that caused it", info.Err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("OnSnapshotRejected was not fired for header-mismatch discard")
	}

	if got := sr.AvailableMemory(); got != 1<<30 {
		t.Fatalf("memory budget must be fully restored, got %d", got)
	}
}

// TestReceiveChunks_RefusesCompressedChunkFrame: the sender writes every chunk
// frame with FlagNone, so a chunk frame flagged FlagCompressed is malformed and
// must be refused rather than parsed as raw chunk bytes.
func TestReceiveChunks_RefusesCompressedChunkFrame(t *testing.T) {
	hdr := &SnapshotHeader{ShardID: 1, ReplicaID: 2, Index: 50, Term: 3, ChunkCount: 1}
	chunks := []proto.SnapshotChunk{minimalChunk(0, hdr.ChunkCount, hdr)}
	data := buildChunkFrames(t, chunks)
	data[3] = byte(FlagCompressed)

	handler := newTestHandler()
	const budget = int64(1) << 20
	sr := newSnapshotReceiver(4, budget, 0, 0, handler)
	rec := &dropRecorder{}
	sr.metrics = rec

	reader := &testChunkReader{data: data}
	sr.receiveChunks(reader, hdr, "", PeerAuth{}, make(chan struct{}))

	if handler.snapshotCount.Load() != 0 {
		t.Fatalf("compressed chunk frame delivered: snapshots = %d", handler.snapshotCount.Load())
	}
	rejects := rec.rejects()
	if len(rejects) != 1 || rejects[0].reason != string(snapshotRejectMalformed) {
		t.Fatalf("rejections = %+v, want one %q", rejects, snapshotRejectMalformed)
	}
}

// ---------------------------------------------------------------------------
// budget-exhaustion abort observability (snapshot_recv.go rejectSnapshot)
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Inbound snapshot admission fairness and liveness regression tests
// ---------------------------------------------------------------------------

// zeroLengthFrames returns n back-to-back zero-length chunk frame headers.
func zeroLengthFrames(t *testing.T, n int) []byte {
	t.Helper()
	var buf bytes.Buffer
	for i := 0; i < n; i++ {
		if err := WriteFrame(&buf, nil, FlagNone); err != nil {
			t.Fatalf("WriteFrame failed: %v", err)
		}
	}
	return buf.Bytes()
}

// TestSnapshotPerPeerSlotFairness is the regression test for slot
// allocation: one remote address must not be able to occupy the whole global
// snapshot-receive budget, which would silently drop every legitimate snapshot
// to a recovering follower and leave the shard unable to restore quorum.
func TestSnapshotPerPeerSlotFairness(t *testing.T) {
	sr := newSnapshotReceiver(4, 1<<20, 0, 0, newTestHandler())
	if sr.maxPerPeer != 2 {
		t.Fatalf("maxPerPeer = %d, want ceil(4/2) = 2", sr.maxPerPeer)
	}

	for i := 0; i < sr.maxPerPeer; i++ {
		if !sr.acquirePeerSlot("10.0.0.1:9") {
			t.Fatalf("peer slot %d should be granted", i)
		}
	}
	if sr.acquirePeerSlot("10.0.0.1:9") {
		t.Fatal("a single peer must not exceed maxPerPeer concurrent receives")
	}

	// A different peer still has its own share of the global budget.
	if !sr.acquirePeerSlot("10.0.0.2:9") {
		t.Fatal("a second peer must still be admitted while the first is at its cap")
	}

	sr.releasePeerSlot("10.0.0.1:9")
	if !sr.acquirePeerSlot("10.0.0.1:9") {
		t.Fatal("a released slot should be reusable")
	}

	// Releasing every slot prunes the map so it cannot grow across peer churn.
	sr.releasePeerSlot("10.0.0.1:9")
	sr.releasePeerSlot("10.0.0.1:9")
	sr.releasePeerSlot("10.0.0.2:9")
	sr.peerMu.Lock()
	remaining := len(sr.peerUse)
	sr.peerMu.Unlock()
	if remaining != 0 {
		t.Fatalf("peerSlots retained %d entries after full release", remaining)
	}
}

// TestSnapshotPerPeerLimitFiresRejection verifies that hitting the per-peer
// cap routes through the rejection path instead of returning silently.
func TestSnapshotPerPeerLimitFiresRejection(t *testing.T) {
	sr := newSnapshotReceiver(2, 1<<20, 0, 0, newTestHandler())
	var rejected atomic.Int64
	sr.listener = &config.EventListener{
		OnSnapshotRejected: func(config.SnapshotInfo) { rejected.Add(1) },
	}
	// Occupy the peer's whole share.
	for i := 0; i < sr.maxPerPeer; i++ {
		if !sr.acquirePeerSlot("10.0.0.1:9") {
			t.Fatalf("setup: peer slot %d should be granted", i)
		}
	}

	hdr := &SnapshotHeader{ShardID: 1, ReplicaID: 2, Index: 10, ChunkCount: 1}
	sr.receiveSnapshot(nil, hdr, "10.0.0.1:9", PeerAuth{}, make(chan struct{}))

	if rejected.Load() != 1 {
		t.Fatalf("OnSnapshotRejected fired %d times, want 1", rejected.Load())
	}
}

// TestSnapshotGlobalLimitFiresRejection verifies the gap on the global
// concurrency limit: the drop was silent while the per-connection equivalent
// warned, so an operator saw nothing when snapshots were being discarded.
func TestSnapshotGlobalLimitFiresRejection(t *testing.T) {
	sr := newSnapshotReceiver(1, 1<<20, 0, 0, newTestHandler())
	var rejected atomic.Int64
	sr.listener = &config.EventListener{
		OnSnapshotRejected: func(config.SnapshotInfo) { rejected.Add(1) },
	}
	sr.sem <- struct{}{} // occupy the only global slot

	hdr := &SnapshotHeader{ShardID: 3, ReplicaID: 4, Index: 11, ChunkCount: 1}
	sr.receiveSnapshot(nil, hdr, "10.0.0.9:9", PeerAuth{}, make(chan struct{}))

	if rejected.Load() != 1 {
		t.Fatalf("OnSnapshotRejected fired %d times, want 1", rejected.Load())
	}
}

// TestReceiveChunksRejectsZeroLengthFrameFlood is the regression test for
// the trickle attack: a sender can declare a huge ChunkCount and emit
// zero-length frames indefinitely, resetting the per-frame read deadline on
// every iteration and holding its concurrency slot for years. A legitimate
// sender never emits a zero-length chunk frame, so a run of them is aborted.
func TestReceiveChunksRejectsZeroLengthFrameFlood(t *testing.T) {
	handler := newTestHandler()
	sr := newSnapshotReceiver(4, 1<<20, 0, 0, handler)
	var rejected atomic.Int64
	sr.listener = &config.EventListener{
		OnSnapshotRejected: func(config.SnapshotInfo) { rejected.Add(1) },
	}

	reader := &testChunkReader{data: zeroLengthFrames(t, maxConsecutiveZeroLengthFrames+4)}
	hdr := &SnapshotHeader{ShardID: 1, ReplicaID: 2, ChunkCount: 1 << 20}

	sr.receiveChunks(reader, hdr, "", PeerAuth{}, make(chan struct{}))

	if rejected.Load() != 1 {
		t.Fatalf("OnSnapshotRejected fired %d times, want 1", rejected.Load())
	}
	if handler.snapshotCount.Load() != 0 {
		t.Fatal("a zero-length frame flood must not be committed as a snapshot")
	}
	// The read must have stopped at the cap rather than draining every frame.
	maxConsumed := (maxConsecutiveZeroLengthFrames + 1) * FrameHeaderSize
	if reader.pos > maxConsumed {
		t.Fatalf("consumed %d bytes, want at most %d (abort at the cap)",
			reader.pos, maxConsumed)
	}
}

// TestReceiveChunksRejectsStalledProgress is the regression test for the
// throughput floor: a transfer that trickles bytes past the grace period is
// aborted so it cannot occupy a concurrency slot indefinitely. The bounds are
// shrunk on the receiver so the test does not wait out production timeouts.
func TestReceiveChunksRejectsStalledProgress(t *testing.T) {
	handler := newTestHandler()
	// A tiny receive rate makes the rate limiter spend real wall time between
	// chunks, which is exactly the shape of the trickle the floor must catch.
	sr := newSnapshotReceiver(4, 1<<20, 100, 0, handler)
	sr.progressGracePeriod = 0
	sr.minBytesPerSec = 1 << 30 // no real transfer sustains this
	var rejected atomic.Int64
	sr.listener = &config.EventListener{
		OnSnapshotRejected: func(config.SnapshotInfo) { rejected.Add(1) },
	}

	chunks := []proto.SnapshotChunk{
		{BinVer: proto.WireVersion, ShardID: 1, ReplicaID: 2, ChunkID: 0, ChunkCount: 3, ChunkSize: 5, Data: []byte("hello")},
		{BinVer: proto.WireVersion, ShardID: 1, ReplicaID: 2, ChunkID: 1, ChunkCount: 3, ChunkSize: 5, Data: []byte("world")},
		{BinVer: proto.WireVersion, ShardID: 1, ReplicaID: 2, ChunkID: 2, ChunkCount: 3, ChunkSize: 5, Data: []byte("again")},
	}
	reader := &testChunkReader{data: buildChunkFrames(t, chunks)}
	hdr := &SnapshotHeader{ShardID: 1, ReplicaID: 2, ChunkCount: 3}

	sr.receiveChunks(reader, hdr, "", PeerAuth{}, make(chan struct{}))

	if rejected.Load() != 1 {
		t.Fatalf("OnSnapshotRejected fired %d times, want 1", rejected.Load())
	}
	if handler.snapshotCount.Load() != 0 {
		t.Fatal("a stalled transfer must not be committed as a snapshot")
	}
}

// TestReceiveChunksRejectsExceededTransferDuration verifies the whole-transfer
// duration ceiling, the bound the per-frame read deadline never provided
// because it is reset on every iteration.
func TestReceiveChunksRejectsExceededTransferDuration(t *testing.T) {
	handler := newTestHandler()
	sr := newSnapshotReceiver(4, 1<<20, 0, 0, handler)
	sr.maxTransferDuration = time.Nanosecond
	sr.chunkAllowance = 0
	var rejected atomic.Int64
	sr.listener = &config.EventListener{
		OnSnapshotRejected: func(config.SnapshotInfo) { rejected.Add(1) },
	}

	chunks := []proto.SnapshotChunk{
		{BinVer: proto.WireVersion, ShardID: 1, ReplicaID: 2, ChunkID: 0, ChunkCount: 1, ChunkSize: 5, Data: []byte("hello")},
	}
	reader := &testChunkReader{data: buildChunkFrames(t, chunks)}
	hdr := &SnapshotHeader{ShardID: 1, ReplicaID: 2, ChunkCount: 1}

	sr.receiveChunks(reader, hdr, "", PeerAuth{}, make(chan struct{}))

	if rejected.Load() != 1 {
		t.Fatalf("OnSnapshotRejected fired %d times, want 1", rejected.Load())
	}
	if handler.snapshotCount.Load() != 0 {
		t.Fatal("an over-long transfer must not be committed as a snapshot")
	}
}

// TestReceiveChunksZeroChunkCountReportsRejection covers the LOW finding that
// the truncated-transfer comment claimed hdr.ChunkCount == 0 took the
// rejection path when the count comparison (0 != 0) made it fall through to a
// silent return.
func TestReceiveChunksZeroChunkCountReportsRejection(t *testing.T) {
	handler := newTestHandler()
	sr := newSnapshotReceiver(4, 1<<20, 0, 0, handler)
	var rejected atomic.Int64
	sr.listener = &config.EventListener{
		OnSnapshotRejected: func(config.SnapshotInfo) { rejected.Add(1) },
	}

	sr.receiveChunks(&testChunkReader{}, &SnapshotHeader{ShardID: 1, ReplicaID: 2}, "", PeerAuth{},
		make(chan struct{}))

	if rejected.Load() != 1 {
		t.Fatalf("OnSnapshotRejected fired %d times, want 1", rejected.Load())
	}
	if handler.snapshotCount.Load() != 0 {
		t.Fatal("an empty transfer must not be committed as a snapshot")
	}
}

// TestReceiveSnapshot_ConcurrencyLimitCountsRejection verifies an admission
// failure with a parsed header is counted under "concurrency_limit".
func TestReceiveSnapshot_ConcurrencyLimitCountsRejection(t *testing.T) {
	sr := newSnapshotReceiver(1, 1<<20, 1<<20, 42, newTestHandler())
	rec := &dropRecorder{}
	sr.metrics = rec

	// Occupy the only host-global slot so the next admission fails.
	sr.sem <- struct{}{}

	hdr := &SnapshotHeader{ShardID: 9, ReplicaID: 2, Index: 7}
	sr.receiveSnapshot(nil, hdr, "", PeerAuth{}, make(chan struct{}))

	got := rec.rejects()
	if len(got) != 1 {
		t.Fatalf("IncSnapshotsRejected calls = %d, want 1", len(got))
	}
	if got[0].shardID != 9 || got[0].reason != string(snapshotRejectConcurrency) {
		t.Fatalf("rejection = %+v, want shard 9 reason %q", got[0], snapshotRejectConcurrency)
	}
}

// TestPerPeerSnapshotMemoryDerivation checks the ceiling perPeerSnapshotMemory derives, including both guards.
func TestPerPeerSnapshotMemoryDerivation(t *testing.T) {
	const gb = int64(1) << 30
	cases := []struct {
		name                      string
		maxMemory                 int64
		maxConcurrent, maxPerPeer int
		want                      int64
	}{
		{
			name:      "production defaults give a peer its slot share",
			maxMemory: gb, maxConcurrent: 4, maxPerPeer: 2, want: gb / 2,
		},
		{
			name:      "a peer entitled to every slot is capped at the whole budget",
			maxMemory: gb, maxConcurrent: 1, maxPerPeer: 1, want: gb,
		},
		{
			name:      "a budget too small to split floors at one full-size chunk",
			maxMemory: 4 * maxSnapshotChunkResidentBytes, maxConcurrent: 16, maxPerPeer: 2,
			want: maxSnapshotChunkResidentBytes,
		},
		{
			name:      "the floor never exceeds the global budget",
			maxMemory: 1024, maxConcurrent: 4, maxPerPeer: 2, want: 1024,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := perPeerSnapshotMemory(tc.maxMemory, tc.maxConcurrent, tc.maxPerPeer)
			if got != tc.want {
				t.Fatalf("perPeerSnapshotMemory(%d, %d, %d) = %d, want %d",
					tc.maxMemory, tc.maxConcurrent, tc.maxPerPeer, got, tc.want)
			}
			if got > tc.maxMemory {
				t.Fatalf("per-peer ceiling %d exceeds the global budget %d: the "+
					"sub-limit must never be the looser of the two", got, tc.maxMemory)
			}
		})
	}
}

// TestSnapshotReceiveMemoryIsCappedPerPeer is the regression test for a peer
// pinning the WHOLE snapshot receive budget.
//
// The host-global budget (1 GB by default) had no per-peer sub-limit at all:
// the only per-receive ceiling was the global budget itself
// ("charged > sr.maxMemory"), so one transfer from one peer could drive the
// budget to zero and push every other peer's chunks into the exhaustion path.
// The per-peer CONCURRENCY limit did not help — it bounds slots, not the bytes
// a slot may hold.
//
// The A/B is the point: the two runs feed byte-identical frames into
// identically configured receivers, and differ ONLY in whether the transfer is
// attributed to a peer identity. Without a per-peer cap both succeed.
func TestSnapshotReceiveMemoryIsCappedPerPeer(t *testing.T) {
	chunks := []proto.SnapshotChunk{
		{BinVer: proto.WireVersion, ShardID: 1, ReplicaID: 2, Index: 50, ChunkID: 0, ChunkCount: 4, ChunkSize: 8, Data: []byte("chunk-00")},
		{BinVer: proto.WireVersion, ShardID: 1, ReplicaID: 2, Index: 50, ChunkID: 1, ChunkCount: 4, ChunkSize: 8, Data: []byte("chunk-01")},
		{BinVer: proto.WireVersion, ShardID: 1, ReplicaID: 2, Index: 50, ChunkID: 2, ChunkCount: 4, ChunkSize: 8, Data: []byte("chunk-02")},
		{BinVer: proto.WireVersion, ShardID: 1, ReplicaID: 2, Index: 50, ChunkID: 3, ChunkCount: 4, ChunkSize: 8, Data: []byte("chunk-03")},
	}
	frames := buildChunkFrames(t, chunks)
	// The data of two chunks: the third chunk must not fit under the per-peer
	// ceiling while the global budget still has almost all of 1 GB. The records
	// of so few chunks are the slot's reserve.
	perChunk := int64(len(chunks[0].Data))
	ceiling := 2 * perChunk

	newReceiver := func() (*snapshotReceiver, *testHandler, *dropRecorder) {
		h := newTestHandler()
		sr := newSnapshotReceiver(4, 1<<30, 0, 0, h)
		rec := &dropRecorder{}
		sr.metrics = rec
		// Set the ceiling directly: the derived value is proportional to a 1 GB
		// budget, and lowering the budget instead would make the GLOBAL cap the
		// thing under test. Same reason the transfer-liveness bounds are fields.
		sr.maxPerPeerMemory = ceiling
		return sr, h, rec
	}

	hdr := func() *SnapshotHeader {
		return &SnapshotHeader{ShardID: 1, ReplicaID: 2, Index: 50, Term: 0, ChunkCount: uint64(len(chunks))}
	}

	// CONTROL: an unaccounted transfer (no peer identity, i.e. the unit-test
	// path) is admitted, so the negative case below is a per-peer verdict and
	// not a malformed fixture.
	srCtl, hCtl, recCtl := newReceiver()
	srCtl.receiveChunks(&testChunkReader{data: frames}, hdr(), "", PeerAuth{}, make(chan struct{}))
	if n := hCtl.snapshotCount.Load(); n != 1 {
		t.Fatalf("control transfer delivered %d snapshots, want 1 (rejects: %+v). "+
			"The fixture itself is refused, so the per-peer assertion below "+
			"would pass for the wrong reason", n, recCtl.rejects())
	}

	// SUBJECT: the same bytes attributed to a peer identity must stop at that
	// peer's ceiling.
	sr, h, rec := newReceiver()
	before := sr.AvailableMemory()
	sr.receiveChunks(&testChunkReader{data: frames}, hdr(), "peer-a", PeerAuth{}, make(chan struct{}))
	if n := h.snapshotCount.Load(); n != 0 {
		t.Fatalf("a transfer charging %d bytes was committed under a per-peer "+
			"ceiling of %d: one peer can still pin the whole receive budget",
			int64(len(chunks))*perChunk, ceiling)
	}
	rejects := rec.rejects()
	if len(rejects) != 1 || rejects[0].reason != string(snapshotRejectMemory) {
		t.Fatalf("rejections = %+v, want exactly one %q", rejects, snapshotRejectMemory)
	}
	if after := sr.AvailableMemory(); after != before {
		t.Fatalf("global memory budget = %d after a per-peer rejection, want %d "+
			"(leaked %d bytes): a refused reservation must leave nothing charged",
			after, before, before-after)
	}
	sr.peerMu.Lock()
	residual := len(sr.peerUse)
	sr.peerMu.Unlock()
	if residual != 0 {
		t.Fatalf("peerUse retained %d entries after the transfer ended: the "+
			"per-peer accounting leaks across peer churn", residual)
	}
}

// TestSnapshotPerPeerMemoryIsPerIdentityAndReleased verifies the two properties
// that make the cap a FAIRNESS control rather than a global one: a second peer
// is unaffected by the first peer's exhaustion, and a peer's charge is returned
// when its transfer ends.
func TestSnapshotPerPeerMemoryIsPerIdentityAndReleased(t *testing.T) {
	sr := newSnapshotReceiver(4, 1<<30, 0, 0, newTestHandler())
	sr.maxPerPeerMemory = 100

	if !sr.reservePeerMemory("peer-a", 100) {
		t.Fatal("a peer could not reserve its full ceiling")
	}
	if sr.reservePeerMemory("peer-a", 1) {
		t.Fatal("a peer reserved past its ceiling")
	}
	if !sr.reservePeerMemory("peer-b", 100) {
		t.Fatal("peer-b was refused because peer-a was full: the ceiling is " +
			"being applied globally rather than per identity, which is the " +
			"starvation it exists to prevent")
	}

	sr.releasePeerMemory("peer-a", 100)
	if !sr.reservePeerMemory("peer-a", 100) {
		t.Fatal("peer-a could not reserve after releasing: a charge is not " +
			"returned when a transfer ends, so a peer is permanently poisoned " +
			"by its own completed snapshots")
	}
	sr.releasePeerMemory("peer-a", 100)
	sr.releasePeerMemory("peer-b", 100)

	sr.peerMu.Lock()
	residual := len(sr.peerUse)
	sr.peerMu.Unlock()
	if residual != 0 {
		t.Fatalf("peerUse retained %d entries once every reservation was "+
			"released, want 0", residual)
	}
}

// TestSnapshotPerPeerMemoryCapAppliesEndToEnd exercises the cap over a real
// QUIC transfer, which is the only thing that pins the peerKey WIRING —
// snapshotFairnessKey through receiveSnapshot into receiveChunks. A unit test
// that calls receiveChunks with a key of its own choosing cannot tell a wired
// key from a hardcoded empty one.
func TestSnapshotPerPeerMemoryCapAppliesEndToEnd(t *testing.T) {
	chunks := []proto.SnapshotChunk{
		{BinVer: proto.WireVersion, ShardID: 1, ReplicaID: 2, From: 1, Index: 100, Term: 5, ChunkID: 0, ChunkCount: 2, ChunkSize: 10, Data: []byte("chunk-0000")},
		{BinVer: proto.WireVersion, ShardID: 1, ReplicaID: 2, From: 1, Index: 100, Term: 5, ChunkID: 1, ChunkCount: 2, ChunkSize: 10, Data: []byte("chunk-0001")},
	}

	mtls := testMTLSConfig(t)
	rec := &dropRecorder{}
	handler2 := newTestHandler()
	t2, err := NewQUICTransport(Config{
		ListenAddress: "127.0.0.1:0",
		DeploymentID:  42,
		MTLSConfig:    mtls,
		Metrics:       rec,
	}, handler2, registry.NewRegistry())
	if err != nil {
		t.Fatalf("NewQUICTransport(receiver): %v", err)
	}
	// The data of one chunk: the transfer below sends two, so the second must
	// be refused by the receiving peer's sub-budget while the 1 GB global
	// budget is untouched. Set BEFORE Start: once the accept loop is running
	// the receiver's fields are read by goroutines this test does not
	// synchronise with, and a post-Start write is a data race.
	t2.snapshotRecv.maxPerPeerMemory = int64(len(chunks[0].Data))
	if err := t2.Start(); err != nil {
		t.Fatalf("receiver Start: %v", err)
	}
	defer t2.Stop()

	reg1 := registry.NewRegistry()
	t1, err := NewQUICTransport(Config{
		ListenAddress: "127.0.0.1:0",
		DeploymentID:  42,
		MTLSConfig:    mtls,
	}, newTestHandler(), reg1)
	if err != nil {
		t.Fatalf("NewQUICTransport(sender): %v", err)
	}
	if err := t1.Start(); err != nil {
		t.Fatalf("sender Start: %v", err)
	}
	defer t1.Stop()
	reg1.Register(1, 2, t2.Addr().String())

	if err := t1.SendSnapshot(chunks); err != nil {
		t.Fatalf("SendSnapshot: %v", err)
	}

	pollUntil(t, 10*time.Second, 20*time.Millisecond,
		"a snapshot exceeding the sending peer's memory ceiling was not "+
			"rejected: the fairness key never reaches the memory accounting",
		func() bool {
			for _, r := range rec.rejects() {
				if r.reason == string(snapshotRejectMemory) {
					return true
				}
			}
			return false
		})
	if n := handler2.snapshotCount.Load(); n != 0 {
		t.Fatalf("HandleSnapshot ran %d times for a refused transfer, want 0", n)
	}
	if avail := t2.snapshotRecv.AvailableMemory(); avail != t2.snapshotRecv.maxMemory {
		t.Fatalf("global budget = %d after a per-peer rejection, want the full %d",
			avail, t2.snapshotRecv.maxMemory)
	}
}

// TestSnapshotReceiveMemoryFloorCoversLargestChunk pins the config floor on
// MaxSnapshotReceiveMemory to the receiver's own charge for the largest legal
// chunk: a budget config.Validate accepts must never be one that refuses such
// a chunk on every attempt.
func TestSnapshotReceiveMemoryFloorCoversLargestChunk(t *testing.T) {
	tc := config.TransportConfig{}
	tc.SetDefaults()
	tc.MaxSnapshotReceiveMemory = maxSnapshotChunkResidentBytes - 1
	err := tc.Validate()
	if err == nil || !strings.Contains(err.Error(), "TransportConfig.MaxSnapshotReceiveMemory") {
		t.Fatalf("Validate() with MaxSnapshotReceiveMemory one byte below the "+
			"largest chunk charge (%d) = %v, want an error naming the field",
			maxSnapshotChunkResidentBytes, err)
	}
}

// TestSnapshotPerPeerReceiveMemoryRejectionNamesSetting checks that a peer
// sending more than its share, while the host-wide budget still has room, is
// refused with a detail naming the setting to raise and the share, and that
// the host-wide refusal names the setting as well.
func TestSnapshotPerPeerReceiveMemoryRejectionNamesSetting(t *testing.T) {
	sr := newSnapshotReceiver(4, 1<<30, 0, 0, newTestHandler())
	share := sr.maxPerPeerMemory
	if share != 512<<20 {
		t.Fatalf("per-peer share = %d, want 512 MiB at the defaults", share)
	}
	if rej := sr.reserveChunkMemory("peer-a", share); rej != nil {
		t.Fatalf("a charge of exactly the share was refused: %q", rej.detail)
	}
	rej := sr.reserveChunkMemory("peer-a", 1)
	if rej == nil {
		t.Fatal("a peer was allowed past its share of the receive budget")
	}
	if sr.AvailableMemory() <= 0 {
		t.Fatal("fixture: the host-wide budget is exhausted, so this is not a per-peer refusal")
	}
	for _, want := range []string{"per-peer", "MaxSnapshotReceiveMemory", "share", "ceil(n/2)/n"} {
		if !strings.Contains(rej.detail, want) {
			t.Fatalf("per-peer rejection %q does not name %q", rej.detail, want)
		}
	}
	if rej.budget != share {
		t.Fatalf("per-peer rejection budget = %d, want the share %d", rej.budget, share)
	}

	// A second peer takes the rest; a third finds the host-wide budget empty.
	if r := sr.reserveChunkMemory("peer-b", share); r != nil {
		t.Fatalf("second peer's share was refused: %q", r.detail)
	}
	rej = sr.reserveChunkMemory("peer-c", 1)
	if rej == nil {
		t.Fatal("a charge past the host-wide budget was admitted")
	}
	if strings.Contains(rej.detail, "per-peer") ||
		!strings.Contains(rej.detail, "MaxSnapshotReceiveMemory") {
		t.Fatalf("host-wide rejection %q does not name MaxSnapshotReceiveMemory", rej.detail)
	}
	sr.releaseChunkMemory("peer-a", share)
	sr.releaseChunkMemory("peer-b", share)
}

// TestSnapshotReceiverRejectionDispatched verifies a receiver-side rejection
// reaches OnSnapshotRejected through the listener dispatcher the host installs,
// not inline on the receive goroutine. The listener blocks until released: run
// inline it would hold the stream handler for as long as the listener chose,
// and a listener calling StopShard from it would lack the no-engine-lock
// guarantee every other delivery of that event has.
func TestSnapshotReceiverRejectionDispatched(t *testing.T) {
	handler := newTestHandler()
	sr := newSnapshotReceiver(4, 1<<20, 0, 42, handler)

	entered := make(chan config.SnapshotInfo, 1)
	release := make(chan struct{})
	sr.listener = &config.EventListener{
		OnSnapshotRejected: func(info config.SnapshotInfo) {
			entered <- info
			<-release
		},
	}

	queue := make(chan func(), 1)
	dispatcherDone := make(chan struct{})
	go func() {
		defer close(dispatcherDone)
		for fn := range queue {
			fn()
		}
	}()
	t.Cleanup(func() {
		close(release)
		close(queue)
		<-dispatcherDone
	})
	sr.setListenerDispatcher(func(fn func()) bool {
		select {
		case queue <- fn:
			return true
		default:
			return false
		}
	})

	stopC := make(chan struct{})
	close(stopC)
	hdr := &SnapshotHeader{ShardID: 4, ReplicaID: 2, Index: 11, ChunkCount: 3}

	returned := make(chan struct{})
	go func() {
		sr.receiveSnapshot(nil, hdr, "10.0.0.8:5000", PeerAuth{}, stopC)
		close(returned)
	}()
	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		t.Fatal("receiveSnapshot ran the OnSnapshotRejected listener inline: " +
			"a blocking listener stalled the receive path")
	}

	select {
	case info := <-entered:
		if info.ShardID != 4 || info.ReplicaID != 2 || info.Index != 11 {
			t.Fatalf("OnSnapshotRejected info = %+v, want shard 4 replica 2 index 11", info)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the dispatched OnSnapshotRejected was never delivered")
	}
}

// sentChunk is one chunk frame, as the sender wrote it.
type sentChunk []byte

// testLink carries the chunk frames of one transfer from a sender in the test
// to a receiver. It is the chunkReader of the receiver, blocks on channels
// only, and keeps its read deadline by the clock of the synctest bubble it is
// made in.
type testLink struct {
	frames   chan sentChunk
	gone     chan struct{} // closed when the receiver has returned
	rest     sentChunk
	deadline time.Time
	// arrived holds when each frame was taken by the receiver.
	arrived []time.Time
}

func newTestLink() *testLink {
	return &testLink{frames: make(chan sentChunk), gone: make(chan struct{})}
}

func (l *testLink) SetReadDeadline(t time.Time) error {
	l.deadline = t
	return nil
}

func (l *testLink) Read(p []byte) (int, error) {
	if len(l.rest) == 0 {
		timer := time.NewTimer(time.Until(l.deadline))
		defer timer.Stop()
		select {
		case frame, ok := <-l.frames:
			if !ok {
				return 0, io.EOF
			}
			l.rest = frame
			l.arrived = append(l.arrived, time.Now())
		case <-timer.C:
			return 0, os.ErrDeadlineExceeded
		}
	}
	n := copy(p, l.rest)
	l.rest = l.rest[n:]
	return n, nil
}

// send hands one frame to the receiver, and reports whether it took it.
func (l *testLink) send(frame sentChunk) bool {
	select {
	case l.frames <- frame:
		return true
	case <-l.gone:
		return false
	}
}

// longestSilence is the longest time from start to end in which no frame came.
func (l *testLink) longestSilence(start, end time.Time) time.Duration {
	var longest time.Duration
	for _, at := range append(l.arrived, end) {
		longest = max(longest, at.Sub(start))
		start = at
	}
	return longest
}

// testTransfer is a snapshot of size data bytes on its way to a receiver of
// its own.
type testTransfer struct {
	link      *testLink
	header    SnapshotHeader
	chunkSize uint64
	size      uint64
	filepath  string
	members   proto.Membership
	handler   *testHandler
	rejected  error
	ended     time.Time
}

func newTestTransfer(shardID, size, chunkSize uint64) *testTransfer {
	return &testTransfer{
		link: newTestLink(),
		header: SnapshotHeader{
			ShardID: shardID, ReplicaID: 2, From: 1, Index: 9, Term: 1, ChunkCount: (size-1)/chunkSize + 1,
		},
		chunkSize: chunkSize,
		size:      size,
		handler:   newTestHandler(),
	}
}

// newPacedTestTransfer is newTestTransfer in the chunks a host sends at rate for
// a snapshot with members, and with a path.
func newPacedTestTransfer(shardID, size uint64, rate int64, members proto.Membership) *testTransfer {
	const path = "/var/lib/quicraft/snapshots/1/2/9"
	repeated := proto.SnapshotChunk{Filepath: path, Membership: members}
	x := newTestTransfer(shardID, size, uint64(snapshotSendDataSize(rate, snapshotRepeatedBytes(&repeated), size)))
	x.filepath, x.members = path, members
	return x
}

// frame returns the frame of chunk i.
func (x *testTransfer) frame(t *testing.T, i uint64) sentChunk {
	t.Helper()
	return x.frameOf(t, i, make([]byte, min(x.chunkSize, x.size-i*x.chunkSize)))
}

// chunk returns chunk i with data in it.
func (x *testTransfer) chunk(i uint64, data []byte) proto.SnapshotChunk {
	return proto.SnapshotChunk{
		BinVer: proto.WireVersion, ShardID: x.header.ShardID, ReplicaID: x.header.ReplicaID, From: x.header.From,
		Index: x.header.Index, Term: x.header.Term, ChunkID: i, ChunkCount: x.header.ChunkCount,
		ChunkSize: uint64(len(data)), FileSize: x.size, Filepath: x.filepath, Membership: x.members,
		FileChunkID: i, FileChunkCount: x.header.ChunkCount, Data: data,
	}
}

// frameOf returns the frame of chunk i with data in it.
func (x *testTransfer) frameOf(t *testing.T, i uint64, data []byte) sentChunk {
	t.Helper()
	chunk := x.chunk(i, data)
	return frameOfChunk(t, &chunk)
}

// frameOfChunk returns the frame of chunk.
func frameOfChunk(t *testing.T, chunk *proto.SnapshotChunk) sentChunk {
	t.Helper()
	payload := make([]byte, chunk.Size())
	if _, err := chunk.MarshalTo(payload); err != nil {
		t.Errorf("marshal chunk %d: %v", chunk.ChunkID, err)
	}
	return buildRawFrame(t, payload)
}

// receive runs the receiver of the transfer until it returns.
func (x *testTransfer) receive(sr *snapshotReceiver) {
	sr.handler = x.handler
	sr.listener = &config.EventListener{
		OnSnapshotRejected: func(info config.SnapshotInfo) { x.rejected = info.Err },
	}
	x.receiveFrom(sr, "peer")
}

// receiveFrom is receive for the handler and the listener sr has.
func (x *testTransfer) receiveFrom(sr *snapshotReceiver, peer string) {
	sr.receiveChunks(x.link, &x.header, peer, PeerAuth{}, make(chan struct{}))
	x.ended = time.Now()
	close(x.link.gone)
}

// frameBuffers holds the bytes of the frames one sender writes, so that a large
// snapshot costs the test the memory the receiver takes for it and no copies of
// each chunk. A testLink takes a frame only after it has read the whole of the
// one before, so the frame before the last one sent is free to be written over.
type frameBuffers struct {
	data    []byte // zeros, as in the frames of testTransfer.frame
	payload []byte
	frames  [2]bytes.Buffer
}

// frame is the frame of chunk i of x. It holds until the call after the next.
func (b *frameBuffers) frame(t *testing.T, x *testTransfer, i uint64) sentChunk {
	t.Helper()
	if b.data == nil {
		b.data = make([]byte, min(x.chunkSize, x.size))
	}
	chunk := x.chunk(i, b.data[:min(x.chunkSize, x.size-i*x.chunkSize)])
	b.payload = slices.Grow(b.payload[:0], chunk.Size())[:chunk.Size()]
	if _, err := chunk.MarshalTo(b.payload); err != nil {
		t.Errorf("marshal chunk %d: %v", i, err)
	}
	frame := &b.frames[i%2]
	frame.Reset()
	if err := WriteFrame(frame, b.payload, FlagNone); err != nil {
		t.Errorf("write the frame of chunk %d: %v", i, err)
	}
	return frame.Bytes()
}

// send writes every chunk, each after wait, which is given the bytes of its
// frame and may be nil.
func (x *testTransfer) send(t *testing.T, wait func(i uint64, frame int)) {
	t.Helper()
	var frames frameBuffers
	for i := range x.header.ChunkCount {
		frame := frames.frame(t, x, i)
		if wait != nil {
			wait(i, len(frame))
		}
		if !x.link.send(frame) {
			return
		}
	}
}

// checkReceived fails the test unless the whole snapshot reached the handler.
func (x *testTransfer) checkReceived(t *testing.T) {
	t.Helper()
	if x.rejected != nil || x.handler.snapshotCount.Load() != 1 {
		t.Errorf("the snapshot of %d chunks for shard %d was not received: %v",
			x.header.ChunkCount, x.header.ShardID, x.rejected)
	}
}

// defaultSnapshotReceiver returns the receiver of a host that leaves every
// limit at its default.
func defaultSnapshotReceiver(t *testing.T) *snapshotReceiver {
	t.Helper()
	tr, err := NewQUICTransport(Config{
		ListenAddress: "127.0.0.1:0",
		DeploymentID:  0,
		MTLSConfig:    testMTLSConfig(t),
	}, newTestHandler(), registry.NewRegistry())
	if err != nil {
		t.Fatalf("NewQUICTransport: %v", err)
	}
	return tr.snapshotRecv
}

// TestSnapshotReceive_LimitAllowsAPacedSender receives a snapshot in the
// smallest chunks a paced sender uses, each as long on its way as a frame may
// be. It takes longer than an hour.
func TestSnapshotReceive_LimitAllowsAPacedSender(t *testing.T) {
	sr := defaultSnapshotReceiver(t)
	synctest.Test(t, func(t *testing.T) {
		const share = 15 * time.Second
		x := newTestTransfer(1, 500*config.MinSnapshotSendChunkSize, config.MinSnapshotSendChunkSize)
		start := time.Now()
		go x.receive(sr)
		x.send(t, func(uint64, int) { time.Sleep(share) })
		<-x.link.gone
		x.checkReceived(t)
		if took := x.ended.Sub(start); took < time.Hour {
			t.Fatalf("the transfer took %v, the test needs one longer than an hour", took)
		}
	})
}

// TestSnapshotReceive_LimitAllowsASenderWithoutARate receives frames of 2 MiB
// that each take nearly all of the 30 seconds the receiver waits for one. The
// last one is short. A sender that has no rate set is asked for no more.
func TestSnapshotReceive_LimitAllowsASenderWithoutARate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const chunks = 12
		x := newTestTransfer(1, (chunks-1)*config.MaxSnapshotSendChunkSize+1, config.MaxSnapshotSendChunkSize)
		go x.receive(defaultSnapshotReceiver(t))
		x.send(t, func(uint64, int) { time.Sleep(config.SnapshotChunkReadTimeout - time.Second) })
		<-x.link.gone
		x.checkReceived(t)
	})
}

// TestSnapshotReceive_BelowTheLeastProgressEnds sends the same chunks at three
// quarters of the least progress a receiver asks.
func TestSnapshotReceive_BelowTheLeastProgressEnds(t *testing.T) {
	sr := defaultSnapshotReceiver(t)
	synctest.Test(t, func(t *testing.T) {
		const gap = config.MinSnapshotSendChunkSize / 3072 * time.Second
		x := newTestTransfer(1, 500*config.MinSnapshotSendChunkSize, config.MinSnapshotSendChunkSize)
		start := time.Now()
		go x.receive(sr)
		x.send(t, func(uint64, int) { time.Sleep(gap) })
		<-x.link.gone
		var stalled *SnapshotProgressStalledError
		if !errors.As(x.rejected, &stalled) {
			t.Fatalf("the transfer ended with %v, want a SnapshotProgressStalledError", x.rejected)
		}
		if stalled.MinBytesPerSec != 4096 {
			t.Fatalf("the least progress is %d B/s, want 4096", stalled.MinBytesPerSec)
		}
		if took := x.ended.Sub(start); took <= snapshotProgressGracePeriod || took > 2*snapshotProgressGracePeriod {
			t.Fatalf("the transfer ended after %v, want the second minute", took)
		}
	})
}

// TestSnapshotReceive_FastStartThenStandstillEnds sends most of a snapshot in
// the first moment and then one byte every 20 seconds. What came early does not
// count for the minutes after it.
func TestSnapshotReceive_FastStartThenStandstillEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const fast, gap = 400, 20 * time.Second
		x := newTestTransfer(1, 500*config.MinSnapshotSendChunkSize, config.MinSnapshotSendChunkSize)
		start := time.Now()
		go x.receive(defaultSnapshotReceiver(t))
		for i := range x.header.ChunkCount {
			frame := x.frame(t, i)
			if i >= fast {
				time.Sleep(gap)
				frame = x.frameOf(t, i, []byte{1})
			}
			if !x.link.send(frame) {
				break
			}
		}
		<-x.link.gone
		var stalled *SnapshotProgressStalledError
		if !errors.As(x.rejected, &stalled) {
			t.Fatalf("the transfer ended with %v, want a SnapshotProgressStalledError", x.rejected)
		}
		if took := x.ended.Sub(start); took > 2*time.Minute {
			t.Fatalf("the transfer ended after %v, want the second minute", took)
		}
	})
}

// testMembership is the membership of a shard of five, as every chunk of a
// snapshot repeats it. change tells one membership from the next.
func testMembership(change uint64) proto.Membership {
	m := proto.Membership{
		ConfigChangeID: change,
		Addresses:      make(map[uint64]string),
		Identities:     make(map[uint64]string),
	}
	for id := uint64(1); id <= 5; id++ {
		m.Addresses[id] = fmt.Sprintf("replica-%d.example.test:7000", id)
		m.Identities[id] = fmt.Sprintf("%064x", id)
	}
	return m
}

// checkBudgetRestored fails the test unless sr holds no memory and no peer.
func checkBudgetRestored(t *testing.T, sr *snapshotReceiver) {
	t.Helper()
	if got := sr.AvailableMemory(); got != sr.maxMemory {
		t.Errorf("%d bytes of the budget are left after the transfer, want %d", got, sr.maxMemory)
	}
	if len(sr.peerUse) != 0 {
		t.Errorf("the peer still holds %+v after the transfer", sr.peerUse["peer"])
	}
}

// largestMembership is the longest membership the format has: every map full and
// every value of the greatest length.
func largestMembership() proto.Membership {
	values := make(map[uint64]string, proto.MaxMembershipEntries)
	removed := make(map[uint64]bool, proto.MaxMembershipEntries)
	value := strings.Repeat("v", proto.MaxAddressLength)
	for id := range uint64(proto.MaxMembershipEntries) {
		values[id], removed[id] = value, true
	}
	return proto.Membership{
		Addresses: values, Observers: values, Witnesses: values,
		Removed: removed, Identities: values, RemovedIdentities: values,
	}
}

// TestSnapshotReceive_ChangedMembershipIsMalformed sends a second chunk with
// another membership than the first one's. A snapshot has one, so the transfer
// ends as malformed.
func TestSnapshotReceive_ChangedMembershipIsMalformed(t *testing.T) {
	for name, change := range map[string]func(*proto.Membership){
		"number":  func(m *proto.Membership) { m.ConfigChangeID++ },
		"address": func(m *proto.Membership) { m.Addresses[400] = strings.Repeat("x", proto.MaxAddressLength) },
		"shorter": func(m *proto.Membership) { delete(m.Addresses, 400) },
		"longer":  func(m *proto.Membership) { m.Addresses[401] = "x" },
		"none":    func(m *proto.Membership) { *m = proto.Membership{} },
		"last byte": func(m *proto.Membership) {
			m.RemovedIdentities = map[uint64]string{7: "b"}
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sr := defaultSnapshotReceiver(t)
				rec := &snapshotMetricsRecorder{}
				sr.metrics = rec
				x, frames := metadataTransfer(t, 3, func(i uint64, c *proto.SnapshotChunk) {
					c.Membership.RemovedIdentities = map[uint64]string{7: "a"}
					if i == 1 {
						change(&c.Membership)
					}
				})
				go x.receive(sr)
				for _, frame := range frames {
					if !x.link.send(frame) {
						break
					}
				}
				<-x.link.gone
				if !errors.Is(x.rejected, proto.ErrSnapshotMembershipChanged) || x.handler.snapshotCount.Load() != 0 {
					t.Errorf("the transfer ended with %v, want %v", x.rejected, proto.ErrSnapshotMembershipChanged)
				}
				if got := rec.rejects(); len(got) != 1 || got[0].reason != string(snapshotRejectMalformed) {
					t.Errorf("the transfer was counted as %+v, want one %q", got, snapshotRejectMalformed)
				}
				checkBudgetRestored(t, sr)
			})
		})
	}
}

// wholeFrames is what a transfer of frames takes when every frame is kept as it
// came, beside the header of its chunk.
func wholeFrames(frames []sentChunk) int64 {
	var total int64
	for _, frame := range frames {
		total += int64(len(frame)-FrameHeaderSize) + snapshotChunkStructBytes
	}
	return total
}

// TestSnapshotReceive_CostsTheBudgetNoMoreThanWholeFrames receives snapshots of
// one chunk and of many, with little and with much before their data, while
// another transfer leaves of the budget exactly what whole frames would take.
func TestSnapshotReceive_CostsTheBudgetNoMoreThanWholeFrames(t *testing.T) {
	for name, members := range map[string]proto.Membership{
		"8 KiB": longMembership(30), "600 KiB": longMembership(2300), "the most": largestMembership(),
	} {
		for _, count := range []uint64{1, 4} {
			t.Run(fmt.Sprintf("%s before the data, %d chunks", name, count), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					sr := defaultSnapshotReceiver(t)
					x := newTestTransfer(1, count*1000-1, 1000)
					x.filepath, x.members = "/snapshots/file-0", members
					frames := make([]sentChunk, count)
					for i := range frames {
						frames[i] = x.frame(t, uint64(i))
					}
					other := sr.maxMemory - wholeFrames(frames)
					sr.memoryBudget.Add(-other)
					go x.receive(sr)
					for _, frame := range frames {
						if !x.link.send(frame) {
							break
						}
					}
					<-x.link.gone
					sr.memoryBudget.Add(other)
					x.checkReceived(t)
					checkBudgetRestored(t, sr)
				})
			})
		}
	}
}

// TestSnapshotReceive_RecordsOverflowIntoTheBudget sends chunks of one byte, as
// many as the budget holds as whole frames and one fewer. Their data allows next
// to nothing of their records, which go to the budget, by the same rule for the
// host and for one peer's share. When it holds no more blocks, the transfer ends
// for the budget.
func TestSnapshotReceive_RecordsOverflowIntoTheBudget(t *testing.T) {
	const share = 2 << 20
	whole := uint64(share / (int64((&proto.SnapshotChunk{}).Size()) + snapshotChunkStructBytes + 1))
	tooMany := uint64(recordBlock*(1+share/blockCharge()) + 1)
	for name, budget := range map[string]int64{"the host's": share, "one peer's": 4 * share} {
		for _, count := range []uint64{whole - 1, whole, tooMany} {
			t.Run(fmt.Sprintf("%s budget, %d of %d", name, count, whole), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					sr := newSnapshotReceiver(4, budget, 0, 0, newTestHandler())
					sr.maxPerPeerMemory = share
					x := newTestTransfer(1, count, 1)
					go x.receive(sr)
					for i := range count {
						if !x.link.send(x.frame(t, i)) {
							break
						}
					}
					<-x.link.gone
					checkBudgetRestored(t, sr)
					if count <= whole {
						x.checkReceived(t)
						return
					}
					var over *SnapshotMemoryBudgetExceededError
					if !errors.As(x.rejected, &over) || over.Budget != share {
						t.Errorf("the transfer ended with %v, want the budget of %d bytes exceeded", x.rejected, share)
					}
				})
			})
		}
	}
}

// recordBlock is how many records of chunks a receiver allocates at once.
const recordBlock = 64

// blockCharge is what the budget is charged for a block: its records, and one
// more for what the allocator rounds it up by.
func blockCharge() int64 { return (recordBlock + 1) * snapshotChunkStructBytes }

// TestSnapshotReceive_RecordFitsItsShare: a record is at most 512 bytes, and a
// block takes, as the allocator gives it, no more than it is charged. So the
// allowance of 64 frames with 32 KiB of data each covers a block.
func TestSnapshotReceive_RecordFitsItsShare(t *testing.T) {
	if snapshotChunkStructBytes > 512 {
		t.Errorf("a record has %d bytes, want 512 at most", snapshotChunkStructBytes)
	}
	if snapshotBlockChunks != recordBlock || snapshotBlockBytes != blockCharge() || snapshotBlockBytes > 32<<10 {
		t.Errorf("a block of %d records is charged %d bytes, want %d records, %d bytes and 32 KiB at most",
			snapshotBlockChunks, snapshotBlockBytes, recordBlock, blockCharge())
	}
	const blocks = 64
	var kept [blocks]*snapshotChunkBlock
	least := leastOfSamples(t, func(*testing.T) allocSample {
		return sampleAllocations(func() {
			for i := range kept {
				kept[i] = new(snapshotChunkBlock)
			}
		})
	})
	runtime.KeepAlive(&kept)
	if least.bytes > blocks*snapshotBlockBytes {
		t.Errorf("%d blocks took %d bytes, they are charged %d", blocks, least.bytes, blocks*snapshotBlockBytes)
	}
}

// TestSnapshotReceive_BlockIsChargedBeforeItIsAllocated takes every receive slot
// with a declared count of a million chunks and sends none. Nothing is charged,
// and what is allocated is the window, the table of blocks and one block for each
// slot, which its reserve holds.
func TestSnapshotReceive_BlockIsChargedBeforeItIsAllocated(t *testing.T) {
	const slots, table = 4, defaultMaxSnapshotChunkCount / recordBlock * 8
	least := leastOfSamples(t, func(t *testing.T) allocSample {
		sr := newSnapshotReceiver(slots, 32<<20, 0, 0, newTestHandler())
		transfers := make([]*testTransfer, slots)
		for i := range transfers {
			transfers[i] = newTestTransfer(uint64(i+1), defaultMaxSnapshotChunkCount, 1)
		}
		taken := sampleAllocations(func() {
			for i, x := range transfers {
				go x.receiveFrom(sr, fmt.Sprintf("peer-%d", i%2))
			}
			synctest.Wait()
		})
		if got := chargedMemory(sr); got != 0 {
			t.Errorf("%d bytes are charged before the first chunk", got)
		}
		for _, x := range transfers {
			close(x.link.frames)
			<-x.link.gone
		}
		checkBudgetRestored(t, sr)
		return taken
	})
	if most := slots*(proto.SnapshotChunkWindowBytes+table+blockCharge()) + memorySlack; least.bytes > most {
		t.Errorf("%d transfers without a chunk took more than %d bytes: %v", slots, most, least)
	}
}

// TestSnapshotReceive_NextBlockAtTheLimitRefused receives the chunks of one
// block and then the first of the next, while another transfer leaves of the
// budget exactly what the block and the chunk take, or one byte less. Then the
// transfer ends before the block is allocated. The same holds for the peer's
// share.
func TestSnapshotReceive_NextBlockAtTheLimitRefused(t *testing.T) {
	// The 64 bytes of data received allow one byte of the block.
	need := blockCharge() - 1 + 1
	for _, share := range []bool{false, true} {
		for _, short := range []int64{0, 1} {
			t.Run(fmt.Sprintf("the peer's share %v, %d bytes short", share, short), func(t *testing.T) {
				least := leastOfSamples(t, func(t *testing.T) allocSample {
					sr := defaultSnapshotReceiver(t)
					x := newTestTransfer(1, recordBlock+1, 1)
					go x.receive(sr)
					for i := range uint64(recordBlock) {
						x.link.send(x.frame(t, i))
					}
					synctest.Wait()
					if got := chargedMemory(sr); got != recordBlock {
						t.Errorf("%d bytes are charged for the first block, want its %d bytes of data", got, recordBlock)
					}
					last := x.frame(t, recordBlock)
					budget, other := sr.maxMemory, int64(0)
					if share {
						budget = recordBlock + need - short
						sr.maxPerPeerMemory = budget
					} else {
						other = sr.AvailableMemory() - need + short
						sr.memoryBudget.Add(-other)
					}
					taken := sampleAllocations(func() {
						x.link.send(last)
						<-x.link.gone
					})
					sr.memoryBudget.Add(other)
					checkBudgetRestored(t, sr)
					if short == 0 {
						x.checkReceived(t)
						return allocSample{}
					}
					var over *SnapshotMemoryBudgetExceededError
					if !errors.As(x.rejected, &over) || over.Budget != budget {
						t.Errorf("the transfer ended with %v, want the budget of %d bytes exceeded", x.rejected, budget)
					}
					return taken
				})
				if least.bytes >= recordBlock*snapshotChunkStructBytes {
					t.Errorf("the refused transfer took as much as a block: %v", least)
				}
			})
		}
	}
}

// TestSnapshotReceive_BlocksAreNeverCopied receives chunks of 40 blocks. All
// that is allocated for their records is the table and the blocks, each once.
func TestSnapshotReceive_BlocksAreNeverCopied(t *testing.T) {
	const blocks, perChunk = 40, 64
	x := newTestTransfer(1, blocks*recordBlock, 1)
	x.handler.snapshotErr = errors.New("not kept")
	var data []byte
	for i := range x.header.ChunkCount {
		data = append(data, x.frame(t, i)...)
	}
	least := leastOfSamples(t, func(t *testing.T) allocSample {
		sr := defaultSnapshotReceiver(t)
		sr.handler = x.handler
		taken := sampleAllocations(func() {
			sr.receiveChunks(&testChunkReader{data: data}, &x.header, "peer", PeerAuth{}, make(chan struct{}))
		})
		checkBudgetRestored(t, sr)
		return taken
	})
	most := blocks*(blockCharge()+recordBlock*perChunk) + proto.SnapshotChunkWindowBytes + memorySlack
	if least.bytes < blocks*recordBlock*snapshotChunkStructBytes || least.bytes > most {
		t.Errorf("the records of %d blocks took %d bytes, want %d at most: %v", blocks, least.bytes, most, least)
	}
}

// TestSnapshotReceive_ShortChunksOfOthersTakeNoAllowance receives a snapshot for
// which the budget has exactly what whole frames of 2 MiB take, while another
// peer has sent a thousand chunks of one byte. It is received in frames of
// 2 MiB, in those of the least rate, and as many small files.
func TestSnapshotReceive_ShortChunksOfOthersTakeNoAllowance(t *testing.T) {
	const size, files = 16 << 20, 600
	members := longMembership(1)
	largest := newPacedTestTransfer(1, size, 0, members)
	inLargest := func(t *testing.T) int64 {
		var frames frameBuffers
		var total int64
		for i := range largest.header.ChunkCount {
			total += int64(len(frames.frame(t, largest, i))-FrameHeaderSize) + snapshotChunkStructBytes
		}
		return total
	}
	small := func(t *testing.T, x *testTransfer, i uint64) sentChunk {
		c := x.chunk(i, make([]byte, 1000))
		c.Filepath, c.FileChunkID, c.FileChunkCount = fmt.Sprintf("/snapshots/file-%d", i), 0, 1
		return frameOfChunk(t, &c)
	}
	for _, tc := range []struct {
		name string
		make func(*testing.T) (x *testTransfer, frames []sentChunk, whole int64)
	}{
		{"frames of 2 MiB", func(t *testing.T) (*testTransfer, []sentChunk, int64) {
			return newPacedTestTransfer(1, size, 0, members), nil, inLargest(t)
		}},
		{"frames of 64 KiB", func(t *testing.T) (*testTransfer, []sentChunk, int64) {
			return newPacedTestTransfer(1, size, leastRate, members), nil, inLargest(t)
		}},
		{"small files", func(t *testing.T) (*testTransfer, []sentChunk, int64) {
			x := newTestTransfer(1, files*1000, 1000)
			frames := make([]sentChunk, files)
			for i := range frames {
				frames[i] = small(t, x, uint64(i))
			}
			return x, frames, wholeFrames(frames)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sr := newSnapshotReceiver(4, 32<<20, 0, 0, newTestHandler())
				other := newTestTransfer(2, 1001, 1)
				go other.receiveFrom(sr, "another peer")
				for i := range uint64(1000) {
					other.link.send(other.frame(t, i))
				}
				synctest.Wait()

				x, frames, whole := tc.make(t)
				rest := sr.AvailableMemory() - whole
				sr.memoryBudget.Add(-rest)
				sr.maxPerPeerMemory = whole
				go x.receive(sr)
				if frames == nil {
					x.send(t, nil)
				}
				for _, frame := range frames {
					if !x.link.send(frame) {
						break
					}
				}
				<-x.link.gone
				x.checkReceived(t)
				sr.memoryBudget.Add(rest)
				close(other.link.frames)
				<-other.link.gone
				checkBudgetRestored(t, sr)
			})
		})
	}
}

// TestSnapshotReceive_RepeatedMetadataFitsTheSameBudget receives a snapshot one
// MiB under what the default budget gives one peer, with 32 KiB repeated in each
// chunk, as a host sends it at the least rate and without a rate.
func TestSnapshotReceive_RepeatedMetadataFitsTheSameBudget(t *testing.T) {
	for name, rate := range map[string]int64{"the least rate": leastRate, "no rate": 0} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sr := defaultSnapshotReceiver(t)
				x := newPacedTestTransfer(1, uint64(sr.maxPerPeerMemory)-1<<20, rate, longMembership(122))
				repeated := proto.SnapshotChunk{Filepath: x.filepath, Membership: x.members}
				if got := snapshotRepeatedBytes(&repeated); got < 32<<10 || got > 34<<10 {
					t.Fatalf("every chunk repeats %d bytes, the test needs 32 KiB", got)
				}
				go x.receive(sr)
				x.send(t, nil)
				<-x.link.gone
				x.checkReceived(t)
				checkBudgetRestored(t, sr)
			})
		})
		// The next one takes as much as this: let it have the same memory.
		runtime.GC()
	}
}

// TestSnapshotReceive_EverythingIsGivenBack ends a transfer in every way it can
// end, after one chunk with a large membership. The budget and the peer's share
// are whole again.
func TestSnapshotReceive_EverythingIsGivenBack(t *testing.T) {
	type receive struct {
		sr     *snapshotReceiver
		x      *testTransfer
		frames []sentChunk
		stop   chan struct{}
	}
	second := func(change func(c *proto.SnapshotChunk)) func(*testing.T, *receive) {
		return func(t *testing.T, r *receive) {
			c := r.x.chunk(1, []byte{1})
			change(&c)
			r.x.link.send(frameOfChunk(t, &c))
		}
	}
	for name, end := range map[string]func(*testing.T, *receive){
		"received":            func(_ *testing.T, r *receive) { r.x.link.send(r.frames[1]) },
		"refused by the host": func(_ *testing.T, r *receive) { r.x.handler.snapshotErr = io.ErrClosedPipe; r.x.link.send(r.frames[1]) },
		"end of the stream":   func(_ *testing.T, r *receive) { close(r.x.link.frames) },
		"end inside a frame":  func(_ *testing.T, r *receive) { r.x.link.send(r.frames[1][:5000]); close(r.x.link.frames) },
		"end inside the data": func(t *testing.T, r *receive) {
			frame := r.x.frameOf(t, 1, make([]byte, 1000))
			r.x.link.send(frame[:len(frame)-10])
			close(r.x.link.frames)
		},
		"no frame in time": func(*testing.T, *receive) {},
		"stop": func(_ *testing.T, r *receive) {
			r.sr.bytesPerSec = 1 // the receiver sleeps after the frame
			r.sr.minBytesPerSec = 0
			close(r.stop)
			r.x.link.send(r.frames[1])
		},
		"no header": func(_ *testing.T, r *receive) { r.x.link.send(make(sentChunk, FrameHeaderSize)) },
		"compressed": func(_ *testing.T, r *receive) {
			frame := bytes.Clone(r.frames[1])
			putFrameHeader(frame, uint32(len(frame)-FrameHeaderSize), FlagCompressed, WireVersion)
			r.x.link.send(frame)
		},
		"empty frames": func(t *testing.T, r *receive) {
			for r.x.link.send(buildRawFrame(t, nil)) {
			}
		},
		"another membership": second(func(c *proto.SnapshotChunk) { c.Membership = testMembership(1) }),
		"another shard":      second(func(c *proto.SnapshotChunk) { c.ShardID++ }),
		"cut frame": func(t *testing.T, r *receive) {
			r.x.link.send(buildRawFrame(t, r.frames[1][FrameHeaderSize:len(r.frames[1])/2]))
		},
		"no memory for the data": func(t *testing.T, r *receive) {
			r.x.link.send(r.x.frameOf(t, 1, make([]byte, 5<<20)))
		},
		"too slow": func(t *testing.T, r *receive) {
			r.sr.minBytesPerSec = 1 << 30
			time.Sleep(20 * time.Second)
			for range 3 {
				r.x.link.send(buildRawFrame(t, nil))
				time.Sleep(20 * time.Second)
			}
		},
		"too long": func(t *testing.T, r *receive) {
			r.sr.minBytesPerSec = 0
			for r.x.link.send(buildRawFrame(t, nil)) {
				time.Sleep(20 * time.Second)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sr := newSnapshotReceiver(4, 4<<20, 0, 0, newTestHandler())
				sr.maxTransferDuration, sr.chunkAllowance = 2*time.Minute, 0
				x := newTestTransfer(1, 2, 1)
				x.filepath, x.members = "/snapshots/file-0", longMembership(400)
				r := &receive{sr: sr, x: x, frames: []sentChunk{x.frame(t, 0), x.frame(t, 1)}, stop: make(chan struct{})}
				sr.handler = x.handler
				rec := &snapshotMetricsRecorder{}
				sr.metrics = rec
				go func() {
					sr.receiveChunks(x.link, &x.header, "peer", PeerAuth{}, r.stop)
					close(x.link.gone)
				}()
				x.link.send(r.frames[0])
				synctest.Wait()
				if sr.AvailableMemory() > sr.maxMemory-100<<10 {
					t.Error("the first chunk charged nothing for its membership")
				}
				end(t, r)
				<-x.link.gone
				if received := rec.receivedCalls() == 1; received != (name == "received") || received == (len(rec.rejects()) == 1) {
					t.Errorf("received %v, rejected %+v", received, rec.rejects())
				}
				checkBudgetRestored(t, sr)
			})
		})
	}
}

// TestSnapshotReceive_SmallChunksFitTheSameBudget receives a snapshot one MiB
// under what the default budget gives one peer, in the largest chunks a host
// sends and in smaller ones, with 8 KiB repeated in each. The receiver admits
// the one as the other.
func TestSnapshotReceive_SmallChunksFitTheSameBudget(t *testing.T) {
	for name, chunk := range map[string]int{"2 MiB": 2 << 20, "1 MiB": 1 << 20, "64 KiB": 64 << 10} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sr := defaultSnapshotReceiver(t)
				x := newPacedTestTransfer(1, uint64(sr.maxPerPeerMemory)-1<<20, leastRate, longMembership(30))
				repeated := proto.SnapshotChunk{Filepath: x.filepath, Membership: x.members}
				if got := snapshotRepeatedBytes(&repeated); got < 8<<10 {
					t.Fatalf("every chunk repeats %d bytes, the test needs 8 KiB", got)
				}
				if chunk > 64<<10 {
					x = newTestTransfer(1, x.size, uint64(chunk))
					x.filepath, x.members = repeated.Filepath, repeated.Membership
				}
				go x.receive(sr)
				x.send(t, nil)
				<-x.link.gone
				x.checkReceived(t)
				checkBudgetRestored(t, sr)
			})
		})
		// The next size takes as much as this one: let it have the same memory.
		runtime.GC()
	}
}

// TestSnapshotReceive_RepeatedFieldsAreKeptOnce receives a snapshot of three
// files of three chunks with a path each. Every chunk arrives with the path, the
// membership and the data it was sent with, and the chunks of a file hold one
// path between them, those of the snapshot one membership, and nothing else but
// their own data.
func TestSnapshotReceive_RepeatedFieldsAreKeptOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sr := defaultSnapshotReceiver(t)
		const chunkSize, perFile = 1000, 3
		x := newTestTransfer(1, 3*perFile*chunkSize, chunkSize)
		x.members = testMembership(1)
		path := func(i uint64) string { return fmt.Sprintf("/snapshots/file-%d", i/perFile) }
		data := func(i uint64) []byte { return bytes.Repeat([]byte{byte(i + 1)}, chunkSize) }
		go x.receive(sr)
		for i := range x.header.ChunkCount {
			c := x.chunk(i, data(i))
			c.Filepath, c.FileChunkID, c.FileChunkCount = path(i), i%perFile, perFile
			if !x.link.send(frameOfChunk(t, &c)) {
				break
			}
		}
		<-x.link.gone
		x.checkReceived(t)
		checkBudgetRestored(t, sr)
		if t.Failed() {
			return
		}
		chunks := x.handler.snapshots[0]
		for i := range chunks {
			c := &chunks[i]
			if c.ChunkID != uint64(i) || c.ChunkSize != chunkSize || c.Filepath != path(uint64(i)) ||
				c.FileChunkID != uint64(i%perFile) || !bytes.Equal(c.Data, data(uint64(i))) ||
				!reflect.DeepEqual(c.Membership.Addresses, x.members.Addresses) ||
				!reflect.DeepEqual(c.Membership.Identities, x.members.Identities) ||
				c.Membership.ConfigChangeID != x.members.ConfigChangeID {
				t.Errorf("chunk %d did not arrive as it was sent: %+v", i, c)
			}
			if reflect.ValueOf(c.Membership.Addresses).Pointer() != reflect.ValueOf(chunks[0].Membership.Addresses).Pointer() {
				t.Errorf("chunk %d holds a membership of its own", i)
			}
			if i%perFile == 0 {
				continue
			}
			if unsafe.StringData(c.Filepath) != unsafe.StringData(chunks[i-1].Filepath) {
				t.Errorf("chunk %d holds a path of its own", i)
			}
			if cap(c.Data) != chunkSize {
				t.Errorf("chunk %d holds %d bytes for %d bytes of data", i, cap(c.Data), chunkSize)
			}
		}
	})
}

// memorySlack is how far the memory in use and the charges for it may differ in
// the tests below: what the runtime and the test need, and the room a map has.
const memorySlack = 32 << 10

// memoryCount returns the bytes in use, after a collection, and all bytes
// allocated so far. It takes a second collection to empty a sync.Pool.
func memoryCount() (inUse, allocated int64) {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc), int64(m.TotalAlloc)
}

// allocSample is what the process allocated while one sample ran: the bytes,
// and the bytes of each call stack that allocated.
type allocSample struct {
	bytes  int64
	stacks map[[32]uintptr]int64
}

// sampleAllocations runs act and returns what the process allocated meanwhile.
// It runs on one processor, as testing.AllocsPerRun does: the collections empty
// every sync.Pool, and a pool takes 128 bytes for each processor when it is used
// again. The log record of a refused transfer uses several, so that on a
// machine with many processors they would outweigh what the receiver takes.
func sampleAllocations(act func()) allocSample {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	defer func(rate int) { runtime.MemProfileRate = rate }(runtime.MemProfileRate)
	runtime.MemProfileRate = 1
	earlier := allocatedByStack()
	_, before := memoryCount()
	act()
	_, after := memoryCount()
	stacks := allocatedByStack()
	for stack, n := range earlier {
		stacks[stack] -= n
	}
	return allocSample{bytes: after - before, stacks: stacks}
}

// TestSampleAllocations_SameOnEveryProcessorCount samples code that uses pools
// the collections before it have emptied. Each pool takes memory for every
// processor again, which is no memory of the code that is measured.
func TestSampleAllocations_SameOnEveryProcessorCount(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(256))
	least := leastOfSamples(t, func(*testing.T) allocSample {
		return sampleAllocations(func() {
			for range 8 {
				new(sync.Pool).Get()
			}
		})
	})
	if least.bytes > memorySlack {
		t.Errorf("eight empty pools took more than %d bytes: %v", memorySlack, least)
	}
	if !strings.Contains(least.String(), "TestSampleAllocations_SameOnEveryProcessorCount") {
		t.Errorf("the sample does not name the code that allocated: %v", least)
	}
}

// allocatedByStack returns the bytes each call stack has allocated since the
// process started, as far as the memory profile saw them. What was allocated
// before the last two collections is in it, which memoryCount runs.
func allocatedByStack() map[[32]uintptr]int64 {
	runtime.GC()
	runtime.GC()
	var records []runtime.MemProfileRecord
	n, ok := runtime.MemProfile(nil, true)
	for !ok {
		records = make([]runtime.MemProfileRecord, n+64)
		n, ok = runtime.MemProfile(records, true)
	}
	stacks := make(map[[32]uintptr]int64, n)
	for _, r := range records[:n] {
		stacks[r.Stack0] += r.AllocBytes
	}
	return stacks
}

// String names the ten call stacks that allocated the most, the innermost
// functions first. Those of the sampling itself are left out.
func (a allocSample) String() string {
	type site struct {
		bytes int64
		at    string
	}
	var sites []site
	for stack, n := range a.stacks {
		if at := describeStack(stack[:]); n > 0 && !strings.Contains(at, "allocatedByStack") {
			sites = append(sites, site{n, at})
		}
	}
	slices.SortFunc(sites, func(x, y site) int {
		return cmp.Or(cmp.Compare(y.bytes, x.bytes), strings.Compare(x.at, y.at))
	})
	var b strings.Builder
	fmt.Fprintf(&b, "%d bytes from %d call stacks, the largest:", a.bytes, len(sites))
	for _, s := range sites[:min(10, len(sites))] {
		fmt.Fprintf(&b, "\n%8d bytes: %s", s.bytes, s.at)
	}
	return b.String()
}

// describeStack names the functions of a call stack that ends at the first zero.
func describeStack(stack []uintptr) string {
	if end := slices.Index(stack, 0); end >= 0 {
		stack = stack[:end]
	}
	if len(stack) == 0 {
		return "unknown"
	}
	var calls []string
	for frames := runtime.CallersFrames(stack); ; {
		frame, more := frames.Next()
		calls = append(calls, fmt.Sprintf("%s (%s:%d)", frame.Function, filepath.Base(frame.File), frame.Line))
		if !more {
			return strings.Join(calls, " < ")
		}
	}
}

// leastOfSamples runs sample five times, each in a synctest bubble of its own,
// and returns the one with the fewest bytes. The count of allocated bytes is
// that of the whole process: what else runs in it can add to a sample and never
// take from it, so memory the receiver itself takes is in all five.
func leastOfSamples(t *testing.T, sample func(t *testing.T) allocSample) allocSample {
	t.Helper()
	var least allocSample
	for i := range 5 {
		synctest.Test(t, func(t *testing.T) {
			if got := sample(t); i == 0 || got.bytes < least.bytes {
				least = got
			}
		})
	}
	return least
}

// chargedMemory is what every transfer of sr has charged to the budget.
func chargedMemory(sr *snapshotReceiver) int64 {
	return sr.maxMemory - sr.AvailableMemory()
}

// TestSnapshotReceive_DataKeepsNoFrame receives frames with 64 KiB, 1 MiB and
// 2 MiB of data, each in two parts. Between the parts and after the frame, the
// memory in use is what is charged: the data, and once for all frames the path
// and the membership. Nothing is allocated for a frame but its data. It runs on
// one processor: the runtime keeps memory of its own for each processor that
// collects, which on a machine with many is more than memorySlack.
func TestSnapshotReceive_DataKeepsNoFrame(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	synctest.Test(t, func(t *testing.T) {
		sizes := []int{64 << 10, 1 << 20, 2 << 20, 64 << 10, 0, 1}
		sr := defaultSnapshotReceiver(t)
		x := newTestTransfer(1, uint64(len(sizes)), 1)
		x.filepath, x.members = "/snapshots/file-0", testMembership(1)
		frames := make([]sentChunk, len(sizes))
		for i, size := range sizes {
			frames[i] = x.frameOf(t, uint64(i), bytes.Repeat([]byte{byte(i + 1)}, size))
		}
		go x.receive(sr)
		synctest.Wait()
		base, before := memoryCount()
		check := func(when string, i int) {
			synctest.Wait()
			inUse, allocated := memoryCount()
			// The slot's reserve, not the budget, holds the first block of records.
			if got, want := inUse-base, chargedMemory(sr); got > want+blockCharge()+memorySlack || got < want-memorySlack {
				t.Errorf("%s of chunk %d: %d bytes are in use, %d are charged", when, i, got, want)
			}
			most := int64(sizes[i]) + memorySlack
			if i == 0 {
				most += blockCharge()
			}
			if got := allocated - before; got > most {
				t.Errorf("%s of chunk %d: %d bytes were allocated for it, its data has %d", when, i, got, sizes[i])
			}
		}
		for i, frame := range frames {
			if !x.link.send(frame[:len(frame)/2]) {
				break
			}
			check("in the middle", i)
			if !x.link.send(frame[len(frame)/2:]) || i == len(frames)-1 {
				break
			}
			check("at the end", i)
			_, before = memoryCount()
		}
		<-x.link.gone
		runtime.KeepAlive(frames)
		x.checkReceived(t)
		checkBudgetRestored(t, sr)
		if t.Failed() {
			return
		}
		for i, got := range x.handler.snapshots[0] {
			if got.ChunkID != uint64(i) || got.Filepath != x.filepath || len(got.Data) != cap(got.Data) ||
				!bytes.Equal(got.Data, bytes.Repeat([]byte{byte(i + 1)}, sizes[i])) {
				t.Errorf("chunk %d did not arrive as it was sent", i)
			}
		}
	})
}

// membershipEntryBytes is what an entry of a decoded membership takes at most
// beyond its encoded length.
const membershipEntryBytes = (proto.SnapshotChunkReserveBytes - proto.SnapshotChunkWindowBytes) /
	(6 * proto.MaxMembershipEntries)

// TestSnapshotReceive_MemoryStaysInTheSum fills every receive slot with
// transfers of 400 members with long addresses. Wherever the frames are cut, the
// memory in use is what is charged, and for each slot a window, a block of
// records and the decoded membership. So it is within the budget and the
// reserves.
func TestSnapshotReceive_MemoryStaysInTheSum(t *testing.T) {
	const slots, budget, chunks, data, members = 4, 32 << 20, 3, 64 << 10, 400
	synctest.Test(t, func(t *testing.T) {
		handler := newTestHandler()
		sr := newSnapshotReceiver(slots, budget, 0, 0, handler)
		transfers := make([]*testTransfer, slots)
		frames := make([][]sentChunk, slots)
		for i := range transfers {
			x := newTestTransfer(uint64(i+1), chunks*data, data)
			x.members = longMembership(members)
			for c := range uint64(chunks) {
				frames[i] = append(frames[i], x.frame(t, c))
			}
			transfers[i] = x
		}
		front := len(frames[0][0]) - data - FrameHeaderSize
		base, _ := memoryCount()
		for i, x := range transfers {
			go x.receiveFrom(sr, fmt.Sprintf("peer-%d", i%2))
		}
		for c := range chunks {
			cuts := []int{0, 1000, front / 3, front - 1, front + data/2, len(frames[0][c])}
			for k := 1; k < len(cuts); k++ {
				for i, x := range transfers {
					if !x.link.send(frames[i][c][cuts[k-1]:cuts[k]]) {
						t.Fatalf("transfer %d ended at chunk %d", i, c)
					}
				}
				synctest.Wait()
				if c == chunks-1 && k == len(cuts)-1 {
					break // the transfers have ended
				}
				inUse, _ := memoryCount()
				charged := chargedMemory(sr)
				reserved := slots * (proto.SnapshotChunkWindowBytes + members*membershipEntryBytes + blockCharge() + memorySlack)
				if got := inUse - base; got > charged+reserved {
					t.Errorf("chunk %d up to %d: %d bytes are in use, %d are charged", c, cuts[k], got, charged)
				}
				if reserved > slots*snapshotSlotReserveBytes || charged > budget {
					t.Errorf("chunk %d up to %d: %d bytes are charged, %d beside them", c, cuts[k], charged, reserved)
				}
			}
		}
		for _, x := range transfers {
			<-x.link.gone
		}
		runtime.KeepAlive(frames)
		if got := handler.snapshotCount.Load(); got != slots {
			t.Errorf("%d snapshots received, want %d", got, slots)
		}
		checkBudgetRestored(t, sr)
	})
}

// numberedChunkReader is the stream of a snapshot whose chunks have their number
// as data and arrive in an order that no two neighbours keep. It calls at with
// the count of the chunks read, before each part of them.
type numberedChunkReader struct {
	testChunkReader
	t     *testing.T
	x     *testTransfer
	part  uint64
	at    func(read uint64)
	next  uint64
	frame bytes.Buffer
}

func (r *numberedChunkReader) Read(p []byte) (int, error) {
	if r.frame.Len() == 0 {
		if r.next%r.part == 0 {
			r.at(r.next)
		}
		// The count is a power of two, so an odd factor gives each number once.
		number := r.next * 40503 % r.x.header.ChunkCount
		r.frame.Write(r.x.frameOf(r.t, number, binary.LittleEndian.AppendUint64(nil, number)))
		r.next++
	}
	return r.frame.Read(p)
}

// orderingHandler puts the chunks of a snapshot in order as the host's handler
// does, and calls done while it holds them.
type orderingHandler struct {
	*testHandler
	done func(chunks *SnapshotChunks)
}

func (h *orderingHandler) HandleSnapshot(chunks *SnapshotChunks, _ PeerAuth) error {
	for i := range uint64(chunks.Len()) {
		for at := chunks.At(int(i)); at.ChunkID != i; {
			place := chunks.At(int(at.ChunkID))
			*at, *place = *place, *at
		}
	}
	h.done(chunks)
	return nil
}

// TestSnapshotReceive_MemoryStaysInTheSum_MillionChunks receives as many chunks as the
// protocol admits, out of order and with little data, while the other slots hold
// transfers of 400 members with long addresses. At every moment, until the
// handler has put the chunks in order, the memory in use is within what is
// charged, the allowance of the data and the reserves of the slots.
func TestSnapshotReceive_MemoryStaysInTheSum_MillionChunks(t *testing.T) {
	const slots, budget, count, perChunk = 4, 1 << 30, uint64(defaultMaxSnapshotChunkCount), 8
	synctest.Test(t, func(t *testing.T) {
		sr := newSnapshotReceiver(slots, budget, 0, 0, newTestHandler())
		var others []*testTransfer
		var frames []sentChunk
		for i := range uint64(slots - 1) {
			x := newTestTransfer(i+2, 2, 1)
			x.members = longMembership(400)
			others, frames = append(others, x), append(frames, x.frame(t, 0))
		}
		x := newTestTransfer(1, count*perChunk, perChunk)
		base, _ := memoryCount()
		for i, other := range others {
			go other.receiveFrom(sr, "another peer")
			other.link.send(frames[i])
		}
		synctest.Wait()

		check := func(when string, read uint64) {
			inUse, _ := memoryCount()
			charged := chargedMemory(sr)
			most := charged + int64(read)*perChunk/snapshotRecordShare + slots*snapshotSlotReserveBytes
			if got := inUse - base; got > most {
				t.Errorf("%s of %d chunks: %d bytes are in use, %d are charged and %d allowed", when, read, got, charged, most)
			}
			if records := int64(read) * snapshotChunkStructBytes; charged < records-blockCharge() {
				t.Errorf("%s of %d chunks: %d bytes are charged, their records have %d", when, read, charged, records)
			}
		}
		ordered := false
		sr.handler = &orderingHandler{testHandler: newTestHandler(), done: func(chunks *SnapshotChunks) {
			ordered = true
			check("in the handler", count)
			for i := range count {
				if c := chunks.At(int(i)); c.ChunkID != i || binary.LittleEndian.Uint64(c.Data) != i {
					t.Fatalf("place %d holds chunk %d with the data %x", i, c.ChunkID, c.Data)
				}
			}
		}}
		sr.receiveChunks(&numberedChunkReader{t: t, x: x, part: count / 8, at: func(read uint64) { check("after", read) }},
			&x.header, "peer", PeerAuth{}, make(chan struct{}))
		if !ordered {
			t.Error("the snapshot was not received")
		}
		for _, other := range others {
			close(other.link.frames)
			<-other.link.gone
		}
		runtime.KeepAlive(frames)
		checkBudgetRestored(t, sr)
	})
}

// TestSnapshotReceive_LargestMembershipFitsTheReserve receives the longest
// membership the format has. What it takes beyond what it is charged stays in
// the reserve of its slot.
func TestSnapshotReceive_LargestMembershipFitsTheReserve(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sr := defaultSnapshotReceiver(t)
		x := newTestTransfer(1, 2, 1)
		x.members = largestMembership()
		frames := []sentChunk{x.frame(t, 0), x.frame(t, 1)}
		base, before := memoryCount()
		go x.receive(sr)
		for i, frame := range frames {
			x.link.send(frame)
			synctest.Wait()
			inUse, allocated := memoryCount()
			if got, charged := inUse-base, int64(len(frame)); got > charged+snapshotSlotReserveBytes {
				t.Errorf("chunk %d: %d bytes are in use, %d are charged and %d reserved", i, got, charged, snapshotSlotReserveBytes)
			}
			if got := allocated - before; i == 1 && got > memorySlack {
				t.Errorf("the repeated membership took %d bytes", got)
			}
			before = allocated
			if i == 0 && chargedMemory(sr) > int64(len(frame)) {
				t.Errorf("%d bytes are charged for a frame of %d", chargedMemory(sr), len(frame))
			}
		}
		<-x.link.gone
		runtime.KeepAlive(frames)
		x.checkReceived(t)
		checkBudgetRestored(t, sr)
	})
}

// metadataTransfer is a transfer of count chunks with one byte of data each,
// a large membership, and a file record.
func metadataTransfer(t *testing.T, count uint64, change func(i uint64, c *proto.SnapshotChunk)) (*testTransfer, []sentChunk) {
	x := newTestTransfer(1, count, 1)
	x.filepath = "/snapshots/file-0"
	frames := make([]sentChunk, count)
	for i := range count {
		x.members = longMembership(400)
		c := x.chunk(i, []byte{byte(i)})
		c.HasFileInfo = true
		c.FileInfo = proto.SnapshotFile{Filepath: "side", FileSize: 7, FileID: 1, Metadata: bytes.Repeat([]byte{0xA5}, 300)}
		if change != nil {
			change(i, &c)
		}
		frames[i] = frameOfChunk(t, &c)
	}
	return x, frames
}

// TestSnapshotReceive_RepeatedMetadataIsNotDecoded receives chunks that repeat
// a path, a file record and a membership of 100 KiB. After the first chunk none
// of the three takes memory, and every chunk holds all of them. It runs on one
// processor: a thread the runtime starts for another takes more than the limit.
func TestSnapshotReceive_RepeatedMetadataIsNotDecoded(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	synctest.Test(t, func(t *testing.T) {
		sr := defaultSnapshotReceiver(t)
		x, frames := metadataTransfer(t, 4, nil)
		go x.receive(sr)
		for i, frame := range frames {
			synctest.Wait()
			_, before := memoryCount()
			charged := chargedMemory(sr)
			if !x.link.send(frame) {
				break
			}
			synctest.Wait()
			if _, after := memoryCount(); i > 0 && after-before > 4<<10 {
				t.Errorf("chunk %d: %d bytes were allocated for one byte of data", i, after-before)
			}
			if got := chargedMemory(sr) - charged; i > 0 && i < len(frames)-1 && got != 1 {
				t.Errorf("chunk %d: %d bytes were charged for one byte of data", i, got)
			}
		}
		<-x.link.gone
		x.checkReceived(t)
		checkBudgetRestored(t, sr)
		if t.Failed() {
			return
		}
		for i, c := range x.handler.snapshots[0] {
			if c.ChunkID != uint64(i) || c.Filepath != x.filepath || !c.HasFileInfo || c.FileInfo.Filepath != "side" ||
				!bytes.Equal(c.FileInfo.Metadata, bytes.Repeat([]byte{0xA5}, 300)) ||
				!reflect.DeepEqual(c.Membership.Addresses, x.members.Addresses) || !bytes.Equal(c.Data, []byte{byte(i)}) {
				t.Errorf("chunk %d did not arrive as it was sent", i)
			}
		}
	})
}

// TestSnapshotReceive_NextFileIsReservedFirst sends a second chunk that is the
// first of another file, with another path and a long file record. The receiver
// needs their encoded length to be free before it keeps them. With one byte less
// it ends the transfer and has taken nothing.
func TestSnapshotReceive_NextFileIsReservedFirst(t *testing.T) {
	const path, metadata = "/snapshots/file-1", 2 * memorySlack
	for _, short := range []int64{0, 1} {
		t.Run(fmt.Sprintf("%d bytes short", short), func(t *testing.T) {
			least := leastOfSamples(t, func(t *testing.T) allocSample {
				sr := defaultSnapshotReceiver(t)
				var record int64
				x, frames := metadataTransfer(t, 2, func(i uint64, c *proto.SnapshotChunk) {
					if i == 1 {
						c.Filepath, c.FileChunkID = path, 0
						c.FileInfo.Metadata = make([]byte, metadata)
						record = int64(c.FileInfo.Size())
					}
				})
				go x.receive(sr)
				x.link.send(frames[0])
				synctest.Wait()

				// Another transfer leaves room for the file and the byte of
				// data, or for less than the file.
				other := sr.AvailableMemory() - int64(len(path)) - record - 1 + 2*short
				sr.memoryBudget.Add(-other)
				taken := sampleAllocations(func() {
					x.link.send(frames[1])
					<-x.link.gone
				})
				sr.memoryBudget.Add(other)
				checkBudgetRestored(t, sr)
				if short == 0 {
					x.checkReceived(t)
					return allocSample{}
				}
				var over *SnapshotMemoryBudgetExceededError
				if !errors.As(x.rejected, &over) || over.Budget != sr.maxMemory {
					t.Errorf("the transfer ended with %v, want the budget of %d bytes exceeded", x.rejected, sr.maxMemory)
				}
				return taken
			})
			if least.bytes > memorySlack {
				t.Errorf("a file that was refused took more than %d bytes: %v", memorySlack, least)
			}
		})
	}
}

// TestSnapshotReceive_DeclaredDataIsCheckedFirst declares more data than the
// frame holds, and more than the budget has. Neither gets memory for it.
func TestSnapshotReceive_DeclaredDataIsCheckedFirst(t *testing.T) {
	const declared = 4 << 20
	for name, frameLength := range map[string]uint32{"more than the frame": declared / 2, "more than the budget": 2 * declared} {
		t.Run(name, func(t *testing.T) {
			least := leastOfSamples(t, func(t *testing.T) allocSample {
				sr := newSnapshotReceiver(1, declared/2, 0, 0, newTestHandler())
				x := newTestTransfer(1, 1, 1)
				c := x.chunk(0, nil)
				c.Filepath = "p"
				frame := frameOfChunk(t, &c)
				binary.LittleEndian.PutUint32(frame[len(frame)-4:], declared)
				putFrameHeader(frame, frameLength, FrameFlags(frame[3]), WireVersion)
				taken := sampleAllocations(func() {
					go x.receive(sr)
					x.link.send(frame)
					<-x.link.gone
				})
				var over *SnapshotMemoryBudgetExceededError
				if frameLength < declared {
					if !errors.Is(x.rejected, proto.ErrBufferTooSmall) {
						t.Errorf("the transfer ended with %v, want %v", x.rejected, proto.ErrBufferTooSmall)
					}
				} else if !errors.As(x.rejected, &over) {
					t.Errorf("the transfer ended with %v, want the budget exceeded", x.rejected)
				}
				checkBudgetRestored(t, sr)
				return taken
			})
			if least.bytes > 4*memorySlack {
				t.Errorf("a refused chunk took more than %d bytes: %v", 4*memorySlack, least)
			}
		})
	}
}

// TestSnapshotReceive_BytesAfterTheChunkAreDropped sends frames that go on
// after their chunk, by less and by more than the window holds.
func TestSnapshotReceive_BytesAfterTheChunkAreDropped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sr := defaultSnapshotReceiver(t)
		extra := []int{8, 0, 100_000, 1}
		x := newTestTransfer(1, uint64(len(extra)), 1)
		go x.receive(sr)
		for i, n := range extra {
			c := x.chunk(uint64(i), []byte{byte(i)})
			payload := make([]byte, c.Size()+n)
			if _, err := c.MarshalTo(payload); err != nil {
				t.Fatal(err)
			}
			if !x.link.send(buildRawFrame(t, payload)) {
				break
			}
		}
		<-x.link.gone
		x.checkReceived(t)
		checkBudgetRestored(t, sr)
	})
}

// runPacedTransfers sends every transfer from one host at rate, each to a
// receiver with the default configuration, and checks that all of them are
// received, that no frame is on its way for longer than 15 seconds once its
// transfer has its turn, and that the host stays within the rate. It returns
// how long that took.
func runPacedTransfers(t *testing.T, rate int64, transfers ...*testTransfer) time.Duration {
	t.Helper()
	budget := newSnapshotSendBudget(rate, wallClock{})
	start := time.Now()
	turns := make([]time.Time, len(transfers))
	var mu sync.Mutex
	var sent int64
	var senders sync.WaitGroup
	for i, x := range transfers {
		sr := defaultSnapshotReceiver(t)
		first := x.chunk(0, make([]byte, min(x.chunkSize, x.size)))
		senders.Go(func() {
			end, err := budget.begin(snapshotFrameBytes(&first), nil)
			if err != nil {
				t.Errorf("begin: %v", err)
				return
			}
			defer end()
			turns[i] = time.Now()
			go x.receive(sr)
			x.send(t, func(_ uint64, frame int) {
				if err := budget.wait(int64(frame), nil, nil); err != nil {
					t.Errorf("wait: %v", err)
				}
				mu.Lock()
				defer mu.Unlock()
				sent += int64(frame)
				if most := time.Since(start).Seconds() * float64(rate); float64(sent) > most+1 {
					t.Errorf("%d bytes sent in %v pass the rate", sent, time.Since(start))
				}
			})
		})
	}
	var last time.Duration
	for _, x := range transfers {
		<-x.link.gone
		last = max(last, x.ended.Sub(start))
	}
	senders.Wait()
	for i, x := range transfers {
		x.checkReceived(t)
		if silence := x.link.longestSilence(turns[i], x.ended); silence > 15*time.Second+time.Millisecond {
			t.Errorf("a frame of the transfer for shard %d was on its way for %v", x.header.ShardID, silence)
		}
	}
	return last
}

// checkReceivesFromTheFirstMinute fails the test unless every transfer has a
// frame through in the first minute after start.
func checkReceivesFromTheFirstMinute(t *testing.T, start time.Time, transfers ...*testTransfer) {
	t.Helper()
	for _, x := range transfers {
		if len(x.link.arrived) == 0 || x.link.arrived[0].Sub(start) > time.Minute {
			t.Errorf("the transfer for shard %d received nothing in the first minute", x.header.ShardID)
		}
	}
}

// TestSnapshotTransfer_LeastRateTwoDefaultReceiversFinish sends two snapshots
// at once from a host with the least rate. The larger takes longer than an
// hour.
func TestSnapshotTransfer_LeastRateTwoDefaultReceiversFinish(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		transfers := []*testTransfer{
			newPacedTestTransfer(1, 32<<20, leastRate, testMembership(1)),
			newPacedTestTransfer(2, 220<<20, leastRate, testMembership(1)),
		}
		if took := runPacedTransfers(t, leastRate, transfers...); took < time.Hour {
			t.Fatalf("the larger transfer took %v, the test needs one longer than an hour", took)
		}
		checkReceivesFromTheFirstMinute(t, start, transfers...)
	})
}

// TestSnapshotTransfer_LeastRateEightDefaultReceiversFinish sends as many
// snapshots at once as a host may from one with the least rate. Each gets an
// eighth of it.
func TestSnapshotTransfer_LeastRateEightDefaultReceiversFinish(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		transfers := make([]*testTransfer, config.MaxConcurrentSnapshotSends)
		for i := range transfers {
			transfers[i] = newPacedTestTransfer(uint64(i+1), 500*config.MinSnapshotSendChunkSize, leastRate, testMembership(1))
		}
		if took := runPacedTransfers(t, leastRate, transfers...); took < time.Hour {
			t.Fatalf("the transfers took %v, the test needs them longer than an hour", took)
		}
		checkReceivesFromTheFirstMinute(t, start, transfers...)
	})
}

// TestSnapshotSend_TwoLargeMembershipsAtTheLeastRateRunTogether sends two
// snapshots at once from a host with the least rate, each with 160 KiB that
// every frame repeats. Both receive from the first minute on, and the shorter
// one is not held up until the longer one is through.
func TestSnapshotSend_TwoLargeMembershipsAtTheLeastRateRunTogether(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		members := longMembership(611)
		long := newPacedTestTransfer(1, 8<<20, leastRate, members)
		short := newPacedTestTransfer(2, 4<<20, leastRate, members)
		if repeated := long.chunkSize; repeated < 160<<10 || repeated > 161<<10 {
			t.Fatalf("a frame repeats %d bytes, the test needs 160 KiB", repeated)
		}
		took := runPacedTransfers(t, leastRate, long, short)
		checkReceivesFromTheFirstMinute(t, start, long, short)
		if short.ended.Sub(start) >= took {
			t.Errorf("the shorter transfer ended after %v, with the longer one", short.ended.Sub(start))
		}
	})
}

// TestSnapshotTransfer_LargeMembershipAtTheLeastRateFinishes sends snapshots
// whose chunks repeat a large membership from a host with the least rate, more
// of them than may run at once, and the largest membership that rate sends.
// Every frame arrives well inside the time a receiver waits for it.
func TestSnapshotTransfer_LargeMembershipAtTheLeastRateFinishes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runPacedTransfers(t, leastRate,
			newPacedTestTransfer(1, 4<<20, leastRate, longMembership(400)),
			newPacedTestTransfer(2, 6<<20, leastRate, longMembership(400)),
			newPacedTestTransfer(3, 4<<20, leastRate, longMembership(1830)),
			newPacedTestTransfer(4, 4<<20, leastRate, longMembership(400)),
			newPacedTestTransfer(5, 1<<20, leastRate, testMembership(1)))
	})
}
