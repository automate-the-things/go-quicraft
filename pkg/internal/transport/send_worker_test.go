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
	"errors"
	"reflect"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/supervise"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// sentRecorder is a transport Metrics that records the type of every message
// counted as sent, in the order counted, and the number of send latency
// observations.
type sentRecorder struct {
	noopTransportMetrics
	mu        sync.Mutex
	types     []uint64
	latencies atomic.Int64
	// onHeartbeat, when set before the first send, runs after each heartbeat
	// is counted, on the goroutine that wrote it.
	onHeartbeat func()
}

func (r *sentRecorder) IncMessagesSent(_, _, msgType uint64) {
	r.mu.Lock()
	r.types = append(r.types, msgType)
	r.mu.Unlock()
	if msgType == proto.Heartbeat && r.onHeartbeat != nil {
		r.onHeartbeat()
	}
}

func (r *sentRecorder) ObserveSendLatency(time.Duration) { r.latencies.Add(1) }

func (r *sentRecorder) sent() []uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.types)
}

// startIdleWorker installs a send queue with no worker for target and returns
// it with a function that starts its worker, and a channel closed when that
// worker returns.
func startIdleWorker(tr *QUICTransport, target string) (*sendQueue, func(), <-chan struct{}) {
	q := &sendQueue{ch: make(chan proto.Message, 8), hbCh: make(chan proto.Message, 64)}
	tr.sendQueuesMu.Lock()
	tr.sendQueues[target] = q
	tr.sendQueuesMu.Unlock()
	done := make(chan struct{})
	start := func() {
		go func() {
			defer close(done)
			tr.drainSendQueue(target, q)
		}()
	}
	return q, start, done
}

// stopOnce returns cleanup made safe to call more than once, and registers it
// to run when t ends.
func stopOnce(t *testing.T, cleanup func()) func() {
	var once sync.Once
	stop := func() { once.Do(cleanup) }
	t.Cleanup(stop)
	return stop
}

// extendWriteDeadlines moves the write deadline of every pooled stream of tr
// to d from now. Called from frameWriteHook, it replaces the deadline the send
// path has just set on the stream it is about to write.
func extendWriteDeadlines(t *testing.T, tr *QUICTransport, d time.Duration) {
	for i := range tr.streamShards {
		sh := &tr.streamShards[i]
		sh.mu.RLock()
		for _, stream := range sh.streams {
			if err := stream.SetWriteDeadline(time.Now().Add(d)); err != nil {
				t.Errorf("SetWriteDeadline: %v", err)
			}
		}
		sh.mu.RUnlock()
	}
}

// TestSendWorker_HeartbeatBetweenDataFrames holds the first of three data
// frames of one batch in its write and queues a heartbeat meanwhile: the
// worker must write the heartbeat before the second data frame, not after the
// whole batch.
func TestSendWorker_HeartbeatBetweenDataFrames(t *testing.T) {
	rec := &sentRecorder{}
	h2 := newTestHandler()
	t1, t2, cleanup := transportPairWith(t, 42, newTestHandler(), h2,
		func(c *Config) { c.Metrics = rec })
	stop := stopOnce(t, cleanup)
	target := t2.Addr().String()
	q, start, done := startIdleWorker(t1, target)

	entered := make(chan struct{})
	unblock := make(chan struct{})
	var calls atomic.Int64
	t1.frameWriteHook = func() {
		if calls.Add(1) == 1 {
			close(entered)
			<-unblock
		}
		// The order of the frames is the subject, not how fast they are
		// written: on a loaded host a 9MB write can outlast the transport's
		// write deadline, which drops the frame.
		extendWriteDeadlines(t, t1, 60*time.Second)
	}
	// 9MB each: no two fit one frame, so the batch is three frames.
	for i := range 3 {
		q.ch <- proto.Message{
			Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 1,
			LogIndex: uint64(i + 1), LogTerm: 1,
			Entries: compressibleEntriesOfSize(t, 9, 1024*1024, uint64(10*i+1)),
		}
	}
	start()
	select {
	case <-entered:
	case <-time.After(30 * time.Second):
		close(unblock)
		t.Fatal("the first data frame's write never started")
	}
	q.hbCh <- proto.Message{Type: proto.Heartbeat, ShardID: 1, From: 1, To: 2, Term: 1}
	close(unblock)

	waitForMessageCount(t, h2, 4, 60*time.Second)
	// The worker counts a message after its write: read the record only once
	// the worker has returned.
	stop()
	waitForChan(t, done, 10*time.Second, "the send worker did not return after Stop")
	want := []uint64{proto.Replicate, proto.Heartbeat, proto.Replicate, proto.Replicate}
	if got := rec.sent(); !slices.Equal(got, want) {
		t.Fatalf("messages sent in order %v, want %v: the heartbeat must follow the data frame being written", got, want)
	}
}

// TestSendHeartbeatBatch_CountsSent checks that a heartbeat written on the
// short path is counted as sent once, with one send latency observation, as
// sendFrame counts a data frame.
func TestSendHeartbeatBatch_CountsSent(t *testing.T) {
	rec := &sentRecorder{}
	h2 := newTestHandler()
	t1, t2, cleanup := transportPairWith(t, 42, newTestHandler(), h2,
		func(c *Config) { c.Metrics = rec })
	defer cleanup()

	t1.sendHeartbeatBatch(t2.Addr().String(), "", []proto.Message{
		{Type: proto.Heartbeat, ShardID: 1, From: 1, To: 2, Term: 1},
	})
	if got := rec.sent(); !slices.Equal(got, []uint64{proto.Heartbeat}) {
		t.Fatalf("a heartbeat written on the short path was counted as %v, want one heartbeat", got)
	}
	if n := rec.latencies.Load(); n != 1 {
		t.Fatalf("a heartbeat write observed %d send latencies, want 1", n)
	}
}

// TestSendWorker_ClearsBatchAfterSend sends a burst of data and one heartbeat
// through a worker and checks that, once the worker returned, neither of its
// batch slices still references a sent message.
func TestSendWorker_ClearsBatchAfterSend(t *testing.T) {
	h2 := newTestHandler()
	t1, t2, cleanup := transportPairWith(t, 42, newTestHandler(), h2)
	stop := stopOnce(t, cleanup)
	target := t2.Addr().String()
	q, start, done := startIdleWorker(t1, target)

	for i := range 5 {
		q.ch <- proto.Message{
			Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 1,
			LogIndex: uint64(i + 1), LogTerm: 1,
			Entries: compressibleEntriesOfSize(t, 2, 1024, uint64(10*i+1)),
		}
	}
	q.hbCh <- proto.Message{Type: proto.Heartbeat, ShardID: 1, From: 1, To: 2, Term: 1}
	start()
	waitForMessageCount(t, h2, 6, 30*time.Second)
	stop()
	waitForChan(t, done, 10*time.Second, "the send worker did not return after Stop")

	for name, s := range map[string][]proto.Message{"data": q.batch, "heartbeat": q.hbBatch} {
		if cap(s) == 0 {
			t.Fatalf("the worker's %s batch was never allocated", name)
		}
		for i, m := range s[:cap(s)] {
			if m.Type != 0 || m.Entries != nil || m.ShardID != 0 {
				t.Fatalf("the worker's %s batch slot %d still holds a sent message (type %d, %d entries)",
					name, i, m.Type, len(m.Entries))
			}
		}
	}
}

// failFirstSendMetrics ends the first send that counts a message as sent in a
// panic or, with goexit set, a runtime.Goexit, on the goroutine sending it.
// Later sends are only counted.
type failFirstSendMetrics struct {
	noopTransportMetrics
	goexit bool
	calls  atomic.Int64
	failed chan struct{} // closed just before the first send is ended
	resent chan struct{} // closed by the second message counted
}

func (m *failFirstSendMetrics) IncMessagesSent(_, _, _ uint64) {
	switch m.calls.Add(1) {
	case 1:
		close(m.failed)
		if m.goexit {
			runtime.Goexit()
		}
		panic("metrics callback panicked")
	case 2:
		close(m.resent)
	}
}

// TestSendWorker_ClearsBatchAfterFailedSend ends the send of a batch in a
// panic or a runtime.Goexit out of a metrics callback, then sends a smaller
// batch through the restarted worker: no slot of the queue's scratch slice may
// still hold a message of the failed batch.
func TestSendWorker_ClearsBatchAfterFailedSend(t *testing.T) {
	const firstBatch = 5
	tests := []struct {
		name    string
		msgType uint64
		goexit  bool
		queue   func(*sendQueue) chan proto.Message
		scratch func(*sendQueue) []proto.Message
	}{
		{"data/panic", proto.Replicate, false, sendWorkerDataChan, sendWorkerDataScratch},
		{"data/goexit", proto.Replicate, true, sendWorkerDataChan, sendWorkerDataScratch},
		{"heartbeat/panic", proto.Heartbeat, false, sendWorkerHeartbeatChan, sendWorkerHeartbeatScratch},
		{"heartbeat/goexit", proto.Heartbeat, true, sendWorkerHeartbeatChan, sendWorkerHeartbeatScratch},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := &failFirstSendMetrics{goexit: tc.goexit, failed: make(chan struct{}), resent: make(chan struct{})}
			t1, t2, cleanup := transportPairWith(t, 42, newTestHandler(), newTestHandler(),
				func(c *Config) { c.Metrics = m })
			stop := stopOnce(t, cleanup)
			target := t2.Addr().String()
			q, _, _ := startIdleWorker(t1, target) // the supervised worker below drains q
			ch := tc.queue(q)
			for i := range firstBatch {
				ch <- proto.Message{
					Type: tc.msgType, ShardID: 1, From: 1, To: 2, Term: 1,
					Entries: compressibleEntriesOfSize(t, 2, 1024, uint64(10*i+1)),
				}
			}

			// The production supervision: only it restarts a worker a
			// runtime.Goexit ended.
			var wg sync.WaitGroup
			supervise.Supervise(&wg, t1.stopC, func() { t1.sendQueueWorker(target, q) }, func() { t1.closeSendQueue(q) })
			waitForChan(t, m.failed, 30*time.Second, "the first batch was never counted as sent")
			ch <- proto.Message{Type: tc.msgType, ShardID: 1, From: 1, To: 2, Term: 1}
			waitForChan(t, m.resent, 30*time.Second, "the restarted worker did not send the second batch")
			stop()
			done := make(chan struct{})
			go func() {
				defer close(done)
				wg.Wait()
			}()
			waitForChan(t, done, 10*time.Second, "the send worker did not return after Stop")

			s := tc.scratch(q)
			if cap(s) < firstBatch {
				t.Fatalf("the scratch slice has %d slots, want at least %d", cap(s), firstBatch)
			}
			for i, msg := range s[:cap(s)] {
				if !reflect.ValueOf(msg).IsZero() {
					t.Errorf("scratch slot %d still holds a message (type %d, %d entries) after its send failed",
						i, msg.Type, len(msg.Entries))
				}
			}
		})
	}
}

func sendWorkerDataChan(q *sendQueue) chan proto.Message { return q.ch }

func sendWorkerDataScratch(q *sendQueue) []proto.Message { return q.batch }

func sendWorkerHeartbeatChan(q *sendQueue) chan proto.Message { return q.hbCh }

func sendWorkerHeartbeatScratch(q *sendQueue) []proto.Message { return q.hbBatch }

// TestSendWorker_AllWaitingHeartbeatsBetweenDataFrames holds the first of
// three data frames of one batch in its write and queues more heartbeats than
// one heartbeat write takes: every one of them must be written before the
// second data frame. Heartbeats queued while those are written must wait until
// after the second data frame.
func TestSendWorker_AllWaitingHeartbeatsBetweenDataFrames(t *testing.T) {
	t.Run("none queued meanwhile", func(t *testing.T) { testHeartbeatsBetweenDataFrames(t, 0) })
	t.Run("one queued per heartbeat written", func(t *testing.T) { testHeartbeatsBetweenDataFrames(t, 40) })
}

// testHeartbeatsBetweenDataFrames queues 40 heartbeats during the first data
// frame's write, and one more after each heartbeat written until it has queued
// late of them. late is at most 40, so that all of them are queued before the
// second data frame.
func testHeartbeatsBetweenDataFrames(t *testing.T, late int) {
	const heartbeats = 40
	rec := &sentRecorder{}
	h2 := newTestHandler()
	t1, t2, cleanup := transportPairWith(t, 42, newTestHandler(), h2,
		func(c *Config) { c.Metrics = rec })
	stop := stopOnce(t, cleanup)
	target := t2.Addr().String()
	q, start, done := startIdleWorker(t1, target)
	heartbeat := proto.Message{Type: proto.Heartbeat, ShardID: 1, From: 1, To: 2, Term: 1}
	queued := 0 // only the send worker touches it
	rec.onHeartbeat = func() {
		if queued < late {
			queued++
			q.hbCh <- heartbeat // never full: at most 40 wait in its 64 slots
		}
	}

	entered := make(chan struct{})
	unblock := make(chan struct{})
	var calls atomic.Int64
	t1.frameWriteHook = func() {
		if calls.Add(1) == 1 {
			close(entered)
			<-unblock
		}
	}
	// 9MB each: no two fit one frame, so the batch is three frames.
	for i := range 3 {
		q.ch <- proto.Message{
			Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 1,
			LogIndex: uint64(i + 1), LogTerm: 1,
			Entries: compressibleEntriesOfSize(t, 9, 1024*1024, uint64(10*i+1)),
		}
	}
	start()
	select {
	case <-entered:
	case <-time.After(30 * time.Second):
		close(unblock)
		t.Fatal("the first data frame's write never started")
	}
	for range heartbeats {
		q.hbCh <- heartbeat
	}
	close(unblock)

	waitForMessageCount(t, h2, 3+heartbeats+late, 60*time.Second)
	stop()
	waitForChan(t, done, 10*time.Second, "the send worker did not return after Stop")
	want := []uint64{proto.Replicate}
	for range heartbeats {
		want = append(want, proto.Heartbeat)
	}
	want = append(want, proto.Replicate)
	for range late {
		want = append(want, proto.Heartbeat)
	}
	want = append(want, proto.Replicate)
	if got := rec.sent(); !slices.Equal(got, want) {
		t.Fatalf("messages sent in order %v, want %v: the heartbeats waiting when a data frame ends follow it, later ones the next frame", got, want)
	}
}

// TestSendSnapshot_EndsTheStreamsReadSide checks that a snapshot send that
// completed ends its stream's read side as well as its write side: a stream
// whose receive direction stays open is never released.
func TestSendSnapshot_EndsTheStreamsReadSide(t *testing.T) {
	const chunkCount = 3
	chunks := make([]proto.SnapshotChunk, chunkCount)
	for i := range chunks {
		chunks[i] = proto.SnapshotChunk{
			BinVer: proto.WireVersion, ShardID: 1, ReplicaID: 2, Index: 200, Term: 10,
			ChunkID: uint64(i), ChunkCount: chunkCount, Data: []byte("chunk-data"),
		}
	}
	tests := []struct {
		name string
		send func(*QUICTransport) error
	}{
		{"SendSnapshot", func(tr *QUICTransport) error { return tr.SendSnapshot(chunks) }},
		{"SendSnapshotStreaming", func(tr *QUICTransport) error {
			meta := SnapshotHeader{ShardID: 1, ReplicaID: 2, Index: 200, Term: 10, ChunkCount: chunkCount}
			return tr.SendSnapshotStreaming(meta, func(emit func(proto.SnapshotChunk) error) error {
				for _, c := range chunks {
					if err := emit(c); err != nil {
						return err
					}
				}
				return nil
			})
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t1, _, _, h2, cleanup := transportPair(t, 42)
			defer cleanup()
			closed := make(chan *quic.Stream, 1)
			t1.snapshotStreamClosedHook = func(s *quic.Stream) { closed <- s }

			if err := tc.send(t1); err != nil {
				t.Fatalf("%s failed: %v", tc.name, err)
			}
			var stream *quic.Stream
			select {
			case stream = <-closed:
			case <-time.After(10 * time.Second):
				t.Fatal("the snapshot stream was never closed")
			}
			h2.waitSnapshot(t, 10*time.Second)
			if snaps := h2.getSnapshots(); len(snaps) == 0 || len(snaps[0]) != chunkCount {
				t.Fatalf("receiver got %v, want one snapshot of %d chunks", snaps, chunkCount)
			}

			if err := stream.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
				t.Fatalf("SetReadDeadline: %v", err)
			}
			_, err := stream.Read(make([]byte, 1))
			var se *quic.StreamError
			if !errors.As(err, &se) || se.Remote || se.ErrorCode != 0 {
				t.Fatalf("Read on the sent snapshot's stream returned %v, want the local read cancellation with code 0: the stream's read side is still open", err)
			}
		})
	}
}
