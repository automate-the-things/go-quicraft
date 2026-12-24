package transport

import (
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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
}

func (r *sentRecorder) IncMessagesSent(_, _, msgType uint64) {
	r.mu.Lock()
	r.types = append(r.types, msgType)
	r.mu.Unlock()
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
	q := &sendQueue{ch: make(chan proto.Message, 8), hbCh: make(chan proto.Message, 8)}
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
	want := []uint64{proto.Replicate, proto.Heartbeat, proto.Replicate, proto.Replicate}
	if got := rec.sent(); !slices.Equal(got, want) {
		t.Fatalf("messages sent in order %v, want %v: the heartbeat must follow the data frame being written", got, want)
	}
	stop()
	waitForChan(t, done, 10*time.Second, "the send worker did not return after Stop")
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
