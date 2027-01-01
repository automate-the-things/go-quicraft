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
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// leastRate is the least send rate the configuration accepts.
const leastRate = config.MinMaxSnapshotReceiveRate

// sendTestTimeout bounds each wait on real work (a loopback write, a goroutine
// that has to run), never on the paced time, which the tests drive.
const sendTestTimeout = 30 * time.Second

// drivenClock is a snapshotSendClock that stands still until the test moves it.
type drivenClock struct {
	mu      sync.Mutex
	now     time.Time
	waiting map[chan time.Time]time.Time
	changed chan struct{} // receives when a wait is added or dropped
}

func newDrivenClock() *drivenClock {
	return &drivenClock{
		now:     time.Unix(1_700_000_000, 0),
		waiting: make(map[chan time.Time]time.Time),
		changed: make(chan struct{}, 1),
	}
}

func (c *drivenClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *drivenClock) After(d time.Duration) (<-chan time.Time, func()) {
	ch := make(chan time.Time, 1)
	c.mu.Lock()
	c.waiting[ch] = c.now.Add(d)
	c.mu.Unlock()
	c.signal()
	return ch, func() {
		c.mu.Lock()
		delete(c.waiting, ch)
		c.mu.Unlock()
		c.signal()
	}
}

func (c *drivenClock) signal() {
	select {
	case c.changed <- struct{}{}:
	default:
	}
}

func (c *drivenClock) waiters() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.waiting)
}

// advanceToNext moves the clock to the earliest end of a wait and ends it.
func (c *drivenClock) advanceToNext(t *testing.T) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	var first chan time.Time
	var at time.Time
	for ch, end := range c.waiting {
		if first == nil || end.Before(at) {
			first, at = ch, end
		}
	}
	if first == nil {
		t.Fatal("no transfer waits on the clock")
	}
	if at.After(c.now) {
		c.now = at
	}
	delete(c.waiting, first)
	first <- c.now
}

// pacedTransfer is one SendSnapshotStreaming the test watches.
type pacedTransfer struct {
	started atomic.Bool  // the stream is open and the first chunk was asked for
	written atomic.Int64 // chunks written
	ended   atomic.Bool  // err and endedAt are set
	err     error
	endedAt time.Time
}

// end records the result of the transfer and wakes settle.
func (p *pacedTransfer) end(clock *drivenClock, err error) {
	p.err, p.endedAt = err, clock.Now()
	p.ended.Store(true)
	clock.signal()
}

// sendPaced starts a transfer of n chunks, each of the size rate gives, for
// (shardID, 2).
func sendPaced(tr *QUICTransport, clock *drivenClock, shardID, n uint64, rate int64) *pacedTransfer {
	p := &pacedTransfer{}
	data := make([]byte, snapshotSendChunkSize(rate))
	go func() {
		p.end(clock, tr.SendSnapshotStreaming(
			SnapshotHeader{ShardID: shardID, ReplicaID: 2, From: 1, Index: 9, Term: 1, ChunkCount: n},
			func(emit func(proto.SnapshotChunk) error) error {
				p.started.Store(true)
				for i := range n {
					if err := emit(proto.SnapshotChunk{
						ShardID: shardID, ReplicaID: 2, From: 1, Index: 9, Term: 1,
						ChunkID: i, ChunkCount: n, ChunkSize: uint64(len(data)), Data: data,
					}); err != nil {
						return err
					}
					p.written.Add(1)
				}
				return nil
			}))
	}()
	return p
}

// settle returns once every transfer that runs waits on the clock, which is
// when nothing more happens until the clock moves. It returns how many
// transfers have not ended.
func settle(t *testing.T, clock *drivenClock, transfers ...*pacedTransfer) int {
	t.Helper()
	limit := time.NewTimer(sendTestTimeout)
	defer limit.Stop()
	for {
		live := 0
		for _, p := range transfers {
			if !p.ended.Load() {
				live++
			}
		}
		if clock.waiters() == min(live, config.MaxConcurrentSnapshotSends) {
			return live
		}
		select {
		case <-clock.changed:
		case <-limit.C:
			t.Fatalf("%d of %d transfers wait on the clock", clock.waiters(), live)
		}
	}
}

// pacedPair starts two hosts, the first sending snapshots at rate by clock, and
// routes replica 2 of shards 1..shards to the second, which takes every
// transfer the tests start.
func pacedPair(t *testing.T, rate int64, clock snapshotSendClock, shards uint64) (*QUICTransport, *testHandler) {
	t.Helper()
	received := newTestHandler()
	t1, t2, cleanup := transportPairWith(t, 7, newTestHandler(), received, func(c *Config) {
		c.MaxSnapshotSendRate = rate
		c.MaxConcurrentSnapshotRecv = 64
	})
	t.Cleanup(cleanup)
	t1.snapshotSend = newSnapshotSendBudget(rate, clock)
	for shard := uint64(1); shard <= shards; shard++ {
		t1.reg.Register(shard, 2, t2.Addr().String())
	}
	return t1, received
}

// awaitSnapshots waits until h was handed n snapshots.
func awaitSnapshots(t *testing.T, h *testHandler, n int64) {
	t.Helper()
	pollUntil(t, sendTestTimeout, time.Millisecond, "not every snapshot was delivered",
		func() bool { return h.snapshotCount.Load() == n })
}

// TestSnapshotSend_RateHoldsOverTwoTransfers runs two transfers of one host at
// the least rate: together they never pass the rate, while both run each has
// half of it, and when the shorter one ends the other has all of it.
func TestSnapshotSend_RateHoldsOverTwoTransfers(t *testing.T) {
	const short, long = 4, 10
	clock := newDrivenClock()
	tr, received := pacedPair(t, leastRate, clock, 2)
	start := clock.Now()

	a := sendPaced(tr, clock, 1, short, leastRate)
	settle(t, clock, a)
	b := sendPaced(tr, clock, 2, long, leastRate)

	chunk := float64(snapshotSendChunkSize(leastRate))
	for settle(t, clock, a, b) > 0 {
		sentA, sentB := a.written.Load(), b.written.Load()
		elapsed := clock.Now().Sub(start)
		if sent := float64(sentA+sentB) * chunk; sent > elapsed.Seconds()*float64(leastRate) {
			t.Fatalf("%.0f bytes sent in %v pass the rate of %d B/s", sent, elapsed, leastRate)
		}
		if !a.ended.Load() && (sentA-sentB > 1 || sentB-sentA > 1) {
			t.Fatalf("the two transfers do not share the rate: %d and %d chunks", sentA, sentB)
		}
		clock.advanceToNext(t)
	}
	if a.err != nil || b.err != nil {
		t.Fatalf("the transfers ended with %v and %v", a.err, b.err)
	}
	awaitSnapshots(t, received, 2)

	// The frame around a chunk is paced too, so a chunk takes a little over a
	// second.
	total := clock.Now().Sub(start)
	if total < (short+long)*time.Second || total > (short+long+1)*time.Second {
		t.Fatalf("%d chunks of one second each took %v", short+long, total)
	}
	if took := a.endedAt.Sub(start); took < (2*short-1)*time.Second || took > (2*short+1)*time.Second {
		t.Fatalf("the shorter transfer ended after %v, want about %d s at half the rate", took, 2*short)
	}
}

// TestSnapshotSend_ShareIsCountedInBytes paces a chunk of eight seconds next to
// one of a single second: the small one is not held up by more than its equal.
func TestSnapshotSend_ShareIsCountedInBytes(t *testing.T) {
	clock := newDrivenClock()
	budget := newSnapshotSendBudget(leastRate, clock)
	start := clock.Now()
	pace := func(size int64) *pacedTransfer {
		p := &pacedTransfer{}
		go func() {
			end, err := budget.begin(nil)
			if err == nil {
				err = budget.wait(size, nil, nil)
				end()
			}
			p.end(clock, err)
		}()
		return p
	}
	large := pace(8 * leastRate)
	settle(t, clock, large)
	small := pace(leastRate)
	for settle(t, clock, large, small) > 0 {
		clock.advanceToNext(t)
	}
	if large.err != nil || small.err != nil {
		t.Fatalf("the waits ended with %v and %v", large.err, small.err)
	}
	if took := small.endedAt.Sub(start); took != 2*time.Second {
		t.Fatalf("the small chunk was released after %v, want 2s", took)
	}
	if took := large.endedAt.Sub(start); took != 9*time.Second {
		t.Fatalf("the large chunk was released after %v, want 9s", took)
	}
}

// TestSnapshotSend_HeartbeatsAreNotDelayed holds a transfer before its first
// chunk, on a clock that stands still, and sends heartbeats, a vote request
// and entries to the same host: they arrive while the snapshot waits.
func TestSnapshotSend_HeartbeatsAreNotDelayed(t *testing.T) {
	clock := newDrivenClock()
	tr, received := pacedPair(t, leastRate, clock, 1)

	held := sendPaced(tr, clock, 1, 2, leastRate)
	settle(t, clock, held)

	kinds := []uint64{proto.Heartbeat, proto.RequestVote, proto.Replicate}
	for _, kind := range kinds {
		msg := proto.Message{Type: kind, ShardID: 1, From: 1, To: 2, Term: 1}
		if kind == proto.Replicate {
			msg.Entries = []proto.Entry{{Index: 1, Term: 1, Cmd: []byte("entry")}}
		}
		tr.Send([]proto.Message{msg})
	}
	pollUntil(t, firstContactBound, time.Millisecond, "a message waited for the snapshot", func() bool {
		got := make(map[uint64]bool)
		for _, batch := range received.getBatches() {
			for i := range batch.Requests {
				got[batch.Requests[i].Type] = true
			}
		}
		for _, kind := range kinds {
			if !got[kind] {
				return false
			}
		}
		return true
	})
	if held.written.Load() != 0 || clock.waiters() != 1 {
		t.Fatalf("the snapshot did not wait: %d chunks written", held.written.Load())
	}
	for settle(t, clock, held) > 0 {
		clock.advanceToNext(t)
	}
	if held.err != nil {
		t.Fatalf("the transfer ended with %v", held.err)
	}
}

// TestSnapshotSend_ZeroIsNoLimit runs more transfers at once than a rate would
// let run. Each holds its stream open until all of them have begun, and the
// clock never moves, so either limit would stop them.
func TestSnapshotSend_ZeroIsNoLimit(t *testing.T) {
	const transfers = config.MaxConcurrentSnapshotSends + 1
	clock := newDrivenClock()
	tr, received := pacedPair(t, 0, clock, uint64(transfers))

	var begun sync.WaitGroup
	begun.Add(transfers)
	results := make(chan error, transfers)
	data := make([]byte, leastRate)
	for shard := uint64(1); shard <= uint64(transfers); shard++ {
		go func() {
			results <- tr.SendSnapshotStreaming(
				SnapshotHeader{ShardID: shard, ReplicaID: 2, From: 1, Index: 9, Term: 1, ChunkCount: 1},
				func(emit func(proto.SnapshotChunk) error) error {
					begun.Done()
					begun.Wait()
					return emit(proto.SnapshotChunk{
						ShardID: shard, ReplicaID: 2, From: 1, Index: 9, Term: 1,
						ChunkCount: 1, ChunkSize: uint64(len(data)), Data: data,
					})
				})
		}()
	}
	limit := time.NewTimer(sendTestTimeout)
	defer limit.Stop()
	for range transfers {
		select {
		case err := <-results:
			if err != nil {
				t.Fatalf("a transfer ended with %v", err)
			}
		case <-limit.C:
			t.Fatal("a transfer waited with no rate set")
		}
	}
	awaitSnapshots(t, received, int64(transfers))
	if got := tr.SnapshotSendChunkSize(); got != config.MaxSnapshotSendChunkSize {
		t.Fatalf("chunk size with no rate = %d, want %d", got, config.MaxSnapshotSendChunkSize)
	}
}

// TestSnapshotSend_NinthTransferWaitsItsTurn starts nine transfers. Eight share
// the rate; the ninth opens no stream until one of them has ended.
func TestSnapshotSend_NinthTransferWaitsItsTurn(t *testing.T) {
	const running uint64 = config.MaxConcurrentSnapshotSends
	clock := newDrivenClock()
	tr, received := pacedPair(t, leastRate, clock, running+1)

	var transfers []*pacedTransfer
	for shard := uint64(1); shard <= running; shard++ {
		// The first has one chunk, so it ends first.
		transfers = append(transfers, sendPaced(tr, clock, shard, min(shard, 2), leastRate))
		settle(t, clock, transfers...)
	}
	ninth := sendPaced(tr, clock, running+1, 1, leastRate)
	pollUntil(t, sendTestTimeout, time.Millisecond, "the ninth transfer was not taken on",
		func() bool { return tr.snapshotTracker.InFlight() == int64(running)+1 })
	transfers = append(transfers, ninth)

	for settle(t, clock, transfers...) > 0 {
		ended := 0
		for _, p := range transfers[:running] {
			if p.ended.Load() {
				ended++
			}
		}
		if ninth.started.Load() != (ended > 0) {
			t.Fatalf("with %d of the first transfers ended, the ninth has started: %t", ended, ninth.started.Load())
		}
		clock.advanceToNext(t)
	}
	for i, p := range transfers {
		if p.err != nil {
			t.Fatalf("transfer %d ended with %v", i+1, p.err)
		}
	}
	awaitSnapshots(t, received, int64(running)+1)
}

// TestSnapshotSend_StopEndsEveryWait stops the transport while eight transfers
// wait for their share and a ninth for its turn, on a clock that stands still.
func TestSnapshotSend_StopEndsEveryWait(t *testing.T) {
	const running uint64 = config.MaxConcurrentSnapshotSends
	clock := newDrivenClock()
	tr, _ := pacedPair(t, leastRate, clock, running+1)

	var transfers []*pacedTransfer
	for shard := uint64(1); shard <= running; shard++ {
		transfers = append(transfers, sendPaced(tr, clock, shard, 2, leastRate))
	}
	settle(t, clock, transfers...)
	transfers = append(transfers, sendPaced(tr, clock, running+1, 2, leastRate))
	pollUntil(t, sendTestTimeout, time.Millisecond, "the ninth transfer was not taken on",
		func() bool { return tr.snapshotTracker.InFlight() == int64(running)+1 })

	stopped := make(chan error, 1)
	go func() { stopped <- tr.Stop() }()
	limit := time.NewTimer(sendTestTimeout)
	defer limit.Stop()
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatalf("Stop: %v", err)
		}
	case <-limit.C:
		t.Fatal("Stop waited for the paced transfers")
	}
	pollUntil(t, sendTestTimeout, time.Millisecond, "a transfer outlived Stop", func() bool {
		for _, p := range transfers {
			if !p.ended.Load() {
				return false
			}
		}
		return true
	})
	for i, p := range transfers {
		if !errors.Is(p.err, ErrStreamClosed) {
			t.Fatalf("transfer %d ended with %v, want ErrStreamClosed", i+1, p.err)
		}
	}
	if n := clock.waiters(); n != 0 {
		t.Fatalf("%d waits are left on the clock", n)
	}
}

// TestSnapshotSend_FailedTransferGivesItsTurnBack fails more transfers than may
// run at once, before the stream opens and after it, and then completes one
// that is given its chunks in memory.
func TestSnapshotSend_FailedTransferGivesItsTurnBack(t *testing.T) {
	clock := newDrivenClock()
	tr, received := pacedPair(t, leastRate, clock, 1)
	errProducer := errors.New("the producer failed")
	for range config.MaxConcurrentSnapshotSends + 1 {
		err := tr.SendSnapshotStreaming(SnapshotHeader{ShardID: 99, ReplicaID: 2, ChunkCount: 1},
			func(func(proto.SnapshotChunk) error) error { return nil })
		if err == nil {
			t.Fatal("a transfer to an unknown replica did not fail")
		}
		err = tr.SendSnapshotStreaming(SnapshotHeader{ShardID: 1, ReplicaID: 2, From: 1, ChunkCount: 1},
			func(func(proto.SnapshotChunk) error) error { return errProducer })
		if !errors.Is(err, errProducer) {
			t.Fatalf("the transfer ended with %v, want the error of its producer", err)
		}
	}

	p := &pacedTransfer{}
	go func() {
		p.end(clock, tr.SendSnapshot([]proto.SnapshotChunk{
			{ShardID: 1, ReplicaID: 2, From: 1, ChunkCount: 2, ChunkSize: 1, Data: []byte("a")},
			{ShardID: 1, ReplicaID: 2, From: 1, ChunkID: 1, ChunkCount: 2, ChunkSize: 1, Data: []byte("b")},
		}))
	}()
	for waits := 0; settle(t, clock, p) > 0; waits++ {
		if waits == 2 {
			t.Fatal("a chunk waited more than once")
		}
		clock.advanceToNext(t)
	}
	if p.err != nil {
		t.Fatalf("SendSnapshot ended with %v", p.err)
	}
	if clock.Now().Equal(time.Unix(1_700_000_000, 0)) {
		t.Fatal("SendSnapshot did not wait for the rate")
	}
	awaitSnapshots(t, received, 1)
}

// TestSnapshotSendBudget_EndedWaitIsNotCharged ends a wait early, as a
// cancelled stream does: the next transfer starts where the ended one did.
func TestSnapshotSendBudget_EndedWaitIsNotCharged(t *testing.T) {
	clock := newDrivenClock()
	budget := newSnapshotSendBudget(leastRate, clock)
	end, err := budget.begin(nil)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer end()
	cancelled := make(chan struct{})
	close(cancelled)
	if err := budget.wait(leastRate, nil, cancelled); err != nil {
		t.Fatalf("a cancelled stream reports its own error, not %v", err)
	}
	start := clock.Now()
	p := &pacedTransfer{}
	go func() { p.end(clock, budget.wait(leastRate, nil, nil)) }()
	for settle(t, clock, p) > 0 {
		clock.advanceToNext(t)
	}
	if took := p.endedAt.Sub(start); took != time.Second {
		t.Fatalf("the next chunk was released after %v, want 1s", took)
	}
}

// TestSnapshotSendChunkSize holds a chunk to what the rate passes in a second,
// within its bounds.
func TestSnapshotSendChunkSize(t *testing.T) {
	for _, tt := range []struct {
		rate int64
		want int
	}{
		{0, 2 << 20},
		{leastRate, 64 << 10},
		{100_000, 100_000},
		{2 << 20, 2 << 20},
		{2<<20 + 1, 2 << 20},
		{1 << 62, 2 << 20},
	} {
		t.Run(fmt.Sprint(tt.rate), func(t *testing.T) {
			if got := snapshotSendChunkSize(tt.rate); got != tt.want {
				t.Fatalf("snapshotSendChunkSize(%d) = %d, want %d", tt.rate, got, tt.want)
			}
		})
	}
}
