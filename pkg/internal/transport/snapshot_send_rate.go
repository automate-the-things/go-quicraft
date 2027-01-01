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
	"sync"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/quic-go/quic-go"
)

// SnapshotSendChunkSize returns how many data bytes each chunk but the last of
// a snapshot this host sends carries: what Config.MaxSnapshotSendRate passes in
// one second, between config.MinSnapshotSendChunkSize and
// config.MaxSnapshotSendChunkSize. With no rate it is the largest.
//
// A sender takes the size once for each transfer, because the header declares
// the number of chunks before the first is sent.
func (t *QUICTransport) SnapshotSendChunkSize() int {
	return snapshotSendChunkSize(t.cfg.MaxSnapshotSendRate)
}

// snapshotSendChunkSize is SnapshotSendChunkSize for the rate bytesPerSec.
func snapshotSendChunkSize(bytesPerSec int64) int {
	if bytesPerSec <= 0 || bytesPerSec >= int64(config.MaxSnapshotSendChunkSize) {
		return config.MaxSnapshotSendChunkSize
	}
	return max(int(bytesPerSec), config.MinSnapshotSendChunkSize)
}

// snapshotSendClock is the time a snapshotSendBudget paces by.
type snapshotSendClock interface {
	Now() time.Time
	// After returns a channel that receives once d has passed, and a func
	// that gives the wait up. The func is called when the wait is over,
	// however it ended.
	After(d time.Duration) (<-chan time.Time, func())
}

// wallClock is the snapshotSendClock of a running host.
type wallClock struct{}

// Now returns the current time.
func (wallClock) Now() time.Time { return time.Now() }

// After returns a channel that gets a value once d is over, and what stops it.
func (wallClock) After(d time.Duration) (<-chan time.Time, func()) {
	timer := time.NewTimer(d)
	return timer.C, func() { timer.Stop() }
}

// snapshotSendBudget holds everything one host sends in snapshots to one rate
// (Config.MaxSnapshotSendRate). A nil budget is no limit.
//
// A transfer first takes a turn (begin): config.MaxConcurrentSnapshotSends run
// at once, and a further one waits before it opens its stream. It then waits
// for its share before each chunk (wait).
//
// The transfers take the rate one after another, a piece of at most two
// quantums each time, so those that run share it evenly, and what one does not
// use goes to the others. Nothing is held while a transfer waits: mu covers
// only the arithmetic.
type snapshotSendBudget struct {
	bytesPerSec int64
	// quantum is the piece of a chunk a transfer takes in one go: the data
	// bytes of one chunk of a snapshot sent at this rate.
	quantum int64
	clock   snapshotSendClock
	// turns holds one element for each transfer that runs.
	turns chan struct{}

	mu      sync.Mutex
	running int
	// paidUntil is when the rate has passed every piece taken so far.
	paidUntil time.Time
}

// newSnapshotSendBudget returns the budget for bytesPerSec by clock, or nil, no
// limit, when bytesPerSec is 0.
func newSnapshotSendBudget(bytesPerSec int64, clock snapshotSendClock) *snapshotSendBudget {
	if bytesPerSec <= 0 {
		return nil
	}
	return &snapshotSendBudget{
		bytesPerSec: bytesPerSec,
		quantum:     int64(snapshotSendChunkSize(bytesPerSec)),
		clock:       clock,
		turns:       make(chan struct{}, config.MaxConcurrentSnapshotSends),
	}
}

// begin waits until the transfer may run and returns the func that gives its
// turn back, which the caller must call once. It returns ErrStreamClosed, and
// no turn is taken, when stopC closes first.
func (b *snapshotSendBudget) begin(stopC <-chan struct{}) (func(), error) {
	if b == nil {
		return func() {}, nil
	}
	select {
	case b.turns <- struct{}{}:
	case <-stopC:
		return nil, ErrStreamClosed
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.running == 0 {
		// Time in which nothing was sent is not made up for.
		if now := b.clock.Now(); b.paidUntil.Before(now) {
			b.paidUntil = now
		}
	}
	b.running++
	return b.end, nil
}

// end gives back the turn begin took.
func (b *snapshotSendBudget) end() {
	b.mu.Lock()
	b.running--
	b.mu.Unlock()
	<-b.turns
}

// wait returns once the rate has passed n bytes for the calling transfer. It
// returns ErrStreamClosed when stopC closes first. When cancelled closes first
// it returns nil at once: the stream is gone, and the write that follows says
// why.
func (b *snapshotSendBudget) wait(n int64, stopC, cancelled <-chan struct{}) error {
	if b == nil {
		return nil
	}
	for n > 0 {
		// The rest is taken whole rather than in a last small piece, which
		// would wait a full round of the other transfers for a few bytes.
		piece := n
		if n >= 2*b.quantum {
			piece = b.quantum
		}
		cost, until, delay := b.take(piece)
		if delay > 0 {
			due, release := b.clock.After(delay)
			select {
			case <-due:
				release()
			case <-stopC:
				release()
				b.putBack(cost, until)
				return ErrStreamClosed
			case <-cancelled:
				release()
				b.putBack(cost, until)
				return nil
			}
		}
		n -= piece
	}
	return nil
}

// take reserves n bytes of the rate behind everything reserved before. It
// returns what they cost, when they are paid for and how long that is from now.
func (b *snapshotSendBudget) take(n int64) (cost time.Duration, until time.Time, delay time.Duration) {
	cost = b.costOf(n)
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.clock.Now()
	// A transfer that wrote or read its file slowly makes up for at most one
	// quantum, so a pause is not followed by a burst.
	if earliest := now.Add(-b.costOf(b.quantum)); b.paidUntil.Before(earliest) {
		b.paidUntil = earliest
	}
	b.paidUntil = b.paidUntil.Add(cost)
	return cost, b.paidUntil, b.paidUntil.Sub(now)
}

// putBack returns a reservation that was not used. One that others already
// wait behind is left: their time is set, and it is at most two quantums.
func (b *snapshotSendBudget) putBack(cost time.Duration, until time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.paidUntil.Equal(until) {
		b.paidUntil = until.Add(-cost)
	}
}

// costOf is how long the rate takes to pass n bytes, rounded up. A chunk frame
// is at most MaxFrameSize, so the product cannot overflow.
func (b *snapshotSendBudget) costOf(n int64) time.Duration {
	cost := n * int64(time.Second) / b.bytesPerSec
	if n*int64(time.Second)%b.bytesPerSec != 0 {
		cost++
	}
	return time.Duration(cost)
}

// beginSnapshotSend waits until a transfer to (shardID, replicaID) may run (see
// snapshotSendBudget.begin). A replica with no address fails at once rather
// than after the wait; the caller resolves the address once it has its turn,
// because it may have changed meanwhile.
func (t *QUICTransport) beginSnapshotSend(shardID, replicaID uint64) (func(), error) {
	if t.snapshotSend != nil {
		if _, err := t.reg.Resolve(shardID, replicaID); err != nil {
			return nil, err
		}
	}
	return t.snapshotSend.begin(t.stopC)
}

// awaitSnapshotShare waits until chunk, with the frame around it, may be
// written to stream (see snapshotSendBudget.wait).
func (t *QUICTransport) awaitSnapshotShare(stream *quic.Stream, chunk *proto.SnapshotChunk) error {
	return t.snapshotSend.wait(int64(chunk.Size()+FrameHeaderSize), t.stopC, stream.Context().Done())
}
