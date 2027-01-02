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
	"slices"
	"sync"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/quic-go/quic-go"
)

// snapshotFrameSeconds is the longest, in seconds, that one frame of a paced
// snapshot may be on its way: 15, half of what the receiver waits for it. A
// frame of the usual size takes one second when its transfer runs alone, so
// config.MaxConcurrentSnapshotSends of them together stay below it.
const snapshotFrameSeconds = int64(config.SnapshotChunkReadTimeout / (2 * time.Second))

// snapshotQuantumsPerFrame is how many pieces a frame of the usual size is
// taken in (see snapshotSendBudget).
const snapshotQuantumsPerFrame = 4

const (
	// maxSnapshotFrameBytes is the longest a frame is on the wire.
	maxSnapshotFrameBytes = int64(MaxFrameSize) + FrameHeaderSize
	// snapshotHeaderFrameBytes is the frame that opens a transfer.
	snapshotHeaderFrameBytes = int64(SnapshotHeaderSize + FrameHeaderSize)
)

// SnapshotSendChunkSize returns how many data bytes each chunk but the last of
// a snapshot this host sends carries. repeated is a chunk of that snapshot
// without data: what every chunk repeats, above all the path and the
// membership.
//
// With Config.MaxSnapshotSendRate set, the frame that holds the chunk, with all
// it repeats, is what the rate passes in one second, between
// config.MinSnapshotSendChunkSize and config.MaxSnapshotSendChunkSize, and
// never less than twice what it repeats, so half of it at the least is data.
// It is longer where a snapshot of size bytes would otherwise need more chunks
// than a receiver admits, which is above 32 GiB. With no rate the data alone is
// config.MaxSnapshotSendChunkSize.
//
// Next to several MiB that every chunk repeats, the data is less than that, so
// that the whole frame fits what the format lets a frame hold.
//
// A sender takes the size once for each transfer, because the header declares
// the number of chunks before the first is sent.
func (t *QUICTransport) SnapshotSendChunkSize(repeated *proto.SnapshotChunk, size uint64) int {
	return snapshotSendDataSize(t.cfg.MaxSnapshotSendRate, snapshotRepeatedBytes(repeated), size)
}

// snapshotFrameBytes is the length on the wire of the frame that holds chunk.
func snapshotFrameBytes(chunk *proto.SnapshotChunk) int64 {
	return int64(chunk.Size()) + FrameHeaderSize
}

// largestSnapshotFrame is the length on the wire of the largest frame of chunks.
func largestSnapshotFrame(chunks []proto.SnapshotChunk) int64 {
	var largest int64
	for i := range chunks {
		largest = max(largest, snapshotFrameBytes(&chunks[i]))
	}
	return largest
}

// snapshotRepeatedBytes is how much of the frame that holds chunk is not data.
func snapshotRepeatedBytes(chunk *proto.SnapshotChunk) int64 {
	return snapshotFrameBytes(chunk) - int64(len(chunk.Data))
}

// snapshotSendFrameBase is the length of a frame whose repeated part is small:
// one second of the rate, within its bounds, and a whole number of quantums.
func snapshotSendFrameBase(bytesPerSec int64) int64 {
	base := min(max(bytesPerSec, config.MinSnapshotSendChunkSize), config.MaxSnapshotSendChunkSize)
	return base - base%snapshotQuantumsPerFrame
}

// snapshotSendDataSize is SnapshotSendChunkSize for the rate bytesPerSec and a
// snapshot of size bytes whose frames repeat that many bytes. No chunk carries
// more data than maxSnapshotChunkDataLen, the most a receiver takes, or than
// leaves its frame within maxSnapshotFrameBytes. Where that is none at all, or
// makes too many chunks, beginSnapshotSend refuses the transfer.
func snapshotSendDataSize(bytesPerSec, repeated int64, size uint64) int {
	most := max(min(int64(maxSnapshotChunkDataLen), maxSnapshotFrameBytes-repeated), 1)
	if bytesPerSec <= 0 {
		return int(min(config.MaxSnapshotSendChunkSize, most))
	}
	frame := max(snapshotSendFrameBase(bytesPerSec), 2*repeated)
	// Rounded up without a sum that could overflow.
	fewEnough := size / defaultMaxSnapshotChunkCount
	if size%defaultMaxSnapshotChunkCount != 0 {
		fewEnough++
	}
	return int(min(max(uint64(frame-repeated), fewEnough), uint64(most)))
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
// (Config.MaxSnapshotSendRate): every frame of a transfer whole, the one that
// opens it included. A nil budget is no limit.
//
// A transfer first takes a turn (begin): as many run at once as leave each
// frame its snapshotFrameSeconds, and a further one waits before it opens its
// stream. It then waits for its share before each frame (wait).
//
// The transfers take the rate one after another, a piece of at most one quantum
// each time, so those that run share it evenly, and what one does not use goes
// to the others. Nothing is held while a transfer waits: mu covers only the
// arithmetic.
type snapshotSendBudget struct {
	bytesPerSec int64
	// quantum is the most a transfer takes of the rate in one go.
	quantum int64
	clock   snapshotSendClock

	mu sync.Mutex
	// running holds the largest frame of each transfer that runs, waiting the
	// transfers without a turn in the order they came.
	running []int64
	waiting []*snapshotSendWaiter
	// paidUntil is when the rate has passed every piece taken so far.
	paidUntil time.Time
}

// snapshotSendWaiter is a transfer that waits for its turn.
type snapshotSendWaiter struct {
	frame int64         // its largest frame
	ready chan struct{} // closed when it has its turn
}

// newSnapshotSendBudget returns the budget for bytesPerSec by clock, or nil, no
// limit, when bytesPerSec is 0.
func newSnapshotSendBudget(bytesPerSec int64, clock snapshotSendClock) *snapshotSendBudget {
	if bytesPerSec <= 0 {
		return nil
	}
	return &snapshotSendBudget{
		bytesPerSec: bytesPerSec,
		quantum:     snapshotSendFrameBase(bytesPerSec) / snapshotQuantumsPerFrame,
		clock:       clock,
	}
}

// neededRate is the least rate that passes a frame of that many bytes in
// snapshotFrameSeconds.
func neededRate(frame int64) int64 {
	return (frame + snapshotFrameSeconds - 1) / snapshotFrameSeconds
}

// atOnce is how many transfers may run while the largest frame of any of them
// has that many bytes. Each of n transfers gets a quantum in every n, so a
// frame is through after n times the quantums it takes.
func (b *snapshotSendBudget) atOnce(frame int64) int {
	whole := (frame + b.quantum - 1) / b.quantum * b.quantum
	if whole <= b.bytesPerSec {
		return config.MaxConcurrentSnapshotSends
	}
	// The rate is below the length of a frame here, so the product fits.
	return int(min(max(snapshotFrameSeconds*b.bytesPerSec/whole, 1), config.MaxConcurrentSnapshotSends))
}

// begin waits until a transfer whose largest frame has that many bytes may run,
// and returns the func that gives its turn back, which the caller must call
// once. It returns ErrStreamClosed, and no turn is taken, when stopC closes
// first.
func (b *snapshotSendBudget) begin(frame int64, stopC <-chan struct{}) (func(), error) {
	if b == nil {
		return func() {}, nil
	}
	w := &snapshotSendWaiter{frame: frame, ready: make(chan struct{})}
	b.mu.Lock()
	b.waiting = append(b.waiting, w)
	b.admit()
	b.mu.Unlock()
	select {
	case <-w.ready:
		return func() { b.end(frame) }, nil
	case <-stopC:
		b.mu.Lock()
		defer b.mu.Unlock()
		if i := slices.Index(b.waiting, w); i >= 0 {
			b.waiting = slices.Delete(b.waiting, i, i+1)
		} else {
			b.leave(frame)
		}
		b.admit()
		return nil, ErrStreamClosed
	}
}

// admit gives a turn to the transfers that may run now, in the order they came.
// The caller holds mu.
//
// Every transfer that waits gets its turn in the end. Only the first in line is
// looked at, so none that came later, however small its frames, passes it. It
// waits only for transfers that run, each of them ends, and with none left
// running it is taken whatever the size of its frames.
func (b *snapshotSendBudget) admit() {
	for len(b.waiting) > 0 {
		w := b.waiting[0]
		if len(b.running) == 0 {
			// Time in which nothing was sent is not made up for.
			if now := b.clock.Now(); b.paidUntil.Before(now) {
				b.paidUntil = now
			}
		} else if len(b.running) >= b.atOnce(max(w.frame, slices.Max(b.running))) {
			return
		}
		b.running = append(b.running, w.frame)
		b.waiting = slices.Delete(b.waiting, 0, 1)
		close(w.ready)
	}
}

// leave takes a transfer with that largest frame off those that run. The caller
// holds mu.
func (b *snapshotSendBudget) leave(frame int64) {
	if i := slices.Index(b.running, frame); i >= 0 {
		b.running = slices.Delete(b.running, i, i+1)
	}
}

// end gives back the turn of a transfer with that largest frame.
func (b *snapshotSendBudget) end(frame int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.leave(frame)
	b.admit()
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
		piece := min(n, b.quantum)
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
// wait behind is left: their time is set, and it is at most one quantum.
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

// beginSnapshotSend waits until a transfer to (shardID, replicaID) whose
// largest frame has that many bytes may run (see snapshotSendBudget.begin). A
// replica with no address fails at once rather than after the wait; the caller
// resolves the address once it has its turn, because it may have changed
// meanwhile. A frame the rate cannot pass in snapshotFrameSeconds even with no
// other transfer fails at once with a SnapshotSendRateTooLowError and is
// counted: the receiver would give such a transfer up, every time it is tried.
//
// With and without a rate, a transfer that no receiver takes however often it is
// tried fails first: one with a frame longer than the format has, or of more
// chunks than a receiver admits.
func (t *QUICTransport) beginSnapshotSend(shardID, replicaID, chunks uint64, frame int64) (func(), error) {
	if frame > maxSnapshotFrameBytes {
		return nil, &snapshotFrameLimitError{shardID: shardID, replicaID: replicaID, frameBytes: frame}
	}
	if chunks > defaultMaxSnapshotChunkCount {
		return nil, &SnapshotChunkCountError{Declared: chunks, Max: defaultMaxSnapshotChunkCount}
	}
	if t.snapshotSend == nil {
		return func() {}, nil
	}
	if _, err := t.reg.Resolve(shardID, replicaID); err != nil {
		return nil, err
	}
	if needed := neededRate(frame); needed > t.snapshotSend.bytesPerSec {
		if t.metrics != nil {
			t.metrics.IncMessagesDropped(shardID, replicaID, dropReasonSnapshotSendRate)
		}
		return nil, &SnapshotSendRateTooLowError{
			ShardID:    shardID,
			ReplicaID:  replicaID,
			FrameBytes: frame,
			Rate:       t.snapshotSend.bytesPerSec,
			NeededRate: needed,
		}
	}
	return t.snapshotSend.begin(frame, t.stopC)
}

// snapshotFrameLimitError reports a snapshot that was not sent because what each
// of its chunks repeats leaves no room for data in a frame.
type snapshotFrameLimitError struct {
	shardID    uint64
	replicaID  uint64
	frameBytes int64
}

// Error returns a human-readable description with the limit.
func (e *snapshotFrameLimitError) Error() string {
	return fmt.Sprintf(
		"transport: snapshot of shard %d for replica %d not sent: its frames of %d bytes pass the limit of %d",
		e.shardID, e.replicaID, e.frameBytes, maxSnapshotFrameBytes)
}

// Is reports whether target matches the sentinel ErrPayloadTooLarge.
func (e *snapshotFrameLimitError) Is(target error) bool {
	return target == ErrPayloadTooLarge
}

// errSnapshotFrameTooLarge ends a transfer that emits a frame larger than the
// one it took its turn for: how many transfers run at once rests on that size.
var errSnapshotFrameTooLarge = errors.New("transport: snapshot chunk frame is larger than its transfer declared")

// awaitSnapshotHeaderShare waits until the frame that opens a transfer may be
// written to stream (see snapshotSendBudget.wait). It counts like any other, so
// transfers that are short, or fail right after it, do not pass the rate.
func (t *QUICTransport) awaitSnapshotHeaderShare(stream *quic.Stream) error {
	return t.snapshotSend.wait(snapshotHeaderFrameBytes, t.stopC, stream.Context().Done())
}

// awaitSnapshotShare waits until chunk, with the frame around it, may be
// written to stream (see snapshotSendBudget.wait). largest is the size the
// transfer took its turn for.
func (t *QUICTransport) awaitSnapshotShare(stream *quic.Stream, chunk *proto.SnapshotChunk, largest int64) error {
	if t.snapshotSend == nil {
		return nil
	}
	frame := snapshotFrameBytes(chunk)
	if frame > largest {
		return errSnapshotFrameTooLarge
	}
	return t.snapshotSend.wait(frame, t.stopC, stream.Context().Done())
}
