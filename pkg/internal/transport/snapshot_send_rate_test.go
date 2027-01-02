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
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/registry"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// leastRate is the least send rate the configuration accepts.
const leastRate = config.MinMaxSnapshotReceiveRate

// sendTestTimeout bounds each wait on real work (a loopback write, a goroutine
// that has to run), never on the paced time, which the tests drive.
const sendTestTimeout = 30 * time.Second

// headerFrameBytes is the frame that opens a transfer, as it is on the wire.
const headerFrameBytes = int64(SnapshotHeaderSize + FrameHeaderSize)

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
	started  atomic.Bool  // the stream is open and the first chunk was asked for
	written  atomic.Int64 // chunks written
	bytes    atomic.Int64 // their frames and the header's, as encoded
	produced atomic.Bool  // no chunk follows; the turn is still held
	ended    atomic.Bool  // err and endedAt are set
	err      error
	endedAt  time.Time
}

// end records the result of the transfer and wakes settle.
func (p *pacedTransfer) end(clock *drivenClock, err error) {
	p.err, p.endedAt = err, clock.Now()
	p.ended.Store(true)
	clock.signal()
}

// longMembership is a membership of n members with the longest addresses.
func longMembership(n int) proto.Membership {
	m := proto.Membership{Addresses: make(map[uint64]string)}
	for id := uint64(1); id <= uint64(n); id++ {
		m.Addresses[id] = fmt.Sprintf("%0*d", proto.MaxAddressLength, id)
	}
	return m
}

// sendPaced starts a transfer of n chunks, each of the size tr gives, for
// (shardID, 2).
func sendPaced(tr *QUICTransport, clock *drivenClock, shardID, n uint64) *pacedTransfer {
	return sendPacedOf(tr, clock, shardID, n, proto.Membership{})
}

// sendPacedOf is sendPaced for a snapshot with that membership.
func sendPacedOf(tr *QUICTransport, clock *drivenClock, shardID, n uint64, members proto.Membership) *pacedTransfer {
	p := &pacedTransfer{}
	repeated := proto.SnapshotChunk{
		ShardID: shardID, ReplicaID: 2, From: 1, Index: 9, Term: 1, ChunkCount: n, Membership: members,
	}
	data := make([]byte, tr.SnapshotSendChunkSize(&repeated, 0))
	go func() {
		p.end(clock, tr.SendSnapshotStreamingOf(
			SnapshotHeader{ShardID: shardID, ReplicaID: 2, From: 1, Index: 9, Term: 1, ChunkCount: n}, &repeated, len(data),
			func(emit func(proto.SnapshotChunk) error) error {
				p.bytes.Add(headerFrameBytes)
				p.started.Store(true)
				defer p.produced.Store(true)
				for i := range n {
					chunk := repeated
					chunk.ChunkID, chunk.ChunkSize, chunk.Data = i, uint64(len(data)), data
					if err := emit(chunk); err != nil {
						return err
					}
					p.bytes.Add(int64(chunk.Size() + FrameHeaderSize))
					p.written.Add(1)
				}
				return nil
			}))
	}()
	return p
}

// runPaced runs send to its end, which it returns, while it moves the clock.
func runPaced(t *testing.T, clock *drivenClock, send func() error) error {
	t.Helper()
	p := &pacedTransfer{}
	go func() { p.end(clock, send()) }()
	for settle(t, clock, p) > 0 {
		clock.advanceToNext(t)
	}
	return p.err
}

// turnsWaitedFor returns how many transfers wait for a turn.
func turnsWaitedFor(b *snapshotSendBudget) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.waiting)
}

// settle returns once every transfer that runs waits on the clock, which is
// when nothing more happens until the clock moves. It returns how many
// transfers have not ended.
func settle(t *testing.T, clock *drivenClock, transfers ...*pacedTransfer) int {
	t.Helper()
	return settleOf(t, clock, config.MaxConcurrentSnapshotSends, transfers...)
}

// settleOf is settle when at most atOnce transfers may run.
func settleOf(t *testing.T, clock *drivenClock, atOnce int, transfers ...*pacedTransfer) int {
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
		if clock.waiters() == min(live, atOnce) {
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
// the least rate, each with a membership of 400 long addresses in every chunk.
// Counted in bytes on the streams they never pass the rate together, while both
// run each has half of it, and when the shorter one ends the other has all of
// it.
func TestSnapshotSend_RateHoldsOverTwoTransfers(t *testing.T) {
	const short, long = 4, 10
	clock := newDrivenClock()
	tr, received := pacedPair(t, leastRate, clock, 2)
	members := longMembership(400)
	start := clock.Now()

	a := sendPacedOf(tr, clock, 1, short, members)
	settle(t, clock, a)
	b := sendPacedOf(tr, clock, 2, long, members)

	for settle(t, clock, a, b) > 0 {
		elapsed := clock.Now().Sub(start)
		if sent := float64(a.bytes.Load() + b.bytes.Load()); sent > elapsed.Seconds()*float64(leastRate)+1 {
			t.Fatalf("%.0f bytes sent in %v pass the rate of %d B/s", sent, elapsed, leastRate)
		}
		sentA, sentB := a.written.Load(), b.written.Load()
		if !a.ended.Load() && (sentA-sentB > 1 || sentB-sentA > 1) {
			t.Fatalf("the two transfers do not share the rate: %d and %d chunks", sentA, sentB)
		}
		clock.advanceToNext(t)
	}
	if a.err != nil || b.err != nil {
		t.Fatalf("the transfers ended with %v and %v", a.err, b.err)
	}
	awaitSnapshots(t, received, 2)

	// Each piece of a frame is rounded up to a nanosecond.
	within := func(name string, took time.Duration, bytes, slack int64) {
		want := time.Duration(float64(bytes) / float64(leastRate) * float64(time.Second))
		if off := time.Duration(float64(slack) / float64(leastRate) * float64(time.Second)); took < want-off-time.Microsecond || took > want+off+time.Microsecond {
			t.Errorf("%s took %v, want %v, %v more or less", name, took, want, off)
		}
	}
	within("both transfers", clock.Now().Sub(start), a.bytes.Load()+b.bytes.Load(), 0)
	within("the shorter transfer", a.endedAt.Sub(start), 2*a.bytes.Load(), a.bytes.Load()/short)
}

// TestSnapshotSend_ShareIsCountedInBytes paces a frame of four seconds next to
// one of a single second: the small one is not held up by more than its equal.
func TestSnapshotSend_ShareIsCountedInBytes(t *testing.T) {
	clock := newDrivenClock()
	budget := newSnapshotSendBudget(leastRate, clock)
	start := clock.Now()
	pace := func(frame int64) *pacedTransfer {
		p := &pacedTransfer{}
		go func() {
			end, err := budget.begin(frame, nil)
			if err == nil {
				err = budget.wait(frame, nil, nil)
				end()
			}
			p.end(clock, err)
		}()
		return p
	}
	large := pace(4 * leastRate)
	settle(t, clock, large)
	small := pace(leastRate)
	for settle(t, clock, large, small) > 0 {
		clock.advanceToNext(t)
	}
	if large.err != nil || small.err != nil {
		t.Fatalf("the waits ended with %v and %v", large.err, small.err)
	}
	if took := small.endedAt.Sub(start); took != 2*time.Second {
		t.Fatalf("the small frame was released after %v, want 2s", took)
	}
	if took := large.endedAt.Sub(start); took != 5*time.Second {
		t.Fatalf("the large frame was released after %v, want 5s", took)
	}
}

// TestSnapshotSend_LargeMembershipRunsFewerAtOnce starts three transfers whose
// chunks repeat 850 long addresses, and then one without a membership. Only two
// of the large ones leave each frame its 15 seconds, so the third waits, and
// the small one does not pass it.
func TestSnapshotSend_LargeMembershipRunsFewerAtOnce(t *testing.T) {
	const atOnce = 2
	clock := newDrivenClock()
	tr, received := pacedPair(t, leastRate, clock, 4)
	members := longMembership(850)

	var transfers []*pacedTransfer
	for shard := uint64(1); shard <= 3; shard++ {
		transfers = append(transfers, sendPacedOf(tr, clock, shard, 1+shard, members))
		if shard <= atOnce {
			settle(t, clock, transfers...)
		}
	}
	waits := func(n int) {
		t.Helper()
		pollUntil(t, sendTestTimeout, time.Millisecond, "a transfer does not wait for its turn",
			func() bool { return turnsWaitedFor(tr.snapshotSend) == n })
	}
	waits(1)
	third, small := transfers[2], sendPaced(tr, clock, 4, 1)
	transfers = append(transfers, small)
	waits(2)

	written := make([]int64, len(transfers))
	since := make([]time.Time, len(transfers))
	for settleOf(t, clock, atOnce, transfers...) > 0 {
		running := 0
		for i, p := range transfers {
			if p.started.Load() && !p.produced.Load() {
				running++
			}
			if n := p.written.Load(); n != written[i] || !p.started.Load() || since[i].IsZero() {
				written[i], since[i] = n, clock.Now()
			}
			if on := clock.Now().Sub(since[i]); !p.produced.Load() && on > 15*time.Second {
				t.Fatalf("a frame of transfer %d is on its way for %v, want at most 15s", i+1, on)
			}
		}
		if running > atOnce {
			t.Fatalf("%d transfers run at once, want at most %d", running, atOnce)
		}
		if small.started.Load() && !third.started.Load() {
			t.Fatal("a transfer with small frames passed the one that waited before it")
		}
		clock.advanceToNext(t)
	}
	for i, p := range transfers {
		if p.err != nil {
			t.Fatalf("transfer %d ended with %v", i+1, p.err)
		}
	}
	awaitSnapshots(t, received, int64(len(transfers)))
}

// TestSnapshotSend_RateTooLowForOneFrameIsNamed sends a snapshot whose chunks
// repeat more than 480 KiB at the least rate. Even the whole rate does not get
// one frame of it through in 15 seconds, so it is not sent: the error names the
// rate that would, and the transfer is counted.
func TestSnapshotSend_RateTooLowForOneFrameIsNamed(t *testing.T) {
	metrics := &dropRecorder{}
	tr, err := NewQUICTransport(Config{
		ListenAddress:       "127.0.0.1:0",
		DeploymentID:        7,
		MTLSConfig:          testMTLSConfig(t),
		MaxSnapshotSendRate: leastRate,
		Metrics:             metrics,
	}, newTestHandler(), registry.NewRegistry())
	if err != nil {
		t.Fatalf("NewQUICTransport: %v", err)
	}
	tr.reg.Register(3, 2, "127.0.0.1:1")

	repeated := proto.SnapshotChunk{ShardID: 3, ReplicaID: 2, From: 1, Membership: longMembership(1900)}
	header := SnapshotHeader{ShardID: 3, ReplicaID: 2, From: 1, ChunkCount: 1}
	err = tr.SendSnapshotStreamingOf(header, &repeated, tr.SnapshotSendChunkSize(&repeated, 1), func(func(proto.SnapshotChunk) error) error {
		t.Error("the snapshot was begun")
		return nil
	})
	// Half of the frame is what it repeats.
	frame := 2 * int64(repeated.Size()+FrameHeaderSize)
	want := SnapshotSendRateTooLowError{
		ShardID: 3, ReplicaID: 2, FrameBytes: frame, Rate: leastRate, NeededRate: (frame + 14) / 15,
	}
	var tooLow *SnapshotSendRateTooLowError
	if !errors.As(err, &tooLow) || *tooLow != want || !errors.Is(err, ErrSnapshotSendRateTooLow) {
		t.Fatalf("the transfer ended with %v, want %v", err, &want)
	}
	if !strings.Contains(err.Error(), fmt.Sprintf("at least %d B/s", want.NeededRate)) {
		t.Errorf("%q does not name the rate that is needed", err)
	}
	wantDrop := dropSample{shardID: 3, to: 2, reason: "snapshot_send_rate"}
	if drops := metrics.drops(); len(drops) != 1 || drops[0] != wantDrop {
		t.Errorf("counted %+v, want %+v", drops, wantDrop)
	}

	// 480 KiB is the most a chunk may repeat at the least rate. At the rate
	// the error names, the snapshot goes.
	for _, tt := range []struct {
		rate, repeated int64
		sent           bool
	}{
		{leastRate, 480 << 10, true},
		{leastRate, 480<<10 + 1, false},
		{want.NeededRate, frame / 2, true},
		{want.NeededRate - 1, frame / 2, false},
	} {
		largest := tt.repeated + int64(snapshotSendDataSize(tt.rate, tt.repeated, 0))
		if sent := neededRate(largest) <= tt.rate; sent != tt.sent {
			t.Errorf("at %d B/s a chunk that repeats %d bytes is sent: %t, want %t", tt.rate, tt.repeated, sent, tt.sent)
		}
	}
}

// TestSnapshotSend_RateForMoreChunksThanAdmitted sends snapshots of more than
// 32 GiB at the least rate. Frames of the usual size would be more chunks than a
// receiver admits, so they are longer, and where the rate does not get frames of
// that length through in time the error names the rate that does.
func TestSnapshotSend_RateForMoreChunksThanAdmitted(t *testing.T) {
	clock := newDrivenClock()
	tr, received := pacedPair(t, leastRate, clock, 1)
	repeated := proto.SnapshotChunk{ShardID: 1, ReplicaID: 2, From: 1, Index: 9, Term: 1, ChunkCount: 1, Membership: longMembership(123)}
	usual := tr.SnapshotSendChunkSize(&repeated, 1<<30)
	if most := int64(usual) * defaultMaxSnapshotChunkCount; most < 32<<30 || most > 33<<30 {
		t.Fatalf("chunks of %d bytes hold %d bytes at the most, the test needs 32 GiB", usual, most)
	}

	// The file has no content on the disk, and only its first chunk is read.
	path := filepath.Join(t.TempDir(), "snapshot.dat")
	file, err := os.Create(path)
	if err != nil {
		t.Fatalf("create the snapshot: %v", err)
	}
	t.Cleanup(func() { _ = file.Close() })
	sized := func(size int64) uint64 {
		t.Helper()
		if err := file.Truncate(size); err != nil {
			t.Fatalf("size the snapshot: %v", err)
		}
		return uint64(size)
	}
	chunks := func(size uint64, data int) uint64 { return (size-1)/uint64(data) + 1 }

	for _, size := range []uint64{sized(33 << 30), sized(40<<30 + 1), sized(500 << 30)} {
		data := tr.SnapshotSendChunkSize(&repeated, size)
		if n := chunks(size, data); n > defaultMaxSnapshotChunkCount {
			t.Errorf("%d bytes are sent in %d chunks of %d, a receiver admits %d", size, n, data, defaultMaxSnapshotChunkCount)
		}
		if n := chunks(size, data-1); n <= defaultMaxSnapshotChunkCount {
			t.Errorf("%d bytes are sent in chunks of %d, one byte less would do", size, data)
		}
	}

	size := sized(40 << 30)
	chunk := repeated
	chunk.Data = make([]byte, tr.SnapshotSendChunkSize(&repeated, size))
	chunk.ChunkSize = uint64(len(chunk.Data))
	if _, err := file.ReadAt(chunk.Data, 0); err != nil {
		t.Fatalf("read the first chunk: %v", err)
	}
	p := &pacedTransfer{}
	header := SnapshotHeader{ShardID: 1, ReplicaID: 2, From: 1, Index: 9, Term: 1, ChunkCount: 1}
	go func() {
		p.end(clock, tr.SendSnapshotStreamingOf(header, &repeated, len(chunk.Data),
			func(emit func(proto.SnapshotChunk) error) error { return emit(chunk) }))
	}()
	for settle(t, clock, p) > 0 {
		clock.advanceToNext(t)
	}
	if p.err != nil {
		t.Fatalf("a frame of a snapshot of 40 GiB was not sent: %v", p.err)
	}
	awaitSnapshots(t, received, 1)

	size = sized(1 << 40)
	frame := snapshotRepeatedBytes(&repeated) + 1<<20
	err = tr.SendSnapshotStreamingOf(header, &repeated, tr.SnapshotSendChunkSize(&repeated, size),
		func(func(proto.SnapshotChunk) error) error { return errors.New("the snapshot was begun") })
	var tooLow *SnapshotSendRateTooLowError
	if !errors.As(err, &tooLow) || tooLow.FrameBytes != frame || tooLow.NeededRate != neededRate(frame) {
		t.Fatalf("a snapshot of 1 TiB ended with %v, want the rate a frame of %d bytes needs", err, frame)
	}
}

// TestSnapshotSend_LargestMembershipFitsTheFormat sends full chunks that each
// repeat the longest membership there is, at a rate that holds nothing up. The
// data gives way to it, so the frames fit the format and the receiver gets them.
func TestSnapshotSend_LargestMembershipFitsTheFormat(t *testing.T) {
	tr, received := pacedPair(t, 1<<40, wallClock{}, 1)
	p := sendPacedOf(tr, newDrivenClock(), 1, 2, largestMembership())
	pollUntil(t, sendTestTimeout, time.Millisecond, "the transfer did not end", p.ended.Load)
	if p.err != nil {
		t.Fatalf("the transfer ended with %v", p.err)
	}
	if frame := (p.bytes.Load() - headerFrameBytes) / 2; frame != int64(MaxFrameSize)+FrameHeaderSize {
		t.Errorf("the frames have %d bytes, want the %d the format lets one have", frame, MaxFrameSize+FrameHeaderSize)
	}
	awaitSnapshots(t, received, 1)
}

// TestSnapshotSend_MoreThanTheFormatHoldsIsNotBegun sends snapshots no receiver
// takes, however often they are sent: one whose chunks repeat more than a frame
// holds, and one of more chunks than a receiver admits. Neither opens a stream,
// with a rate and without one.
func TestSnapshotSend_MoreThanTheFormatHoldsIsNotBegun(t *testing.T) {
	oversize := proto.Membership{Addresses: map[uint64]string{1: strings.Repeat("a", int(MaxFrameSize))}}
	for _, rate := range []int64{0, 1 << 40} {
		tr, received := pacedPair(t, rate, wallClock{}, 1)
		for _, tt := range []struct {
			name     string
			repeated proto.SnapshotChunk
			want     error
		}{
			{"frame", proto.SnapshotChunk{ShardID: 1, ReplicaID: 2, From: 1, ChunkCount: 1, Membership: oversize}, ErrPayloadTooLarge},
			{"chunks", proto.SnapshotChunk{ShardID: 1, ReplicaID: 2, From: 1, ChunkCount: defaultMaxSnapshotChunkCount + 1}, ErrSnapshotChunkCount},
		} {
			header := SnapshotHeader{ShardID: 1, ReplicaID: 2, From: 1, ChunkCount: tt.repeated.ChunkCount}
			for path, send := range map[string]func() error{
				"SendSnapshot": func() error { return tr.SendSnapshot([]proto.SnapshotChunk{tt.repeated}) },
				"SendSnapshotStreamingOf": func() error {
					return tr.SendSnapshotStreamingOf(header, &tt.repeated, tr.SnapshotSendChunkSize(&tt.repeated, 0),
						func(func(proto.SnapshotChunk) error) error { return errors.New("the snapshot was begun") })
				},
			} {
				if err := send(); !errors.Is(err, tt.want) {
					t.Errorf("%s, %s at %d B/s ended with %v, want %v", path, tt.name, rate, err, tt.want)
				}
			}
		}
		if n := received.snapshotCount.Load(); n != 0 {
			t.Errorf("%d snapshots arrived", n)
		}
	}
}

// TestSnapshotSend_FrameThatFitsTheWaitIsSent sends a snapshot in frames of
// 600 KiB at the least rate. None takes longer than 15 seconds while the
// transfer runs alone, so it is sent, and the next one waits until it is over.
func TestSnapshotSend_FrameThatFitsTheWaitIsSent(t *testing.T) {
	clock := newDrivenClock()
	tr, received := pacedPair(t, leastRate, clock, 2)
	large := sendPacedOf(tr, clock, 1, 3, longMembership(1146))
	settleOf(t, clock, 1, large)
	small := sendPaced(tr, clock, 2, 1)
	pollUntil(t, sendTestTimeout, time.Millisecond, "the second transfer does not wait for its turn",
		func() bool { return turnsWaitedFor(tr.snapshotSend) == 1 })

	written, since := int64(0), clock.Now()
	for settleOf(t, clock, 1, large, small) > 0 {
		if n := large.written.Load(); n != written {
			written, since = n, clock.Now()
		}
		if on := clock.Now().Sub(since); !large.produced.Load() && on > 15*time.Second {
			t.Fatalf("a frame is on its way for %v, want at most 15s", on)
		}
		if small.started.Load() && !large.produced.Load() {
			t.Fatal("a second transfer runs beside frames that need the whole rate")
		}
		clock.advanceToNext(t)
	}
	if large.err != nil || small.err != nil {
		t.Fatalf("the transfers ended with %v and %v", large.err, small.err)
	}
	if frame := large.bytes.Load() / 3; frame < 600<<10 || frame > 601<<10 {
		t.Fatalf("the frames have %d bytes, the test needs 600 KiB", frame)
	}
	awaitSnapshots(t, received, 2)
}

// TestSnapshotSend_FrameLargerThanDeclaredIsRefused emits a chunk that repeats
// more than the transfer said when it took its turn.
func TestSnapshotSend_FrameLargerThanDeclaredIsRefused(t *testing.T) {
	clock := newDrivenClock()
	tr, _ := pacedPair(t, leastRate, clock, 1)
	err := runPaced(t, clock, func() error {
		return tr.SendSnapshotStreaming(SnapshotHeader{ShardID: 1, ReplicaID: 2, From: 1, ChunkCount: 1},
			func(emit func(proto.SnapshotChunk) error) error {
				return emit(proto.SnapshotChunk{ShardID: 1, ReplicaID: 2, From: 1, ChunkCount: 1, Membership: longMembership(400)})
			})
	})
	if !errors.Is(err, errSnapshotFrameTooLarge) {
		t.Fatalf("the transfer ended with %v, want errSnapshotFrameTooLarge", err)
	}
}

// TestSnapshotSend_HeartbeatsAreNotDelayed holds a transfer before its first
// chunk, on a clock that stands still, and sends heartbeats, a vote request
// and entries to the same host: they arrive while the snapshot waits.
func TestSnapshotSend_HeartbeatsAreNotDelayed(t *testing.T) {
	clock := newDrivenClock()
	tr, received := pacedPair(t, leastRate, clock, 1)

	held := sendPaced(tr, clock, 1, 2)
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
	if got := tr.SnapshotSendChunkSize(&proto.SnapshotChunk{}, 1<<40); got != config.MaxSnapshotSendChunkSize {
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
		transfers = append(transfers, sendPaced(tr, clock, shard, min(shard, 2)))
		settle(t, clock, transfers...)
	}
	ninth := sendPaced(tr, clock, running+1, 1)
	pollUntil(t, sendTestTimeout, time.Millisecond, "the ninth transfer was not taken on",
		func() bool { return tr.snapshotTracker.InFlight() == int64(running)+1 })
	transfers = append(transfers, ninth)

	for settle(t, clock, transfers...) > 0 {
		ended := 0
		for _, p := range transfers[:running] {
			if p.produced.Load() {
				ended++
			}
		}
		// With its turn it waits for the share of its header first.
		if waits := turnsWaitedFor(tr.snapshotSend) > 0; waits != (ended == 0) || waits && ninth.started.Load() {
			t.Fatalf("with %d of the first transfers ended, the ninth waits for its turn: %t, has started: %t",
				ended, waits, ninth.started.Load())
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
		transfers = append(transfers, sendPaced(tr, clock, shard, 2))
	}
	settle(t, clock, transfers...)
	transfers = append(transfers, sendPaced(tr, clock, running+1, 2))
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
		err = runPaced(t, clock, func() error {
			return tr.SendSnapshotStreaming(SnapshotHeader{ShardID: 1, ReplicaID: 2, From: 1, ChunkCount: 1},
				func(func(proto.SnapshotChunk) error) error { return errProducer })
		})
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
		if waits == 3 {
			t.Fatal("the header or a chunk waited more than once")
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

// TestSnapshotSend_HeaderCountsInTheBudget sends short snapshots one after
// another on both paths, and transfers whose producer fails before its first
// chunk. The rate passes the whole header frame of each, as it does the chunks.
func TestSnapshotSend_HeaderCountsInTheBudget(t *testing.T) {
	const rounds = 16
	errProducer := errors.New("the producer failed")
	chunk := proto.SnapshotChunk{ShardID: 1, ReplicaID: 2, From: 1, ChunkCount: 1, ChunkSize: 1, Data: []byte("a")}
	repeated := chunk
	repeated.Data = nil
	meta := SnapshotHeader{ShardID: 1, ReplicaID: 2, From: 1, ChunkCount: 1}
	for name, tt := range map[string]struct {
		send  func(*QUICTransport) error
		bytes int64
		want  error
	}{
		"SendSnapshot": {
			func(tr *QUICTransport) error { return tr.SendSnapshot([]proto.SnapshotChunk{chunk}) },
			headerFrameBytes + snapshotFrameBytes(&chunk), nil,
		},
		"SendSnapshotStreamingOf": {
			func(tr *QUICTransport) error {
				return tr.SendSnapshotStreamingOf(meta, &repeated, len(chunk.Data),
					func(emit func(proto.SnapshotChunk) error) error { return emit(chunk) })
			},
			headerFrameBytes + snapshotFrameBytes(&chunk), nil,
		},
		"failed after its header": {
			func(tr *QUICTransport) error {
				return tr.SendSnapshotStreamingOf(meta, &repeated, len(chunk.Data),
					func(func(proto.SnapshotChunk) error) error { return errProducer })
			},
			headerFrameBytes, errProducer,
		},
	} {
		t.Run(name, func(t *testing.T) {
			clock := newDrivenClock()
			tr, _ := pacedPair(t, leastRate, clock, 1)
			start := clock.Now()
			for range rounds {
				if err := runPaced(t, clock, func() error { return tt.send(tr) }); !errors.Is(err, tt.want) {
					t.Fatalf("the transfer ended with %v, want %v", err, tt.want)
				}
			}
			// Each piece is rounded up to a nanosecond.
			want := time.Duration(rounds * tt.bytes * int64(time.Second) / leastRate)
			if took := clock.Now().Sub(start); took < want || took > want+time.Microsecond {
				t.Errorf("%d transfers of %d bytes took %v, want %v", rounds, tt.bytes, took, want)
			}
		})
	}
}

// TestSnapshotSendBudget_EndedWaitIsNotCharged ends a wait early, as a
// cancelled stream does: the next transfer starts where the ended one did.
func TestSnapshotSendBudget_EndedWaitIsNotCharged(t *testing.T) {
	clock := newDrivenClock()
	budget := newSnapshotSendBudget(leastRate, clock)
	end, err := budget.begin(leastRate, nil)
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

// TestSnapshotSendDataSize holds a frame, with all it repeats, to what the rate
// passes in a second, within its bounds, at least half of it to data, and the
// whole of it to what the format lets a frame hold.
func TestSnapshotSendDataSize(t *testing.T) {
	for _, tt := range []struct {
		rate, repeated int64
		want           int
	}{
		{0, 200, 2 << 20},
		{0, 1 << 20, 2 << 20},
		{leastRate, 200, 64<<10 - 200},
		{leastRate, 32 << 10, 32 << 10},
		{leastRate, 100_000, 100_000},
		{100_003, 200, 100_000 - 200},
		{2 << 20, 200, 2<<20 - 200},
		{1 << 62, 200, 2<<20 - 200},
		{leastRate, 3 << 20, 3 << 20},
		{1 << 62, 3 << 20, 3 << 20},
		// The frame is as long as the format lets one be.
		{1 << 62, 8 << 20, 8 << 20},
		{1 << 62, 9 << 20, 7<<20 + FrameHeaderSize},
		{leastRate, 9 << 20, 7<<20 + FrameHeaderSize},
		{0, 9 << 20, 2 << 20},
		{0, 15 << 20, 1<<20 + FrameHeaderSize},
		// Nothing fits beside it, and the transfer is refused.
		{1 << 62, 17 << 20, 1},
		{0, 17 << 20, 1},
	} {
		if got := snapshotSendDataSize(tt.rate, tt.repeated, 0); got != tt.want {
			t.Errorf("snapshotSendDataSize(%d, %d) = %d, want %d", tt.rate, tt.repeated, got, tt.want)
		}
	}
}

// TestSnapshotSendBudget_FrameIsThroughInTime holds the number of
// transfers that run to the time each of their frames may take.
func TestSnapshotSendBudget_FrameIsThroughInTime(t *testing.T) {
	for _, rate := range []int64{leastRate, 100_003, 1 << 20, 3 << 20, 1 << 62} {
		b := newSnapshotSendBudget(rate, newDrivenClock())
		for repeated := int64(200); repeated <= 4<<20; repeated = repeated*5/4 + 1 {
			frame := repeated + int64(snapshotSendDataSize(rate, repeated, 0))
			n := b.atOnce(frame)
			if n < 1 || n > config.MaxConcurrentSnapshotSends {
				t.Fatalf("%d transfers at once at %d B/s with frames of %d bytes", n, rate, frame)
			}
			pieces := (frame + b.quantum - 1) / b.quantum
			through := func(n int) float64 { return float64(pieces*b.quantum) * float64(n) / float64(rate) }
			if n > 1 && through(n) > 15 {
				t.Errorf("%d transfers at once at %d B/s get a frame of %d bytes through in %.1f s", n, rate, frame, through(n))
			}
			if n < config.MaxConcurrentSnapshotSends && through(n+1) <= 15 {
				t.Errorf("%d transfers at once at %d B/s with frames of %d bytes, one more would fit", n, rate, frame)
			}
		}
	}
	atLeast := newSnapshotSendBudget(leastRate, newDrivenClock())
	for _, tt := range []struct {
		frame int64
		want  int
	}{{64 << 10, 8}, {320 << 10, 3}, {480 << 10, 2}, {480<<10 + 1, 1}, {960 << 10, 1}} {
		if got := atLeast.atOnce(tt.frame); got != tt.want {
			t.Errorf("%d transfers at once at the least rate with frames of %d bytes, want %d", got, tt.frame, tt.want)
		}
	}
}
