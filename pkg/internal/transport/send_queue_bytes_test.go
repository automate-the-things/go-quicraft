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
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// sendQueueBytesTarget is an address nothing listens on: a worker that
// drains a queue for it drops what it takes, which is a way out of the
// queue like any other.
const sendQueueBytesTarget = "127.0.0.1:1"

// bytesMsg is a replicate message carrying one entry of payload bytes.
func bytesMsg(term uint64, payload int) proto.Message {
	return proto.Message{
		Type:    proto.Replicate,
		ShardID: 7,
		From:    1,
		To:      2,
		Term:    term,
		Entries: []proto.Entry{{Term: term, Index: term, Cmd: make([]byte, payload)}},
	}
}

// installIdleQueue registers a send queue for target with no worker, so
// what enters it stays there until the test takes it out.
func installIdleQueue(t *testing.T, tr *QUICTransport, target string) *sendQueue {
	t.Helper()
	sq := &sendQueue{
		ch:   make(chan proto.Message, defaultSendQueueLen),
		hbCh: make(chan proto.Message, 64),
	}
	tr.sendQueuesMu.Lock()
	tr.sendQueues[target] = sq
	tr.sendQueuesMu.Unlock()
	return sq
}

// withSendQueueBytes sets the per-queue byte limit.
func withSendQueueBytes(limit uint64) func(*Config) {
	return func(c *Config) { c.MaxSendQueueBytes = limit }
}

// TestSendQueue_BoundedByBytes checks that a queue refuses the message that
// would take it past its byte limit, counts the drop as queue_full, and
// still takes heartbeats, which are not counted.
func TestSendQueue_BoundedByBytes(t *testing.T) {
	m := bytesMsg(1, 4096)
	size := uint64(m.Size())
	tr, rec := newDropTransport(t, withSendQueueBytes(3*size+size/2))
	sq := installIdleQueue(t, tr, sendQueueBytesTarget)

	for i := uint64(1); i <= 3; i++ {
		if _, queued := tr.enqueue(sendQueueBytesTarget, bytesMsg(i, 4096), false); !queued {
			t.Fatalf("message %d refused below the limit", i)
		}
	}
	if got := sq.bytes.Load(); got != 3*size {
		t.Fatalf("queued bytes = %d, want %d", got, 3*size)
	}
	if _, queued := tr.enqueue(sendQueueBytesTarget, bytesMsg(4, 4096), false); queued {
		t.Fatal("message past the byte limit was queued")
	}
	if got := sq.bytes.Load(); got != 3*size {
		t.Fatalf("queued bytes after refusal = %d, want %d", got, 3*size)
	}
	if len(sq.ch) != 3 {
		t.Fatalf("queue holds %d messages, want 3", len(sq.ch))
	}
	if got, ok := rec.firstDropWithReason(dropReasonQueueFull); !ok || got.shardID != 7 || got.to != 2 {
		t.Fatalf("queue_full drop = %+v (recorded %v), want shard 7 to 2", got, ok)
	}

	// Heartbeats keep their own queue and are not counted.
	hb := proto.Message{Type: proto.Heartbeat, ShardID: 7, From: 1, To: 2, Term: 1}
	if _, queued := tr.enqueue(sendQueueBytesTarget, hb, false); !queued {
		t.Fatal("heartbeat refused on a queue full by bytes")
	}
	if got := sq.bytes.Load(); got != 3*size {
		t.Fatalf("queued bytes after heartbeat = %d, want %d", got, 3*size)
	}

	// A small message that still fits is taken.
	small := bytesMsg(5, 0)
	if uint64(small.Size()) > size/2 {
		t.Fatalf("small message is %d bytes, want at most %d", small.Size(), size/2)
	}
	if _, queued := tr.enqueue(sendQueueBytesTarget, small, false); !queued {
		t.Fatal("message within the remaining room refused")
	}
}

// TestSendQueue_EmptyQueueTakesLargestMessage checks that a queue holding
// nothing takes one message larger than its whole limit, so a large message
// is never stuck, and refuses the next one.
func TestSendQueue_EmptyQueueTakesLargestMessage(t *testing.T) {
	tr, rec := newDropTransport(t, withSendQueueBytes(64))
	sq := installIdleQueue(t, tr, sendQueueBytesTarget)

	big := bytesMsg(1, 1<<20)
	if _, queued := tr.enqueue(sendQueueBytesTarget, big, false); !queued {
		t.Fatal("empty queue refused a message larger than its limit")
	}
	if got, want := sq.bytes.Load(), uint64(big.Size()); got != want {
		t.Fatalf("queued bytes = %d, want %d", got, want)
	}
	if _, queued := tr.enqueue(sendQueueBytesTarget, bytesMsg(2, 1), false); queued {
		t.Fatal("queue over its limit took another message")
	}
	if _, ok := rec.firstDropWithReason(dropReasonQueueFull); !ok {
		t.Fatal("no queue_full drop recorded")
	}

	// With the limit off, nothing is counted or refused by bytes.
	off, _ := newDropTransport(t)
	osq := installIdleQueue(t, off, sendQueueBytesTarget)
	for i := uint64(1); i <= 4; i++ {
		if _, queued := off.enqueue(sendQueueBytesTarget, bytesMsg(i, 1<<20), false); !queued {
			t.Fatalf("message %d refused with the limit off", i)
		}
	}
	if got := osq.bytes.Load(); got != 0 {
		t.Fatalf("queued bytes with the limit off = %d, want 0", got)
	}
}

// waitQueueBytesZero waits until sq counts no bytes and holds no message.
func waitQueueBytesZero(t *testing.T, sq *sendQueue) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if sq.bytes.Load() == 0 && len(sq.ch) == 0 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("queue still counts %d bytes and holds %d messages", sq.bytes.Load(), len(sq.ch))
}

// TestSendQueue_ByteCountReturnsToZero checks that a queue gives back the
// bytes its messages were counted for when its worker takes and drops them,
// with producers racing the worker and the queue then retired with its peer,
// and when a stopping transport closes the queue.
func TestSendQueue_ByteCountReturnsToZero(t *testing.T) {
	m := bytesMsg(1, 2048)
	size := uint64(m.Size())

	t.Run("drain_drop_and_retire", func(t *testing.T) {
		tr, _ := newDropTransport(t, withSendQueueBytes(16*size), func(c *Config) {
			c.DialTimeout = 100 * time.Millisecond
		})
		sq := tr.getOrCreateSendQueue(sendQueueBytesTarget)
		if sq == nil {
			t.Fatal("no send queue")
		}
		var wg sync.WaitGroup
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func(g int) {
				defer wg.Done()
				for i := 0; i < 64; i++ {
					tr.enqueue(sendQueueBytesTarget, bytesMsg(uint64(g*64+i+1), 2048), false)
				}
			}(g)
		}
		wg.Wait()
		tr.retireSendQueue(sendQueueBytesTarget)
		waitQueueBytesZero(t, sq)
	})

	t.Run("close", func(t *testing.T) {
		tr, _ := newDropTransport(t, withSendQueueBytes(16*size))
		sq := installIdleQueue(t, tr, sendQueueBytesTarget)
		for i := uint64(1); i <= 8; i++ {
			if _, queued := tr.enqueue(sendQueueBytesTarget, bytesMsg(i, 2048), false); !queued {
				t.Fatalf("message %d refused below the limit", i)
			}
		}
		if err := tr.Stop(); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		// The worker of a stopped transport closes its queue; it may take
		// and drop messages before it sees the stop.
		tr.drainSendQueue(sendQueueBytesTarget, sq)
		if got := sq.bytes.Load(); got != 0 || len(sq.ch) != 0 {
			t.Fatalf("closed queue counts %d bytes and holds %d messages", got, len(sq.ch))
		}
	})
}

// TestSendQueue_OfferRacingStopIsRefused checks that a producer which
// resolved a queue before the transport stopped, and offers after the
// queue's worker closed it, is refused: the closed queue holds and counts
// nothing.
func TestSendQueue_OfferRacingStopIsRefused(t *testing.T) {
	tr, _ := newDropTransport(t, withSendQueueBytes(1<<20))
	sq := installIdleQueue(t, tr, sendQueueBytesTarget)
	var once sync.Once
	tr.enqueueRaceHook = func(string) {
		once.Do(func() {
			if err := tr.Stop(); err != nil {
				t.Errorf("Stop: %v", err)
			}
			// The worker of a stopped transport closes its queue on its
			// first look at it, before the offer below.
			tr.drainSendQueue(sendQueueBytesTarget, sq)
		})
	}
	running, queued := tr.enqueue(sendQueueBytesTarget, bytesMsg(1, 2048), false)
	if running || queued {
		t.Fatalf("offer after the queue closed: running=%v queued=%v, want both false", running, queued)
	}
	if got := sq.bytes.Load(); got != 0 || len(sq.ch) != 0 {
		t.Fatalf("closed queue counts %d bytes and holds %d messages", got, len(sq.ch))
	}
}

// TestSendQueue_FullChannelGivesBytesBack checks that a message refused
// because the channel is full, while the byte limit still has room, is not
// counted: the queue counts exactly the messages it holds. Every offer is
// the same message, so each counts the same size.
func TestSendQueue_FullChannelGivesBytesBack(t *testing.T) {
	m := bytesMsg(1, 16)
	size := uint64(m.Size())
	tr, rec := newDropTransport(t, withSendQueueBytes(1<<40))
	sq := installIdleQueue(t, tr, sendQueueBytesTarget)
	for i := 0; i < defaultSendQueueLen; i++ {
		if _, queued := tr.enqueue(sendQueueBytesTarget, m, false); !queued {
			t.Fatalf("message %d refused before the channel was full", i+1)
		}
	}
	want := uint64(defaultSendQueueLen) * size
	if got := sq.bytes.Load(); got != want {
		t.Fatalf("queued bytes = %d, want %d", got, want)
	}
	if _, queued := tr.enqueue(sendQueueBytesTarget, m, false); queued {
		t.Fatal("message queued on a full channel")
	}
	if got := sq.bytes.Load(); got != want {
		t.Fatalf("queued bytes after the full-channel refusal = %d, want %d", got, want)
	}
	if _, ok := rec.firstDropWithReason(dropReasonQueueFull); !ok {
		t.Fatal("no queue_full drop recorded")
	}
}
