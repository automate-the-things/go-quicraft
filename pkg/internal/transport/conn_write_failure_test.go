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
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// pooledOn returns every stream pooled for target whose owner is conn.
func pooledOn(tr *QUICTransport, target string, conn *quic.Conn) map[streamKey]*quic.Stream {
	out := make(map[streamKey]*quic.Stream)
	for i := range tr.streamShards {
		shard := &tr.streamShards[i]
		shard.mu.RLock()
		for key, s := range shard.streams {
			if key.target == target && shard.owners[key] == conn {
				out[key] = s
			}
		}
		shard.mu.RUnlock()
	}
	return out
}

// replacement is the connection a concurrent sender pooled in place of C1,
// with the streams pooled on it at that moment.
type replacement struct {
	conn    *quic.Conn
	streams map[streamKey]*quic.Stream
}

func pooledConn(tr *QUICTransport, target string) (*quic.Conn, bool) {
	tr.connMu.RLock()
	defer tr.connMu.RUnlock()
	c, ok := tr.conns[target]
	return c, ok
}

// replaceUnderWrite installs a one-shot frameWriteHook that, with a write
// already holding a stream on C1, closes C1 and has a concurrent sender
// re-dial C2 for the same address and pool a stream on it at the same key.
// The write then fails on C1. It returns a channel that yields C2 and the
// streams pooled on it before the failed write was settled.
func replaceUnderWrite(t *testing.T, tr *QUICTransport, target string, c1 *quic.Conn, shardID uint64, isHeartbeat bool) <-chan replacement {
	t.Helper()
	c2C := make(chan replacement, 1)
	var fired atomic.Bool
	tr.frameWriteHook = func() {
		if !fired.CompareAndSwap(false, true) {
			return
		}
		c1.CloseWithError(0, "test: C1 lost")
		select {
		case <-c1.Context().Done():
		case <-time.After(5 * time.Second):
			c2C <- replacement{}
			return
		}
		if _, err := tr.getStream(target, shardID, isHeartbeat, ""); err != nil {
			c2C <- replacement{}
			return
		}
		c2, _ := pooledConn(tr, target)
		c2C <- replacement{conn: c2, streams: pooledOn(tr, target, c2)}
	}
	t.Cleanup(func() { tr.frameWriteHook = nil })
	return c2C
}

// assertReplacementSurvives checks that C2 is pooled, open, and keeps its
// streams after a write failed on C1, then that a data send arrives over it.
func assertReplacementSurvives(t *testing.T, t1 *QUICTransport, h2 *testHandler, target string, c1 *quic.Conn, r replacement) {
	t.Helper()
	c2, streams := r.conn, r.streams
	if c2 == nil || c2 == c1 {
		t.Fatalf("no replacement C2 distinct from C1 was pooled (c2=%p c1=%p)", c2, c1)
	}
	if len(streams) == 0 {
		t.Fatal("expected a stream pooled on C2 before the failed write was settled")
	}
	got, ok := pooledConn(t1, target)
	if !ok || got != c2 {
		t.Fatalf("a write that failed on C1 unpooled its replacement: conns[target]=%p ok=%v, want C2 %p", got, ok, c2)
	}
	if c2.Context().Err() != nil {
		t.Fatal("a write that failed on C1 closed its replacement C2")
	}
	for key, s := range pooledOn(t1, target, c2) {
		if s.Context().Err() != nil {
			t.Fatalf("stream %+v on C2 closed by a write that failed on C1", key)
		}
	}
	for key, s := range streams {
		after := pooledOn(t1, target, c2)
		if after[key] != s {
			t.Fatalf("stream %+v on C2 evicted by a write that failed on C1", key)
		}
	}

	before := h2.batchCount.Load()
	t1.sendBatch(target, []proto.Message{{Type: proto.Replicate, ShardID: 7, From: 1, To: 2, Term: 77}})
	deadline := time.After(10 * time.Second)
	for h2.batchCount.Load() == before {
		select {
		case <-h2.batchNotify:
		case <-deadline:
			t.Fatal("the send after the failed write never arrived")
		}
	}
	if got, ok := pooledConn(t1, target); !ok || got != c2 {
		t.Fatalf("the send after the failed write did not go over C2: conns[target]=%p ok=%v", got, ok)
	}
}

// TestSendFrame_WriteFailureKeepsReplacement: a data write that fails on C1
// after a concurrent sender pooled C2 for the same address must leave C2,
// and its streams, pooled and open.
func TestSendFrame_WriteFailureKeepsReplacement(t *testing.T) {
	rec := &dropRecorder{}
	h2 := newTestHandler()
	t1, t2, cleanup := transportPairWith(t, 42, newTestHandler(), h2,
		func(c *Config) { c.Metrics = rec })
	defer cleanup()
	target := t2.Addr().String()

	const shardID = 3
	if _, err := t1.getStream(target, shardID, false, ""); err != nil {
		t.Fatalf("getStream on C1 failed: %v", err)
	}
	c1, ok := pooledConn(t1, target)
	if !ok {
		t.Fatal("C1 not pooled")
	}
	c2C := replaceUnderWrite(t, t1, target, c1, shardID, false)

	t1.sendBatch(target, []proto.Message{{Type: proto.Replicate, ShardID: shardID, From: 1, To: 2, Term: 5}})

	var c2 replacement
	select {
	case c2 = <-c2C:
	default:
		t.Fatal("the write hook did not run")
	}
	drops := rec.drops()
	if len(drops) != 1 || drops[0].reason != dropReasonWriteFailed {
		t.Fatalf("drops = %+v, want one %q: the write on C1 did not fail", drops, dropReasonWriteFailed)
	}
	assertReplacementSurvives(t, t1, h2, target, c1, c2)
}

// TestSendHeartbeatBatch_WriteFailureKeepsReplacement is the heartbeat path's
// counterpart of TestSendFrame_WriteFailureKeepsReplacement.
func TestSendHeartbeatBatch_WriteFailureKeepsReplacement(t *testing.T) {
	rec := &dropRecorder{}
	h2 := newTestHandler()
	t1, t2, cleanup := transportPairWith(t, 42, newTestHandler(), h2,
		func(c *Config) { c.Metrics = rec })
	defer cleanup()
	target := t2.Addr().String()

	if _, err := t1.getStream(target, 1, true, ""); err != nil {
		t.Fatalf("getStream(heartbeat) on C1 failed: %v", err)
	}
	c1, ok := pooledConn(t1, target)
	if !ok {
		t.Fatal("C1 not pooled")
	}
	c2C := replaceUnderWrite(t, t1, target, c1, 1, true)

	msgs := []proto.Message{{Type: proto.Heartbeat, ShardID: 1, From: 1, To: 2}}
	t1.sendHeartbeatBatch(target, "", msgs)

	var c2 replacement
	select {
	case c2 = <-c2C:
	default:
		t.Fatal("the write hook did not run")
	}
	drops := rec.drops()
	if len(drops) != 1 || drops[0].reason != dropReasonWriteFailed {
		t.Fatalf("drops = %+v, want one %q: the heartbeat write on C1 did not fail", drops, dropReasonWriteFailed)
	}
	assertReplacementSurvives(t, t1, h2, target, c1, c2)
}

// TestSendFrame_WriteFailureOnPooledConnection: a write that fails on the
// pooled connection itself still unpools and closes it and evicts its
// streams, and the next send dials a fresh connection.
func TestSendFrame_WriteFailureOnPooledConnection(t *testing.T) {
	rec := &dropRecorder{}
	h2 := newTestHandler()
	t1, t2, cleanup := transportPairWith(t, 42, newTestHandler(), h2,
		func(c *Config) { c.Metrics = rec })
	defer cleanup()
	target := t2.Addr().String()

	const shardID = 3
	data, err := t1.getStream(target, shardID, false, "")
	if err != nil {
		t.Fatalf("getStream(data) failed: %v", err)
	}
	c1, ok := pooledConn(t1, target)
	if !ok {
		t.Fatal("C1 not pooled")
	}
	// Wait for the heartbeat stream the dial pre-opens on C1 to be pooled,
	// rather than opening one alongside it: with the pre-open done, no
	// goroutine is left to touch C1's heartbeat slot after the write fails,
	// and the final count below sees only what the eviction left.
	heartbeat := streamKey{target: target, idx: t1.streamIndexFor(shardID, true)}
	hbDeadline := time.Now().Add(5 * time.Second)
	for {
		if _, ok := pooledOn(t1, target, c1)[heartbeat]; ok {
			break
		}
		if time.Now().After(hbDeadline) {
			t.Fatal("the heartbeat stream pre-opened with C1 was never pooled")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if n := len(pooledOn(t1, target, c1)); n < 2 {
		t.Fatalf("%d streams pooled on C1, want at least 2", n)
	}
	// The write on the pooled stream fails at once; the connection is live.
	data.CancelWrite(1)

	t1.sendBatch(target, []proto.Message{{Type: proto.Replicate, ShardID: shardID, From: 1, To: 2, Term: 5}})

	drops := rec.drops()
	if len(drops) != 1 || drops[0].reason != dropReasonWriteFailed {
		t.Fatalf("drops = %+v, want one %q", drops, dropReasonWriteFailed)
	}
	if got, ok := pooledConn(t1, target); ok && got == c1 {
		t.Fatal("the connection a write failed on is still pooled")
	}
	select {
	case <-c1.Context().Done():
	case <-time.After(5 * time.Second):
		t.Fatal("the connection a write failed on was not closed")
	}
	if n := len(pooledOn(t1, target, c1)); n != 0 {
		t.Fatalf("%d streams still pooled on the connection a write failed on", n)
	}

	before := h2.batchCount.Load()
	t1.sendBatch(target, []proto.Message{{Type: proto.Replicate, ShardID: shardID, From: 1, To: 2, Term: 6}})
	deadline := time.After(10 * time.Second)
	for h2.batchCount.Load() == before {
		select {
		case <-h2.batchNotify:
		case <-deadline:
			t.Fatal("the send after the failed write never arrived")
		}
	}
	if got, ok := pooledConn(t1, target); !ok || got == c1 {
		t.Fatalf("the next send did not dial a fresh connection: conns[target]=%p ok=%v", got, ok)
	}
}
