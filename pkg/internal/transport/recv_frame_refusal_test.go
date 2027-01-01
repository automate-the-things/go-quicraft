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
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/registry"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// refusalFrame encodes a batch with one message for each of shards.
func refusalFrame(t *testing.T, shards ...uint64) []byte {
	t.Helper()
	mb := proto.MessageBatch{BinVer: proto.WireVersion, DeploymentID: 42}
	for _, shard := range shards {
		mb.Requests = append(mb.Requests, proto.Message{Type: proto.Replicate, ShardID: shard, From: 1, To: 2, Term: 1})
	}
	payload := make([]byte, mb.Size())
	n, err := mb.MarshalTo(payload)
	if err != nil {
		t.Fatalf("MarshalTo: %v", err)
	}
	return payload[:n]
}

// TestHandleMessageFrame_OneZeroShardDropsTheBatch verifies that one message
// with ShardID 0 drops the whole batch, wherever it stands among valid
// messages: nothing reaches the handler, the drop is counted once, and the
// stream is not failed.
func TestHandleMessageFrame_OneZeroShardDropsTheBatch(t *testing.T) {
	for _, tc := range []struct {
		name   string
		shards []uint64
	}{
		{"zero_last", []uint64{5, 0}},
		{"zero_first", []uint64{0, 5}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := newTestHandler()
			tr := newStartedTransport(t, testMTLSConfig(t), registry.NewRegistry(), handler)

			mixed := refusalFrame(t, tc.shards...)
			if err := tr.handleMessageFrame(nil, bytes.NewReader(mixed), uint32(len(mixed)), FlagNone); err != nil {
				t.Fatalf("handleMessageFrame(shards %v) = %v, want nil", tc.shards, err)
			}
			if got := tr.zeroShardDrops.Load(); got != 1 {
				t.Fatalf("zeroShardDrops = %d after one batch with a zero shard, want 1", got)
			}

			// The next batch does arrive, and is the only one that did.
			valid := refusalFrame(t, 5)
			if err := tr.handleMessageFrame(nil, bytes.NewReader(valid), uint32(len(valid)), FlagNone); err != nil {
				t.Fatalf("handleMessageFrame(shard 5) = %v, want nil", err)
			}
			handler.waitBatch(t, 10*time.Second)
			batches := handler.getBatches()
			if len(batches) != 1 {
				t.Fatalf("the handler received %d batches, want only the one without a zero shard", len(batches))
			}
			if reqs := batches[0].Requests; len(reqs) != 1 || reqs[0].ShardID != 5 {
				t.Fatalf("the handler received messages %+v, want one of shard 5", reqs)
			}
			if got := tr.zeroShardDrops.Load(); got != 1 {
				t.Fatalf("zeroShardDrops = %d after a valid batch, want 1", got)
			}
		})
	}
}

// TestMsgRecvBudget_AggregateRefusalReturnsPeerReservation verifies that a
// compressed frame whose decompressed size the aggregate budget refuses gives
// back everything it reserved, the peer's own share included. A share kept
// here would shrink that peer's budget for good.
func TestMsgRecvBudget_AggregateRefusalReturnsPeerReservation(t *testing.T) {
	tr, conn := liveConn(t)

	raw := make([]byte, 64*1024)
	compressed := snappyEncode(nil, raw)
	charge := proto.DecodeCharge(int64(len(compressed)))
	delta := proto.DecodeCharge(int64(len(raw)) - int64(len(compressed)))

	// Leave the aggregate budget room for the compressed frame only.
	headroom := proto.DecodeCharge(16 * 1024)
	if charge > headroom || charge+delta <= headroom {
		t.Fatalf("test setup: headroom %d must admit the charge %d and refuse the delta %d", headroom, charge, delta)
	}
	if taken := tr.msgRecvBudget.Load() - headroom; taken <= 0 || !tr.reserveMsgRecvBudget(taken) {
		t.Fatalf("test setup: cannot leave %d of the aggregate budget", headroom)
	}

	// A reservation of the test's own keeps the peer's entry in place, so its
	// exact value can be read afterwards.
	const own = int64(1)
	if own+charge+delta > tr.maxConnMsgRecv {
		t.Fatalf("test setup: per-peer budget %d must admit the whole frame (%d)", tr.maxConnMsgRecv, own+charge+delta)
	}
	if !tr.reserveConnMsgRecvBudget(conn, own) {
		t.Fatal("test setup: reservation of the per-peer budget failed")
	}
	dropsBefore := tr.recvBudgetDrops.Load()

	err := tr.handleMessageFrame(conn, bytes.NewReader(compressed), uint32(len(compressed)), FlagCompressed)
	if !errors.Is(err, ErrMessageRecvMemoryBudgetExceeded) {
		t.Fatalf("handleMessageFrame = %v, want ErrMessageRecvMemoryBudgetExceeded", err)
	}
	if got := tr.recvBudgetDrops.Load() - dropsBefore; got != 1 {
		t.Fatalf("recvBudgetDrops rose by %d, want 1", got)
	}
	if got := tr.msgRecvBudget.Load(); got != headroom {
		t.Fatalf("aggregate budget = %d after the refusal, want %d", got, headroom)
	}
	v, ok := tr.connMsgBudget.Load(msgBudgetKey(conn))
	if !ok {
		t.Fatal("the peer's budget entry disappeared while a reservation was held")
	}
	if got := v.(*peerMsgBudget).reserved.Load(); got != own {
		t.Fatalf("per-peer reservation = %d after the refusal, want %d", got, own)
	}
}
