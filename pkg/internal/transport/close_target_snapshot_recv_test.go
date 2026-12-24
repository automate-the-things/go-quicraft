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
	"context"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/registry"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// holdInboundSnapshot starts a snapshot from sender to receiver that announces
// two chunks and sends none, and returns once the receiver counts it as in
// flight. The returned function cancels it and waits until the receiver no
// longer counts it. The stream is cancelled when the test ends in any case,
// before transports whose cleanup was registered earlier are stopped.
func holdInboundSnapshot(t *testing.T, sender, receiver *QUICTransport) func() {
	t.Helper()
	conn, err := sender.getConnection(receiver.Addr().String(), "")
	if err != nil {
		t.Fatalf("getConnection: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		t.Fatalf("OpenStreamSync: %v", err)
	}
	t.Cleanup(func() { stream.CancelWrite(0) })
	first := proto.SnapshotChunk{ShardID: 1, ReplicaID: 1, From: 3, Index: 10, Term: 1, ChunkCount: 2}
	if err := writeSnapshotHeader(stream, &first, WireVersion); err != nil {
		t.Fatalf("writeSnapshotHeader: %v", err)
	}
	pollUntil(t, 10*time.Second, time.Millisecond,
		"the receiver never counted the arriving snapshot as in flight",
		func() bool { return receiver.snapshotTracker.InFlight() == 1 })
	return func() {
		t.Helper()
		stream.CancelWrite(0)
		pollUntil(t, 10*time.Second, time.Millisecond,
			"the receiver still counts the cancelled snapshot as in flight",
			func() bool { return receiver.snapshotTracker.InFlight() == 0 })
	}
}

// TestCloseTarget_RefusesWhileASnapshotIsBeingReceived holds a real inbound
// snapshot open and requires CloseTarget to close nothing until it has ended,
// whichever peer the snapshot comes from.
func TestCloseTarget_RefusesWhileASnapshotIsBeingReceived(t *testing.T) {
	t.Run("from_that_target", func(t *testing.T) {
		receiver, sender, stop := inboundCertMatchPair(t)
		t.Cleanup(stop)

		// "localhost" is in the sender certificate's SANs, and the receiver
		// never dials, so the inbound connection is all there is to close.
		const target = "localhost:9999"
		endSnapshot := holdInboundSnapshot(t, sender, receiver)
		inbound, _ := awaitInboundConn(t, receiver)

		if receiver.CloseTarget(target) {
			t.Fatal("CloseTarget reported a teardown while a snapshot was arriving from the target")
		}
		if err := inbound.Context().Err(); err != nil {
			t.Fatalf("the inbound connection carrying the snapshot was closed: %v", context.Cause(inbound.Context()))
		}
		if _, tracked := receiver.inboundConns.Load(inbound); !tracked {
			t.Fatal("the inbound connection carrying the snapshot is no longer tracked")
		}

		endSnapshot()

		if !receiver.CloseTarget(target) {
			t.Fatal("CloseTarget closed nothing after the arriving snapshot had ended")
		}
		waitForChan(t, inbound.Context().Done(), 10*time.Second,
			"the inbound connection is still open after CloseTarget reported a teardown")
	})

	t.Run("from_another_peer", func(t *testing.T) {
		mtls := testMTLSConfig(t)
		handlerB := newTestHandler()
		peerB := newStartedTransport(t, mtls, registry.NewRegistry(), handlerB)
		target := peerB.Addr().String()
		reg := registry.NewRegistry()
		reg.Register(1, 2, target)
		subject := newStartedTransport(t, mtls, reg, newTestHandler())
		peerC := newStartedTransport(t, mtls, registry.NewRegistry(), newTestHandler())

		subject.Send([]proto.Message{{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 1}})
		handlerB.waitBatch(t, 10*time.Second)
		// The dial opens the heartbeat stream in the background. Wait for it
		// and the data stream, so the count cannot change on its own.
		pollUntil(t, 10*time.Second, time.Millisecond,
			"the data and heartbeat streams to the target were not both pooled",
			func() bool { return countStreamsForTarget(subject, target) == 2 })

		pooled := func() any {
			subject.connMu.RLock()
			defer subject.connMu.RUnlock()
			if conn, ok := subject.conns[target]; ok {
				return conn
			}
			return nil
		}
		queue := func() any {
			subject.sendQueuesMu.RLock()
			defer subject.sendQueuesMu.RUnlock()
			if q, ok := subject.sendQueues[target]; ok {
				return q
			}
			return nil
		}
		connBefore, queueBefore := pooled(), queue()
		if connBefore == nil || queueBefore == nil {
			t.Fatalf("a delivered message left no pooled connection (%v) or no send queue (%v)",
				connBefore != nil, queueBefore != nil)
		}

		endSnapshot := holdInboundSnapshot(t, peerC, subject)

		if subject.CloseTarget(target) {
			t.Fatal("CloseTarget reported a teardown while a snapshot was arriving from another peer")
		}
		if pooled() != connBefore {
			t.Fatal("the pooled connection to the target was removed or replaced")
		}
		if n := countStreamsForTarget(subject, target); n != 2 {
			t.Fatalf("%d streams to the target are pooled, want the 2 from before the refusal", n)
		}
		if queue() != queueBefore {
			t.Fatal("the send queue of the target was retired or replaced")
		}

		endSnapshot()

		if !subject.CloseTarget(target) {
			t.Fatal("CloseTarget closed nothing after the arriving snapshot had ended")
		}
		if pooled() != nil {
			t.Fatal("a connection to the target is still pooled after CloseTarget")
		}
	})
}
