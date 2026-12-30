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
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// heartbeatStreamLog records, per message type, the QUIC streams a raw
// receiver read it from.
type heartbeatStreamLog struct {
	mu   sync.Mutex
	seen map[uint64]map[quic.StreamID]int
	err  error
}

// readFrames decodes the batches of one stream until it ends.
func (l *heartbeatStreamLog) readFrames(stream *quic.Stream) {
	for {
		length, flags, err := ReadFrameHeader(stream)
		if err != nil {
			return // end of the stream or of the test
		}
		payload := make([]byte, length)
		if _, err := io.ReadFull(stream, payload); err != nil {
			return
		}
		var batch proto.MessageBatch
		if flags&FlagCompressed != 0 {
			err = fmt.Errorf("stream %d carries a compressed frame, which this receiver does not read", stream.StreamID())
		} else if _, err = batch.UnmarshalFrom(payload); err != nil {
			err = fmt.Errorf("stream %d: decode a batch: %w", stream.StreamID(), err)
		}
		l.mu.Lock()
		if err != nil {
			l.err = err
			l.mu.Unlock()
			return
		}
		for i := range batch.Requests {
			msgType := batch.Requests[i].Type
			if l.seen[msgType] == nil {
				l.seen[msgType] = map[quic.StreamID]int{}
			}
			l.seen[msgType][stream.StreamID()]++
		}
		l.mu.Unlock()
	}
}

// streams returns the streams msgType arrived on, with the message counts.
func (l *heartbeatStreamLog) streams(t *testing.T, msgType uint64) map[quic.StreamID]int {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err != nil {
		t.Fatalf("receiver: %v", l.err)
	}
	out := make(map[quic.StreamID]int, len(l.seen[msgType]))
	for id, n := range l.seen[msgType] {
		out[id] = n
	}
	return out
}

// TestHeartbeatWrittenOnStreamZeroOnly: heartbeats travel on the stream the
// dialer opened first for them, and log replication on another one, so a
// large append cannot hold a heartbeat back. The stream IDs are read at the
// receiving end of the connection.
func TestHeartbeatWrittenOnStreamZeroOnly(t *testing.T) {
	mtls := testMTLSConfig(t)
	pair, err := buildMTLSTLS(mtls, nil)
	if err != nil {
		t.Fatalf("buildMTLSTLS: %v", err)
	}
	ln, err := quic.ListenAddr("127.0.0.1:0", pair.server, &quic.Config{HandshakeIdleTimeout: peerProofTestDeadline})
	if err != nil {
		t.Fatalf("quic.ListenAddr: %v", err)
	}
	defer func() { _ = ln.Close() }()
	target := ln.Addr().String()
	// Uncompressed, so that the raw receiver can decode every frame.
	sender := newPeerNode(t, mtls, nil, func(c *Config) { c.DisableCompression = true })
	sender.reg.Register(1, 2, target)

	ctx, cancel := context.WithTimeout(context.Background(), peerProofTestDeadline)
	defer cancel()
	log := &heartbeatStreamLog{seen: map[uint64]map[quic.StreamID]int{}}
	go func() {
		conn, err := ln.Accept(ctx)
		if err != nil {
			return // reported by the wait below as a missing connection
		}
		for {
			stream, err := conn.AcceptStream(ctx)
			if err != nil {
				return
			}
			go log.readFrames(stream)
		}
	}()

	if _, err := sender.tr.getConnection(target, ""); err != nil {
		t.Fatalf("connect: %v", err)
	}
	shard := &sender.tr.streamShards[0]
	pooledZero := func() *quic.Stream {
		shard.mu.Lock()
		defer shard.mu.Unlock()
		return shard.streams[streamKey{target: target, idx: 0}]
	}
	pollUntil(t, peerProofTestDeadline, 5*time.Millisecond, "the heartbeat stream was not pre-opened after the dial",
		func() bool { return pooledZero() != nil })
	zeroID := pooledZero().StreamID()

	// Several rounds in both orders, each sent after the last one arrived, so
	// that neither type gets its stream by being first.
	const rounds = 4
	total := func(streams map[quic.StreamID]int) int {
		n := 0
		for _, c := range streams {
			n += c
		}
		return n
	}
	for round := 1; round <= rounds; round++ {
		types := []uint64{proto.Replicate, proto.Heartbeat}
		if round%2 == 0 {
			types = []uint64{proto.Heartbeat, proto.Replicate}
		}
		for _, msgType := range types {
			sender.tr.Send([]proto.Message{{Type: msgType, ShardID: 1, From: 1, To: 2, Term: 1}})
			pollUntil(t, peerProofTestDeadline, 5*time.Millisecond,
				fmt.Sprintf("round %d: the %s did not reach the receiver", round, proto.MessageTypeName(msgType)),
				func() bool { return total(log.streams(t, msgType)) >= round })
		}
	}

	heartbeats, appends := log.streams(t, proto.Heartbeat), log.streams(t, proto.Replicate)
	if len(heartbeats) != 1 || heartbeats[zeroID] != rounds {
		t.Fatalf("heartbeats per stream = %v, want all %d on the pre-opened stream %d", heartbeats, rounds, zeroID)
	}
	if appends[zeroID] != 0 {
		t.Fatalf("appends per stream = %v, want none on the heartbeat stream %d", appends, zeroID)
	}
}

// TestEarlyData_OfferedWithTicketGetsFullHandshake: a client that offers a
// session ticket and early data to a node gets a full handshake and neither
// of the two. The ticket comes from a stand-in that shares the node's
// certificate and ticket keys, so the node could open it; the same client
// resumes with early data on the stand-in, which shows that it offers both.
func TestEarlyData_OfferedWithTicketGetsFullHandshake(t *testing.T) {
	node := newPeerNode(t, testMTLSConfig(t), nil)
	pair := node.tr.currentTLS()
	pair.server.SetSessionTicketKeys([][32]byte{{1}})
	// The stand-in announces the node's own limits: a server refuses early data
	// when its limits are below those the client kept with the ticket.
	qcfg := node.tr.quicCfg.Clone()
	qcfg.Allow0RTT = true
	standIn, err := quic.ListenAddrEarly("127.0.0.1:0", ticketServer(pair.server), qcfg)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = standIn.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), peerProofTestDeadline)
	defer cancel()
	client, cache := cachingClient(pair.client)
	dial := func(what, addr string) *quic.Conn {
		t.Helper()
		conn, err := quic.DialAddrEarly(ctx, addr, client, qcfg)
		if err != nil {
			t.Fatalf("%s: dial: %v", what, err)
		}
		t.Cleanup(func() { _ = conn.CloseWithError(0, "done") })
		select {
		case <-conn.HandshakeComplete():
		case <-ctx.Done():
			t.Fatalf("%s: the handshake did not complete", what)
		}
		return conn
	}

	dial("first dial of the stand-in", standIn.Addr().String())
	select {
	case <-cache.put:
	case <-ctx.Done():
		t.Fatal("control: the stand-in sent no session ticket")
	}
	control := dial("second dial of the stand-in", standIn.Addr().String()).ConnectionState()
	if !control.TLS.DidResume || !control.Used0RTT {
		t.Fatalf("control: resumed=%t used0RTT=%t, want both: the client does not offer them",
			control.TLS.DidResume, control.Used0RTT)
	}

	if _, ok := cache.Get("127.0.0.1"); !ok {
		t.Fatal("the client holds no ticket to offer to the node")
	}
	got := dial("dial of the node", node.addr()).ConnectionState()
	if got.TLS.DidResume {
		t.Error("the node resumed the TLS session")
	}
	if got.Used0RTT {
		t.Error("the node accepted early data")
	}
}
