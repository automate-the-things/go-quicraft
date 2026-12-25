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

// resumedConnState makes a full handshake with a transport whose Enable0RTT is
// as given, then resumes that session with a client that offers 0-RTT, and
// returns the state of the resumed connection.
func resumedConnState(t *testing.T, mtls *MTLSConfig, enable0RTT bool) quic.ConnectionState {
	t.Helper()
	receiver := newPeerNode(t, mtls, nil, func(c *Config) { c.Enable0RTT = enable0RTT })
	pair, err := buildMTLSTLS(mtls, nil)
	if err != nil {
		t.Fatalf("buildMTLSTLS: %v", err)
	}
	qcfg := &quic.Config{MaxIdleTimeout: 10 * time.Second, HandshakeIdleTimeout: 5 * time.Second, Allow0RTT: true}
	ctx, cancel := context.WithTimeout(context.Background(), peerProofTestDeadline)
	defer cancel()
	dial := func(what string) *quic.Conn {
		conn, err := quic.DialAddrEarly(ctx, receiver.addr(), pair.client, qcfg)
		if err != nil {
			t.Fatalf("Enable0RTT=%t: %s dial: %v", enable0RTT, what, err)
		}
		select {
		case <-conn.HandshakeComplete():
		case <-ctx.Done():
			t.Fatalf("Enable0RTT=%t: the %s handshake did not complete", enable0RTT, what)
		}
		return conn
	}

	first := dial("first")
	pollUntil(t, peerProofTestDeadline, 5*time.Millisecond, "no session ticket was cached after the first handshake",
		func() bool {
			_, ok := pair.client.ClientSessionCache.Get("127.0.0.1")
			return ok
		})
	_ = first.CloseWithError(0, "first done")

	resumed := dial("resumed")
	defer func() { _ = resumed.CloseWithError(0, "done") }()
	return resumed.ConnectionState()
}

// TestEnable0RTTOff_ResumedConnectionUsesNoEarlyData: with Enable0RTT off, a
// client that resumes a session and offers 0-RTT gets a resumed 1-RTT
// connection. The same client against a transport with it on uses 0-RTT, which
// shows that the client does offer it.
func TestEnable0RTTOff_ResumedConnectionUsesNoEarlyData(t *testing.T) {
	mtls := testMTLSConfig(t)
	on := resumedConnState(t, mtls, true)
	if !on.TLS.DidResume || !on.Used0RTT {
		t.Fatalf("Enable0RTT=true: resumed=%t used0RTT=%t, want both: the client does not offer 0-RTT",
			on.TLS.DidResume, on.Used0RTT)
	}
	off := resumedConnState(t, mtls, false)
	if !off.TLS.DidResume {
		t.Fatal("Enable0RTT=false: the second connection did not resume, so 0-RTT was never possible")
	}
	if off.Used0RTT {
		t.Fatal("Enable0RTT=false: the resumed connection used 0-RTT")
	}
}
