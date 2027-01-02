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
	"net"
	"sync"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/quicvarint"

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

// heldPacketConn is a client's socket that hands over no packet of the server
// until release is called, so the handshake cannot complete before that.
type heldPacketConn struct {
	net.PacketConn
	released  chan struct{}
	release   func()
	earlySent chan struct{} // closed once a 0-RTT packet has been written
	markEarly func()
}

func newHeldPacketConn(t *testing.T) *heldPacketConn {
	t.Helper()
	udp, err := new(net.ListenConfig).ListenPacket(t.Context(), "udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen for the client: %v", err)
	}
	c := &heldPacketConn{PacketConn: udp, released: make(chan struct{}), earlySent: make(chan struct{})}
	c.release = sync.OnceFunc(func() { close(c.released) })
	c.markEarly = sync.OnceFunc(func() { close(c.earlySent) })
	return c
}

func (c *heldPacketConn) ReadFrom(b []byte) (int, net.Addr, error) {
	n, addr, err := c.PacketConn.ReadFrom(b)
	<-c.released
	return n, addr, err
}

func (c *heldPacketConn) WriteTo(b []byte, addr net.Addr) (int, error) {
	n, err := c.PacketConn.WriteTo(b, addr)
	if err == nil && carriesEarlyData(b) {
		c.markEarly()
	}
	return n, err
}

// carriesEarlyData reports whether one of the packets in a QUIC version 1
// datagram is a 0-RTT packet (RFC 9000, section 17.2).
func carriesEarlyData(datagram []byte) bool {
	const typeInitial, typeZeroRTT = 0, 1
	for b := datagram; len(b) > 5 && b[0]&0x80 != 0; {
		packetType := b[0] >> 4 & 3
		if packetType == typeZeroRTT {
			return true
		}
		b = b[5:]     // first byte and version
		for range 2 { // the two connection IDs
			if len(b) == 0 || len(b) <= int(b[0]) {
				return false
			}
			b = b[1+int(b[0]):]
		}
		lengths := 1 // the packet's own; an Initial has its token's before it
		if packetType == typeInitial {
			lengths = 2
		}
		for range lengths {
			length, n, err := quicvarint.Parse(b)
			if err != nil || length > uint64(len(b)-n) {
				return false
			}
			b = b[n+int(length):]
		}
	}
	return false
}

// TestEarlyData_OfferedWithTicketGetsFullHandshake: a client that offers a
// session ticket and sends a message as early data to a node gets a full
// handshake, and the node never delivers that message. The ticket comes from a
// stand-in that shares the node's certificate and ticket keys, so the node
// could open it; the same client resumes on the stand-in, which reads the same
// early message before the handshake completes.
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
	log := &heartbeatStreamLog{seen: map[uint64]map[quic.StreamID]int{}}
	go func() {
		for {
			conn, err := standIn.Accept(ctx)
			if err != nil {
				return
			}
			go func() {
				for {
					stream, err := conn.AcceptStream(ctx)
					if err != nil {
						return
					}
					go log.readFrames(stream)
				}
			}()
		}
	}()

	client, cache := cachingClient(pair.client)
	client.ServerName = "127.0.0.1"
	awaitTicket := func(what string) {
		t.Helper()
		select {
		case <-cache.put:
		case <-ctx.Done():
			t.Fatalf("control: the stand-in sent no session ticket on the %s", what)
		}
	}
	awaitHandshake := func(what string, conn *quic.Conn) {
		t.Helper()
		select {
		case <-conn.HandshakeComplete():
		case <-ctx.Done():
			t.Fatalf("%s: the handshake did not complete", what)
		}
	}
	// writeProbe writes a heartbeat of replica from on a new stream of conn.
	writeProbe := func(what string, conn *quic.Conn, from uint64) {
		t.Helper()
		batch := proto.MessageBatch{
			BinVer:       proto.WireVersion,
			DeploymentID: node.tr.cfg.DeploymentID,
			Requests:     []proto.Message{{Type: proto.Heartbeat, ShardID: 1, From: from, To: 2, Term: 1}},
		}
		payload := make([]byte, batch.Size())
		n, err := batch.MarshalTo(payload)
		if err != nil {
			t.Fatalf("%s: marshal the probe: %v", what, err)
		}
		stream, err := conn.OpenStream()
		if err != nil {
			t.Fatalf("%s: open a stream: %v", what, err)
		}
		if err := WriteFrame(stream, payload[:n], FlagNone); err != nil {
			t.Fatalf("%s: write the probe: %v", what, err)
		}
	}
	const earlyFrom, lateFrom = 7, 8
	// dialHeld dials addr with the server's packets held back and returns once
	// a probe has left as early data.
	dialHeld := func(what string, addr net.Addr) (*quic.Conn, *heldPacketConn) {
		t.Helper()
		socket := newHeldPacketConn(t)
		tr := &quic.Transport{Conn: socket}
		t.Cleanup(func() {
			socket.release()
			_ = tr.Close()
			_ = socket.Close()
		})
		conn, err := tr.DialEarly(ctx, addr, client, qcfg)
		if err != nil {
			t.Fatalf("%s: the client offered no early data: %v", what, err)
		}
		writeProbe(what, conn, earlyFrom)
		select {
		case <-socket.earlySent:
		case <-ctx.Done():
			t.Fatalf("%s: the probe did not leave as early data", what)
		}
		return conn, socket
	}

	first, err := quic.DialAddrEarly(ctx, standIn.Addr().String(), client, qcfg)
	if err != nil {
		t.Fatalf("first dial of the stand-in: %v", err)
	}
	defer func() { _ = first.CloseWithError(0, "done") }()
	awaitHandshake("first dial of the stand-in", first)
	awaitTicket("first dial")

	conn, socket := dialHeld("second dial of the stand-in", standIn.Addr())
	pollUntil(t, peerProofTestDeadline, 5*time.Millisecond,
		"control: the stand-in did not read the probe before the handshake completed",
		func() bool { return len(log.streams(t, proto.Heartbeat)) != 0 })
	socket.release()
	awaitHandshake("second dial of the stand-in", conn)
	if control := conn.ConnectionState(); !control.TLS.DidResume || !control.Used0RTT {
		t.Fatalf("control: resumed=%t used0RTT=%t, want both: the client does not offer them",
			control.TLS.DidResume, control.Used0RTT)
	}
	awaitTicket("second dial")

	conn, socket = dialHeld("dial of the node", node.tr.Addr())
	socket.release()
	awaitHandshake("dial of the node", conn)
	got := conn.ConnectionState()
	if got.TLS.DidResume {
		t.Error("the node resumed the TLS session")
	}
	if got.Used0RTT {
		t.Error("the node accepted early data")
	}

	// The node delivers the same message sent after the handshake. Stop waits
	// for its receivers, so nothing is delivered after the check.
	if conn, err = conn.NextConnection(ctx); err != nil {
		t.Fatalf("dial of the node: continue after the handshake: %v", err)
	}
	writeProbe("dial of the node", conn, lateFrom)
	pollUntil(t, peerProofTestDeadline, 5*time.Millisecond,
		"the node did not deliver the probe written after the handshake",
		func() bool { return node.sendersSeen()[lateFrom] })
	if err := node.tr.Stop(); err != nil {
		t.Fatalf("stop the node: %v", err)
	}
	if node.sendersSeen()[earlyFrom] {
		t.Error("the node delivered the probe sent as early data")
	}
}
