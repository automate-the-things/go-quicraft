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
	"crypto/rand"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/registry"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// streamCloseWait bounds each wait for a QUIC state change in these tests.
const streamCloseWait = 5 * time.Second

// newTLSSource returns an unstarted transport on mtls whose TLS configuration
// the tests below use for a bare QUIC listener and a bare QUIC dialer.
func newTLSSource(t *testing.T, mtls *MTLSConfig) *QUICTransport {
	t.Helper()
	tr, err := NewQUICTransport(Config{
		ListenAddress: "127.0.0.1:0",
		DeploymentID:  42,
		MTLSConfig:    mtls,
	}, newTestHandler(), registry.NewRegistry())
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}
	return tr
}

// waitDone fails the test unless done is closed within streamCloseWait.
func waitDone(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(streamCloseWait):
		t.Fatalf("timed out waiting for %s", what)
	}
}

// TestStreamCloseErrorWriteAfterResetAndClose pins the error a write returns
// on a stream the peer reset with QUICStreamErrFrameRejected when the peer has
// also closed the connection since: the stream's *quic.StreamError, which the
// send path reads as a frame rejection. quic-go v0.67.0 moved the stream's
// reset ahead of the connection's error only in the check a write makes after
// waiting, which a write reaches with both recorded only when both land while
// it waits; a write that starts, or one that is waiting, when the reset
// arrives returns the reset on v0.66.0 too. A write that is waiting when both
// land is TestStreamCloseErrorWaitingWriteResetAndClose; the send path's
// handling of either result is covered by TestStreamCloseErrorNextSendRedials
// and TestStreamCloseErrorWaitingSendRedials.
func TestStreamCloseErrorWriteAfterResetAndClose(t *testing.T) {
	src := newTLSSource(t, testMTLSConfig(t))
	ln, err := quic.ListenAddr("127.0.0.1:0", src.listenerTLS(), &quic.Config{
		HandshakeIdleTimeout: 3 * time.Second,
	})
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), streamCloseWait)
	defer cancel()
	cc := src.currentTLS().client.Clone()
	cc.ServerName = "127.0.0.1"
	conn, err := quic.DialAddr(ctx, ln.Addr().String(), cc, &quic.Config{
		HandshakeIdleTimeout: 3 * time.Second,
	})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.CloseWithError(0, "") }()

	str, err := conn.OpenStreamSync(ctx)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	if _, err := str.Write([]byte{1}); err != nil {
		t.Fatalf("first write: %v", err)
	}

	peerConn, err := ln.Accept(ctx)
	if err != nil {
		t.Fatalf("accept: %v", err)
	}
	peerStr, err := peerConn.AcceptStream(ctx)
	if err != nil {
		t.Fatalf("accept stream: %v", err)
	}
	if _, err := io.ReadFull(peerStr, make([]byte, 1)); err != nil {
		t.Fatalf("peer read: %v", err)
	}

	peerStr.CancelRead(QUICStreamErrFrameRejected)
	waitDone(t, str.Context().Done(), "the sender's stream context to end after the reset")
	_ = peerConn.CloseWithError(0, "")
	waitDone(t, conn.Context().Done(), "the sender's connection context to end after the close")

	_, err = str.Write([]byte{2})
	if err == nil {
		t.Fatal("write on a reset stream of a closed connection succeeded")
	}
	if !isPeerFrameRejection(err) {
		t.Fatalf("write error %v (%T) is not a peer frame rejection", err, err)
	}
}

// frameArrival is one whole frame a rawFrameListener read.
type frameArrival struct {
	connSeq int64
	conn    *quic.Conn
	stream  *quic.Stream
}

// rawFrameListener is a bare QUIC listener that reads the transport's frames
// on every stream of every connection and reports each one, numbering the
// connections in the order they were accepted, from 1.
//
// stallAt stops the reads: the next frame longer than stallAt bytes whose
// header arrives after it is set is read only up to stallAt bytes of its
// payload, reported on stalled, and then left unread until its connection ends.
type rawFrameListener struct {
	ln       *quic.Listener
	arrivals chan frameArrival
	stalled  chan frameArrival
	stallAt  atomic.Int64
	conns    atomic.Int64
}

func newRawFrameListener(t *testing.T, src *QUICTransport) *rawFrameListener {
	t.Helper()
	return newRawFrameListenerWindow(t, src, 0)
}

// newRawFrameListenerWindow is newRawFrameListener with every stream's
// receive window fixed at window bytes; 0 keeps quic-go's default.
func newRawFrameListenerWindow(t *testing.T, src *QUICTransport, window uint64) *rawFrameListener {
	t.Helper()
	ln, err := quic.ListenAddr("127.0.0.1:0", src.listenerTLS(), &quic.Config{
		HandshakeIdleTimeout:       3 * time.Second,
		InitialStreamReceiveWindow: window,
		MaxStreamReceiveWindow:     window,
	})
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	r := &rawFrameListener{
		ln:       ln,
		arrivals: make(chan frameArrival, 64),
		stalled:  make(chan frameArrival, 1),
	}
	t.Cleanup(func() { _ = ln.Close() })
	go r.acceptConns()
	return r
}

func (r *rawFrameListener) acceptConns() {
	for {
		conn, err := r.ln.Accept(context.Background())
		if err != nil {
			return
		}
		seq := r.conns.Add(1)
		go func() {
			for {
				str, err := conn.AcceptStream(context.Background())
				if err != nil {
					return
				}
				go r.readFrames(seq, conn, str)
			}
		}()
	}
}

func (r *rawFrameListener) readFrames(seq int64, conn *quic.Conn, str *quic.Stream) {
	for {
		length, _, err := ReadFrameHeader(str)
		if err != nil {
			return
		}
		if stallAt := r.stallAt.Load(); stallAt > 0 && int64(length) > stallAt &&
			r.stallAt.CompareAndSwap(stallAt, 0) {
			if _, err := io.ReadFull(str, make([]byte, stallAt)); err != nil {
				return
			}
			r.stalled <- frameArrival{connSeq: seq, conn: conn, stream: str}
			<-conn.Context().Done()
			return
		}
		if _, err := io.CopyN(io.Discard, str, int64(length)); err != nil {
			return
		}
		select {
		case r.arrivals <- frameArrival{connSeq: seq, conn: conn, stream: str}:
		default:
		}
	}
}

// next returns the next frame read on connection seq, skipping frames on
// other connections, or fails the test after timeout.
func (r *rawFrameListener) next(t *testing.T, seq int64, timeout time.Duration) frameArrival {
	t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case a := <-r.arrivals:
			if a.connSeq == seq {
				return a
			}
		case <-deadline:
			t.Fatalf("no frame arrived on connection %d within %v (connections accepted: %d)",
				seq, timeout, r.conns.Load())
			return frameArrival{}
		}
	}
}

// pooledStream returns the sender's pooled stream for the key a send on
// shardID uses, or nil.
func pooledStream(tr *QUICTransport, target string, shardID uint64, isHeartbeat bool) *quic.Stream {
	idx := tr.streamIndexFor(shardID, isHeartbeat)
	shard := &tr.streamShards[idx&(streamShardCount-1)]
	shard.mu.RLock()
	defer shard.mu.RUnlock()
	return shard.streams[streamKey{target: target, idx: idx}]
}

// TestStreamCloseErrorNextSendRedials checks that once the peer has reset the
// pooled stream with QUICStreamErrFrameRejected and then closed the
// connection, the next send to that target dials a second connection and its
// frame arrives well inside the write deadline, on the data path and on the
// heartbeat path. It must hold whichever error the quic-go version returns
// from a write on that stream (see TestStreamCloseErrorWriteAfterResetAndClose).
func TestStreamCloseErrorNextSendRedials(t *testing.T) {
	cases := []struct {
		name        string
		isHeartbeat bool
		deadline    time.Duration
		msg         proto.Message
	}{
		{
			name:     "data",
			deadline: sendWriteDeadline,
			msg:      proto.Message{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 1},
		},
		{
			name:        "heartbeat",
			isHeartbeat: true,
			deadline:    heartbeatWriteDeadline,
			msg:         proto.Message{Type: proto.Heartbeat, ShardID: 1, From: 1, To: 2, Term: 1},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mtls := testMTLSConfig(t)
			src := newTLSSource(t, mtls)
			peer := newRawFrameListener(t, src)
			target := peer.ln.Addr().String()

			reg := registry.NewRegistry()
			sender, err := NewQUICTransport(Config{
				ListenAddress: "127.0.0.1:0",
				DeploymentID:  42,
				MTLSConfig:    mtls,
			}, newTestHandler(), reg)
			if err != nil {
				t.Fatalf("NewQUICTransport(sender) failed: %v", err)
			}
			if err := sender.Start(); err != nil {
				t.Fatalf("sender.Start failed: %v", err)
			}
			defer func() { _ = sender.Stop() }()
			reg.Register(1, 2, target)

			sender.Send([]proto.Message{tc.msg})
			first := peer.next(t, 1, streamCloseWait)

			str := pooledStream(sender, target, tc.msg.ShardID, tc.isHeartbeat)
			if str == nil {
				t.Fatal("the first send left no pooled stream")
			}
			conn, ok := pooledConn(sender, target)
			if !ok {
				t.Fatal("the first send left no pooled connection")
			}

			first.stream.CancelRead(QUICStreamErrFrameRejected)
			waitDone(t, str.Context().Done(), "the pooled stream's context to end after the reset")
			_ = first.conn.CloseWithError(0, "")
			waitDone(t, conn.Context().Done(), "the pooled connection's context to end after the close")

			start := time.Now()
			sender.Send([]proto.Message{tc.msg})
			peer.next(t, 2, tc.deadline/2)
			t.Logf("frame on the second connection after %v", time.Since(start))
		})
	}
}

// stallWindow is the stream receive window of the peers in the waiting-write
// tests below, and largeWrite a write far past it, so the writer runs out of
// flow-control credit and waits.
const (
	stallWindow = 16 << 10
	largeWrite  = 256 << 10
)

// closeErrorKind names which of the two errors a write on a stream the peer
// reset with QUICStreamErrFrameRejected and then closed the connection of
// returned, or "" for any other result.
func closeErrorKind(err error) string {
	var appErr *quic.ApplicationError
	switch {
	case isPeerFrameRejection(err):
		return "the stream's reset"
	case errors.As(err, &appErr) && appErr.Remote:
		return "the connection's close"
	default:
		return ""
	}
}

// TestStreamCloseErrorWaitingWriteResetAndClose starts a write far larger
// than the peer's stream receive window to a peer that has read one window
// and reads no more, so the write is waiting for flow-control credit; the
// peer then resets the stream with QUICStreamErrFrameRejected and closes the
// connection at once. The write must return within its deadline with the
// stream's *quic.StreamError or the connection's *quic.ApplicationError:
// quic-go v0.67.0 checks the reset first when it wakes, and either may arrive
// first, so both are correct.
func TestStreamCloseErrorWaitingWriteResetAndClose(t *testing.T) {
	src := newTLSSource(t, testMTLSConfig(t))
	ln, err := quic.ListenAddr("127.0.0.1:0", src.listenerTLS(), &quic.Config{
		HandshakeIdleTimeout:       3 * time.Second,
		InitialStreamReceiveWindow: stallWindow,
		MaxStreamReceiveWindow:     stallWindow,
	})
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), streamCloseWait)
	defer cancel()
	cc := src.currentTLS().client.Clone()
	cc.ServerName = "127.0.0.1"
	conn, err := quic.DialAddr(ctx, ln.Addr().String(), cc, &quic.Config{
		HandshakeIdleTimeout: 3 * time.Second,
	})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.CloseWithError(0, "") }()

	str, err := conn.OpenStreamSync(ctx)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	deadline := time.Now().Add(streamCloseWait)
	if err := str.SetWriteDeadline(deadline); err != nil {
		t.Fatalf("set write deadline: %v", err)
	}
	type writeResult struct {
		err error
		at  time.Time
	}
	written := make(chan writeResult, 1)
	go func() {
		_, err := str.Write(make([]byte, largeWrite))
		written <- writeResult{err: err, at: time.Now()}
	}()

	peerConn, err := ln.Accept(ctx)
	if err != nil {
		t.Fatalf("accept: %v", err)
	}
	peerStr, err := peerConn.AcceptStream(ctx)
	if err != nil {
		t.Fatalf("accept stream: %v", err)
	}
	// One window read: the writer can have been given at most one more, far
	// short of largeWrite, so its write is waiting from here on.
	if _, err := io.ReadFull(peerStr, make([]byte, stallWindow)); err != nil {
		t.Fatalf("peer read: %v", err)
	}

	peerStr.CancelRead(QUICStreamErrFrameRejected)
	_ = peerConn.CloseWithError(0, "")

	var res writeResult
	select {
	case res = <-written:
	case <-time.After(2 * streamCloseWait):
		t.Fatal("the waiting write never returned")
	}
	if !res.at.Before(deadline) {
		t.Fatalf("the waiting write returned %s after its deadline: %v", res.at.Sub(deadline), res.err)
	}
	err = res.err
	if err == nil {
		t.Fatal("a waiting write on a reset stream of a closed connection succeeded")
	}
	kind := closeErrorKind(err)
	if kind == "" {
		t.Fatalf("waiting write error %v (%T) is neither the stream's reset nor the connection's close", err, err)
	}
	t.Logf("the waiting write returned %s: %v", kind, err)
}

// TestStreamCloseErrorWaitingSendRedials checks the send path with a write
// that is waiting: a send of a frame far past the peer's stream receive
// window waits on the pooled stream, the peer resets that stream with
// QUICStreamErrFrameRejected and closes the connection at once, and the send
// must return well inside its write deadline with the pooled stream dropped;
// the next send to that target then dials a second connection and its frame
// arrives inside the write deadline, on the data path and on the heartbeat
// path, whichever error the waiting write returned (see
// TestStreamCloseErrorWaitingWriteResetAndClose).
func TestStreamCloseErrorWaitingSendRedials(t *testing.T) {
	small := proto.Message{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 1}
	beat := proto.Message{Type: proto.Heartbeat, ShardID: 1, From: 1, To: 2, Term: 1}
	beats := make([]proto.Message, largeWrite/proto.HeartbeatMessageSize)
	for i := range beats {
		beats[i] = beat
	}
	// Random bytes, so that a compressing send path cannot shrink the frame
	// below the window.
	cmd := make([]byte, largeWrite)
	if _, err := rand.Read(cmd); err != nil {
		t.Fatalf("rand: %v", err)
	}
	large := small
	large.Entries = []proto.Entry{{Index: 1, Term: 1, Cmd: cmd}}
	cases := []struct {
		name        string
		isHeartbeat bool
		deadline    time.Duration
		msg         proto.Message
		sendLarge   func(tr *QUICTransport, target string)
	}{
		{
			name:     "data",
			deadline: sendWriteDeadline,
			msg:      small,
			sendLarge: func(tr *QUICTransport, target string) {
				tr.sendBatch(target, []proto.Message{large})
			},
		},
		{
			name:        "heartbeat",
			isHeartbeat: true,
			deadline:    heartbeatWriteDeadline,
			msg:         beat,
			sendLarge: func(tr *QUICTransport, target string) {
				tr.sendHeartbeatBatch(target, "", beats)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mtls := testMTLSConfig(t)
			src := newTLSSource(t, mtls)
			peer := newRawFrameListenerWindow(t, src, stallWindow)
			target := peer.ln.Addr().String()

			reg := registry.NewRegistry()
			sender, err := NewQUICTransport(Config{
				ListenAddress: "127.0.0.1:0",
				DeploymentID:  42,
				MTLSConfig:    mtls,
			}, newTestHandler(), reg)
			if err != nil {
				t.Fatalf("NewQUICTransport(sender) failed: %v", err)
			}
			if err := sender.Start(); err != nil {
				t.Fatalf("sender.Start failed: %v", err)
			}
			defer func() { _ = sender.Stop() }()
			reg.Register(1, 2, target)

			sender.Send([]proto.Message{tc.msg})
			first := peer.next(t, 1, streamCloseWait)
			str := pooledStream(sender, target, tc.msg.ShardID, tc.isHeartbeat)
			if str == nil {
				t.Fatal("the first send left no pooled stream")
			}
			conn, ok := pooledConn(sender, target)
			if !ok {
				t.Fatal("the first send left no pooled connection")
			}

			peer.stallAt.Store(stallWindow)
			sent := make(chan struct{})
			sendStart := time.Now()
			go func() {
				defer close(sent)
				tc.sendLarge(sender, target)
			}()
			var stalled frameArrival
			select {
			case stalled = <-peer.stalled:
			case <-time.After(streamCloseWait):
				t.Fatal("the large frame never reached the peer")
			}
			if stalled.stream != first.stream {
				t.Fatal("the large frame did not go on the pooled stream")
			}

			select {
			case <-sent:
				t.Fatalf("the large send returned after %v, before the reset: its write was not waiting", time.Since(sendStart))
			default:
			}
			reset := time.Now()
			stalled.stream.CancelRead(QUICStreamErrFrameRejected)
			_ = stalled.conn.CloseWithError(0, "")
			select {
			case <-sent:
			case <-time.After(tc.deadline / 2):
				t.Fatalf("the waiting send did not return within %v of the reset", tc.deadline/2)
			}
			if took := time.Since(sendStart); took >= tc.deadline {
				t.Fatalf("the waiting send returned %v after it started, at or past its write deadline %v", took, tc.deadline)
			}
			if pooledStream(sender, target, tc.msg.ShardID, tc.isHeartbeat) == str {
				t.Fatal("the waiting send's failure left its stream pooled")
			}
			if c, ok := pooledConn(sender, target); ok && c == conn {
				t.Logf("the waiting send returned after %v; its connection is still pooled, so the write returned the stream's reset", time.Since(reset))
			} else {
				t.Logf("the waiting send returned after %v; its connection is gone already (either error)", time.Since(reset))
			}
			waitDone(t, conn.Context().Done(), "the pooled connection's context to end after the close")

			start := time.Now()
			sender.Send([]proto.Message{tc.msg})
			peer.next(t, 2, tc.deadline)
			t.Logf("frame on the second connection after %v", time.Since(start))
		})
	}
}
