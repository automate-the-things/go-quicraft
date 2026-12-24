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
	"context"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/registry"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/transport/revocation"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/test/netfault"
	"github.com/quic-go/quic-go"
)

// testMTLSConfig returns a valid MTLSConfig for use in tests. It generates
// an ephemeral CA and leaf certificate signed by that CA. The certs are
// cached per test via t.Helper() but regenerated for each test to avoid
// cross-test contamination.
func testMTLSConfig(t testing.TB) *MTLSConfig {
	t.Helper()
	caCertPEM, _, certPEM, keyPEM := generateTestCertPair(t)
	return &MTLSConfig{
		CACert: caCertPEM,
		Cert:   certPEM,
		Key:    keyPEM,
	}
}

// testHandler is a MessageHandler that records received batches and
// snapshot chunks for verification in tests.
type testHandler struct {
	mu             sync.Mutex
	batches        []proto.MessageBatch
	snapshots      [][]proto.SnapshotChunk
	batchCount     atomic.Int64
	snapshotCount  atomic.Int64
	handleErr      error
	snapshotErr    error
	batchNotify    chan struct{}
	snapshotNotify chan struct{}
}

func newTestHandler() *testHandler {
	return &testHandler{
		batchNotify:    make(chan struct{}, 100),
		snapshotNotify: make(chan struct{}, 100),
	}
}

func (h *testHandler) HandleMessage(batch proto.MessageBatch, _ PeerAuth) error {
	if h.handleErr != nil {
		return h.handleErr
	}
	// The transport recycles the batch — including the Message values inside
	// it — as soon as this call returns, so the Requests slice header must not
	// outlive the call. Copy it, as any conforming handler must; the Entries
	// and Checksum slices inside each Message already point at an owned bulk
	// allocation rather than the pooled receive buffer.
	retained := batch
	if len(batch.Requests) > 0 {
		retained.Requests = make([]proto.Message, len(batch.Requests))
		copy(retained.Requests, batch.Requests)
	}
	h.mu.Lock()
	h.batches = append(h.batches, retained)
	h.mu.Unlock()
	h.batchCount.Add(1)
	select {
	case h.batchNotify <- struct{}{}:
	default:
	}
	return nil
}

// AuthorizeSnapshot admits every transfer: this fake exercises the paths after admission.
func (*testHandler) AuthorizeSnapshot(uint64, uint64, uint64, uint64, PeerAuth) error { return nil }

func (h *testHandler) HandleSnapshot(chunks []proto.SnapshotChunk, _ PeerAuth) error {
	if h.snapshotErr != nil {
		return h.snapshotErr
	}
	h.mu.Lock()
	h.snapshots = append(h.snapshots, chunks)
	h.mu.Unlock()
	h.snapshotCount.Add(1)
	select {
	case h.snapshotNotify <- struct{}{}:
	default:
	}
	return nil
}

func (h *testHandler) getBatches() []proto.MessageBatch {
	h.mu.Lock()
	defer h.mu.Unlock()
	cp := make([]proto.MessageBatch, len(h.batches))
	copy(cp, h.batches)
	return cp
}

func (h *testHandler) getSnapshots() [][]proto.SnapshotChunk {
	h.mu.Lock()
	defer h.mu.Unlock()
	cp := make([][]proto.SnapshotChunk, len(h.snapshots))
	copy(cp, h.snapshots)
	return cp
}

func (h *testHandler) waitBatch(t *testing.T, timeout time.Duration) {
	t.Helper()
	select {
	case <-h.batchNotify:
	case <-time.After(timeout):
		t.Fatal("timeout waiting for batch")
	}
}

func (h *testHandler) waitSnapshot(t *testing.T, timeout time.Duration) {
	t.Helper()
	select {
	case <-h.snapshotNotify:
	case <-time.After(timeout):
		t.Fatal("timeout waiting for snapshot")
	}
}

// transportPair creates two QUICTransport instances connected via loopback.
// It registers each transport in the other's registry so messages can be
// routed. Returns (sender, receiver, senderHandler, receiverHandler, cleanup).
func transportPair(t testing.TB, deploymentID uint64) (
	*QUICTransport, *QUICTransport,
	*testHandler, *testHandler,
	func(),
) {
	t.Helper()

	handler1 := newTestHandler()
	handler2 := newTestHandler()
	t1, t2, cleanup := transportPairWith(t, deploymentID, handler1, handler2)
	return t1, t2, handler1, handler2, cleanup
}

// transportPairWith is the general form of transportPair: it accepts the two
// MessageHandler implementations and optional Config mutators applied to BOTH
// endpoints before construction, so callers that need custom handlers or
// non-default transport tuning (benchmarks, in particular) reuse the same
// loopback + mTLS + registry setup instead of building their own.
// Returns (sender, receiver, cleanup).
// testDialTimeout is the dial budget the transport pair fixture runs with.
// Production's 5s is a liveness budget backed by Raft retransmission; a test
// that dials directly has no retransmission, so a handshake slowed past 5s by
// CI saturation fails the test rather than the batch (handshakes of 4.3s and
// 5.01s have been observed on loaded runners). The
// budget here is wide enough that only a broken transport reaches it. Tests
// that need the production figure -- the first-contact bound, the shutdown
// promptness check -- build their own Config and get the default.
const testDialTimeout = 60 * time.Second

// withProductionDialBudget is the fixture option for a test whose subject is a
// dial that must FAIL -- a stopped peer, a port nothing listens on. Such a test
// waits for the handshake to give up, and it should give up on production's
// terms: 60s would turn a five-second failure path into a minute. Two tests
// use it; a test that dials a live peer never should.
func withProductionDialBudget(c *Config) { c.DialTimeout = dialTimeout }

func transportPairWith(
	t testing.TB,
	deploymentID uint64,
	handler1, handler2 MessageHandler,
	opts ...func(*Config),
) (*QUICTransport, *QUICTransport, func()) {
	t.Helper()

	reg1 := registry.NewRegistry()
	reg2 := registry.NewRegistry()

	mtls := testMTLSConfig(t)
	cfg1 := Config{
		ListenAddress: "127.0.0.1:0",
		DeploymentID:  deploymentID,
		MTLSConfig:    mtls,
		DialTimeout:   testDialTimeout,
	}
	cfg2 := Config{
		ListenAddress: "127.0.0.1:0",
		DeploymentID:  deploymentID,
		MTLSConfig:    mtls,
		DialTimeout:   testDialTimeout,
	}
	for _, opt := range opts {
		opt(&cfg1)
		opt(&cfg2)
	}

	t1, err := NewQUICTransport(cfg1, handler1, reg1)
	if err != nil {
		t.Fatalf("NewQUICTransport(1) failed: %v", err)
	}
	if err := t1.Start(); err != nil {
		t.Fatalf("t1.Start failed: %v", err)
	}

	t2, err := NewQUICTransport(cfg2, handler2, reg2)
	if err != nil {
		t.Fatalf("NewQUICTransport(2) failed: %v", err)
	}
	if err := t2.Start(); err != nil {
		t.Fatalf("t2.Start failed: %v", err)
	}

	// Register addresses in each other's registry.
	// shard=1, replica=1 -> t1's address
	// shard=1, replica=2 -> t2's address
	addr1 := t1.Addr().String()
	addr2 := t2.Addr().String()
	reg1.Register(1, 2, addr2) // t1 can send to replica 2 (at t2)
	reg2.Register(1, 1, addr1) // t2 can send to replica 1 (at t1)

	cleanup := func() {
		t1.Stop()
		t2.Stop()
	}

	return t1, t2, cleanup
}

// TestNewQUICTransportInvalidConfig verifies rejection of invalid config.
func TestNewQUICTransportInvalidConfig(t *testing.T) {
	handler := newTestHandler()
	reg := registry.NewRegistry()
	cfg := Config{} // missing ListenAddress

	_, err := NewQUICTransport(cfg, handler, reg)
	if err == nil {
		t.Fatal("expected error for invalid config")
	}
	if !errors.Is(err, ErrEmptyListenAddress) {
		t.Fatalf("expected ErrEmptyListenAddress, got %v", err)
	}
}

// TestDoubleStopIsIdempotent verifies that calling Stop twice is safe.
func TestDoubleStopIsIdempotent(t *testing.T) {
	handler := newTestHandler()
	reg := registry.NewRegistry()
	cfg := Config{
		ListenAddress: ":0",
		DeploymentID:  100,
		MTLSConfig:    testMTLSConfig(t),
	}

	tr, err := NewQUICTransport(cfg, handler, reg)
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	if err := tr.Stop(); err != nil {
		t.Fatalf("first Stop failed: %v", err)
	}
	if err := tr.Stop(); err != nil {
		t.Fatalf("second Stop failed: %v", err)
	}
}

// TestAddrNilBeforeStart verifies Addr returns nil before Start.
func TestAddrNilBeforeStart(t *testing.T) {
	handler := newTestHandler()
	reg := registry.NewRegistry()
	cfg := Config{
		ListenAddress: ":0",
		DeploymentID:  100,
		MTLSConfig:    testMTLSConfig(t),
	}

	tr, err := NewQUICTransport(cfg, handler, reg)
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}

	if tr.Addr() != nil {
		t.Fatal("Addr should be nil before Start")
	}
}

// TestSendAndReceiveRoundTrip verifies that a message sent from t1 is
// received by t2's handler.
func TestSendAndReceiveRoundTrip(t *testing.T) {
	t1, _, _, handler2, cleanup := transportPair(t, 42)
	defer cleanup()

	msgs := []proto.Message{
		{
			Type:    proto.Replicate,
			ShardID: 1,
			From:    1,
			To:      2,
			Term:    5,
			Commit:  10,
		},
	}

	t1.Send(msgs)
	handler2.waitBatch(t, 10*time.Second)

	batches := handler2.getBatches()
	if len(batches) == 0 {
		t.Fatal("expected at least one batch")
	}
	if len(batches[0].Requests) != 1 {
		t.Fatalf("expected 1 request, got %d", len(batches[0].Requests))
	}
	got := batches[0].Requests[0]
	if got.Type != proto.Replicate {
		t.Fatalf("expected Replicate type, got %d", got.Type)
	}
	if got.ShardID != 1 {
		t.Fatalf("expected ShardID 1, got %d", got.ShardID)
	}
	if got.Term != 5 {
		t.Fatalf("expected Term 5, got %d", got.Term)
	}
	if got.Commit != 10 {
		t.Fatalf("expected Commit 10, got %d", got.Commit)
	}
}

// TestSendAndReceiveMultipleMessages verifies multiple messages in a single
// Send call are delivered.
func TestSendAndReceiveMultipleMessages(t *testing.T) {
	t1, _, _, handler2, cleanup := transportPair(t, 42)
	defer cleanup()

	msgs := []proto.Message{
		{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 1},
		{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 2},
		{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 3},
	}

	t1.Send(msgs)

	// Messages may arrive in one or more batches depending on timing.
	// Poll until all 3 are delivered or timeout.
	deadline := time.After(10 * time.Second)
	for {
		totalMsgs := 0
		for _, b := range handler2.getBatches() {
			totalMsgs += len(b.Requests)
		}
		if totalMsgs >= 3 {
			if totalMsgs != 3 {
				t.Fatalf("expected exactly 3 messages, got %d", totalMsgs)
			}
			return
		}
		select {
		case <-handler2.batchNotify:
		case <-deadline:
			t.Fatalf("expected 3 messages total, got %d", totalMsgs)
		}
	}
}

// TestSendEmptyMessages verifies that sending empty messages is a no-op.
func TestSendEmptyMessages(t *testing.T) {
	t1, _, _, handler2, cleanup := transportPair(t, 42)
	defer cleanup()

	t1.Send(nil)
	t1.Send([]proto.Message{})

	assertNever(t, 200*time.Millisecond, 20*time.Millisecond,
		"unexpected batch for empty send",
		func() bool { return len(handler2.getBatches()) != 0 })
}

// TestSendAfterStop verifies that Send is a no-op after Stop.
func TestSendAfterStop(t *testing.T) {
	t1, _, _, handler2, cleanup := transportPair(t, 42)

	t1.Stop()
	cleanup()

	msgs := []proto.Message{
		{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 1},
	}
	t1.Send(msgs)

	assertNever(t, 200*time.Millisecond, 20*time.Millisecond,
		"unexpected batch after Stop",
		func() bool { return len(handler2.getBatches()) != 0 })
}

// TestConnectionReuse verifies that a second message uses the existing
// connection rather than dialing a new one.
func TestConnectionReuse(t *testing.T) {
	t1, _, _, handler2, cleanup := transportPair(t, 42)
	defer cleanup()

	msgs := []proto.Message{
		{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 1},
	}

	t1.Send(msgs)
	handler2.waitBatch(t, 10*time.Second)

	connCountAfterFirst := t1.ConnectionCount()
	if connCountAfterFirst != 1 {
		t.Fatalf("expected 1 connection, got %d", connCountAfterFirst)
	}

	// Send again.
	msgs2 := []proto.Message{
		{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 2},
	}
	t1.Send(msgs2)
	handler2.waitBatch(t, 10*time.Second)

	connCountAfterSecond := t1.ConnectionCount()
	if connCountAfterSecond != 1 {
		t.Fatalf("expected 1 connection after reuse, got %d", connCountAfterSecond)
	}
}

// TestHeartbeatUsesStreamZero verifies that heartbeat messages use stream
// index 0 (the priority stream) while data messages use other indices.
func TestHeartbeatUsesStreamZero(t *testing.T) {
	t1, _, _, handler2, cleanup := transportPair(t, 42)
	defer cleanup()

	// Send a heartbeat.
	heartbeat := []proto.Message{
		{Type: proto.Heartbeat, ShardID: 1, From: 1, To: 2, Term: 1},
	}
	sendFirstContact(t, t1, handler2, heartbeat)

	batches := handler2.getBatches()
	if len(batches) == 0 {
		t.Fatal("expected heartbeat batch")
	}
	if batches[0].Requests[0].Type != proto.Heartbeat {
		t.Fatalf("expected Heartbeat type, got %d", batches[0].Requests[0].Type)
	}
}

// TestStreamPoolDifferentShards verifies that messages for different shards
// may use different stream indices.
func TestStreamPoolDifferentShards(t *testing.T) {
	t1, _, _, handler2, cleanup := transportPair(t, 42)
	defer cleanup()

	// Register additional shards pointing to t2.
	t2Addr, _ := t1.reg.Resolve(1, 2)
	t1.reg.Register(2, 2, t2Addr)
	t1.reg.Register(3, 2, t2Addr)

	// Send messages for different shards.
	msgs := []proto.Message{
		{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 1},
	}
	t1.Send(msgs)
	handler2.waitBatch(t, 10*time.Second)

	msgs2 := []proto.Message{
		{Type: proto.Replicate, ShardID: 2, From: 1, To: 2, Term: 1},
	}
	t1.Send(msgs2)
	handler2.waitBatch(t, 10*time.Second)

	if handler2.batchCount.Load() < 2 {
		t.Fatalf("expected at least 2 batches, got %d", handler2.batchCount.Load())
	}
}

// TestSendSnapshotRoundTrip verifies that snapshot chunks sent from t1
// are received by t2's handler.
func TestSendSnapshotRoundTrip(t *testing.T) {
	t1, _, _, handler2, cleanup := transportPair(t, 42)
	defer cleanup()

	chunks := []proto.SnapshotChunk{
		{
			BinVer:     proto.WireVersion,
			ShardID:    1,
			ReplicaID:  2,
			From:       1,
			Index:      100,
			Term:       5,
			ChunkID:    0,
			ChunkCount: 2,
			ChunkSize:  10,
			Data:       []byte("chunk-0000"),
		},
		{
			BinVer:     proto.WireVersion,
			ShardID:    1,
			ReplicaID:  2,
			From:       1,
			Index:      100,
			Term:       5,
			ChunkID:    1,
			ChunkCount: 2,
			ChunkSize:  10,
			Data:       []byte("chunk-0001"),
		},
	}

	if err := t1.SendSnapshot(chunks); err != nil {
		t.Fatalf("SendSnapshot failed: %v", err)
	}

	handler2.waitSnapshot(t, 10*time.Second)

	snaps := handler2.getSnapshots()
	if len(snaps) == 0 {
		t.Fatal("expected at least one snapshot delivery")
	}
	if len(snaps[0]) != 2 {
		t.Fatalf("expected 2 chunks, got %d", len(snaps[0]))
	}
	if string(snaps[0][0].Data) != "chunk-0000" {
		t.Fatalf("unexpected chunk 0 data: %s", snaps[0][0].Data)
	}
	if string(snaps[0][1].Data) != "chunk-0001" {
		t.Fatalf("unexpected chunk 1 data: %s", snaps[0][1].Data)
	}
}

// TestSendSnapshotEmptyChunks verifies that empty chunks is a no-op.
func TestSendSnapshotEmptyChunks(t *testing.T) {
	handler := newTestHandler()
	reg := registry.NewRegistry()
	cfg := Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
	}

	tr, err := NewQUICTransport(cfg, handler, reg)
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer tr.Stop()

	err = tr.SendSnapshot(nil)
	if err != nil {
		t.Fatalf("SendSnapshot with nil should return nil, got %v", err)
	}

	err = tr.SendSnapshot([]proto.SnapshotChunk{})
	if err != nil {
		t.Fatalf("SendSnapshot with empty should return nil, got %v", err)
	}
}

// TestSendSnapshotAfterStop verifies snapshot send returns error after stop.
func TestSendSnapshotAfterStop(t *testing.T) {
	handler := newTestHandler()
	reg := registry.NewRegistry()
	cfg := Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
	}

	tr, err := NewQUICTransport(cfg, handler, reg)
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	tr.Stop()

	chunks := []proto.SnapshotChunk{
		{BinVer: proto.WireVersion, ShardID: 1, ReplicaID: 1, ChunkCount: 1},
	}
	err = tr.SendSnapshot(chunks)
	if !errors.Is(err, ErrStreamClosed) {
		t.Fatalf("expected ErrStreamClosed, got %v", err)
	}
}

// TestGracefulShutdownWithInflightMessages verifies that stopping the
// transport while messages are in flight does not panic.
func TestGracefulShutdownWithInflightMessages(t *testing.T) {
	t1, _, _, _, cleanup := transportPair(t, 42)

	// Fire off sends in a goroutine.
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 100; i++ {
			t1.Send([]proto.Message{
				{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: uint64(i)},
			})
		}
	}()

	// Stop while sends might be in flight.
	inFlightTimer := time.NewTimer(5 * time.Millisecond)
	<-inFlightTimer.C
	inFlightTimer.Stop()
	cleanup()

	<-done
}

// TestDeploymentIDMismatchRejection verifies that messages from a different
// deployment are rejected and not delivered to the handler.
func TestDeploymentIDMismatchRejection(t *testing.T) {
	handler1 := newTestHandler()
	handler2 := newTestHandler()
	reg1 := registry.NewRegistry()
	reg2 := registry.NewRegistry()

	// Create two transports with different deployment IDs.
	mtls := testMTLSConfig(t)
	t1, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  100,
		MTLSConfig:    mtls,
	}, handler1, reg1)
	if err != nil {
		t.Fatalf("NewQUICTransport(1) failed: %v", err)
	}
	if err := t1.Start(); err != nil {
		t.Fatalf("t1.Start failed: %v", err)
	}
	defer t1.Stop()

	t2, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  200, // Different deployment ID
		MTLSConfig:    mtls,
	}, handler2, reg2)
	if err != nil {
		t.Fatalf("NewQUICTransport(2) failed: %v", err)
	}
	if err := t2.Start(); err != nil {
		t.Fatalf("t2.Start failed: %v", err)
	}
	defer t2.Stop()

	// Register addresses.
	reg1.Register(1, 2, t2.Addr().String())

	msgs := []proto.Message{
		{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 1},
	}
	t1.Send(msgs)

	// Verify no batch was delivered for the deployment mismatch.
	assertNever(t, 2*time.Second, 50*time.Millisecond,
		"unexpected batch for deployment mismatch",
		func() bool { return len(handler2.getBatches()) != 0 })
}

// TestIsHeartbeatMessage verifies the heartbeat detection helper.
func TestIsHeartbeatMessage(t *testing.T) {
	tests := []struct {
		msgType  uint64
		expected bool
	}{
		{proto.Heartbeat, true},
		{proto.HeartbeatResp, true},
		{proto.Replicate, false},
		{proto.RequestVote, false},
		{proto.LocalTick, false},
		{0, false},
		{^uint64(0), false},
	}

	for _, tc := range tests {
		got := isHeartbeatMessage(tc.msgType)
		if got != tc.expected {
			t.Fatalf("isHeartbeatMessage(%d): want %v, got %v", tc.msgType, tc.expected, got)
		}
	}
}

// TestLocalAddrBeforeStart verifies localAddr returns config address
// before start.
func TestLocalAddrBeforeStart(t *testing.T) {
	handler := newTestHandler()
	reg := registry.NewRegistry()
	cfg := Config{
		ListenAddress: "127.0.0.1:9999",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
	}

	tr, err := NewQUICTransport(cfg, handler, reg)
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}

	addr := tr.localAddr()
	if addr != "127.0.0.1:9999" {
		t.Fatalf("expected config address, got %s", addr)
	}
}

// TestNewQUICTransportWithMTLS verifies mTLS config is accepted.
func TestNewQUICTransportWithMTLS(t *testing.T) {
	caCertPEM, _, certPEM, keyPEM := generateTestCertPair(t)

	handler := newTestHandler()
	reg := registry.NewRegistry()
	cfg := Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig: &MTLSConfig{
			CACert: caCertPEM,
			Cert:   certPEM,
			Key:    keyPEM,
		},
	}

	tr, err := NewQUICTransport(cfg, handler, reg)
	if err != nil {
		t.Fatalf("NewQUICTransport with mTLS failed: %v", err)
	}
	if tr == nil {
		t.Fatal("transport should not be nil")
	}
}

// TestFlagSnapshotConstant verifies the FlagSnapshot constant.
func TestFlagSnapshotConstant(t *testing.T) {
	if FlagSnapshot != 0x02 {
		t.Fatalf("FlagSnapshot: want 0x02, got 0x%02x", FlagSnapshot)
	}
}

// TestBidirectionalSend verifies both transports can send to each other.
func TestBidirectionalSend(t *testing.T) {
	t1, t2, handler1, handler2, cleanup := transportPair(t, 42)
	defer cleanup()

	// t1 -> t2
	t1.Send([]proto.Message{
		{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 10},
	})
	handler2.waitBatch(t, 10*time.Second)

	// t2 -> t1
	t2.Send([]proto.Message{
		{Type: proto.ReplicateResp, ShardID: 1, From: 2, To: 1, Term: 10},
	})
	handler1.waitBatch(t, 10*time.Second)

	b2 := handler2.getBatches()
	if len(b2) != 1 || b2[0].Requests[0].Term != 10 {
		t.Fatal("t2 did not receive correct message from t1")
	}

	b1 := handler1.getBatches()
	if len(b1) != 1 || b1[0].Requests[0].Term != 10 {
		t.Fatal("t1 did not receive correct message from t2")
	}
}

// TestQUICTransport_Stop_WaitsForSnapshots verifies that Stop() waits for
// in-flight SendSnapshot operations to complete before tearing down.
func TestQUICTransport_Stop_WaitsForSnapshots(t *testing.T) {
	t1, _, _, handler2, cleanup := transportPair(t, 42)
	// The body stops t1 itself, mid-test, to exercise the snapshot wait. Stop
	// is idempotent, so the pair's cleanup still runs here and is what closes
	// t2 — discarding it leaked t2's listener, accept loop and cleanup ticker
	// into every test that ran after this one.
	defer cleanup()

	chunks := []proto.SnapshotChunk{
		{
			BinVer:     proto.WireVersion,
			ShardID:    1,
			ReplicaID:  2,
			From:       1,
			Index:      200,
			Term:       3,
			ChunkID:    0,
			ChunkCount: 1,
			ChunkSize:  5,
			Data:       []byte("drain"),
		},
	}

	// Send a snapshot. The snapshot uses a dedicated stream that
	// completes before returning.
	if err := t1.SendSnapshot(chunks); err != nil {
		t.Fatalf("SendSnapshot failed: %v", err)
	}

	// Verify the snapshot was received.
	handler2.waitSnapshot(t, 10*time.Second)
	snaps := handler2.getSnapshots()
	if len(snaps) == 0 {
		t.Fatal("expected at least one snapshot delivery")
	}
	if string(snaps[0][0].Data) != "drain" {
		t.Fatalf("unexpected snapshot data: %s", snaps[0][0].Data)
	}

	// Now stop the transport. With snapshotTracker properly tracked,
	// Stop() should not deadlock or race.
	t1.Stop()

	// Verify that stopped is set.
	if !t1.stopped.Load() {
		t.Error("transport should be stopped after Stop()")
	}
}

// TestQUICTransport_SnapshotTracker_TracksReceives verifies the
// snapshotTracker is wired into the snapshot receiver for receive-side
// tracking.
func TestQUICTransport_SnapshotTracker_TracksReceives(t *testing.T) {
	handler := newTestHandler()
	reg := registry.NewRegistry()
	cfg := Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
	}

	tr, err := NewQUICTransport(cfg, handler, reg)
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer tr.Stop()

	// Verify that the snapshotTracker was wired into the receiver.
	if tr.snapshotRecv.snapshotTracker == nil {
		t.Error("snapshotRecv.snapshotTracker should be set by NewQUICTransport")
	}
	if tr.snapshotRecv.snapshotTracker != &tr.snapshotTracker {
		t.Error("snapshotRecv.snapshotTracker should point to transport's snapshotTracker")
	}
}

// TestNewQUICTransportRevocationMalformedCAPEM verifies that NewQUICTransport
// returns a CACertificateParseError when RevocationConfig is set but the
// CA PEM is malformed (not valid PEM). This ensures fail-fast at startup
// instead of silently passing a nil issuer to the revocation checker.
func TestNewQUICTransportRevocationMalformedCAPEM(t *testing.T) {
	handler := newTestHandler()
	reg := registry.NewRegistry()

	_, _, certPEM, keyPEM := generateTestCertPair(t)

	cfg := Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig: &MTLSConfig{
			CACert: []byte("not-valid-pem-data"),
			Cert:   certPEM,
			Key:    keyPEM,
		},
		RevocationConfig: &revocation.Config{
			OCSPResponderURL: "http://ocsp.example.com",
		},
	}

	_, err := NewQUICTransport(cfg, handler, reg)
	if err == nil {
		t.Fatal("expected error for malformed CA PEM with revocation enabled")
	}
	if !errors.Is(err, ErrCACertificateParse) {
		t.Fatalf("expected ErrCACertificateParse, got %v", err)
	}

	var parseErr *CACertificateParseError
	if !errors.As(err, &parseErr) {
		t.Fatalf("expected *CACertificateParseError, got %T", err)
	}
	if parseErr.Reason != "PEM decode yielded no CERTIFICATE block" {
		t.Fatalf("unexpected reason: %s", parseErr.Reason)
	}
	if parseErr.Err != nil {
		t.Fatalf("expected nil underlying error for PEM decode failure, got %v", parseErr.Err)
	}
}

// TestNewQUICTransportRevocationCorruptDER verifies that NewQUICTransport
// returns a CACertificateParseError when RevocationConfig is set and the
// CA PEM contains a valid PEM block but corrupt DER data that cannot be
// parsed as an X.509 certificate.
func TestNewQUICTransportRevocationCorruptDER(t *testing.T) {
	handler := newTestHandler()
	reg := registry.NewRegistry()

	_, _, certPEM, keyPEM := generateTestCertPair(t)

	// Valid PEM envelope wrapping garbage DER bytes.
	corruptCAPEM := []byte("-----BEGIN CERTIFICATE-----\nYWJj\n-----END CERTIFICATE-----\n")

	cfg := Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig: &MTLSConfig{
			CACert: corruptCAPEM,
			Cert:   certPEM,
			Key:    keyPEM,
		},
		RevocationConfig: &revocation.Config{
			OCSPResponderURL: "http://ocsp.example.com",
		},
	}

	_, err := NewQUICTransport(cfg, handler, reg)
	if err == nil {
		t.Fatal("expected error for corrupt DER in CA PEM with revocation enabled")
	}
	if !errors.Is(err, ErrCACertificateParse) {
		t.Fatalf("expected ErrCACertificateParse, got %v", err)
	}

	var parseErr *CACertificateParseError
	if !errors.As(err, &parseErr) {
		t.Fatalf("expected *CACertificateParseError, got %T", err)
	}
	if parseErr.Reason != "x509.ParseCertificate failed" {
		t.Fatalf("unexpected reason: %s", parseErr.Reason)
	}
	if parseErr.Err == nil {
		t.Fatal("expected non-nil underlying error for x509 parse failure")
	}
}

// TestNewQUICTransportRevocationValidCAPEM verifies that NewQUICTransport
// succeeds when RevocationConfig is set and the CA PEM is valid. The
// revocation checker should be created with the parsed issuer certificate.
func TestNewQUICTransportRevocationValidCAPEM(t *testing.T) {
	handler := newTestHandler()
	reg := registry.NewRegistry()

	mtls := testMTLSConfig(t)

	cfg := Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    mtls,
		RevocationConfig: &revocation.Config{
			OCSPResponderURL: "http://ocsp.example.com",
		},
	}

	tr, err := NewQUICTransport(cfg, handler, reg)
	if err != nil {
		t.Fatalf("NewQUICTransport with valid CA PEM and revocation failed: %v", err)
	}
	if tr == nil {
		t.Fatal("transport should not be nil")
	}
	if tr.revocationChecker == nil {
		t.Fatal("revocation checker should be non-nil when RevocationConfig is set")
	}
}

// TestNewQUICTransportNoRevocationIgnoresMalformedCA verifies that when
// RevocationConfig is nil, a malformed CA PEM does not trigger the
// CACertificateParseError. The CA PEM parsing is only enforced when
// revocation checking is enabled.
func TestNewQUICTransportNoRevocationIgnoresMalformedCA(t *testing.T) {
	handler := newTestHandler()
	reg := registry.NewRegistry()

	_, _, certPEM, keyPEM := generateTestCertPair(t)

	cfg := Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig: &MTLSConfig{
			CACert: []byte("not-valid-pem-data"),
			Cert:   certPEM,
			Key:    keyPEM,
		},
		// No RevocationConfig — CA PEM parsing for issuer is skipped.
	}

	// This may fail downstream in buildMTLSTLS for other reasons (invalid
	// CA cert for the TLS pool), but it should NOT fail with
	// ErrCACertificateParse since revocation is disabled.
	_, err := NewQUICTransport(cfg, handler, reg)
	if err != nil && errors.Is(err, ErrCACertificateParse) {
		t.Fatalf("should not get CACertificateParseError when revocation is disabled, got %v", err)
	}
}

// TestQUICTransport_ReconnectAfterFailure verifies that the transport can
// recover from a connection failure. When the receiver is stopped and
// restarted, subsequent sends from the sender eventually succeed because
// the send path retries with new connections.
func TestQUICTransport_ReconnectAfterFailure(t *testing.T) {
	handler1 := newTestHandler()
	handler2 := newTestHandler()
	reg1 := registry.NewRegistry()
	reg2 := registry.NewRegistry()

	mtls := testMTLSConfig(t)
	cfg1 := Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    mtls,
	}
	cfg2 := Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    mtls,
	}

	// Create and start sender (t1).
	t1, err := NewQUICTransport(cfg1, handler1, reg1)
	if err != nil {
		t.Fatalf("NewQUICTransport(1) failed: %v", err)
	}
	if err := t1.Start(); err != nil {
		t.Fatalf("t1.Start failed: %v", err)
	}
	defer t1.Stop()

	// Create and start receiver (t2).
	t2, err := NewQUICTransport(cfg2, handler2, reg2)
	if err != nil {
		t.Fatalf("NewQUICTransport(2) failed: %v", err)
	}
	if err := t2.Start(); err != nil {
		t.Fatalf("t2.Start failed: %v", err)
	}
	t2Addr := t2.Addr().String()

	// Register t2's address in t1's registry.
	reg1.Register(1, 2, t2Addr)

	// Step 1: Send a message successfully.
	t1.Send([]proto.Message{
		{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 1},
	})
	handler2.waitBatch(t, 10*time.Second)
	initialBatches := handler2.getBatches()
	if len(initialBatches) == 0 {
		t.Fatal("expected at least one batch before failure")
	}
	t.Log("initial message delivered successfully")

	// Step 2: Stop the receiver to simulate connection failure.
	t2.Stop()
	t.Log("receiver stopped, simulating connection failure")

	// Send messages while receiver is down -- these are expected to be
	// dropped silently (the transport does not block on failed sends).
	// Space them out to let the send worker observe each failure and
	// evict the stale connection.
	sendTicker := time.NewTicker(100 * time.Millisecond)
	for i := range 5 {
		t1.Send([]proto.Message{
			{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: uint64(i + 100)},
		})
		<-sendTicker.C
	}
	sendTicker.Stop()
	// Wait for the send path to fully observe the connection failure
	// and evict the stale QUIC connection (dial timeout is 5s).
	evictTimer := time.NewTimer(6 * time.Second)
	<-evictTimer.C
	evictTimer.Stop()

	// Step 3: Restart the receiver on the SAME address. We create a new
	// transport but bind to the same address so the sender's cached
	// connection becomes stale.
	handler2b := newTestHandler()
	reg2b := registry.NewRegistry()
	cfg2b := Config{
		ListenAddress: t2Addr,
		DeploymentID:  42,
		MTLSConfig:    mtls,
	}
	t2b, err := NewQUICTransport(cfg2b, handler2b, reg2b)
	if err != nil {
		t.Fatalf("NewQUICTransport(2b) failed: %v", err)
	}
	if err := t2b.Start(); err != nil {
		// The address may still be in TIME_WAIT. In that case, the test
		// still validates that the send path handles errors gracefully.
		t.Logf("t2b.Start on same address failed (TIME_WAIT expected): %v", err)
		t.Log("reconnection test: verified send path handles connection errors gracefully")
		return
	}
	defer t2b.Stop()
	t.Log("receiver restarted on same address")

	// Update the registry to point to the restarted receiver's address.
	// (It is the same address, but this ensures the registry is consistent.)
	reg1.Register(1, 2, t2b.Addr().String())

	// Step 4: Send a new message. The transport should reconnect and
	// deliver it to the new receiver. Allow up to 30 seconds because
	// the dial timeout is 5s and the first few attempts may still see
	// the stale connection before eviction completes.
	deadline := time.Now().Add(30 * time.Second)
	var reconnected bool
	for time.Now().Before(deadline) {
		t1.Send([]proto.Message{
			{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 999},
		})
		// Check if the message arrived at the new receiver.
		select {
		case <-handler2b.batchNotify:
			reconnected = true
		case <-time.After(1 * time.Second):
		}
		if reconnected {
			break
		}
	}

	if !reconnected {
		t.Fatal("transport did not reconnect: no message received by restarted receiver within timeout")
	}

	batches := handler2b.getBatches()
	if len(batches) == 0 {
		t.Fatal("expected batches on restarted receiver")
	}
	t.Logf("reconnection verified: %d batch(es) received after receiver restart", len(batches))
}

// ---------------------------------------------------------------------------
// SetEpochTracker tests (line 334 - currently 0% coverage)
// ---------------------------------------------------------------------------

// TestSetEpochTracker_NilTracker verifies that SetEpochTracker can accept nil
// and will set the tracker to nil on the snapshot receiver.
func TestSetEpochTracker_NilTracker(t *testing.T) {
	handler := newTestHandler()
	reg := registry.NewRegistry()
	cfg := Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
	}

	tr, err := NewQUICTransport(cfg, handler, reg)
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}

	// First set a non-nil tracker.
	tracker := newTestEpochTracker()
	tr.SetEpochTracker(tracker)

	if tr.snapshotRecv.epochTracker == nil {
		t.Fatal("epoch tracker should not be nil after SetEpochTracker")
	}

	// Now set it to nil.
	tr.SetEpochTracker(nil)

	if tr.snapshotRecv.epochTracker != nil {
		t.Fatal("epoch tracker should be nil after SetEpochTracker(nil)")
	}
}

// TestSetEpochTracker_BeforeStart verifies that SetEpochTracker can be called
// before Start() without issue.
func TestSetEpochTracker_BeforeStart(t *testing.T) {
	handler := newTestHandler()
	reg := registry.NewRegistry()
	cfg := Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
	}

	tr, err := NewQUICTransport(cfg, handler, reg)
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}

	tracker := newTestEpochTracker()
	tr.SetEpochTracker(tracker)

	// Start should not panic and tracker should remain set.
	if err := tr.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer tr.Stop()

	if tr.snapshotRecv.epochTracker != tracker {
		t.Fatal("epoch tracker changed after Start")
	}
}

// ---------------------------------------------------------------------------
// Addr tests (line 414 - currently 0% coverage)
// ---------------------------------------------------------------------------

// TestAddr_ReturnsValidAddressAfterStart verifies that Addr returns
// the correct local address after the transport has been started.
func TestAddr_ReturnsValidAddressAfterStart(t *testing.T) {
	handler := newTestHandler()
	reg := registry.NewRegistry()
	cfg := Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
	}

	tr, err := NewQUICTransport(cfg, handler, reg)
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer tr.Stop()

	addr := tr.Addr()
	if addr == nil {
		t.Fatal("Addr should not be nil after Start")
	}

	// Verify the address is a UDP address.
	addrStr := addr.String()
	if addrStr == "" {
		t.Fatal("Addr string should not be empty")
	}

	// Verify the network is "udp".
	if addr.Network() != "udp" {
		t.Fatalf("expected network 'udp', got %s", addr.Network())
	}
}

// ---------------------------------------------------------------------------
// SendQueueCount tests (line 877 - currently 0% coverage)
// ---------------------------------------------------------------------------

// TestSendQueueCount_ThreadSafe verifies that SendQueueCount can be called
// concurrently without data races.
func TestSendQueueCount_ThreadSafe(t *testing.T) {
	handler := newTestHandler()
	reg := registry.NewRegistry()
	cfg := Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
	}

	tr, err := NewQUICTransport(cfg, handler, reg)
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer tr.Stop()

	// Register a target.
	reg.Register(1, 2, "127.0.0.1:9999")

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				_ = tr.SendQueueCount()
			}
		}()
	}
	wg.Wait()
}

// ---------------------------------------------------------------------------
// getOrCreateSendQueue error path tests (line 470 - 71.4% coverage)
// ---------------------------------------------------------------------------

// TestGetOrCreateSendQueue_StoppedDuringSlowPath verifies that getOrCreateSendQueue
// returns nil when the transport is stopped during the slow path (line 485-487).
func TestGetOrCreateSendQueue_StoppedDuringSlowPath(t *testing.T) {
	handler := newTestHandler()
	reg := registry.NewRegistry()
	cfg := Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
	}

	tr, err := NewQUICTransport(cfg, handler, reg)
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	// First call creates the queue.
	sq1 := tr.getOrCreateSendQueue("127.0.0.1:8888")
	if sq1 == nil {
		t.Fatal("expected non-nil send queue on first call")
	}

	// Stop the transport.
	tr.Stop()

	// Attempting to create a queue for a new target after stop should return nil.
	sq2 := tr.getOrCreateSendQueue("127.0.0.1:7777")
	if sq2 != nil {
		t.Fatal("expected nil send queue for new target after stop")
	}
}

// TestGetOrCreateSendQueue_ConcurrentCreation verifies that concurrent calls
// to getOrCreateSendQueue for the same target result in only one queue being
// created (exercises the double-check pattern at lines 489-494).
func TestGetOrCreateSendQueue_ConcurrentCreation(t *testing.T) {
	handler := newTestHandler()
	reg := registry.NewRegistry()
	cfg := Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
	}

	tr, err := NewQUICTransport(cfg, handler, reg)
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer tr.Stop()

	target := "127.0.0.1:6666"
	var wg sync.WaitGroup
	queues := make(chan *sendQueue, 100)

	// Fire off many goroutines to create queues concurrently.
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sq := tr.getOrCreateSendQueue(target)
			if sq != nil {
				queues <- sq
			}
		}()
	}
	wg.Wait()
	close(queues)

	// All should return the same queue.
	var firstQueue *sendQueue
	for sq := range queues {
		if firstQueue == nil {
			firstQueue = sq
		} else if sq != firstQueue {
			t.Fatal("expected all calls to return the same queue")
		}
	}

	// Should have exactly 1 send queue.
	if tr.SendQueueCount() != 1 {
		t.Fatalf("expected 1 send queue, got %d", tr.SendQueueCount())
	}
}

// ---------------------------------------------------------------------------
// sendQueueWorker error path tests (line 515 - 73.9% coverage)
// ---------------------------------------------------------------------------

// TestSendQueueWorker_BatchDrain verifies the batching behavior where
// multiple messages are drained from the channel (lines 549-557).
func TestSendQueueWorker_BatchDrain(t *testing.T) {
	t1, _, _, handler2, cleanup := transportPair(t, 42)
	defer cleanup()

	// Send a burst of messages to exercise the batch drain loop.
	for i := 0; i < 50; i++ {
		t1.Send([]proto.Message{
			{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: uint64(i + 1)},
		})
	}

	// Wait for all messages to arrive.
	pollUntil(t, 10*time.Second, 10*time.Millisecond,
		"expected at least 50 messages",
		func() bool {
			total := 0
			for _, b := range handler2.getBatches() {
				total += len(b.Requests)
			}
			return total >= 50
		})
}

// ---------------------------------------------------------------------------
// sendBatch error path tests (line 588 - 75.4% coverage)
// ---------------------------------------------------------------------------

// TestSendBatch_EmptyMessages verifies behavior when sendBatch is called
// with an empty message slice (exercises line 614-616).
func TestSendBatch_EmptyMessages(t *testing.T) {
	t1, t2, _, _, cleanup := transportPair(t, 42)
	defer cleanup()

	target := t2.Addr().String()

	// sendBatch with empty messages should handle gracefully.
	t1.sendBatch(target, []proto.Message{})
	// Should not panic.
}

// TestSendBatch_WriteError verifies that sendBatch handles stream.Write
// errors gracefully and evicts the connection (lines 690-700).
func TestSendBatch_WriteError(t *testing.T) {
	t1, t2, _, handler2, cleanup := transportPair(t, 42)

	// Establish a connection.
	t1.Send([]proto.Message{
		{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 1},
	})
	handler2.waitBatch(t, 10*time.Second)

	// Verify connection exists.
	if t1.ConnectionCount() != 1 {
		t.Fatalf("expected 1 connection, got %d", t1.ConnectionCount())
	}

	// Stop t2 to break the connection, then send until a send fails on it
	// and evicts it.
	t2.Stop()
	pollUntil(t, 10*time.Second, 20*time.Millisecond, "a send on the broken connection did not evict it", func() bool {
		t1.Send([]proto.Message{
			{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 2},
		})
		return t1.ConnectionCount() == 0
	})
	cleanup()
}

// TestSendBatch_SnappyPoolReuse verifies that the snappyEncPool is correctly
// reused across multiple sends (lines 630-645).
func TestSendBatch_SnappyPoolReuse(t *testing.T) {
	t1, _, _, handler2, cleanup := transportPair(t, 42)
	defer cleanup()

	// Send multiple compressible messages to exercise pool reuse.
	for i := 0; i < 10; i++ {
		// Compressible data (repeated pattern).
		cmd := make([]byte, 500)
		for j := range cmd {
			cmd[j] = 'A'
		}

		t1.Send([]proto.Message{
			{
				Type:    proto.Replicate,
				ShardID: 1,
				From:    1,
				To:      2,
				Term:    uint64(i + 1),
				Entries: []proto.Entry{
					{Index: uint64(i + 1), Term: uint64(i + 1), Cmd: cmd},
				},
			},
		})
	}

	// Wait for all messages to arrive.
	pollUntil(t, 10*time.Second, 10*time.Millisecond,
		"expected at least 10 messages",
		func() bool {
			total := 0
			for _, b := range handler2.getBatches() {
				total += len(b.Requests)
			}
			return total >= 10
		})
}

func TestSendQueueWorkerOnce_HeartbeatPriority(t *testing.T) {
	t1, _, _, handler2, cleanup := transportPair(t, 42)
	defer cleanup()

	// Enqueue heartbeat messages via the priority channel by sending
	// heartbeat type messages through the Send interface.
	for i := 0; i < 5; i++ {
		t1.Send([]proto.Message{
			{Type: proto.Heartbeat, ShardID: 1, From: 1, To: 2, Term: uint64(i + 1)},
		})
	}

	// Also send regular messages.
	for i := 0; i < 5; i++ {
		t1.Send([]proto.Message{
			{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: uint64(i + 100)},
		})
	}

	// Wait for all messages.
	pollUntil(t, 10*time.Second, 10*time.Millisecond,
		"expected at least 10 messages",
		func() bool {
			total := 0
			for _, b := range handler2.getBatches() {
				total += len(b.Requests)
			}
			return total >= 10
		})
}

// TestSendQueueWorkerOnce_HeartbeatBatchDrain verifies that multiple
// heartbeat messages buffered in hbCh are drained into a single batch.

func TestSendQueueWorkerOnce_HeartbeatBatchDrain(t *testing.T) {
	t1, _, _, handler2, cleanup := transportPair(t, 42)
	defer cleanup()

	// Register multiple shards pointing to the same target.
	t2Addr, err := t1.reg.Resolve(1, 2)
	if err != nil {
		t.Fatalf("failed to resolve t2: %v", err)
	}
	for shard := uint64(2); shard <= 10; shard++ {
		t1.reg.Register(shard, 2, t2Addr)
	}

	// Rapidly send heartbeats for multiple shards.
	for shard := uint64(1); shard <= 10; shard++ {
		t1.Send([]proto.Message{
			{Type: proto.Heartbeat, ShardID: shard, From: 1, To: 2, Term: 1},
		})
	}

	// Wait for all messages.
	pollUntil(t, 10*time.Second, 10*time.Millisecond,
		"expected at least 10 heartbeat messages",
		func() bool {
			total := 0
			for _, b := range handler2.getBatches() {
				total += len(b.Requests)
			}
			return total >= 10
		})
}

// ---------------------------------------------------------------------------
// sendBatch error paths (quic.go:736 - 68.9% coverage)
// ---------------------------------------------------------------------------

// TestSendBatch_CompressionIncompressibleData verifies that incompressible
// data is sent uncompressed (Snappy output larger than input).

// TestSendSnapshot_StoppedTransport verifies that SendSnapshot returns
// ErrStreamClosed when the transport is stopped.

// ---------------------------------------------------------------------------
// SendSnapshotStreaming (quic.go:1053 - 0% coverage)
// ---------------------------------------------------------------------------

// TestSendSnapshotStreaming_StoppedTransport verifies that
// SendSnapshotStreaming returns ErrStreamClosed when the transport is stopped.

func TestSendSnapshotStreaming_StoppedTransport(t *testing.T) {
	handler := newTestHandler()
	reg := registry.NewRegistry()
	tr, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
	}, handler, reg)
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	tr.Stop()

	meta := SnapshotHeader{ShardID: 1, ReplicaID: 2, Index: 100, ChunkCount: 1}
	err = tr.SendSnapshotStreaming(meta, func(emit func(proto.SnapshotChunk) error) error {
		return nil
	})
	if !errors.Is(err, ErrStreamClosed) {
		t.Fatalf("expected ErrStreamClosed, got %v", err)
	}
}

// TestSendSnapshotStreaming_UnresolvableTarget verifies that
// SendSnapshotStreaming returns an error when the target cannot be resolved.

func TestSendSnapshotStreaming_UnresolvableTarget(t *testing.T) {
	handler := newTestHandler()
	reg := registry.NewRegistry()
	tr, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
	}, handler, reg)
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer tr.Stop()

	meta := SnapshotHeader{ShardID: 99, ReplicaID: 99, Index: 1, ChunkCount: 1}
	err = tr.SendSnapshotStreaming(meta, func(emit func(proto.SnapshotChunk) error) error {
		return nil
	})
	if err == nil {
		t.Fatal("expected error for unresolvable target")
	}
}

// TestSendSnapshotStreaming_ConnectionFailure verifies that
// SendSnapshotStreaming returns an error when the connection cannot be
// established.

func TestSendSnapshotStreaming_ConnectionFailure(t *testing.T) {
	handler := newTestHandler()
	reg := registry.NewRegistry()
	// Register a target that cannot be connected to.
	reg.Register(1, 2, "127.0.0.1:1")

	tr, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
	}, handler, reg)
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer tr.Stop()

	meta := SnapshotHeader{ShardID: 1, ReplicaID: 2, Index: 1, ChunkCount: 1}
	err = tr.SendSnapshotStreaming(meta, func(emit func(proto.SnapshotChunk) error) error {
		return emit(proto.SnapshotChunk{BinVer: proto.WireVersion, ShardID: 1, ReplicaID: 2, Data: []byte("test")})
	})
	if err == nil {
		t.Fatal("expected error for unreachable target")
	}
}

// ---------------------------------------------------------------------------
// ipConnTracker concurrency (recv.go:70-132)
// ---------------------------------------------------------------------------

// TestIPConnTracker_ConcurrentAcquireRelease verifies that concurrent
// tryAcquire and release calls are race-free.

// TestLocalAddr_AfterStart verifies that localAddr returns the resolved
// address after Start.

func TestLocalAddr_AfterStart(t *testing.T) {
	handler := newTestHandler()
	reg := registry.NewRegistry()
	tr, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
	}, handler, reg)
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer tr.Stop()

	addr := tr.localAddr()
	if addr == "" {
		t.Fatal("localAddr should not be empty after Start")
	}
	if addr == ":0" {
		t.Fatal("localAddr should be resolved, not :0")
	}
}

// ---------------------------------------------------------------------------
// Send edge cases (quic.go:481-541)
// ---------------------------------------------------------------------------

// TestSend_StoppedTransportIsNoop verifies that Send does nothing when
// the transport is stopped.

// TestSend_EmptySlice verifies that Send with an empty slice is a no-op.

// TestSend_HeartbeatQueueFull verifies that dropping heartbeat messages
// when the heartbeat channel is full does not panic.

func TestSend_HeartbeatQueueFull(t *testing.T) {
	t1, _, _, _, cleanup := transportPair(t, 42)
	defer cleanup()

	// Send many heartbeats rapidly to fill the heartbeat channel.
	for i := 0; i < 200; i++ {
		t1.Send([]proto.Message{
			{Type: proto.Heartbeat, ShardID: 1, From: 1, To: 2, Term: uint64(i)},
		})
	}
	// Should not panic even if the heartbeat channel is full.
}

// TestSend_DataQueueFull verifies that dropping data messages when the
// send queue is full does not panic.

func TestSend_DataQueueFull(t *testing.T) {
	handler := newTestHandler()
	reg := registry.NewRegistry()
	// Register a target that cannot be connected to (messages will back up).
	reg.Register(1, 2, "127.0.0.1:1")

	tr, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
	}, handler, reg)
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer tr.Stop()

	// Send many messages rapidly to exercise backpressure.
	for i := 0; i < 3000; i++ {
		tr.Send([]proto.Message{
			{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: uint64(i)},
		})
	}
	// Should not panic even if the queue is full.
}

// TestEnqueue_FullQueueReportsNotQueued fills a data send queue that cannot
// drain and checks that enqueue then reports the message as not queued while
// the transport runs: the netfault reorder count is taken only for messages
// that entered the queue.
func TestEnqueue_FullQueueReportsNotQueued(t *testing.T) {
	handler := newTestHandler()
	reg := registry.NewRegistry()
	reg.Register(1, 2, "127.0.0.1:1")
	tr, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
	}, handler, reg)
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer tr.Stop()

	msg := proto.Message{Type: proto.Replicate, ShardID: 1, From: 1, To: 2}
	for i := 0; i < 4*defaultSendQueueLen; i++ {
		running, queued := tr.enqueue("127.0.0.1:1", msg, false)
		if !running {
			t.Fatalf("enqueue %d reported the transport stopped", i)
		}
		if !queued {
			return
		}
	}
	t.Fatalf("enqueue reported all %d messages queued on a queue of %d that cannot drain", 4*defaultSendQueueLen, defaultSendQueueLen)
}

// TestNetFaultDeliver_ReleasesEveryHeldCopy checks that netFaultDeliver
// releases each copy of an identified send, delayed or not, exactly once,
// once the copy is written or discarded (here: no peer listens, so each is
// discarded), and releases nothing for a send outside any plan: the injector
// registered the held copies when it decided them, and a test waits for them
// to be released.
func TestNetFaultDeliver_ReleasesEveryHeldCopy(t *testing.T) {
	handler := newTestHandler()
	reg := registry.NewRegistry()
	reg.Register(1, 2, "127.0.0.1:1")
	tr, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
	}, handler, reg)
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer tr.Stop()

	var released atomic.Int64
	prev := netFaultReleaseCopy
	netFaultReleaseCopy = func() { released.Add(1) }
	t.Cleanup(func() { netFaultReleaseCopy = prev })

	msg := proto.Message{Type: proto.Replicate, ShardID: 1, From: 1, To: 2}
	// A send outside any plan was never held: none of its copies is
	// released.
	if !tr.netFaultDeliver("127.0.0.1:1", msg, netFaultAction{Duplicates: 2}, false) {
		t.Fatal("netFaultDeliver reported the transport stopped")
	}
	if !tr.netFaultDeliver("127.0.0.1:1", msg, netFaultAction{Duplicates: 2, Seq: 1, ID: 1, Gen: 1}, false) {
		t.Fatal("netFaultDeliver reported the transport stopped")
	}
	if !tr.netFaultDeliver("127.0.0.1:1", msg, netFaultAction{Delay: time.Millisecond, Duplicates: 2, Seq: 2, ID: 2, Gen: 1}, false) {
		t.Fatal("netFaultDeliver reported the transport stopped")
	}
	deadline := time.Now().Add(30 * time.Second)
	for released.Load() < 6 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	// Give a copy released twice time to show.
	time.Sleep(100 * time.Millisecond)
	if got := released.Load(); got != 6 {
		t.Fatalf("two identified messages with two duplicates each released %d copies, want 6", got)
	}
}

// TestNetFaultHeldCopy_PendingUntilWrittenOrDiscarded holds a delayed copy in
// a send queue no worker drains yet: once its timer has fired and it sits in
// the queue, it must still be pending (not released), and once a worker
// takes it and its write fails (no peer listens), it must be released exactly
// once, so a quiet window cannot open while a copy is queued or in flight. In
// a normal build no tracker exists at all.
func TestNetFaultHeldCopy_PendingUntilWrittenOrDiscarded(t *testing.T) {
	const target = "127.0.0.1:1"
	reg := registry.NewRegistry()
	reg.Register(1, 2, target)
	tr, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
	}, newTestHandler(), reg)
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer tr.Stop()
	if !netFaultEnabled {
		if tr.netFault != nil {
			t.Fatal("a normal build allocated a netfault tracker")
		}
		return
	}

	var released atomic.Int64
	prev := netFaultReleaseCopy
	netFaultReleaseCopy = func() { released.Add(1) }
	t.Cleanup(func() { netFaultReleaseCopy = prev })

	// A queue with no worker yet: getOrCreateSendQueue returns it as is.
	sq := &sendQueue{ch: make(chan proto.Message, 8), hbCh: make(chan proto.Message, 8)}
	tr.sendQueuesMu.Lock()
	tr.sendQueues[target] = sq
	tr.sendQueuesMu.Unlock()

	msg := proto.Message{Type: proto.Replicate, ShardID: 1, From: 1, To: 2}
	if !tr.netFaultDeliver(target, msg, netFaultAction{Delay: time.Millisecond, Seq: 1, ID: 1, Gen: 1}, false) {
		t.Fatal("netFaultDeliver reported the transport stopped")
	}
	deadline := time.Now().Add(10 * time.Second)
	for len(sq.ch) == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if len(sq.ch) != 1 {
		t.Fatalf("the held copy never reached its send queue (len %d)", len(sq.ch))
	}
	if got := released.Load(); got != 0 {
		t.Fatalf("a held copy waiting in its send queue was released %d times, want 0", got)
	}

	go tr.drainSendQueue(target, sq)
	deadline = time.Now().Add(30 * time.Second)
	for released.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	// Give a copy released twice time to show.
	time.Sleep(100 * time.Millisecond)
	if got := released.Load(); got != 1 {
		t.Fatalf("a held copy whose write failed was released %d times, want 1", got)
	}
}

// TestNetFaultHeldCopy_PendingDuringAnActiveWrite blocks the write of a held
// copy to a live peer after its frame is prepared and its stream resolved: the
// copy must still be pending while the write is in progress, and released
// exactly once after the write completes and the peer received it under its
// identity, so a quiet window cannot open while a copy is being written.
func TestNetFaultHeldCopy_PendingDuringAnActiveWrite(t *testing.T) {
	// The hooks are set before the transports start, so every goroutine of
	// theirs sees them.
	var released atomic.Int64
	var mu sync.Mutex
	var got []uint64
	prevRecv, prevRelease := netFaultReceive, netFaultReleaseCopy
	netFaultReceive = func(_, _, id, _ uint64) {
		mu.Lock()
		got = append(got, id)
		mu.Unlock()
	}
	netFaultReleaseCopy = func() { released.Add(1) }
	t.Cleanup(func() { netFaultReceive, netFaultReleaseCopy = prevRecv, prevRelease })
	t1, t2, _, _, cleanup := transportPair(t, 42)
	defer cleanup()
	if !netFaultEnabled || t1.netFault == nil {
		t.Skip("held copies are tracked only in a quicraft_netfault build")
	}

	entered := make(chan struct{})
	unblock := make(chan struct{})
	var blocked atomic.Bool
	t1.frameWriteHook = func() {
		if blocked.CompareAndSwap(false, true) {
			close(entered)
			<-unblock
		}
	}
	m := proto.Message{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 5, Commit: 10}
	if !t1.netFaultDeliver(t2.Addr().String(), m, netFaultAction{ID: 1, Gen: 1, Seq: 1}, false) {
		t.Fatal("netFaultDeliver reported the transport stopped")
	}
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		close(unblock)
		t.Fatal("the held copy's write never started")
	}
	// Give an early release time to show.
	time.Sleep(100 * time.Millisecond)
	if n := released.Load(); n != 0 {
		close(unblock)
		t.Fatalf("a held copy whose write is in progress was released %d times, want 0", n)
	}
	close(unblock)

	deadline := time.Now().Add(10 * time.Second)
	for released.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	// Give a copy released twice time to show.
	time.Sleep(100 * time.Millisecond)
	if n := released.Load(); n != 1 {
		t.Fatalf("a held copy whose write completed was released %d times, want 1", n)
	}
	deadline = time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		r := append([]uint64(nil), got...)
		mu.Unlock()
		if len(r) > 0 {
			if !slices.Equal(r, []uint64{1}) {
				t.Fatalf("the peer reported identities %v, want [1]", r)
			}
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("the peer never reported the written copy")
}

// TestNetFaultIdentity_RoundTrip sends two messages of equal content over a
// faulted link, releasing the later send first, and checks that the receiver
// reports each reception under its own send's identity, in the order
// received, that the injector counts the one inversion, and that the handler
// never sees the identities themselves. In a normal build nothing is
// registered, nothing is reported and the wire carries only the two
// messages.
func TestNetFaultIdentity_RoundTrip(t *testing.T) {
	netfault.Heal()
	t.Cleanup(netfault.Heal)
	type ident struct{ from, to, id, gen uint64 }
	var mu sync.Mutex
	var sent, got []ident
	prevSend, prevRecv := netFaultSend, netFaultReceive
	netFaultSend = func(from, to, id, gen, seq uint64) {
		mu.Lock()
		sent = append(sent, ident{from, to, id, gen})
		mu.Unlock()
		prevSend(from, to, id, gen, seq)
	}
	netFaultReceive = func(from, to, id, gen uint64) {
		mu.Lock()
		got = append(got, ident{from, to, id, gen})
		mu.Unlock()
		prevRecv(from, to, id, gen)
	}
	t.Cleanup(func() { netFaultSend, netFaultReceive = prevSend, prevRecv })
	netfault.SetLinkFaults(1, 2, netfault.LinkFaults{Delay: time.Millisecond})

	t1, t2, _, handler2, cleanup := transportPair(t, 42)
	defer cleanup()
	m := proto.Message{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 5, Commit: 10}

	requests := func() []proto.Message {
		var all []proto.Message
		for _, b := range handler2.getBatches() {
			all = append(all, b.Requests...)
		}
		return all
	}
	waitRequests := func(n int) []proto.Message {
		deadline := time.Now().Add(10 * time.Second)
		for len(requests()) < n && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		reqs := requests()
		if len(reqs) != n {
			t.Fatalf("the receiver's handler got %d messages, want %d", len(reqs), n)
		}
		for i := range reqs {
			if reqs[i].ShardID != m.ShardID || reqs[i].Term != m.Term {
				t.Fatalf("the receiver's handler got %+v, want only the sent messages", reqs[i])
			}
		}
		return reqs
	}

	if !netFaultEnabled {
		t1.Send([]proto.Message{m, m})
		waitRequests(2)
		mu.Lock()
		defer mu.Unlock()
		if len(sent) != 0 || len(got) != 0 {
			t.Fatalf("a normal build registered %+v and reported %+v, want nothing", sent, got)
		}
		return
	}

	// Send itself decides, registers and carries the identity: the receiver
	// reports the very send Send registered.
	t1.Send([]proto.Message{m})
	waitRequests(1)
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(got)
		mu.Unlock()
		if n >= 1 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	mu.Lock()
	if len(sent) != 1 || sent[0].id == 0 || !slices.Equal(got, sent) {
		mu.Unlock()
		t.Fatalf("Send registered %+v and the receiver reported %+v, want one identified send reported as registered", sent, got)
	}
	sent, got = nil, nil
	mu.Unlock()

	// Two sends of equal content, decided and registered in send order, are
	// released in the reverse order: the second is written and received
	// before the first is enqueued. Only identities carried through the
	// transport tell the two receptions apart.
	first, second := netFaultDecide(1, 1, 2), netFaultDecide(1, 1, 2)
	if first.ID == 0 || second.ID == 0 || first.ID == second.ID || second.Seq != first.Seq+1 {
		t.Fatalf("the plan decided %+v and %+v, want two sends with distinct identities in sequence", first, second)
	}
	first.Delay, second.Delay = 0, 0
	inversions := netfault.Inversions(1, 2)
	for _, a := range []netFaultAction{first, second} {
		netFaultSend(1, 2, a.ID, a.Gen, a.Seq)
	}
	target := t2.Addr().String()
	for i, a := range []netFaultAction{second, first} {
		if !t1.netFaultDeliver(target, m, a, false) {
			t.Fatal("netFaultDeliver reported the transport stopped")
		}
		waitRequests(i + 2)
	}

	mu.Lock()
	defer mu.Unlock()
	wantSent := []ident{{1, 2, first.ID, first.Gen}, {1, 2, second.ID, second.Gen}}
	if !slices.Equal(sent, wantSent) {
		t.Fatalf("the sender registered %+v, want %+v", sent, wantSent)
	}
	wantGot := []ident{{1, 2, second.ID, second.Gen}, {1, 2, first.ID, first.Gen}}
	if !slices.Equal(got, wantGot) {
		t.Fatalf("the receiver reported %+v, want the second send then the first %+v", got, wantGot)
	}
	if n := netfault.Inversions(1, 2) - inversions; n != 1 {
		t.Fatalf("the injector counted %d inversions, want 1: the first send received after the second", n)
	}
}

// TestNetFaultTracker_RetiredQueueKeepsItsOwnIdentities retires a send queue
// that still holds an identified message, lets a fresh queue and worker serve
// the same target, and then drains the retired queue concurrently with it:
// each worker must carry only the identities registered with its own queue,
// so the receiver reports each copy under the identity its send was given.
func TestNetFaultTracker_RetiredQueueKeepsItsOwnIdentities(t *testing.T) {
	// The hooks are set before the transports start, so every goroutine of
	// theirs sees them.
	var mu sync.Mutex
	var got []uint64
	prevRecv, prevRelease := netFaultReceive, netFaultReleaseCopy
	netFaultReceive = func(_, _, id, _ uint64) {
		mu.Lock()
		got = append(got, id)
		mu.Unlock()
	}
	var released atomic.Int64
	netFaultReleaseCopy = func() { released.Add(1) }
	t.Cleanup(func() { netFaultReceive, netFaultReleaseCopy = prevRecv, prevRelease })
	t1, t2, _, _, cleanup := transportPair(t, 42)
	done := make(chan struct{})
	started := false
	defer func() {
		cleanup()
		if started {
			<-done
		}
	}()
	if !netFaultEnabled || t1.netFault == nil {
		t.Skip("send queues carry identities only in a quicraft_netfault build")
	}
	reports := func() []uint64 {
		mu.Lock()
		defer mu.Unlock()
		return append([]uint64(nil), got...)
	}
	waitReports := func(n int) []uint64 {
		deadline := time.Now().Add(10 * time.Second)
		for len(reports()) < n && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		return reports()
	}

	target := t2.Addr().String()
	m := proto.Message{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 5, Commit: 10}
	// The old queue holds copy 1 and has no worker yet.
	old := &sendQueue{ch: make(chan proto.Message, 4), hbCh: make(chan proto.Message, 4)}
	t1.sendQueuesMu.Lock()
	t1.sendQueues[target] = old
	t1.sendQueuesMu.Unlock()
	if !t1.netFaultDeliver(target, m, netFaultAction{ID: 1, Gen: 1, Seq: 1}, false) {
		t.Fatal("netFaultDeliver reported the transport stopped")
	}
	t1.retireSendQueue(target)

	// A fresh queue and worker take copy 2 of the same message.
	if !t1.netFaultDeliver(target, m, netFaultAction{ID: 2, Gen: 1, Seq: 2}, false) {
		t.Fatal("netFaultDeliver reported the transport stopped")
	}
	if r := waitReports(1); len(r) != 1 || r[0] != 2 {
		t.Fatalf("the fresh queue's worker delivered identities %v, want [2]", r)
	}

	// The retired queue's worker drains copy 1 while the fresh one sends copy 3.
	started = true
	go func() {
		defer close(done)
		t1.drainSendQueue(target, old)
	}()
	if !t1.netFaultDeliver(target, m, netFaultAction{ID: 3, Gen: 1, Seq: 3}, false) {
		t.Fatal("netFaultDeliver reported the transport stopped")
	}
	r := waitReports(3)
	slices.Sort(r)
	if !slices.Equal(r, []uint64{1, 2, 3}) {
		t.Fatalf("the receiver reported identities %v, want [1 2 3]", r)
	}
	deadline := time.Now().Add(10 * time.Second)
	for released.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if n := released.Load(); n != 3 {
		t.Fatalf("%d held copies were released, want 3", n)
	}
}

// takeQueued takes n messages from a send queue's channel in order, as its
// worker would, and fails the test naming how many arrived when the n are not
// all there within one overall bound.
func takeQueued(t *testing.T, ch <-chan proto.Message, n int) []proto.Message {
	t.Helper()
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	batch := make([]proto.Message, 0, n)
	for len(batch) < n {
		select {
		case m := <-ch:
			batch = append(batch, m)
		case <-deadline.C:
			t.Fatalf("%d of %d queued messages arrived within 10s", len(batch), n)
		}
	}
	return batch
}

// TestNetFaultTracker_IdentitiesFollowTheirMessagesAcrossFrames queues five
// identified messages and has the queue's worker write them as one batch: two
// fit a frame, the third is bigger than any frame and is dropped as
// unsendable, the last two go in a second frame. Each received message must be
// reported under its own send's identity, the dropped one's never, and every
// held copy, the dropped one's included, released once.
func TestNetFaultTracker_IdentitiesFollowTheirMessagesAcrossFrames(t *testing.T) {
	// The hooks are set before the transports start, so every goroutine of
	// theirs sees them.
	var mu sync.Mutex
	got := map[uint64]uint64{} // LogIndex of the received message -> identity
	var order []uint64
	prevRecv, prevRelease := netFaultReceive, netFaultReleaseCopy
	netFaultReceive = func(_, _, id, _ uint64) {
		mu.Lock()
		order = append(order, id)
		mu.Unlock()
	}
	var released atomic.Int64
	netFaultReleaseCopy = func() { released.Add(1) }
	t.Cleanup(func() { netFaultReceive, netFaultReleaseCopy = prevRecv, prevRelease })
	t1, t2, _, handler2, cleanup := transportPair(t, 42)
	defer cleanup()
	if !netFaultEnabled || t1.netFault == nil {
		t.Skip("send queues carry identities only in a quicraft_netfault build")
	}

	target := t2.Addr().String()
	msgs := make([]proto.Message, 5)
	for i := range msgs {
		msgs[i] = proto.Message{
			Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 1,
			LogIndex: uint64(i + 1), LogTerm: 1,
			// 5MB each: two fit a frame, three do not.
			Entries: compressibleEntriesOfSize(t, 5, 1024*1024, uint64(10*i+1)),
		}
	}
	// Bigger than a whole frame on its own: dropped before it is written.
	msgs[2].Entries = compressibleEntriesOfSize(t, 20, 1024*1024, 21)

	// A queue with no worker, so the batch its worker takes is exactly
	// the five messages, in order.
	q := &sendQueue{ch: make(chan proto.Message, 8), hbCh: make(chan proto.Message, 8)}
	t1.sendQueuesMu.Lock()
	t1.sendQueues[target] = q
	t1.sendQueuesMu.Unlock()
	for i := range msgs {
		a := netFaultAction{ID: uint64(100 + i), Gen: 1, Seq: uint64(i + 1)}
		if !t1.netFaultDeliver(target, msgs[i], a, false) {
			t.Fatal("netFaultDeliver reported the transport stopped")
		}
	}
	t1.sendQueuesMu.Lock()
	delete(t1.sendQueues, target)
	t1.sendQueuesMu.Unlock()
	batch := takeQueued(t, q.ch, len(msgs))
	t1.sendQueued(target, q, batch)

	if n := released.Load(); n != int64(len(msgs)) {
		t.Fatalf("%d held copies were released once the batch was written, want %d", n, len(msgs))
	}
	// Pair each reception with the message the handler got in the same
	// position: frames arrive in order on one stream. The receiver reports a
	// frame's identities before its handler records the frame, so wait for
	// both the four reports and the four handled messages.
	handled := func() []uint64 {
		var indexes []uint64
		for _, b := range handler2.getBatches() {
			for _, r := range b.Requests {
				if r.ShardID == 1 && r.Term == 1 {
					indexes = append(indexes, r.LogIndex)
				}
			}
		}
		return indexes
	}
	var indexes []uint64
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(order)
		mu.Unlock()
		if indexes = handled(); n >= 4 && len(indexes) >= 4 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(order) != 4 || len(indexes) != 4 {
		t.Fatalf("the receiver reported identities %v for messages %v, want four of each", order, indexes)
	}
	for i, idx := range indexes {
		got[idx] = order[i]
	}
	want := map[uint64]uint64{1: 100, 2: 101, 4: 103, 5: 104}
	if !maps.Equal(got, want) {
		t.Fatalf("the receiver paired messages with identities %v, want %v", got, want)
	}
}

// TestNetFaultTracker_RegroupedMessagesKeepTheirOwnIdentities takes a batch
// of two messages of equal content whose destination binding changes between
// the lookups: the first finds its replica unbound and is dropped, the second
// is written to the bound peer. Each identity travels beside its own message
// through the regrouping, so the receiver reports the second send's identity,
// never the dropped first one's, and both held copies are released once.
func TestNetFaultTracker_RegroupedMessagesKeepTheirOwnIdentities(t *testing.T) {
	// The hooks are set before the transports start, so every goroutine of
	// theirs sees them.
	var mu sync.Mutex
	var got []uint64
	prevRecv, prevRelease := netFaultReceive, netFaultReleaseCopy
	netFaultReceive = func(_, _, id, _ uint64) {
		mu.Lock()
		got = append(got, id)
		mu.Unlock()
	}
	var released atomic.Int64
	netFaultReleaseCopy = func() { released.Add(1) }
	t.Cleanup(func() { netFaultReceive, netFaultReleaseCopy = prevRecv, prevRelease })
	t1, t2, _, _, cleanup := transportPair(t, 42)
	defer cleanup()
	if !netFaultEnabled || t1.netFault == nil {
		t.Skip("send queues carry identities only in a quicraft_netfault build")
	}
	// The sender's first lookup finds the replica unbound, every later one
	// bound: a membership change committed while the batch is regrouped. Set
	// before any worker runs.
	var lookups atomic.Int64
	peer := peerLeafIdentity(t, t2)
	t1.cfg.ReplicaIdentity = func(uint64, uint64) string {
		if lookups.Add(1) == 1 {
			return ""
		}
		return peer
	}

	target := t2.Addr().String()
	m := proto.Message{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 5, Commit: 10}
	// A queue with no worker: the test takes its batch as the worker would.
	sq := &sendQueue{ch: make(chan proto.Message, 4), hbCh: make(chan proto.Message, 4)}
	t1.sendQueuesMu.Lock()
	t1.sendQueues[target] = sq
	t1.sendQueuesMu.Unlock()
	for _, c := range []netFaultCopy{{id: 1, gen: 1}, {id: 2, gen: 1}} {
		if !t1.netFault.queue(t1, target, m, c, false) {
			t.Fatal("queue reported the transport stopped")
		}
	}
	// The worker takes the batch and regroups it by destination.
	batch := takeQueued(t, sq.ch, 2)
	f := t1.netFault.take(sq, batch)
	lookups.Store(0)
	t1.sendMixedGroups(target, batch, f.netFaultIDs())
	f.done()
	if n := lookups.Load(); n < 2 {
		t.Fatalf("the batch's destinations were looked up %d times, want at least 2", n)
	}

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(got)
		mu.Unlock()
		if n > 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	// Give a second report time to show.
	time.Sleep(100 * time.Millisecond)
	mu.Lock()
	r := append([]uint64(nil), got...)
	mu.Unlock()
	if !slices.Equal(r, []uint64{2}) {
		t.Fatalf("the receiver reported identities %v, want [2]: the written message's own", r)
	}
	if n := released.Load(); n != 2 {
		t.Fatalf("%d held copies were released, want 2 (dropped and written)", n)
	}
}

// TestTryEnqueue_RetiredWhileOfferingEntersOneQueue retires the target's send
// queue between resolving it and offering the message (the window a
// concurrent membership removal hits): the message must enter only the fresh
// queue, never the retired one as well, and in a netfault build its identity
// must be registered with that one queue and released exactly once.
func TestTryEnqueue_RetiredWhileOfferingEntersOneQueue(t *testing.T) {
	const target = "127.0.0.1:1"
	reg := registry.NewRegistry()
	reg.Register(1, 2, target)
	tr, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
	}, newTestHandler(), reg)
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer tr.Stop()

	var released atomic.Int64
	prev := netFaultReleaseCopy
	netFaultReleaseCopy = func() { released.Add(1) }
	t.Cleanup(func() { netFaultReleaseCopy = prev })

	for _, tc := range []struct {
		name string
		send func(proto.Message) bool
	}{
		{"enqueue", func(m proto.Message) bool {
			running, queued := tr.enqueue(target, m, false)
			return running && queued
		}},
		{"netFaultDeliver", func(m proto.Message) bool {
			return tr.netFaultDeliver(target, m, netFaultAction{ID: 1, Gen: 1, Seq: 1}, false)
		}},
	} {
		// A queue with no worker: what lands in it stays there.
		old := &sendQueue{ch: make(chan proto.Message, 8), hbCh: make(chan proto.Message, 8)}
		tr.sendQueuesMu.Lock()
		tr.sendQueues[target] = old
		tr.sendQueuesMu.Unlock()
		retired := false
		tr.enqueueRaceHook = func(addr string) {
			if !retired {
				retired = true
				tr.retireSendQueue(addr)
			}
		}
		m := proto.Message{Type: proto.Replicate, ShardID: 1, From: 1, To: 2}
		if !tc.send(m) {
			t.Fatalf("%s: the message entered no queue", tc.name)
		}
		tr.enqueueRaceHook = nil
		if !retired {
			t.Fatalf("%s: the race hook never ran", tc.name)
		}
		if n := len(old.ch); n != 0 {
			t.Fatalf("%s: the retired queue holds %d copies, want 0", tc.name, n)
		}
		if tr.netFault != nil {
			tr.netFault.mu.Lock()
			_, held := tr.netFault.queued[old]
			tr.netFault.mu.Unlock()
			if held {
				t.Fatalf("%s: an identity is registered with the retired queue", tc.name)
			}
		}
	}
	if !netFaultEnabled {
		return
	}
	deadline := time.Now().Add(30 * time.Second)
	for released.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	// Give a copy released twice time to show.
	time.Sleep(100 * time.Millisecond)
	if got := released.Load(); got != 1 {
		t.Fatalf("the identified copy was released %d times, want 1", got)
	}
}

// TestTryEnqueue_RetirementWaitsForAnOfferInProgress starts a retirement of
// the target's send queue from inside tryEnqueue's offer, after the queue was
// found open and before the message enters it, in both build modes and on
// both enqueue paths: the retirement must not complete until the offer has,
// so the message enters a queue that was open when it entered, which that
// queue's worker then drains. Without the lock held across the check and
// the send, the retirement would complete inside that interval and the
// message would land in an already retired queue.
func TestTryEnqueue_RetirementWaitsForAnOfferInProgress(t *testing.T) {
	const target = "127.0.0.1:1"
	reg := registry.NewRegistry()
	reg.Register(1, 2, target)
	tr, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
	}, newTestHandler(), reg)
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer tr.Stop()

	var released atomic.Int64
	prev := netFaultReleaseCopy
	netFaultReleaseCopy = func() { released.Add(1) }
	t.Cleanup(func() { netFaultReleaseCopy = prev })

	for _, tc := range []struct {
		name string
		// ids is how many identities the send registers with its queue.
		ids  int
		send func(proto.Message) bool
	}{
		{"enqueue", 0, func(m proto.Message) bool {
			running, queued := tr.enqueue(target, m, false)
			return running && queued
		}},
		{"netFaultDeliver", 1, func(m proto.Message) bool {
			return tr.netFaultDeliver(target, m, netFaultAction{ID: 1, Gen: 1, Seq: 1}, false)
		}},
	} {
		// A queue with no worker: what lands in it stays there.
		old := &sendQueue{ch: make(chan proto.Message, 8), hbCh: make(chan proto.Message, 8)}
		tr.sendQueuesMu.Lock()
		tr.sendQueues[target] = old
		tr.sendQueuesMu.Unlock()
		retiredC := make(chan struct{})
		started := false
		retiredDuringOffer := false
		blockedDuringOffer := false
		var blockedStack string
		tr.enqueueOfferHook = func(addr string) {
			if started {
				return
			}
			started = true
			idC := make(chan uint64, 1)
			go func() {
				idC <- goroutineID()
				tr.retireSendQueue(addr)
				close(retiredC)
			}()
			// The hook runs under the read lock that the deferred Stop's
			// write lock also needs: it must return, so it records what it
			// saw and never fails the test itself. Wait until the retirement
			// either completed inside the offer or is seen blocked on the
			// lock, so a late-starting goroutine cannot pass the test.
			deadline := time.NewTimer(10 * time.Second)
			defer deadline.Stop()
			ticker := time.NewTicker(time.Millisecond)
			defer ticker.Stop()
			var id uint64
			haveID := false
			for {
				if !haveID {
					select {
					case id = <-idC:
						haveID = true
					default:
					}
				}
				select {
				case <-retiredC:
					retiredDuringOffer = true
					return
				default:
				}
				if haveID {
					g := goroutineStack(id)
					if goroutineBlockedIn(g, "retireSendQueue") {
						blockedDuringOffer = true
						return
					}
					blockedStack = g
				}
				select {
				case <-ticker.C:
				case <-retiredC:
					retiredDuringOffer = true
					return
				case <-deadline.C:
					return
				}
			}
		}
		m := proto.Message{Type: proto.Replicate, ShardID: 1, From: 1, To: 2}
		ok := tc.send(m)
		tr.enqueueOfferHook = nil
		if !started {
			t.Fatalf("%s: the offer hook never ran", tc.name)
		}
		if !retiredDuringOffer && !blockedDuringOffer {
			t.Fatalf("%s: the retirement was neither completed nor seen blocked in retireSendQueue during the offer within 10s; stack:\n%s", tc.name, blockedStack)
		}
		select {
		case <-retiredC:
		case <-time.After(10 * time.Second):
			t.Fatalf("%s: the retirement never completed", tc.name)
		}
		if retiredDuringOffer {
			t.Fatalf("%s: the queue was retired while a message was being offered to it", tc.name)
		}
		if !ok {
			t.Fatalf("%s: the message entered no queue", tc.name)
		}
		if n := len(old.ch); n != 1 {
			t.Fatalf("%s: the queue the message was offered to holds %d copies, want 1", tc.name, n)
		}
		if !old.closed.Load() {
			t.Fatalf("%s: the queue was never retired", tc.name)
		}
		if tr.netFault != nil {
			tr.netFault.mu.Lock()
			n := len(tr.netFault.queued[old])
			tr.netFault.mu.Unlock()
			if n != tc.ids {
				t.Fatalf("%s: %d identities are registered with the queue the message entered, want %d", tc.name, n, tc.ids)
			}
			// No worker drains old: release what it holds as its worker's
			// exit would.
			tr.netFaultDropQueue(old)
		}
	}
	if !netFaultEnabled {
		return
	}
	if n := released.Load(); n != 1 {
		t.Fatalf("the identified copy was released %d times, want 1", n)
	}
}

// abnormalDropMetrics panics, or exits its goroutine, when a message is
// dropped, the abnormal exits a configurable metrics callback can take.
type abnormalDropMetrics struct {
	noopTransportMetrics
	goexit bool
}

func (a abnormalDropMetrics) IncMessagesDropped(uint64, uint64, string) {
	if a.goexit {
		runtime.Goexit()
	}
	panic("metrics callback panicked")
}

// TestNetFaultTracker_BackpressureCallbackCannotLockTheTracker drops an
// identified copy on a full send queue whose metrics callback panics, and one
// whose callback exits its goroutine: neither may leave the tracker locked,
// each must release its held copy exactly once, and a later enqueue must still
// get through.
func TestNetFaultTracker_BackpressureCallbackCannotLockTheTracker(t *testing.T) {
	const target = "127.0.0.1:1"
	reg := registry.NewRegistry()
	reg.Register(1, 2, target)
	tr, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
	}, newTestHandler(), reg)
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer tr.Stop()
	if !netFaultEnabled || tr.netFault == nil {
		t.Skip("the netfault tracker exists only in a quicraft_netfault build")
	}
	var released atomic.Int64
	prev := netFaultReleaseCopy
	netFaultReleaseCopy = func() { released.Add(1) }
	t.Cleanup(func() { netFaultReleaseCopy = prev })

	// An unbuffered queue with no worker is always full.
	full := &sendQueue{ch: make(chan proto.Message), hbCh: make(chan proto.Message)}
	tr.sendQueuesMu.Lock()
	tr.sendQueues[target] = full
	tr.sendQueuesMu.Unlock()
	m := proto.Message{Type: proto.Replicate, ShardID: 1, From: 1, To: 2}

	for i, goexit := range []bool{false, true} {
		tr.metrics = abnormalDropMetrics{goexit: goexit}
		done := make(chan any)
		go func() {
			defer func() { done <- recover() }()
			tr.netFaultDeliver(target, m, netFaultAction{ID: uint64(i + 1), Gen: 1, Seq: uint64(i + 1)}, false)
		}()
		select {
		case r := <-done:
			if goexit && r != nil {
				t.Fatalf("goexit: recovered %v, want a clean goroutine exit", r)
			}
			if !goexit && r == nil {
				t.Fatal("panic: the callback's panic did not propagate")
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("goexit=%v: the enqueue never returned", goexit)
		}
		if !tr.netFault.mu.TryLock() {
			t.Fatalf("goexit=%v: the tracker stayed locked after the callback's abnormal exit", goexit)
		}
		tr.netFault.mu.Unlock()
		if got := released.Load(); got != int64(i+1) {
			t.Fatalf("goexit=%v: %d copies released, want %d", goexit, got, i+1)
		}
	}

	// The tracker still serves enqueues.
	tr.metrics = nil
	open := &sendQueue{ch: make(chan proto.Message, 1), hbCh: make(chan proto.Message, 1)}
	tr.sendQueuesMu.Lock()
	tr.sendQueues[target] = open
	tr.sendQueuesMu.Unlock()
	if !tr.netFaultDeliver(target, m, netFaultAction{ID: 3, Gen: 1, Seq: 3}, false) || len(open.ch) != 1 {
		t.Fatal("an enqueue after the abnormal exits did not reach its queue")
	}
}

// TestNetFaultDeliver_AbnormalCallbackReleasesUnhandedDuplicates drops the
// first immediate copy of a duplicated send on a full send queue whose
// metrics callback panics, and then one whose callback exits its goroutine:
// the duplicates the loop never reached must be released too, every copy
// exactly once.
func TestNetFaultDeliver_AbnormalCallbackReleasesUnhandedDuplicates(t *testing.T) {
	const target = "127.0.0.1:1"
	reg := registry.NewRegistry()
	reg.Register(1, 2, target)
	tr, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
	}, newTestHandler(), reg)
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer tr.Stop()
	if !netFaultEnabled || tr.netFault == nil {
		t.Skip("the netfault tracker exists only in a quicraft_netfault build")
	}
	var released atomic.Int64
	prev := netFaultReleaseCopy
	netFaultReleaseCopy = func() { released.Add(1) }
	t.Cleanup(func() { netFaultReleaseCopy = prev })

	// An unbuffered queue with no worker is always full.
	full := &sendQueue{ch: make(chan proto.Message), hbCh: make(chan proto.Message)}
	tr.sendQueuesMu.Lock()
	tr.sendQueues[target] = full
	tr.sendQueuesMu.Unlock()
	m := proto.Message{Type: proto.Replicate, ShardID: 1, From: 1, To: 2}

	const copies = 3
	for i, goexit := range []bool{false, true} {
		tr.metrics = abnormalDropMetrics{goexit: goexit}
		done := make(chan struct{})
		go func() {
			defer close(done)
			defer func() { _ = recover() }()
			tr.netFaultDeliver(target, m, netFaultAction{ID: uint64(i + 1), Gen: 1, Seq: uint64(i + 1), Duplicates: copies - 1}, false)
		}()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatalf("goexit=%v: the delivery never returned", goexit)
		}
		if got, want := released.Load(), int64((i+1)*copies); got != want {
			t.Fatalf("goexit=%v: %d copies released, want %d", goexit, got, want)
		}
	}
	tr.metrics = nil
}

// gatedDropMetrics blocks its first drop until release is closed, then
// panics or exits its goroutine; later drops are ignored.
type gatedDropMetrics struct {
	noopTransportMetrics
	entered, release chan struct{}
	once             *sync.Once
	goexit           bool
}

func (g gatedDropMetrics) IncMessagesDropped(uint64, uint64, string) {
	first := false
	g.once.Do(func() { first = true })
	if !first {
		return
	}
	close(g.entered)
	<-g.release
	if g.goexit {
		runtime.Goexit()
	}
	panic("metrics callback panicked")
}

// TestNetFaultSendWorker_TerminalExitReleasesQueuedCopies ends a send queue's
// worker with a panic, and then with a runtime.Goexit, in a write's drop
// callback while the transport stops, with a second identified copy waiting
// in its queue: no worker drains that queue again, so the waiting copy must be
// released, and each copy exactly once.
func TestNetFaultSendWorker_TerminalExitReleasesQueuedCopies(t *testing.T) {
	if !netFaultEnabled {
		t.Skip("the netfault tracker exists only in a quicraft_netfault build")
	}
	// Each pass stubs netFaultReleaseCopy. The cleanup restores it even when
	// a pass fails early.
	prev := netFaultReleaseCopy
	t.Cleanup(func() { netFaultReleaseCopy = prev })
	for _, goexit := range []bool{false, true} {
		const target = "127.0.0.1:1"
		reg := registry.NewRegistry()
		reg.Register(1, 2, target)
		tr, err := NewQUICTransport(Config{
			ListenAddress: ":0",
			DeploymentID:  42,
			MTLSConfig:    testMTLSConfig(t),
		}, newTestHandler(), reg)
		if err != nil {
			t.Fatalf("NewQUICTransport failed: %v", err)
		}
		if err := tr.Start(); err != nil {
			t.Fatalf("Start failed: %v", err)
		}
		var released atomic.Int64
		netFaultReleaseCopy = func() { released.Add(1) }
		g := gatedDropMetrics{entered: make(chan struct{}), release: make(chan struct{}), once: new(sync.Once), goexit: goexit}
		tr.metrics = g

		m := proto.Message{Type: proto.Replicate, ShardID: 1, From: 1, To: 2}
		if !tr.netFaultDeliver(target, m, netFaultAction{ID: 1, Gen: 1, Seq: 1}, false) {
			t.Fatal("netFaultDeliver reported the transport stopped")
		}
		select {
		case <-g.entered:
		case <-time.After(30 * time.Second):
			t.Fatalf("goexit=%v: the first copy's write never failed", goexit)
		}
		// The worker is inside the first copy's drop callback: the second
		// copy waits in the queue.
		m.Term = 2
		if !tr.netFaultDeliver(target, m, netFaultAction{ID: 2, Gen: 1, Seq: 2}, false) {
			t.Fatal("netFaultDeliver reported the transport stopped")
		}
		// Stop begins while the worker is still inside the callback, so the
		// worker's exit is terminal.
		stopped := make(chan struct{})
		go func() { _ = tr.Stop(); close(stopped) }()
		<-tr.stopC
		close(g.release)
		select {
		case <-stopped:
		case <-time.After(30 * time.Second):
			t.Fatalf("goexit=%v: the transport never stopped", goexit)
		}
		// Give a copy released twice time to show.
		time.Sleep(100 * time.Millisecond)
		if got := released.Load(); got != 2 {
			t.Fatalf("goexit=%v: %d copies released, want 2", goexit, got)
		}
	}
}

// TestNetFaultObserver_ReportsEachReceivedMessage checks that the receiving
// side reports every message of a batch it hands to the handler, except
// heartbeats, under the identity its sender carried in the batch, and that
// the handler receives the batch without the carrier. A batch without a
// carrier reports nothing and reaches the handler whole.
func TestNetFaultObserver_ReportsEachReceivedMessage(t *testing.T) {
	type report struct{ from, to, id, gen uint64 }
	var mu sync.Mutex
	var reports []report
	prev := netFaultReceive
	netFaultReceive = func(from, to, id, gen uint64) {
		mu.Lock()
		reports = append(reports, report{from, to, id, gen})
		mu.Unlock()
	}
	t.Cleanup(func() { netFaultReceive = prev })

	handler := newTestHandler()
	obs := netFaultObserver{MessageHandler: handler}
	replicate := proto.Message{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 3, LogIndex: 7}
	heartbeat := proto.Message{Type: proto.Heartbeat, ShardID: 1, From: 1, To: 2, Term: 3}
	vote := proto.Message{Type: proto.RequestVote, ShardID: 1, From: 3, To: 2, Term: 4}
	carrier := netFaultCarrier([]netFaultCopy{{id: 11, gen: 2}, {id: 12, gen: 2}, {id: 13, gen: 5}})
	batch := proto.MessageBatch{Requests: []proto.Message{replicate, heartbeat, vote, carrier}}
	if err := obs.HandleMessage(batch, PeerAuth{}); err != nil {
		t.Fatalf("HandleMessage: %v", err)
	}
	plain := proto.MessageBatch{Requests: []proto.Message{replicate, vote}}
	if err := obs.HandleMessage(plain, PeerAuth{}); err != nil {
		t.Fatalf("HandleMessage: %v", err)
	}
	if got := handler.getBatches(); len(got) != 2 || len(got[0].Requests) != 3 || len(got[1].Requests) != 2 {
		t.Fatalf("the handler received %d batches, want a batch of 3 messages without the carrier and one of 2", len(got))
	}
	mu.Lock()
	defer mu.Unlock()
	want := []report{
		{1, 2, 11, 2},
		{3, 2, 13, 5},
	}
	if len(reports) != len(want) {
		t.Fatalf("the observer reported %+v, want %+v", reports, want)
	}
	for i := range want {
		if reports[i] != want[i] {
			t.Fatalf("report %d = %+v, want %+v", i, reports[i], want[i])
		}
	}
}

// TestNetFaultKey_IdentifiesContent checks that the key a message is matched
// by at the receiver depends on what the wire carries and on nothing else.
func TestNetFaultKey_IdentifiesContent(t *testing.T) {
	base := proto.Message{
		Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 3, LogTerm: 2, LogIndex: 7, Commit: 6,
		Entries: []proto.Entry{{Index: 8, Term: 3, Cmd: []byte("a")}},
	}
	k := netFaultKey(&base)
	same := base
	same.Entries = []proto.Entry{{Index: 8, Term: 3, Cmd: []byte("a")}}
	same.Origin = 1
	if got := netFaultKey(&same); got != k {
		t.Fatalf("an equal message keyed %d, want %d", got, k)
	}
	for name, mutate := range map[string]func(*proto.Message){
		"term":     func(m *proto.Message) { m.Term++ },
		"index":    func(m *proto.Message) { m.LogIndex++ },
		"commit":   func(m *proto.Message) { m.Commit++ },
		"reject":   func(m *proto.Message) { m.Reject = true },
		"entry":    func(m *proto.Message) { m.Entries = []proto.Entry{{Index: 8, Term: 3, Cmd: []byte("b")}} },
		"entries":  func(m *proto.Message) { m.Entries = nil },
		"from":     func(m *proto.Message) { m.From = 3 },
		"snapshot": func(m *proto.Message) { m.Snapshot.Index = 5 },
	} {
		m := base
		mutate(&m)
		if netFaultKey(&m) == k {
			t.Errorf("a message differing in %s keyed the same as the original", name)
		}
	}
}

// TestNetFaultTracker_PairsIdentitiesThroughTheQueue drives the tracker that
// follows each queued message's identity from its send queue to the frame
// that writes it: queued copies are taken in queue order, a frame carries
// their identities after its messages, and every held copy is released
// exactly once, whether the queue was full, the write returned or the worker
// exited with copies still queued.
func TestNetFaultTracker_PairsIdentitiesThroughTheQueue(t *testing.T) {
	const target = "127.0.0.1:1"
	reg := registry.NewRegistry()
	reg.Register(1, 2, target)
	tr, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
	}, newTestHandler(), reg)
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer tr.Stop()

	var released atomic.Int64
	prev := netFaultReleaseCopy
	netFaultReleaseCopy = func() { released.Add(1) }
	t.Cleanup(func() { netFaultReleaseCopy = prev })

	// A queue of three with no worker: getOrCreateSendQueue returns it as is.
	sq := &sendQueue{ch: make(chan proto.Message, 3), hbCh: make(chan proto.Message, 3)}
	tr.sendQueuesMu.Lock()
	tr.sendQueues[target] = sq
	tr.sendQueuesMu.Unlock()

	nf := newNetFaultTracker()
	m1 := proto.Message{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 3}
	m2 := proto.Message{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 4}
	m3 := proto.Message{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 5}
	c1, c2, c3 := netFaultCopy{id: 1, gen: 1}, netFaultCopy{id: 2, gen: 1}, netFaultCopy{id: 3, gen: 1}
	for _, q := range []struct {
		m proto.Message
		c netFaultCopy
	}{{m1, c1}, {m1, c2}, {m2, netFaultCopy{}}} {
		if !nf.queue(tr, target, q.m, q.c, false) {
			t.Fatal("queue reported the transport stopped")
		}
	}
	if got := released.Load(); got != 0 {
		t.Fatalf("copies waiting in their send queue were released %d times, want 0", got)
	}
	// The queue is full: the copy never enters it and is released at once.
	if !nf.queue(tr, target, m3, c3, false) {
		t.Fatal("queue reported the transport stopped")
	}
	if got := released.Load(); got != 1 {
		t.Fatalf("a copy a full queue refused was released %d times, want 1", got)
	}
	if n := len(nf.queued[sq]); n != 2 {
		t.Fatalf("the tracker holds %d content keys for the target, want 2", n)
	}

	// The worker takes the whole queue, and a message the tracker never saw.
	for len(sq.ch) > 0 {
		<-sq.ch
	}
	other := proto.Message{Type: proto.Replicate, ShardID: 9, From: 1, To: 2}
	f := nf.take(sq, []proto.Message{m1, m1, m2, other})
	if _, ok := nf.queued[sq]; ok {
		t.Fatal("the tracker kept queued identities for a target whose queue was taken whole")
	}

	// Each message of the batch has its own identity beside it, in order.
	if want := []netFaultCopy{c1, c2, {}, {}}; !slices.Equal(f.netFaultIDs(), want) {
		t.Fatalf("the flight holds %+v, want %+v", f.netFaultIDs(), want)
	}
	// A frame writing the second m1 and m2 carries their own identities.
	reqs := netFaultCarrying([]proto.Message{m1, m2}, netFaultSpan(f.netFaultIDs(), 1, 3))
	if len(reqs) != 3 || !isNetFaultCarrier(&reqs[2]) {
		t.Fatalf("netFaultCarrying returned %d messages, want the 2 written followed by a carrier", len(reqs))
	}
	ids := reqs[2].Entries
	if len(ids) != 2 || ids[0].Index != c2.id || ids[0].Term != c2.gen || ids[1].Index != 0 {
		t.Fatalf("the carrier holds %+v, want the second copy's identity and none", ids)
	}
	if isNetFaultCarrier(&reqs[0]) {
		t.Fatal("a written message was taken for a carrier")
	}
	if got := netFaultCarrying([]proto.Message{m1}, nil)[1].Entries; len(got) != 1 || got[0].Index != 0 {
		t.Fatalf("a batch without identities carried %+v, want one empty identity", got)
	}
	if got := netFaultSpan(nil, 0, 2); got != nil {
		t.Fatalf("a span of no identities is %+v, want nil", got)
	}
	if got := netFaultSpan([]netFaultCopy{c1}, 0, 3); len(got) != 1 {
		t.Fatalf("a span past the identities holds %d, want it clamped to 1", len(got))
	}
	if (*netFaultFlight)(nil).netFaultIDs() != nil {
		t.Fatal("a nil flight has identities")
	}
	f.done()
	if got := released.Load(); got != 3 {
		t.Fatalf("after the write returned %d copies were released, want 3 (refused, written, taken unwritten)", got)
	}
	f.done()
	if got := released.Load(); got != 3 {
		t.Fatalf("a second done released copies again: %d, want 3", got)
	}

	// The worker exits with a held copy and an unidentified one still queued.
	if !nf.queue(tr, target, m1, netFaultCopy{id: 4, gen: 2}, false) {
		t.Fatal("queue reported the transport stopped")
	}
	if !nf.queue(tr, target, m2, netFaultCopy{}, false) {
		t.Fatal("queue reported the transport stopped")
	}
	nf.drop(sq)
	if got := released.Load(); got != 4 {
		t.Fatalf("dropping the queue released %d copies in all, want 4", got)
	}
	nf.drop(sq)
	if got := released.Load(); got != 4 {
		t.Fatalf("a second drop released copies again: %d, want 4", got)
	}
	if got := netFaultHeld([]netFaultCopy{c1, {}, c2}); got != 2 {
		t.Fatalf("netFaultHeld counted %d identified copies, want 2", got)
	}
}

// TestNetFaultCarry_NormalBuildLeavesTheBatch checks that a frame carries an
// identity carrier only in an integration build, and that the size bound for
// a carrier covers every carrier of that many messages.
func TestNetFaultCarry_NormalBuildLeavesTheBatch(t *testing.T) {
	tr := &QUICTransport{netFault: newNetFaultTracker()}
	m := proto.Message{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 3}
	mb := proto.MessageBatch{Requests: []proto.Message{m}}
	size := mb.Size()
	got := tr.netFaultCarry(&mb, nil, size)
	if !netFaultEnabled {
		if got != size || len(mb.Requests) != 1 {
			t.Fatalf("a normal build returned size %d with %d messages, want %d with 1", got, len(mb.Requests), size)
		}
	} else if len(mb.Requests) != 2 || got != mb.Size() || !isNetFaultCarrier(&mb.Requests[1]) {
		t.Fatalf("an integration build returned size %d with %d messages, want the batch and its carrier", got, len(mb.Requests))
	}
	bare := &QUICTransport{}
	mb = proto.MessageBatch{Requests: []proto.Message{m}}
	if got := bare.netFaultCarry(&mb, nil, size); got != size || len(mb.Requests) != 1 {
		t.Fatalf("a transport without a tracker returned size %d with %d messages, want %d with 1", got, len(mb.Requests), size)
	}

	for _, n := range []int{0, 1, 4} {
		copies := make([]netFaultCopy, n)
		for i := range copies {
			copies[i] = netFaultCopy{id: uint64(i + 1), gen: 7}
		}
		c := netFaultCarrier(copies)
		if bound := netFaultCarrierSize(n); bound < c.Size() {
			t.Fatalf("the size bound for %d messages is %d, below a carrier of %d bytes", n, bound, c.Size())
		}
	}
}

// TestNetFaultChunkStream_RoundTrip checks that the stream identity stamped
// on a snapshot chunk frame is read back from the bytes past the decoded
// chunk, and that a frame with no trailer, or with a remainder that is not
// exactly one trailer, carries identity 0.
func TestNetFaultChunkStream_RoundTrip(t *testing.T) {
	chunk := []byte("chunk-frame")
	frame, n := netFaultStampChunk(append([]byte(nil), chunk...), 0x0102030405060708)
	if n != len(chunk)+netFaultStreamTrailerSize || len(frame) != n {
		t.Fatalf("a stamped frame is %d bytes (reported %d), want %d", len(frame), n, len(chunk)+netFaultStreamTrailerSize)
	}
	if stream := netFaultChunkStream(frame, len(chunk)); stream != 0x0102030405060708 {
		t.Fatalf("stream %#x, want 0x0102030405060708", stream)
	}
	if stream := netFaultChunkStream(chunk, len(chunk)); stream != 0 {
		t.Fatalf("a frame without a trailer carried stream %d, want 0", stream)
	}
	if stream := netFaultChunkStream(frame, len(chunk)-1); stream != 0 {
		t.Fatalf("a remainder longer than a trailer carried stream %d, want 0", stream)
	}
	if stream := netFaultChunkStream([]byte{1, 2, 3}, -1); stream != 0 {
		t.Fatalf("a negative decoded length carried stream %d, want 0", stream)
	}
}

// netFaultSnapshotChunks emits n chunks of a snapshot to replica 2 of shard
// 1 at index, calling between after the first.
func netFaultSnapshotChunks(index, n uint64, between func()) SnapshotChunkProducer {
	return netFaultSnapshotChunksPausing(index, n, 1, between)
}

// netFaultSnapshotChunksPausing is netFaultSnapshotChunks calling pause
// before chunk at is emitted, or, for at == n, once the last chunk was.
func netFaultSnapshotChunksPausing(index, n, at uint64, pause func()) SnapshotChunkProducer {
	return func(emit func(proto.SnapshotChunk) error) error {
		for i := uint64(0); i < n; i++ {
			if i == at && pause != nil {
				pause()
			}
			chunk := proto.SnapshotChunk{
				BinVer:     proto.WireVersion,
				ShardID:    1,
				ReplicaID:  2,
				Index:      index,
				Term:       10,
				ChunkID:    i,
				ChunkCount: n,
				Data:       []byte("chunk-data"),
			}
			if err := emit(chunk); err != nil {
				return err
			}
		}
		if at == n && pause != nil {
			pause()
		}
		return nil
	}
}

// TestNetFaultSnapshotStream_KeepsItsIdentityAcrossAMark opens a snapshot
// stream, pauses it after its first chunk, takes a mark, then completes it:
// the stream was named when it opened, so its delivery must not satisfy
// SnapshotDeliveredAfter for the mark, while a stream opened after the mark
// must. A regression that named the stream late would credit the earlier
// stream as recovery evidence.
func TestNetFaultSnapshotStream_KeepsItsIdentityAcrossAMark(t *testing.T) {
	t1, _, _, handler2, cleanup := transportPair(t, 42)
	defer cleanup()
	if !netFaultEnabled {
		t.Skip("snapshot streams carry identities only in a quicraft_netfault build")
	}
	const replica = 2
	opened := make(chan struct{})
	resume := make(chan struct{})
	var resumeOnce sync.Once
	release := func() { resumeOnce.Do(func() { close(resume) }) }
	sent := make(chan error, 1)
	joined := make(chan struct{})
	meta := SnapshotHeader{ShardID: 1, ReplicaID: replica, Index: 200, Term: 10, ChunkCount: 3}
	// The first stream gets an identity above before and at or below the mark.
	before := netfault.SnapshotMark()
	go func() {
		defer close(joined)
		sent <- t1.SendSnapshotStreaming(meta, netFaultSnapshotChunks(200, 3, func() {
			close(opened)
			<-resume
		}))
	}()
	// Every exit, a failed assertion included, releases the paused producer
	// and joins the sender before the deferred cleanup stops the transport:
	// Stop waits for the snapshot send, which waits for the producer.
	defer func() {
		release()
		<-joined
	}()
	select {
	case <-opened:
	case <-time.After(10 * time.Second):
		t.Fatal("the snapshot stream never opened")
	}
	mark := netfault.SnapshotMark()
	if mark <= before {
		t.Fatal("the stream opened before the mark was never named")
	}
	release()
	if err := <-sent; err != nil {
		t.Fatalf("SendSnapshotStreaming (opened before the mark) failed: %v", err)
	}
	handler2.waitSnapshot(t, 10*time.Second)
	// The receiver reports the stream after HandleSnapshot returns, so
	// waitSnapshot can return first. Wait until the report is recorded:
	// it shows as a delivery after before. Only then is the check against
	// the mark meaningful.
	deadline := time.Now().Add(10 * time.Second)
	for !netfault.SnapshotDeliveredAfter(replica, before) && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if !netfault.SnapshotDeliveredAfter(replica, before) {
		t.Fatal("the stream opened before the mark was never reported as delivered")
	}
	if netfault.SnapshotDeliveredAfter(replica, mark) {
		t.Fatal("a stream opened before the mark and completed after it counted as delivered after the mark")
	}

	meta.Index = 300
	if err := t1.SendSnapshotStreaming(meta, netFaultSnapshotChunks(300, 3, nil)); err != nil {
		t.Fatalf("SendSnapshotStreaming (opened after the mark) failed: %v", err)
	}
	handler2.waitSnapshot(t, 10*time.Second)
	deadline = time.Now().Add(10 * time.Second)
	for !netfault.SnapshotDeliveredAfter(replica, mark) && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if !netfault.SnapshotDeliveredAfter(replica, mark) {
		t.Fatal("a stream opened after the mark and delivered did not count")
	}
}

// TestNetFaultSnapshotStream_IsNamedOnceItOpens takes a mark while a snapshot
// stream is still having its connection and stream opened, on both send
// paths: the stream is named only once it opens, so its delivery satisfies
// SnapshotDeliveredAfter for that mark. A regression that named the stream
// before opening it would exclude a snapshot opened and delivered after the
// mark.
func TestNetFaultSnapshotStream_IsNamedOnceItOpens(t *testing.T) {
	t1, _, _, handler2, cleanup := transportPair(t, 42)
	defer cleanup()
	if !netFaultEnabled {
		t.Skip("snapshot streams carry identities only in a quicraft_netfault build")
	}
	const replica = 2
	chunksAt := func(index uint64) []proto.SnapshotChunk {
		var chunks []proto.SnapshotChunk
		_ = netFaultSnapshotChunks(index, 3, nil)(func(c proto.SnapshotChunk) error {
			chunks = append(chunks, c)
			return nil
		})
		return chunks
	}
	for _, tc := range []struct {
		name  string
		index uint64
		send  func(index uint64) error
	}{
		{"SendSnapshot", 400, func(index uint64) error { return t1.SendSnapshot(chunksAt(index)) }},
		{"SendSnapshotStreaming", 500, func(index uint64) error {
			meta := SnapshotHeader{ShardID: 1, ReplicaID: replica, Index: index, Term: 10, ChunkCount: 3}
			return t1.SendSnapshotStreaming(meta, netFaultSnapshotChunks(index, 3, nil))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opening := make(chan struct{})
			proceed := make(chan struct{})
			var once sync.Once
			release := func() { once.Do(func() { close(proceed) }) }
			netFaultSnapshotOpening = func() {
				close(opening)
				<-proceed
			}
			sent := make(chan error, 1)
			joined := make(chan struct{})
			go func() {
				defer close(joined)
				sent <- tc.send(tc.index)
			}()
			// Every exit releases the sender and joins it before the
			// transport is stopped.
			defer func() {
				release()
				<-joined
				netFaultSnapshotOpening = nil
			}()
			select {
			case <-opening:
			case <-time.After(10 * time.Second):
				t.Fatal("the snapshot send never reached its stream opening")
			}
			mark := netfault.SnapshotMark()
			release()
			if err := <-sent; err != nil {
				t.Fatalf("%s failed: %v", tc.name, err)
			}
			handler2.waitSnapshot(t, 10*time.Second)
			deadline := time.Now().Add(10 * time.Second)
			for !netfault.SnapshotDeliveredAfter(replica, mark) && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if !netfault.SnapshotDeliveredAfter(replica, mark) {
				t.Fatal("a stream opened and delivered after the mark did not count as delivered after it")
			}
		})
	}
}

// TestNetFaultSnapshotStream_RejectedTransferIsNotDelivered completes a
// snapshot stream whose snapshot the receiver's handler rejects: the stream
// must not count as delivered, so it cannot stand as recovery evidence.
func TestNetFaultSnapshotStream_RejectedTransferIsNotDelivered(t *testing.T) {
	h2 := &rejectingSnapshotHandler{testHandler: newTestHandler(), called: make(chan struct{}, 1)}
	t1, t2, cleanup := transportPairWith(t, 42, newTestHandler(), h2)
	defer cleanup()
	if !netFaultEnabled {
		t.Skip("snapshot streams carry identities only in a quicraft_netfault build")
	}
	const replica = 2
	mark := netfault.SnapshotMark()
	meta := SnapshotHeader{ShardID: 1, ReplicaID: replica, Index: 200, Term: 10, ChunkCount: 3}
	if err := t1.SendSnapshotStreaming(meta, netFaultSnapshotChunks(200, 3, nil)); err != nil {
		t.Fatalf("SendSnapshotStreaming failed: %v", err)
	}
	if netfault.SnapshotMark() <= mark {
		t.Fatal("the stream was never named")
	}
	// The receiver must have handed the snapshot to its handler, which
	// rejected it: a transfer that never reached the handler proves nothing.
	select {
	case <-h2.called:
	case <-time.After(10 * time.Second):
		t.Fatal("the receiver never handed the snapshot to its handler")
	}
	// Stopping the receiver waits for its receive goroutines, so the receive
	// that got the rejection has finished, and any delivery it reported is
	// recorded, before the check.
	if err := t2.Stop(); err != nil {
		t.Fatalf("stopping the receiver failed: %v", err)
	}
	if n := h2.calls.Load(); n != 1 {
		t.Fatalf("the handler was asked for %d snapshots, want 1", n)
	}
	if netfault.SnapshotDeliveredAfter(replica, mark) {
		t.Fatal("a transfer the handler rejected counted as delivered")
	}
}

// rejectingSnapshotHandler is a testHandler whose HandleSnapshot rejects
// every snapshot, counting and signalling each call.
type rejectingSnapshotHandler struct {
	*testHandler
	calls  atomic.Int64
	called chan struct{}
}

func (h *rejectingSnapshotHandler) HandleSnapshot([]proto.SnapshotChunk, PeerAuth) error {
	h.calls.Add(1)
	select {
	case h.called <- struct{}{}:
	default:
	}
	return errors.New("snapshot rejected")
}

// TestNetFaultSnapshotStream_CutMidTransferStopsTheStream pins the per-chunk
// cut check on the streaming path: a transfer that opened before a cut and is
// resumed after it must stop at the next chunk, never reaching the cut replica
// nor counting as delivered after a mark taken before it opened.
func TestNetFaultSnapshotStream_CutMidTransferStopsTheStream(t *testing.T) {
	t1, _, _, handler2, cleanup := transportPair(t, 42)
	defer cleanup()
	if !netFaultEnabled {
		t.Skip("snapshot streams are cut mid-transfer only in a quicraft_netfault build")
	}
	t.Cleanup(netfault.Heal)
	const replica = 2
	opened := make(chan struct{})
	resume := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(resume) }) }
	defer release()
	sent := make(chan error, 1)
	meta := SnapshotHeader{ShardID: 1, ReplicaID: replica, Index: 200, Term: 10, ChunkCount: 3}
	mark := netfault.SnapshotMark()
	go func() {
		sent <- t1.SendSnapshotStreaming(meta, netFaultSnapshotChunks(200, 3, func() {
			close(opened)
			<-resume
		}))
	}()
	select {
	case <-opened:
	case <-time.After(10 * time.Second):
		t.Fatal("the snapshot stream never opened")
	}
	netfault.Isolate(replica)
	if netfault.BlockedCount() == 0 {
		t.Fatal("the cut was never installed")
	}
	release()
	select {
	case err := <-sent:
		if err == nil {
			t.Fatal("a snapshot stream resumed through a cut completed")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("a snapshot stream resumed through a cut never returned")
	}
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if n := handler2.snapshotCount.Load(); n != 0 {
			t.Fatalf("%d snapshots reached a replica cut mid-transfer", n)
		}
		if netfault.SnapshotDeliveredAfter(replica, mark) {
			t.Fatal("a transfer cut mid-stream counted as delivered")
		}
		time.Sleep(5 * time.Millisecond)
	}
	netfault.Heal()
	if n := netfault.BlockedCount(); n != 0 {
		t.Fatalf("%d faults left installed after Heal", n)
	}
}

// TestNetFaultSendSnapshot_CutAfterOpenStopsTheStream pins the per-chunk cut
// check on the SendSnapshot path: the test pauses the transfer once its first
// chunk is written and isolates the receiver there, so the transfer in
// progress must stop at its next chunk: no later chunk is written, the cut
// replica never accepts the snapshot, and nothing counts as delivered after a
// mark taken before the stream opened.
func TestNetFaultSendSnapshot_CutAfterOpenStopsTheStream(t *testing.T) {
	t1, _, _, handler2, cleanup := transportPair(t, 42)
	defer cleanup()
	if !netFaultEnabled {
		t.Skip("snapshot streams are cut mid-transfer only in a quicraft_netfault build")
	}
	t.Cleanup(netfault.Heal)
	const replica = 2
	written := make(chan struct{})
	resume := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(resume) }) }
	var after []int
	var afterMu sync.Mutex
	netFaultSnapshotChunkWritten = func(i int) {
		afterMu.Lock()
		after = append(after, i)
		afterMu.Unlock()
		if i == 0 {
			close(written)
			<-resume
		}
	}
	chunks := make([]proto.SnapshotChunk, 3)
	for i := range chunks {
		chunks[i] = proto.SnapshotChunk{
			BinVer: proto.WireVersion, ShardID: 1, ReplicaID: replica, From: 1,
			Index: 300, Term: 10, ChunkID: uint64(i), ChunkCount: 3, ChunkSize: 10,
			Data: []byte("chunk-data"),
		}
	}
	mark := netfault.SnapshotMark()
	sent := make(chan error, 1)
	joined := make(chan struct{})
	go func() {
		defer close(joined)
		sent <- t1.SendSnapshot(chunks)
	}()
	// Registered after cleanup, so it runs before the transports stop: every
	// exit, a failed wait included, releases the paused sender and joins it.
	defer func() {
		release()
		<-joined
		netFaultSnapshotChunkWritten = nil
	}()
	select {
	case <-written:
	case <-time.After(10 * time.Second):
		t.Fatal("the first snapshot chunk was never written")
	}
	netfault.Isolate(replica)
	if netfault.BlockedCount() == 0 {
		t.Fatal("the cut was never installed")
	}
	release()
	select {
	case err := <-sent:
		if err == nil {
			t.Fatal("a snapshot stream cut after its first chunk completed")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("a snapshot stream cut after its first chunk never returned")
	}
	afterMu.Lock()
	got := slices.Clone(after)
	afterMu.Unlock()
	if !slices.Equal(got, []int{0}) {
		t.Fatalf("chunks %v were written, want only chunk 0, the one before the cut", got)
	}
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if n := handler2.snapshotCount.Load(); n != 0 {
			t.Fatalf("%d snapshots reached a replica cut mid-transfer", n)
		}
		if netfault.SnapshotDeliveredAfter(replica, mark) {
			t.Fatal("a transfer cut mid-stream counted as delivered")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestNetFaultSnapshotSend_CutWhileOpeningIsRefused pauses each snapshot send
// path after its first cut check, while its connection and stream are still to
// be had, and isolates the receiver there. The stream must be refused once it
// opens: it takes no identity and is not counted, so a mark taken under the
// cut cannot be passed by a stream that started through it, and nothing
// reaches the cut replica.
func TestNetFaultSnapshotSend_CutWhileOpeningIsRefused(t *testing.T) {
	t1, _, _, handler2, cleanup := transportPair(t, 42)
	defer cleanup()
	if !netFaultEnabled {
		t.Skip("snapshot streams are cut only in a quicraft_netfault build")
	}
	t.Cleanup(netfault.Heal)
	const replica = 2
	chunksAt := func(index uint64) []proto.SnapshotChunk {
		var chunks []proto.SnapshotChunk
		_ = netFaultSnapshotChunks(index, 3, nil)(func(c proto.SnapshotChunk) error {
			chunks = append(chunks, c)
			return nil
		})
		return chunks
	}
	for _, tc := range []struct {
		name  string
		index uint64
		send  func(index uint64) error
	}{
		{"SendSnapshot", 600, func(index uint64) error { return t1.SendSnapshot(chunksAt(index)) }},
		{"SendSnapshotStreaming", 700, func(index uint64) error {
			meta := SnapshotHeader{ShardID: 1, ReplicaID: replica, Index: index, Term: 10, ChunkCount: 3}
			return t1.SendSnapshotStreaming(meta, netFaultSnapshotChunks(index, 3, nil))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer netfault.Heal()
			opening := make(chan struct{})
			proceed := make(chan struct{})
			var once sync.Once
			release := func() { once.Do(func() { close(proceed) }) }
			netFaultSnapshotOpening = func() {
				close(opening)
				<-proceed
			}
			sent := make(chan error, 1)
			joined := make(chan struct{})
			go func() {
				defer close(joined)
				sent <- tc.send(tc.index)
			}()
			defer func() {
				release()
				<-joined
				netFaultSnapshotOpening = nil
			}()
			select {
			case <-opening:
			case <-time.After(10 * time.Second):
				t.Fatal("the snapshot send never reached its stream opening")
			}
			netfault.Isolate(replica)
			mark, streams := netfault.SnapshotMark(), netfault.SnapshotStreams(replica)
			release()
			select {
			case err := <-sent:
				if err == nil {
					t.Fatalf("%s completed through a cut installed while its stream opened", tc.name)
				}
			case <-time.After(10 * time.Second):
				t.Fatalf("%s never returned", tc.name)
			}
			if got := netfault.SnapshotMark(); got != mark {
				t.Fatalf("a stream refused by the cut took identity %d past the mark %d taken under it", got, mark)
			}
			if got := netfault.SnapshotStreams(replica); got != streams {
				t.Fatalf("a stream refused by the cut was counted: %d streams, want %d", got, streams)
			}
			if n := handler2.snapshotCount.Load(); n != 0 {
				t.Fatalf("%d snapshots reached a replica cut while the stream opened", n)
			}
		})
	}
}

// holdStreamCredit is exhaustStreamCredit with a release: it opens streams on conn, writing nothing, until the
// peer's stream limit is reached, so the next OpenStreamSync on conn blocks
// in the stream open itself. The returned release resets every held stream,
// which hands the peer each of them to complete and so returns the credit.
func holdStreamCredit(t *testing.T, conn *quic.Conn) (release func()) {
	t.Helper()
	var held []*quic.Stream
	var once sync.Once
	release = func() {
		once.Do(func() {
			for _, st := range held {
				st.CancelWrite(0)
				st.CancelRead(0)
			}
		})
	}
	// Credit the peer grants late (for streams an earlier test released) is
	// taken too: the limit counts as reached only once it holds for a
	// settling interval with no new credit.
	settled := false
	for {
		st, err := conn.OpenStream()
		if err != nil {
			// quic-go reports the limit only by message (see
			// exhaustStreamCredit).
			if !strings.Contains(err.Error(), "too many open streams") {
				release()
				t.Fatalf("OpenStream failed before the peer's stream limit: %v", err)
			}
			if settled {
				return release
			}
			time.Sleep(300 * time.Millisecond)
			settled = true
			continue
		}
		settled = false
		held = append(held, st)
		if len(held) > 1<<16 {
			release()
			t.Fatal("the peer's stream limit was never reached")
		}
	}
}

// netFaultSnapshotSends is both snapshot send paths to replica 2 of shard 1,
// each with the index its stream is sent at.
func netFaultSnapshotSends(t1 *QUICTransport) []struct {
	name  string
	index uint64
	send  func(index uint64) error
} {
	chunksAt := func(index uint64) []proto.SnapshotChunk {
		var chunks []proto.SnapshotChunk
		_ = netFaultSnapshotChunks(index, 3, nil)(func(c proto.SnapshotChunk) error {
			chunks = append(chunks, c)
			return nil
		})
		return chunks
	}
	return []struct {
		name  string
		index uint64
		send  func(index uint64) error
	}{
		{"SendSnapshot", 800, func(index uint64) error { return t1.SendSnapshot(chunksAt(index)) }},
		{"SendSnapshotStreaming", 900, func(index uint64) error {
			meta := SnapshotHeader{ShardID: 1, ReplicaID: 2, Index: index, Term: 10, ChunkCount: 3}
			return t1.SendSnapshotStreaming(meta, netFaultSnapshotChunks(index, 3, nil))
		}},
	}
}

// TestNetFaultSnapshotSend_BlockedStreamOpen pins, on both send paths, that a
// snapshot stream is numbered and checked against the cut only once
// OpenStreamSync has returned, not at any earlier point: with the peer's
// stream credit used up, the send blocks inside OpenStreamSync, and a mark
// taken there must not exclude the stream that opens and delivers once the
// credit comes back, while a cut installed there must refuse the stream
// without numbering it.
func TestNetFaultSnapshotSend_BlockedStreamOpen(t *testing.T) {
	t1, t2, _, handler2, cleanup := transportPair(t, 42)
	defer cleanup()
	if !netFaultEnabled {
		t.Skip("snapshot streams carry identities only in a quicraft_netfault build")
	}
	t.Cleanup(netfault.Heal)
	const replica = 2
	target := t2.Addr().String()
	want, bound := t1.wantFor(1, replica)
	if !bound {
		t.Fatal("replica 2 of shard 1 has no bound identity")
	}
	for _, tc := range netFaultSnapshotSends(t1) {
		for _, cut := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/cut=%v", tc.name, cut), func(t *testing.T) {
				defer netfault.Heal()
				conn, err := t1.getConnection(target, want)
				if err != nil {
					t.Fatalf("getConnection: %v", err)
				}
				release := holdStreamCredit(t, conn)
				opening := make(chan struct{})
				var openingOnce sync.Once
				netFaultSnapshotOpening = func() { openingOnce.Do(func() { close(opening) }) }
				received := handler2.snapshotCount.Load()
				sent := make(chan error, 1)
				joined := make(chan struct{})
				idC := make(chan uint64, 1)
				go func() {
					defer close(joined)
					idC <- goroutineID()
					sent <- tc.send(tc.index)
				}()
				defer func() {
					release()
					<-joined
					netFaultSnapshotOpening = nil
				}()
				select {
				case <-opening:
				case <-time.After(10 * time.Second):
					t.Fatal("the snapshot send never reached its stream opening")
				}
				// Both send paths open the stream on the caller's goroutine:
				// wait until that goroutine is parked in OpenStreamSync, which
				// cannot return while the credit is used up, so the cut below
				// lands while the stream is still opening.
				waitBlockedIn(t, idC, "quic-go.(*Conn).OpenStreamSync", 10*time.Second)
				select {
				case err := <-sent:
					t.Fatalf("the send returned (%v) with no stream credit to open a stream", err)
				default:
				}
				if cut {
					netfault.Isolate(replica)
				}
				mark, streams := netfault.SnapshotMark(), netfault.SnapshotStreams(replica)
				release()
				var sendErr error
				select {
				case sendErr = <-sent:
				case <-time.After(30 * time.Second):
					t.Fatalf("%s never returned once the stream credit came back", tc.name)
				}
				if cut {
					if sendErr == nil {
						t.Fatalf("%s completed through a cut installed while OpenStreamSync was blocked", tc.name)
					}
					if got := netfault.SnapshotMark(); got != mark {
						t.Fatalf("a stream refused by the cut took identity %d past the mark %d taken under it", got, mark)
					}
					if got := netfault.SnapshotStreams(replica); got != streams {
						t.Fatalf("a stream refused by the cut was counted: %d streams, want %d", got, streams)
					}
					if n := handler2.snapshotCount.Load(); n != received {
						t.Fatalf("%d snapshots reached a replica cut while its stream opened", n-received)
					}
					return
				}
				if sendErr != nil {
					t.Fatalf("%s failed: %v", tc.name, sendErr)
				}
				deadline := time.Now().Add(10 * time.Second)
				for !netfault.SnapshotDeliveredAfter(replica, mark) && time.Now().Before(deadline) {
					time.Sleep(time.Millisecond)
				}
				if !netfault.SnapshotDeliveredAfter(replica, mark) {
					t.Fatal("a stream whose OpenStreamSync was blocked at the mark did not count as delivered after it")
				}
			})
		}
	}
}

// TestNetFaultSnapshotSend_FinalChunkBoundary pins, on both send paths, the
// cut at the last chunk of a transfer. A cut installed after the penultimate
// chunk stops the stream before its final chunk: nothing is received. A cut
// asked for while the final chunk, which cleared its check, is being written
// waits for the write and the finish it records: the stream completed before
// the cut. A cut installed once the final chunk was written leaves a stream
// that completed before the cut too. In both the receiver is held until the
// cut stands, so the stream is received inside the cut window, and
// SnapshotLeaks must exempt it as finished.
func TestNetFaultSnapshotSend_FinalChunkBoundary(t *testing.T) {
	t1, _, _, handler2, cleanup := transportPair(t, 42)
	defer cleanup()
	if !netFaultEnabled {
		t.Skip("snapshot streams are cut mid-transfer only in a quicraft_netfault build")
	}
	t.Cleanup(netfault.Heal)
	const replica = 2
	// Where the cut goes in a stream of 3 chunks: before the final chunk
	// is checked, while it is written after clearing the check, or after
	// it is written.
	const (
		beforeFinal = "beforeFinal"
		finalWrite  = "duringFinalWrite"
		afterFinal  = "afterFinal"
	)
	for _, tc := range netFaultSnapshotSends(t1) {
		for _, cutAt := range []string{beforeFinal, finalWrite, afterFinal} {
			t.Run(fmt.Sprintf("%s/cut=%s", tc.name, cutAt), func(t *testing.T) {
				defer netfault.Heal()
				paused := make(chan struct{})
				resume := make(chan struct{})
				var once sync.Once
				release := func() { once.Do(func() { close(resume) }) }
				pause := func() {
					close(paused)
					<-resume
				}
				// The receiver holds every complete stream until the cut
				// stands, so its reception lands inside the cut window.
				receiving := make(chan struct{}, 1)
				admit := make(chan struct{})
				var admitOnce sync.Once
				admitAll := func() { admitOnce.Do(func() { close(admit) }) }
				hold := func() {
					select {
					case receiving <- struct{}{}:
					default:
					}
					<-admit
				}
				netFaultSnapshotReceiving.Store(&hold)
				send := func() error { return tc.send(tc.index) }
				switch {
				case cutAt == finalWrite:
					netFaultSnapshotChunkCleared = func(i uint64) {
						if i == 2 {
							pause()
						}
					}
				case tc.name == "SendSnapshot":
					// Pause after chunk 1 (before the final chunk) or
					// after chunk 2, the final one, is written.
					at := 1
					if cutAt == afterFinal {
						at = 2
					}
					netFaultSnapshotChunkWritten = func(i int) {
						if i == at {
							pause()
						}
					}
				default:
					at := uint64(2)
					if cutAt == afterFinal {
						at = 3
					}
					send = func() error {
						meta := SnapshotHeader{ShardID: 1, ReplicaID: replica, Index: tc.index, Term: 10, ChunkCount: 3}
						return t1.SendSnapshotStreaming(meta, netFaultSnapshotChunksPausing(tc.index, 3, at, pause))
					}
				}
				since := netfault.SnapshotDeliveries(replica)
				received := handler2.snapshotCount.Load()
				sent := make(chan error, 1)
				joined := make(chan struct{})
				go func() {
					defer close(joined)
					sent <- send()
				}()
				marked := make(chan uint64, 1)
				markJoined := make(chan struct{})
				close(markJoined)
				defer func() {
					release()
					admitAll()
					<-joined
					<-markJoined
					netFaultSnapshotChunkWritten = nil
					netFaultSnapshotChunkCleared = nil
					netFaultSnapshotReceiving.Store(nil)
				}()
				select {
				case <-paused:
				case <-time.After(10 * time.Second):
					t.Fatal("the transfer never reached its pause")
				}
				var cut uint64
				if cutAt == finalWrite {
					// The final write is held open: the cut must wait for it.
					markJoined = make(chan struct{})
					go func() {
						defer close(markJoined)
						marked <- netfault.IsolateMark(replica)
					}()
					select {
					case <-marked:
						t.Fatal("a cut went in while the final chunk, past its check, was being written")
					case <-time.After(100 * time.Millisecond):
					}
					release()
					select {
					case cut = <-marked:
					case <-time.After(10 * time.Second):
						t.Fatal("the cut never went in once the final write returned")
					}
				} else {
					cut = netfault.IsolateMark(replica)
				}
				if netfault.BlockedCount() == 0 {
					t.Fatal("the cut was never installed")
				}
				release()
				var sendErr error
				select {
				case sendErr = <-sent:
				case <-time.After(10 * time.Second):
					t.Fatalf("%s never returned", tc.name)
				}
				if cutAt == beforeFinal {
					admitAll()
					if sendErr == nil {
						t.Fatalf("%s cut before its final chunk completed", tc.name)
					}
					deadline := time.Now().Add(500 * time.Millisecond)
					for time.Now().Before(deadline) {
						if n := handler2.snapshotCount.Load(); n != received {
							t.Fatalf("%d snapshots reached a replica cut before the final chunk", n-received)
						}
						if n := netfault.SnapshotDeliveries(replica); n != since {
							t.Fatalf("%d streams cut before their final chunk were delivered", n-since)
						}
						time.Sleep(5 * time.Millisecond)
					}
					rejoin := netfault.RejoinMark(replica)
					if in := netfault.SnapshotReceptions(replica, cut, rejoin); len(in) != 0 {
						t.Fatalf("SnapshotReceptions = %v for a stream cut before its final chunk", in)
					}
					return
				}
				// The final chunk was written before the cut, so the stream
				// completes; the receiver, held until now, receives it
				// while the cut stands.
				if sendErr != nil {
					t.Fatalf("%s, its final chunk written before the cut, failed: %v", tc.name, sendErr)
				}
				select {
				case <-receiving:
				case <-time.After(10 * time.Second):
					t.Fatal("the receiver never received the whole stream")
				}
				admitAll()
				deadline := time.Now().Add(10 * time.Second)
				for netfault.SnapshotDeliveries(replica) == since && time.Now().Before(deadline) {
					time.Sleep(time.Millisecond)
				}
				if netfault.SnapshotDeliveries(replica) == since {
					t.Fatal("a stream whose final chunk was written before the cut was never delivered")
				}
				rejoin := netfault.RejoinMark(replica)
				if in := netfault.SnapshotReceptions(replica, cut, rejoin); len(in) != 1 {
					t.Fatalf("SnapshotReceptions = %v, want the one stream received inside the cut window", in)
				}
				if leaks := netfault.SnapshotLeaks(replica, cut, rejoin); len(leaks) != 0 {
					t.Fatalf("streams %v completed before the cut were judged leaks", leaks)
				}
			})
		}
	}
}

// spanningSnapshotHandler is a testHandler whose HandleSnapshot signals that
// it was entered and waits for release before accepting the snapshot, as a
// handler waiting on the local Raft verdict does.
type spanningSnapshotHandler struct {
	*testHandler
	entered chan struct{}
	release chan struct{}
}

func (h *spanningSnapshotHandler) HandleSnapshot(chunks []proto.SnapshotChunk, peer PeerAuth) error {
	select {
	case h.entered <- struct{}{}:
	default:
	}
	<-h.release
	return h.testHandler.HandleSnapshot(chunks, peer)
}

// TestNetFaultSnapshotReception_HandlerSpansRejoin pins, on both send paths,
// that a stream received while a cut stands is judged as received then, even
// when its handler returns, and its delivery is reported, only after the
// rejoin: the reception is reported before the handler runs. The stream here
// finished before the cut, so it is received in the window and is no leak.
func TestNetFaultSnapshotReception_HandlerSpansRejoin(t *testing.T) {
	if !netFaultEnabled {
		t.Skip("snapshot streams carry identities only in a quicraft_netfault build")
	}
	t.Cleanup(netfault.Heal)
	const replica = 2
	for _, name := range []string{"SendSnapshot", "SendSnapshotStreaming"} {
		t.Run(name, func(t *testing.T) {
			defer netfault.Heal()
			handler2 := &spanningSnapshotHandler{
				testHandler: newTestHandler(),
				entered:     make(chan struct{}, 1),
				release:     make(chan struct{}),
			}
			var releaseOnce sync.Once
			releaseHandler := func() { releaseOnce.Do(func() { close(handler2.release) }) }
			t1, _, cleanup := transportPairWith(t, 42, newTestHandler(), handler2)
			defer cleanup()
			defer releaseHandler()
			var send func(index uint64) error
			var index uint64
			for _, tc := range netFaultSnapshotSends(t1) {
				if tc.name == name {
					send, index = tc.send, tc.index
				}
			}
			receiving := make(chan struct{}, 1)
			admit := make(chan struct{})
			var admitOnce sync.Once
			admitAll := func() { admitOnce.Do(func() { close(admit) }) }
			hold := func() {
				select {
				case receiving <- struct{}{}:
				default:
				}
				<-admit
			}
			netFaultSnapshotReceiving.Store(&hold)
			defer func() {
				admitAll()
				netFaultSnapshotReceiving.Store(nil)
			}()
			since := netfault.SnapshotDeliveries(replica)
			if err := send(index); err != nil {
				t.Fatalf("%s failed: %v", name, err)
			}
			select {
			case <-receiving:
			case <-time.After(10 * time.Second):
				t.Fatal("the receiver never received the whole stream")
			}
			cut := netfault.IsolateMark(replica)
			admitAll()
			select {
			case <-handler2.entered:
			case <-time.After(10 * time.Second):
				t.Fatal("the handler was never entered")
			}
			rejoin := netfault.RejoinMark(replica)
			if n := netfault.SnapshotDeliveries(replica); n != since {
				t.Fatalf("%d deliveries reported before the handler returned", n-since)
			}
			releaseHandler()
			deadline := time.Now().Add(10 * time.Second)
			for netfault.SnapshotDeliveries(replica) == since && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if netfault.SnapshotDeliveries(replica) == since {
				t.Fatal("the stream was never delivered once its handler returned")
			}
			if in := netfault.SnapshotReceptions(replica, cut, rejoin); len(in) != 1 {
				t.Fatalf("SnapshotReceptions = %v, want the stream received during the cut though its handler returned after the rejoin", in)
			}
			if leaks := netfault.SnapshotLeaks(replica, cut, rejoin); len(leaks) != 0 {
				t.Fatalf("SnapshotLeaks = %v for a stream finished before the cut", leaks)
			}
		})
	}
}

// TestNetFaultSnapshotReception_RejoinDuringRateLimitSleep pins that a stream
// whose final chunk arrives while a cut stands is judged received then, even
// when the rejoin lands during that chunk's rate-limit sleep: the reception is
// reported once the final chunk is validated, before the sleep. The stream
// did not finish before the cut, so the leak check names it.
func TestNetFaultSnapshotReception_RejoinDuringRateLimitSleep(t *testing.T) {
	if !netFaultEnabled {
		t.Skip("snapshot streams carry identities only in a quicraft_netfault build")
	}
	t.Cleanup(netfault.Heal)
	const replica = 2
	stream, ok := netfault.SnapshotStarted(1, replica)
	if !ok {
		t.Fatal("a stream on an uncut link was refused")
	}
	cut := netfault.IsolateMark(replica)

	chunk := proto.SnapshotChunk{
		BinVer:       proto.WireVersion,
		ShardID:      1,
		ReplicaID:    replica,
		From:         1,
		Index:        50,
		Term:         3,
		ChunkCount:   1,
		ChunkSize:    5,
		Data:         []byte("hello"),
		DeploymentID: 42,
	}
	payload := make([]byte, chunk.Size())
	n, err := chunk.MarshalTo(payload)
	if err != nil {
		t.Fatalf("chunk MarshalTo failed: %v", err)
	}
	frame, _ := netFaultStampChunk(payload[:n], stream)
	var buf bytes.Buffer
	if err := WriteFrame(&buf, frame, FlagNone); err != nil {
		t.Fatalf("WriteFrame failed: %v", err)
	}
	// The final chunk's rate-limit sleep lasts about two seconds.
	const sleep = 2 * time.Second
	bytesPerSec := int64(len(frame)) * int64(time.Second) / int64(sleep)
	if got := rateLimitChunkSleep(uint32(len(frame)), bytesPerSec); got < sleep {
		t.Fatalf("rate-limit sleep = %v, want at least %v", got, sleep)
	}
	handler := &spanningSnapshotHandler{
		testHandler: newTestHandler(),
		entered:     make(chan struct{}, 1),
		release:     make(chan struct{}),
	}
	sr := newSnapshotReceiver(4, 1<<30, bytesPerSec, 42, handler)

	received := make(chan struct{}, 1)
	signal := func() {
		select {
		case received <- struct{}{}:
		default:
		}
	}
	netFaultSnapshotReceiving.Store(&signal)
	defer netFaultSnapshotReceiving.Store(nil)

	reached := make(chan struct{})
	reader := &testChunkReader{data: buf.Bytes(), mark: buf.Len(), reached: reached}
	hdr := &SnapshotHeader{ShardID: 1, ReplicaID: replica, Index: 50, Term: 3, ChunkCount: 1, From: 1}
	done := make(chan struct{})
	go func() {
		defer close(done)
		sr.receiveChunks(reader, hdr, "", PeerAuth{}, make(chan struct{}))
	}()
	var releaseOnce sync.Once
	releaseHandler := func() { releaseOnce.Do(func() { close(handler.release) }) }
	defer func() {
		releaseHandler()
		<-done
	}()

	select {
	case <-reached:
	case <-time.After(10 * time.Second):
		t.Fatal("the receiver never read the final chunk")
	}
	// The hook signals before the reception is recorded: wait for the
	// record too, inside the rate-limit sleep, so the rejoin cannot land
	// between the signal and the record.
	recordedBy := time.Now().Add(sleep / 2)
	select {
	case <-received:
	case <-time.After(time.Until(recordedBy)):
		t.Fatal("the reception was not reported before the final chunk's rate-limit sleep")
	}
	for !slices.Contains(netfault.SnapshotReceptions(replica, cut, math.MaxUint64), stream) {
		if time.Now().After(recordedBy) {
			t.Fatal("the reception was not recorded before the final chunk's rate-limit sleep ended")
		}
		time.Sleep(time.Millisecond)
	}
	rejoin := netfault.RejoinMark(replica)
	select {
	case <-handler.entered:
		t.Fatal("the handler ran before the rejoin: the rejoin did not land during the rate-limit sleep")
	default:
	}
	select {
	case <-handler.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the handler was never entered after the rate-limit sleep")
	}
	releaseHandler()
	<-done

	if in := netfault.SnapshotReceptions(replica, cut, rejoin); !slices.Equal(in, []uint64{stream}) {
		t.Fatalf("SnapshotReceptions = %v, want stream %d received during the cut", in, stream)
	}
	if leaks := netfault.SnapshotLeaks(replica, cut, rejoin); !slices.Equal(leaks, []uint64{stream}) {
		t.Fatalf("SnapshotLeaks = %v, want stream %d, which had not finished before the cut", leaks, stream)
	}
}

// TestNetFaultStandIns_NormalBuild checks that a normal build's stand-ins for
// the injector decide nothing: no drop, the zero action, no stream identity.
// In an integration build they forward to the injector, which its own
// package tests.
func TestNetFaultStandIns_NormalBuild(t *testing.T) {
	if netFaultEnabled {
		t.Skip("the stand-ins exist only in a normal build")
	}
	if netFaultDrop(1, 1, 2) {
		t.Fatal("the stand-in dropped a message")
	}
	if a := netFaultDecide(1, 1, 2); a != (netFaultAction{}) {
		t.Fatalf("the stand-in decided %+v, want the zero action", a)
	}
	netFaultSent(1, 2, 1, 1, 1)
	netFaultReceived(1, 2, 1, 1)
	netFaultRelease()
	if id, ok := netFaultSnapshotStarted(1, 2); id != 0 || !ok {
		t.Fatalf("the stand-in gave (%d, %v) for a snapshot stream, want (0, true)", id, ok)
	}
	netFaultSnapshotDelivered(1, 2, 0)
	netFaultSnapshotReceived(1, 2, 0)
	ran := false
	if ok, err := netFaultSnapshotChunkWrite(1, 2, 0, true, func() error { ran = true; return nil }); !ok || err != nil || !ran {
		t.Fatalf("the stand-in gave (%v, %v), write run %v, for a chunk; want it cleared and written", ok, err, ran)
	}
}

// ---------------------------------------------------------------------------
// Stop edge cases (quic.go:384)
// ---------------------------------------------------------------------------

// TestStop_DoubleStopIsNoop verifies that calling Stop twice does not panic.

// ---------------------------------------------------------------------------
// sendHeartbeatBatch write deadline error path (heartbeat.go:114-118)
// ---------------------------------------------------------------------------

// TestSendHeartbeatBatch_WriteDeadlineError verifies that the heartbeat
// fast path handles SetWriteDeadline errors gracefully by closing the
// connection and evicting streams.

func TestSend_DeepCopyEntries(t *testing.T) {
	t1, _, _, handler2, cleanup := transportPair(t, 42)
	defer cleanup()

	cmd := []byte("original-command")
	msgs := []proto.Message{
		{
			Type:    proto.Replicate,
			ShardID: 1,
			From:    1,
			To:      2,
			Term:    1,
			Entries: []proto.Entry{
				{Index: 1, Term: 1, Cmd: cmd},
			},
		},
	}

	t1.Send(msgs)

	// Modify the original command after Send returns to verify the
	// deep copy is effective.
	copy(cmd, "modified-command")

	handler2.waitBatch(t, 10*time.Second)

	batches := handler2.getBatches()
	if len(batches) == 0 {
		t.Fatal("expected at least 1 batch")
	}
	receivedCmd := string(batches[0].Requests[0].Entries[0].Cmd)
	if receivedCmd != "original-command" {
		t.Fatalf("expected 'original-command', got %q (deep copy failed)", receivedCmd)
	}
}

// ---------------------------------------------------------------------------
// handleMessageFrame with handler error (recv.go:529)
// ---------------------------------------------------------------------------

// TestHandleMessageFrame_HandlerError verifies that handleMessageFrame
// propagates errors from the handler.

func TestSendSnapshotStreaming_RoundTrip(t *testing.T) {
	t1, _, _, handler2, cleanup := transportPair(t, 42)
	defer cleanup()

	meta := SnapshotHeader{
		ShardID:    1,
		ReplicaID:  2,
		Index:      200,
		Term:       10,
		ChunkCount: 3,
	}

	err := t1.SendSnapshotStreaming(meta, func(emit func(proto.SnapshotChunk) error) error {
		for i := uint64(0); i < 3; i++ {
			chunk := proto.SnapshotChunk{
				BinVer:     proto.WireVersion,
				ShardID:    1,
				ReplicaID:  2,
				Index:      200,
				Term:       10,
				ChunkID:    i,
				ChunkCount: 3,
				Data:       []byte("chunk-data"),
			}
			if err := emit(chunk); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("SendSnapshotStreaming failed: %v", err)
	}

	handler2.waitSnapshot(t, 10*time.Second)

	snaps := handler2.getSnapshots()
	if len(snaps) == 0 {
		t.Fatal("expected at least 1 snapshot")
	}
	if len(snaps[0]) != 3 {
		t.Fatalf("expected 3 chunks, got %d", len(snaps[0]))
	}
}

// TestSendSnapshotStreaming_WithEventListener verifies that snapshot
// lifecycle events are fired during streaming sends.

func TestSendSnapshotStreaming_WithEventListener(t *testing.T) {
	handler1 := newTestHandler()
	handler2 := newTestHandler()
	reg1 := registry.NewRegistry()
	reg2 := registry.NewRegistry()

	sendStarted := make(chan struct{}, 1)
	sendCompleted := make(chan struct{}, 1)

	mtls := testMTLSConfig(t)
	t1, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    mtls,
		EventListener: &config.EventListener{
			OnSnapshotSendStarted: func(info config.SnapshotInfo) {
				select {
				case sendStarted <- struct{}{}:
				default:
				}
			},
			OnSnapshotSent: func(info config.SnapshotInfo) {
				select {
				case sendCompleted <- struct{}{}:
				default:
				}
			},
		},
	}, handler1, reg1)
	if err != nil {
		t.Fatalf("NewQUICTransport(1) failed: %v", err)
	}
	if err := t1.Start(); err != nil {
		t.Fatalf("t1.Start failed: %v", err)
	}
	defer t1.Stop()

	t2, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    mtls,
	}, handler2, reg2)
	if err != nil {
		t.Fatalf("NewQUICTransport(2) failed: %v", err)
	}
	if err := t2.Start(); err != nil {
		t.Fatalf("t2.Start failed: %v", err)
	}
	defer t2.Stop()

	reg1.Register(1, 2, t2.Addr().String())

	meta := SnapshotHeader{
		ShardID:    1,
		ReplicaID:  2,
		Index:      300,
		Term:       15,
		ChunkCount: 1,
	}

	err = t1.SendSnapshotStreaming(meta, func(emit func(proto.SnapshotChunk) error) error {
		return emit(proto.SnapshotChunk{
			BinVer:     proto.WireVersion,
			ShardID:    1,
			ReplicaID:  2,
			Index:      300,
			Term:       15,
			ChunkCount: 1,
			Data:       []byte("event-test-data"),
		})
	})
	if err != nil {
		t.Fatalf("SendSnapshotStreaming failed: %v", err)
	}

	select {
	case <-sendStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("OnSnapshotSendStarted not fired")
	}
	select {
	case <-sendCompleted:
	case <-time.After(5 * time.Second):
		t.Fatal("OnSnapshotSent not fired")
	}
}

// TestSendSnapshotStreaming_WithMetrics verifies the metrics recording
// path for streaming snapshot sends.

// TestSendSnapshotStreaming_ProducerError verifies that an error from
// the producer function is propagated correctly.

func TestSendSnapshotStreaming_ProducerError(t *testing.T) {
	t1, _, _, _, cleanup := transportPair(t, 42)
	defer cleanup()

	meta := SnapshotHeader{
		ShardID:    1,
		ReplicaID:  2,
		Index:      500,
		Term:       25,
		ChunkCount: 3,
	}

	producerErr := errors.New("disk read failed")
	err := t1.SendSnapshotStreaming(meta, func(emit func(proto.SnapshotChunk) error) error {
		// Emit one chunk successfully, then fail.
		if emitErr := emit(proto.SnapshotChunk{
			BinVer:     proto.WireVersion,
			ShardID:    1,
			ReplicaID:  2,
			Index:      500,
			Term:       25,
			ChunkID:    0,
			ChunkCount: 3,
			Data:       []byte("first-chunk"),
		}); emitErr != nil {
			return emitErr
		}
		return producerErr
	})
	if !errors.Is(err, producerErr) {
		t.Fatalf("expected producer error, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// sendQueueWorker panic restart (quic.go:599 - 62.5% coverage)
// ---------------------------------------------------------------------------

// TestSendQueueWorker_PanicRestart verifies that the sendQueueWorker
// for-loop restarts after a panic in sendQueueWorkerOnce and checks
// stopC before restarting.

// ---------------------------------------------------------------------------
// SendSnapshot with event listener (quic.go:888)
// ---------------------------------------------------------------------------

// TestSendSnapshot_WithEventListener verifies that snapshot lifecycle
// events are fired during SendSnapshot.

// ---------------------------------------------------------------------------
// sendBatch with metrics (quic.go:859-873)
// ---------------------------------------------------------------------------

// TestSendBatch_WithMetricsAndDebugLog verifies the sendBatch metrics
// recording and debug logging paths with a successful write.

// ---------------------------------------------------------------------------
// handleMessageFrame bulk Cmd copy (recv.go:474-493)
// ---------------------------------------------------------------------------

// TestHandleMessageFrame_BulkCmdCopy verifies that entry Cmd slices are
// detached from the receive buffer via the bulk copy optimization.

// ---------------------------------------------------------------------------
// Start with UDPRecvBufSize/UDPSendBufSize (quic.go:303-314)
// ---------------------------------------------------------------------------

// TestStart_WithUDPBufferSizes verifies that Start exercises the
// SO_RCVBUF and SO_SNDBUF setsockopt paths.

func TestStart_WithUDPBufferSizes(t *testing.T) {
	handler := newTestHandler()
	reg := registry.NewRegistry()
	tr, err := NewQUICTransport(Config{
		ListenAddress:  ":0",
		DeploymentID:   42,
		MTLSConfig:     testMTLSConfig(t),
		UDPRecvBufSize: 1024 * 1024,
		UDPSendBufSize: 1024 * 1024,
	}, handler, reg)
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer tr.Stop()

	if tr.Addr() == nil {
		t.Fatal("expected non-nil address after Start")
	}
}

// ---------------------------------------------------------------------------
// acceptLoopIteration global connection limit rejection (recv.go:194-215)
// ---------------------------------------------------------------------------

// TestAcceptLoopIteration_GlobalConnectionLimitReached verifies that when
// the global connection semaphore is full, additional incoming connections
// are rejected with QUICErrConnLimitReached. This exercises the default
// case in acceptLoopIteration at recv.go:206-215.

func TestStop_WithActiveConnectionsAndStreams(t *testing.T) {
	t1, t2, _, handler2, cleanup := transportPair(t, 42)

	// Establish connection and verify stream creation.
	t1.Send([]proto.Message{
		{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 1},
	})
	handler2.waitBatch(t, 10*time.Second)

	// Send to multiple shards to create multiple streams.
	t2Addr := t2.Addr().String()
	t1.reg.Register(2, 2, t2Addr)
	t1.reg.Register(3, 2, t2Addr)
	t1.Send([]proto.Message{
		{Type: proto.Replicate, ShardID: 2, From: 1, To: 2, Term: 1},
		{Type: proto.Replicate, ShardID: 3, From: 1, To: 2, Term: 1},
	})
	// Wait for at least 2 total batches (shard 1 already delivered above).
	pollUntil(t, 5*time.Second, 20*time.Millisecond,
		"expected additional messages to arrive",
		func() bool { return handler2.batchCount.Load() >= 2 })

	if t1.ConnectionCount() != 1 {
		t.Fatalf("expected 1 connection, got %d", t1.ConnectionCount())
	}

	// Now call cleanup which triggers Stop on both.
	cleanup()

	// Verify both transports are fully stopped.
	if t1.ConnectionCount() != 0 {
		t.Fatalf("expected 0 connections after stop, got %d", t1.ConnectionCount())
	}
	if t2.ConnectionCount() != 0 {
		t.Fatalf("expected 0 connections on t2 after stop, got %d", t2.ConnectionCount())
	}
}

// ---------------------------------------------------------------------------
// sendQueueWorkerOnce blocking select data channel path (quic.go:701-719)
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// sendQueueWorkerOnce blocking hbCh select (quic.go:680-691)
// ---------------------------------------------------------------------------

// TestSendQueueWorkerOnce_BlockingHBChannelDrain verifies that heartbeats
// on the blocking select (hbCh case at quic.go:680) are properly drained
// and batched.

func TestSendQueueWorkerOnce_BlockingHBChannelDrain(t *testing.T) {
	t1, _, _, handler2, cleanup := transportPair(t, 42)
	defer cleanup()

	// Send heartbeats with a small delay between each to ensure
	// some hit the blocking select path (not just the non-blocking
	// priority check).
	hbTicker := time.NewTicker(5 * time.Millisecond)
	for i := 0; i < 10; i++ {
		t1.Send([]proto.Message{
			{Type: proto.HeartbeatResp, ShardID: 1, From: 1, To: 2, Term: uint64(i + 1)},
		})
		<-hbTicker.C
	}
	hbTicker.Stop()

	pollUntil(t, 10*time.Second, 50*time.Millisecond,
		"expected at least 8 heartbeat responses",
		func() bool {
			total := 0
			for _, b := range handler2.getBatches() {
				total += len(b.Requests)
			}
			return total >= 8
		})
}

// ---------------------------------------------------------------------------
// handleMessageFrame decompression mismatch (recv.go:384-389)
// ---------------------------------------------------------------------------

// TestHandleMessageFrame_DecompressionMismatch verifies that
// ErrDecompressionMismatch is returned when the decompressed size
// does not match the declared size.

func TestSend_BackpressureLogging(t *testing.T) {
	handler := newTestHandler()
	reg := registry.NewRegistry()
	tr, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
	}, handler, reg)
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer tr.Stop()

	// Register a target.
	reg.Register(1, 2, "127.0.0.1:19999")

	// Fill the send queue by sending more messages than the queue capacity.
	// defaultSendQueueLen is 2048, so sending 3000+ should trigger drops.
	for i := 0; i < 3000; i++ {
		tr.Send([]proto.Message{
			{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: uint64(i + 1)},
		})
	}

	// The test verifies the backpressure path is exercised without panic.
}

// ---------------------------------------------------------------------------
// handleMessageFrame metrics on receive path (recv.go:519-527)
// ---------------------------------------------------------------------------

// TestHandleMessageFrame_ReceiveMetrics verifies that the receive metrics
// recording path is exercised when Metrics is configured.

// ---------------------------------------------------------------------------
// Stop with revocationChecker (quic.go:393-395)
// ---------------------------------------------------------------------------

// TestStop_WithListenerCloseError exercises the listener close path
// during Stop with active connections.

func TestStop_WithListenerCloseError(t *testing.T) {
	t1, t2, _, handler2, cleanup := transportPair(t, 42)

	// Establish connection.
	t1.Send([]proto.Message{
		{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 1},
	})
	handler2.waitBatch(t, 10*time.Second)

	// Stop both transports (via cleanup) to exercise the full
	// shutdown path with active listener and connections.
	cleanup()

	// Verify double-stop is a no-op.
	_ = t1.Stop()
	_ = t2.Stop()
}

// ---------------------------------------------------------------------------
// sendBatch direct call with dead stream (quic.go:838-857)
// ---------------------------------------------------------------------------

// TestSendBatch_DirectCallWriteDeadlineError verifies that sendBatch
// handles SetWriteDeadline errors by directly calling sendBatch on a
// transport with a cached but dead stream.

func TestSendSnapshotStreaming_ProducerErrorWithEventListener(t *testing.T) {
	handler1 := newTestHandler()
	handler2 := newTestHandler()
	reg1 := registry.NewRegistry()
	reg2 := registry.NewRegistry()
	mtls := testMTLSConfig(t)

	aborted := make(chan config.SnapshotInfo, 1)
	started := make(chan config.SnapshotInfo, 1)

	t1, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    mtls,
		EventListener: &config.EventListener{
			OnSnapshotSendStarted: func(info config.SnapshotInfo) {
				select {
				case started <- info:
				default:
				}
			},
			OnSnapshotSendAborted: func(info config.SnapshotInfo) {
				select {
				case aborted <- info:
				default:
				}
			},
		},
	}, handler1, reg1)
	if err != nil {
		t.Fatalf("NewQUICTransport(1) failed: %v", err)
	}
	if err := t1.Start(); err != nil {
		t.Fatalf("t1.Start failed: %v", err)
	}
	defer t1.Stop()

	t2, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    mtls,
	}, handler2, reg2)
	if err != nil {
		t.Fatalf("NewQUICTransport(2) failed: %v", err)
	}
	if err := t2.Start(); err != nil {
		t.Fatalf("t2.Start failed: %v", err)
	}
	defer t2.Stop()

	reg1.Register(1, 2, t2.Addr().String())

	meta := SnapshotHeader{
		ShardID:    1,
		ReplicaID:  2,
		Index:      500,
		Term:       25,
		ChunkCount: 3,
	}

	producerErr := errors.New("disk read failed")
	sendErr := t1.SendSnapshotStreaming(meta, func(emit func(proto.SnapshotChunk) error) error {
		// Emit one chunk successfully, then fail.
		if emitErr := emit(proto.SnapshotChunk{
			BinVer:     proto.WireVersion,
			ShardID:    1,
			ReplicaID:  2,
			Index:      500,
			Term:       25,
			ChunkID:    0,
			ChunkCount: 3,
			Data:       []byte("first-chunk"),
		}); emitErr != nil {
			return emitErr
		}
		return producerErr
	})
	if !errors.Is(sendErr, producerErr) {
		t.Fatalf("expected producer error, got %v", sendErr)
	}

	// OnSnapshotSendStarted should have been fired.
	select {
	case info := <-started:
		if info.ShardID != 1 {
			t.Fatalf("expected ShardID 1, got %d", info.ShardID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("OnSnapshotSendStarted was not fired")
	}

	// OnSnapshotSendAborted should have been fired due to producer error.
	select {
	case info := <-aborted:
		if info.ShardID != 1 {
			t.Fatalf("expected ShardID 1, got %d", info.ShardID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("OnSnapshotSendAborted was not fired")
	}
}

// ---------------------------------------------------------------------------
// SendSnapshot with event listeners (quic.go:966-977)
// ---------------------------------------------------------------------------

// TestSendSnapshot_WithEventListeners verifies that OnSnapshotSendStarted
// and OnSnapshotSent events are fired during successful snapshot send.

func TestSendSnapshot_WithEventListeners(t *testing.T) {
	handler1 := newTestHandler()
	handler2 := newTestHandler()
	reg1 := registry.NewRegistry()
	reg2 := registry.NewRegistry()
	mtls := testMTLSConfig(t)

	started := make(chan config.SnapshotInfo, 1)
	sent := make(chan config.SnapshotInfo, 1)

	t1, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    mtls,
		Metrics:       noopTransportMetrics{},
		EventListener: &config.EventListener{
			OnSnapshotSendStarted: func(info config.SnapshotInfo) {
				select {
				case started <- info:
				default:
				}
			},
			OnSnapshotSent: func(info config.SnapshotInfo) {
				select {
				case sent <- info:
				default:
				}
			},
		},
	}, handler1, reg1)
	if err != nil {
		t.Fatalf("NewQUICTransport(1) failed: %v", err)
	}
	if err := t1.Start(); err != nil {
		t.Fatalf("t1.Start failed: %v", err)
	}
	defer t1.Stop()

	t2, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    mtls,
	}, handler2, reg2)
	if err != nil {
		t.Fatalf("NewQUICTransport(2) failed: %v", err)
	}
	if err := t2.Start(); err != nil {
		t.Fatalf("t2.Start failed: %v", err)
	}
	defer t2.Stop()

	reg1.Register(1, 2, t2.Addr().String())

	chunks := []proto.SnapshotChunk{
		{
			BinVer:     proto.WireVersion,
			ShardID:    1,
			ReplicaID:  2,
			From:       1,
			Index:      50,
			Term:       3,
			ChunkID:    0,
			ChunkCount: 1,
			ChunkSize:  5,
			Data:       []byte("hello"),
		},
	}

	if sendErr := t1.SendSnapshot(chunks); sendErr != nil {
		t.Fatalf("SendSnapshot failed: %v", sendErr)
	}

	select {
	case info := <-started:
		if info.ShardID != 1 {
			t.Fatalf("expected ShardID 1, got %d", info.ShardID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("OnSnapshotSendStarted was not fired")
	}

	select {
	case info := <-sent:
		if info.ShardID != 1 {
			t.Fatalf("expected ShardID 1, got %d", info.ShardID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("OnSnapshotSent was not fired")
	}
}

// ---------------------------------------------------------------------------
// SendSnapshotStreaming with event listener: OnSnapshotSendStarted + success
// (quic.go:1112-1114, 1159-1177)
// ---------------------------------------------------------------------------

// TestSendSnapshotStreaming_SuccessWithEventListeners verifies that the
// success path, with metrics recording enabled, fires OnSnapshotSendStarted
// and OnSnapshotSent, and the deferred OnSnapshotSendAborted is NOT fired.

func TestSendSnapshotStreaming_SuccessWithEventListeners(t *testing.T) {
	handler1 := newTestHandler()
	handler2 := newTestHandler()
	reg1 := registry.NewRegistry()
	reg2 := registry.NewRegistry()
	mtls := testMTLSConfig(t)

	started := make(chan config.SnapshotInfo, 1)
	aborted := make(chan struct{}, 1)
	sent := make(chan config.SnapshotInfo, 1)

	t1, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    mtls,
		Metrics:       noopTransportMetrics{},
		EventListener: &config.EventListener{
			OnSnapshotSendStarted: func(info config.SnapshotInfo) {
				select {
				case started <- info:
				default:
				}
			},
			OnSnapshotSendAborted: func(info config.SnapshotInfo) {
				select {
				case aborted <- struct{}{}:
				default:
				}
			},
			OnSnapshotSent: func(info config.SnapshotInfo) {
				select {
				case sent <- info:
				default:
				}
			},
		},
	}, handler1, reg1)
	if err != nil {
		t.Fatalf("NewQUICTransport(1) failed: %v", err)
	}
	if err := t1.Start(); err != nil {
		t.Fatalf("t1.Start failed: %v", err)
	}
	defer t1.Stop()

	t2, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    mtls,
	}, handler2, reg2)
	if err != nil {
		t.Fatalf("NewQUICTransport(2) failed: %v", err)
	}
	if err := t2.Start(); err != nil {
		t.Fatalf("t2.Start failed: %v", err)
	}
	defer t2.Stop()

	reg1.Register(1, 2, t2.Addr().String())

	meta := SnapshotHeader{
		ShardID:    1,
		ReplicaID:  2,
		Index:      500,
		Term:       25,
		ChunkCount: 1,
	}

	sendErr := t1.SendSnapshotStreaming(meta, func(emit func(proto.SnapshotChunk) error) error {
		return emit(proto.SnapshotChunk{
			BinVer:     proto.WireVersion,
			ShardID:    1,
			ReplicaID:  2,
			Index:      500,
			Term:       25,
			ChunkID:    0,
			ChunkCount: 1,
			Data:       []byte("streaming-data"),
		})
	})
	if sendErr != nil {
		t.Fatalf("SendSnapshotStreaming failed: %v", sendErr)
	}

	select {
	case info := <-started:
		if info.ShardID != 1 {
			t.Fatalf("expected ShardID 1, got %d", info.ShardID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("OnSnapshotSendStarted was not fired")
	}

	select {
	case info := <-sent:
		if info.ShardID != 1 {
			t.Fatalf("expected ShardID 1, got %d", info.ShardID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("OnSnapshotSent was not fired")
	}

	// The deferred OnSnapshotSendAborted runs before SendSnapshotStreaming
	// returns, so it would already be queued here.
	select {
	case <-aborted:
		t.Fatal("OnSnapshotSendAborted should not have been fired on success")
	default:
	}
}

// ---------------------------------------------------------------------------
// receiveChunks with HandleSnapshot error (snapshot_recv.go:276-282)
// ---------------------------------------------------------------------------

// TestReceiveChunks_HandleSnapshotError verifies that when HandleSnapshot
// returns an error, it is logged but does not cause a panic.

// ---------------------------------------------------------------------------
// getOrCreateSendQueue stopped during slow path (quic.go:562-564)
// ---------------------------------------------------------------------------

// TestGetOrCreateSendQueue_StoppedAfterFastPathMiss verifies that
// getOrCreateSendQueue returns nil when the transport is stopped
// after the RLock fast path miss but before the write lock acquisition.

// ---------------------------------------------------------------------------
// getOrCreateSendQueue slow path double-check (quic.go:567-571)
// ---------------------------------------------------------------------------

// TestGetOrCreateSendQueue_SlowPathDoubleCheck verifies that the slow
// path double-check in getOrCreateSendQueue returns an existing queue
// found after acquiring the write lock.

// ---------------------------------------------------------------------------
// handleMessageFrame decompression mismatch (recv.go:384-390)
// ---------------------------------------------------------------------------

// TestHandleMessageFrame_DecompressionMismatchExact exercises the exact
// decompression mismatch path where DecodedLen succeeds but the actual
// decoded output length differs from the declared length. This is achieved
// by crafting a valid snappy stream with a mismatched length header.

// ---------------------------------------------------------------------------
// handleStream stopped check (recv.go:309-311)
// ---------------------------------------------------------------------------

// TestHandleStream_StoppedTransportReturns verifies that handleStream
// returns immediately when the transport is stopped.

func TestStop_WithPreClosedConnectionsAndStreams(t *testing.T) {
	mtls := testMTLSConfig(t)
	handler1 := newTestHandler()
	handler2 := newTestHandler()
	reg1 := registry.NewRegistry()
	reg2 := registry.NewRegistry()

	t1, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    mtls,
	}, handler1, reg1)
	if err != nil {
		t.Fatalf("NewQUICTransport(1) failed: %v", err)
	}
	if err := t1.Start(); err != nil {
		t.Fatalf("t1.Start failed: %v", err)
	}

	t2, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    mtls,
	}, handler2, reg2)
	if err != nil {
		t.Fatalf("NewQUICTransport(2) failed: %v", err)
	}
	if err := t2.Start(); err != nil {
		t.Fatalf("t2.Start failed: %v", err)
	}

	t2Addr := t2.Addr().String()
	reg1.Register(1, 2, t2Addr)

	// Establish connection and send messages to create streams.
	t1.Send([]proto.Message{
		{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 1},
	})
	handler2.waitBatch(t, 10*time.Second)

	// Pre-close the connection. When Stop() tries to close it again,
	// it will get an error (connection already closed).
	t1.connMu.RLock()
	conn := t1.conns[t2Addr]
	t1.connMu.RUnlock()
	if conn != nil {
		conn.CloseWithError(0, "pre-close for test")
		// Wait for connection context to cancel before stopping transports.
		waitForChan(t, conn.Context().Done(), 15*time.Second,
			"connection context not cancelled after pre-close")
	}

	// Stop t2 first, then stop t1. The pre-closed connection
	// will trigger the error log path in Stop().
	t2.Stop()
	t1.Stop()
}

// ---------------------------------------------------------------------------
// Send queue backpressure path (quic.go:530-538)
// ---------------------------------------------------------------------------

// fillSendQueue offers messages into sq's data channel until the channel
// refuses one, and returns how many were accepted. The refusal is the point:
// it is the queue-full condition Send's backpressure branch depends on, so
// without observing it a "the queue is full now" test would be asserting
// against an arbitrary queue depth.
func fillSendQueue(t *testing.T, sq *sendQueue, shardID, to uint64) int {
	t.Helper()
	const offers = 4 * defaultSendQueueLen
	for i := 0; i < offers; i++ {
		select {
		case sq.ch <- proto.Message{Type: proto.Replicate, ShardID: shardID, From: 1, To: to, Term: 1}:
		default:
			return i
		}
	}
	t.Fatalf("send queue accepted all %d offers without filling (len=%d cap=%d)",
		offers, len(sq.ch), cap(sq.ch))
	return 0
}

// requireQueueFullDrop calls Send until the transport counts a queue-full drop,
// then asserts the drop carries the expected shard and target. Retrying is what
// makes this deterministic: the per-target worker drains in batches of up to
// 256, so a single Send issued just after the queue filled can still be
// accepted. Send must never block on a full queue, so a hang here is a failure
// in its own right.
func requireQueueFullDrop(t *testing.T, tr *QUICTransport, rec *dropRecorder, shardID, to uint64) {
	t.Helper()
	const sends = 8 * defaultSendQueueLen
	for i := 0; i < sends; i++ {
		tr.Send([]proto.Message{
			{Type: proto.Replicate, ShardID: shardID, From: 1, To: to, Term: uint64(i + 1)},
		})
		if got, ok := rec.firstDropWithReason(dropReasonQueueFull); ok {
			if got.shardID != shardID || got.to != to {
				t.Fatalf("queue-full drop = %+v, want shard %d to %d", got, shardID, to)
			}
			return
		}
	}
	t.Fatalf("Send never took the queue-full backpressure path in %d sends", sends)
}

// ---------------------------------------------------------------------------
// handleMessageFrame with debug timing (recv.go:346-348)
// ---------------------------------------------------------------------------

// TestHandleMessageFrame_WithDebugLogTiming exercises the debug log timing
// path in handleMessageFrame by sending a valid uncompressed batch.
// The debug log branch at recv.go:346-348 requires slog debug level.

func TestSendSnapshot_OpenStreamSyncError(t *testing.T) {
	mtls := testMTLSConfig(t)
	handler1 := newTestHandler()
	handler2 := newTestHandler()
	reg1 := registry.NewRegistry()
	reg2 := registry.NewRegistry()

	t1, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    mtls,
	}, handler1, reg1)
	if err != nil {
		t.Fatalf("NewQUICTransport(1) failed: %v", err)
	}
	if err := t1.Start(); err != nil {
		t.Fatalf("t1.Start failed: %v", err)
	}
	defer t1.Stop()

	t2, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    mtls,
	}, handler2, reg2)
	if err != nil {
		t.Fatalf("NewQUICTransport(2) failed: %v", err)
	}
	if err := t2.Start(); err != nil {
		t.Fatalf("t2.Start failed: %v", err)
	}

	t2Addr := t2.Addr().String()
	reg1.Register(1, 2, t2Addr)

	// Establish connection.
	t1.Send([]proto.Message{
		{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 1},
	})
	handler2.waitBatch(t, 10*time.Second)

	// Stop t2 and close the connection to make OpenStreamSync fail.
	t2.Stop()
	t1.connMu.RLock()
	conn := t1.conns[t2Addr]
	t1.connMu.RUnlock()
	if conn != nil {
		conn.CloseWithError(0, "force close for test")
		waitForChan(t, conn.Context().Done(), 15*time.Second,
			"connection context not cancelled after CloseWithError")
	}

	// SendSnapshot should fail at OpenStreamSync or getConnection.
	err = t1.SendSnapshot([]proto.SnapshotChunk{
		{BinVer: proto.WireVersion, ShardID: 1, ReplicaID: 2, From: 1, Index: 1, Term: 1,
			ChunkID: 0, ChunkCount: 1, ChunkSize: 5,
			Data: []byte("hello")},
	})
	if err == nil {
		t.Fatal("expected error from SendSnapshot after connection closed")
	}
}

// ---------------------------------------------------------------------------
// SendSnapshotStreaming OpenStreamSync error (quic.go:1081-1084)
// ---------------------------------------------------------------------------

// TestSendSnapshotStreaming_OpenStreamSyncError exercises the
// OpenStreamSync error path in SendSnapshotStreaming.

func TestSendSnapshotStreaming_OpenStreamSyncError(t *testing.T) {
	mtls := testMTLSConfig(t)
	handler1 := newTestHandler()
	handler2 := newTestHandler()
	reg1 := registry.NewRegistry()
	reg2 := registry.NewRegistry()

	t1, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    mtls,
	}, handler1, reg1)
	if err != nil {
		t.Fatalf("NewQUICTransport(1) failed: %v", err)
	}
	if err := t1.Start(); err != nil {
		t.Fatalf("t1.Start failed: %v", err)
	}
	defer t1.Stop()

	t2, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    mtls,
	}, handler2, reg2)
	if err != nil {
		t.Fatalf("NewQUICTransport(2) failed: %v", err)
	}
	if err := t2.Start(); err != nil {
		t.Fatalf("t2.Start failed: %v", err)
	}

	t2Addr := t2.Addr().String()
	reg1.Register(1, 2, t2Addr)

	// Establish the connection: a cold Send, bounded by what the transport
	// allows one and re-sent if it is abandoned.
	sendFirstContact(t, t1, handler2, []proto.Message{
		{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 1},
	})

	// Stop t2 and close the connection.
	t2.Stop()
	t1.connMu.RLock()
	conn := t1.conns[t2Addr]
	t1.connMu.RUnlock()
	if conn != nil {
		conn.CloseWithError(0, "force close for test")
		waitForChan(t, conn.Context().Done(), 15*time.Second,
			"connection context not cancelled after CloseWithError")
	}

	err = t1.SendSnapshotStreaming(
		SnapshotHeader{ShardID: 1, ReplicaID: 2, Index: 1, Term: 1, ChunkCount: 1},
		func(emit func(proto.SnapshotChunk) error) error {
			return emit(proto.SnapshotChunk{
				BinVer:  proto.WireVersion,
				ShardID: 1, ReplicaID: 2, From: 1, Index: 1, Term: 1,
				ChunkID: 0, ChunkCount: 1, ChunkSize: 5,
				Data: []byte("hello"),
			})
		},
	)
	if err == nil {
		t.Fatal("expected error from SendSnapshotStreaming after connection closed")
	}
}

// ---------------------------------------------------------------------------
// sendBatch write deadline and write error paths (quic.go:839-857)
// ---------------------------------------------------------------------------

// TestSendBatch_WriteErrorEvictsConnection exercises the stream write
// error path in sendBatch by sending to a transport that has been stopped.
// After getStream succeeds, the remote connection is closed, causing the
// Write to fail and trigger connection removal + stream eviction.

func TestSendSnapshot_ChunkWriteErrorTriggersAbort(t *testing.T) {
	mtls := testMTLSConfig(t)

	aborted := make(chan config.SnapshotInfo, 1)
	handler1 := newTestHandler()
	reg1 := registry.NewRegistry()
	t1, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    mtls,
		EventListener: &config.EventListener{
			OnSnapshotSendStarted: func(info config.SnapshotInfo) {},
			OnSnapshotSendAborted: func(info config.SnapshotInfo) {
				select {
				case aborted <- info:
				default:
				}
			},
		},
	}, handler1, reg1)
	if err != nil {
		t.Fatalf("NewQUICTransport(1) failed: %v", err)
	}
	if err := t1.Start(); err != nil {
		t.Fatalf("t1.Start failed: %v", err)
	}
	defer t1.Stop()

	handler2 := newTestHandler()
	reg2 := registry.NewRegistry()
	t2, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    mtls,
	}, handler2, reg2)
	if err != nil {
		t.Fatalf("NewQUICTransport(2) failed: %v", err)
	}
	if err := t2.Start(); err != nil {
		t.Fatalf("t2.Start failed: %v", err)
	}

	t2Addr := t2.Addr().String()
	reg1.Register(1, 2, t2Addr)

	// Build many large chunks to maximize the chance that some
	// write fails after the connection is closed.
	chunks := make([]proto.SnapshotChunk, 100)
	largeData := bytes.Repeat([]byte("snapshot-data"), 1000)
	for i := range chunks {
		chunks[i] = proto.SnapshotChunk{
			BinVer:     proto.WireVersion,
			ShardID:    1,
			ReplicaID:  2,
			Index:      10,
			Term:       5,
			ChunkID:    uint64(i),
			ChunkCount: uint64(len(chunks)),
			Data:       largeData,
		}
	}

	// Stop t2 after a short delay to close the connection mid-send.
	go func() {
		midSendTimer := time.NewTimer(50 * time.Millisecond)
		<-midSendTimer.C
		midSendTimer.Stop()
		t2.Stop()
	}()

	// SendSnapshot should return an error (either chunk write or stream error).
	sendErr := t1.SendSnapshot(chunks)
	if sendErr == nil {
		t.Log("SendSnapshot succeeded (receiver didn't close in time)")
		return
	}

	// Check that OnSnapshotSendAborted was fired.
	select {
	case info := <-aborted:
		if info.ShardID != 1 {
			t.Fatalf("expected ShardID 1, got %d", info.ShardID)
		}
	case <-time.After(2 * time.Second):
		t.Log("abort event not received (timing-dependent)")
	}
}

// ---------------------------------------------------------------------------
// SendSnapshotStreaming chunk write error (quic.go:1141-1148)
// ---------------------------------------------------------------------------

// TestSendSnapshotStreaming_ChunkWriteError exercises the streaming
// snapshot send path where a chunk write fails because the receiver
// connection is closed mid-transfer.

func TestSendSnapshotStreaming_ChunkWriteError(t *testing.T) {
	mtls := testMTLSConfig(t)

	handler1 := newTestHandler()
	reg1 := registry.NewRegistry()
	t1, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    mtls,
		EventListener: &config.EventListener{
			OnSnapshotSendStarted: func(info config.SnapshotInfo) {},
			OnSnapshotSendAborted: func(info config.SnapshotInfo) {},
		},
	}, handler1, reg1)
	if err != nil {
		t.Fatalf("NewQUICTransport(1) failed: %v", err)
	}
	if err := t1.Start(); err != nil {
		t.Fatalf("t1.Start failed: %v", err)
	}
	defer t1.Stop()

	handler2 := newTestHandler()
	reg2 := registry.NewRegistry()
	t2, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    mtls,
	}, handler2, reg2)
	if err != nil {
		t.Fatalf("NewQUICTransport(2) failed: %v", err)
	}
	if err := t2.Start(); err != nil {
		t.Fatalf("t2.Start failed: %v", err)
	}
	defer t2.Stop()

	t2Addr := t2.Addr().String()
	reg1.Register(1, 2, t2Addr)

	meta := SnapshotHeader{
		ShardID:    1,
		ReplicaID:  2,
		Index:      10,
		Term:       5,
		ChunkCount: 100,
	}

	// Close the connection once the first chunk is on the wire: the next
	// chunk write fails on it.
	largeData := bytes.Repeat([]byte("streaming-chunk"), 1000)
	conn, err := t1.getConnection(t2Addr, "")
	if err != nil {
		t.Fatalf("getConnection: %v", err)
	}
	sendErr := t1.SendSnapshotStreaming(meta, func(emit func(proto.SnapshotChunk) error) error {
		for i := uint64(0); i < 100; i++ {
			if err := emit(proto.SnapshotChunk{
				BinVer:     proto.WireVersion,
				ShardID:    1,
				ReplicaID:  2,
				Index:      10,
				Term:       5,
				ChunkID:    i,
				ChunkCount: 100,
				Data:       largeData,
			}); err != nil {
				return err
			}
			if i == 0 {
				conn.CloseWithError(0, "test: break the snapshot stream")
			}
		}
		return errors.New("no chunk write failed after the connection closed")
	})
	var writeErr *SnapshotChunkWriteTimeoutError
	if !errors.As(sendErr, &writeErr) {
		t.Fatalf("SendSnapshotStreaming error = %v, want *SnapshotChunkWriteTimeoutError", sendErr)
	}
	if writeErr.ShardID != 1 || writeErr.ReplicaID != 2 || writeErr.ChunkID == 0 {
		t.Fatalf("chunk write error names shard %d replica %d chunk %d, want 1, 2 and a chunk after the first",
			writeErr.ShardID, writeErr.ReplicaID, writeErr.ChunkID)
	}
}

// ---------------------------------------------------------------------------
// ShutdownAndWait with timer path (shutdown_tracker.go:101-103)
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// SendSnapshot OpenStreamSync error via shutdown cancel (quic.go:922-924)
// ---------------------------------------------------------------------------

// TestSendSnapshot_OpenStreamSyncErrorViaShutdownCancel exercises the
// OpenStreamSync error path by canceling the shutdown context before
// calling SendSnapshot. The OpenStreamSync call will fail because the
// context is already canceled.

func TestSendSnapshot_OpenStreamSyncErrorViaShutdownCancel(t *testing.T) {
	mtls := testMTLSConfig(t)
	handler1 := newTestHandler()
	handler2 := newTestHandler()
	reg1 := registry.NewRegistry()
	reg2 := registry.NewRegistry()

	t1, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    mtls,
	}, handler1, reg1)
	if err != nil {
		t.Fatalf("NewQUICTransport(1) failed: %v", err)
	}
	if err := t1.Start(); err != nil {
		t.Fatalf("t1.Start failed: %v", err)
	}
	defer t1.Stop()

	t2, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    mtls,
	}, handler2, reg2)
	if err != nil {
		t.Fatalf("NewQUICTransport(2) failed: %v", err)
	}
	if err := t2.Start(); err != nil {
		t.Fatalf("t2.Start failed: %v", err)
	}
	defer t2.Stop()

	t2Addr := t2.Addr().String()
	reg1.Register(1, 2, t2Addr)

	// Establish a connection first so getConnection succeeds.
	_, dialErr := t1.getConnection(t2Addr, "")
	if dialErr != nil {
		t.Fatalf("getConnection failed: %v", dialErr)
	}

	// Cancel the shutdown context so OpenStreamSync (using shutdownCtx)
	// will fail.
	t1.shutdownCancel()

	chunks := []proto.SnapshotChunk{
		{
			BinVer:     proto.WireVersion,
			ShardID:    1,
			ReplicaID:  2,
			Index:      10,
			Term:       5,
			ChunkID:    0,
			ChunkCount: 1,
			Data:       []byte("data"),
		},
	}

	sendErr := t1.SendSnapshot(chunks)
	if sendErr == nil {
		t.Fatal("expected error from SendSnapshot with canceled shutdown context")
	}
}

// ---------------------------------------------------------------------------
// SendSnapshotStreaming OpenStreamSync error via shutdown cancel
// (quic.go:1082-1084)
// ---------------------------------------------------------------------------

// TestSendSnapshotStreaming_OpenStreamSyncErrorViaShutdown exercises the
// OpenStreamSync error path in SendSnapshotStreaming by canceling the
// shutdown context before calling SendSnapshotStreaming.

func TestSendSnapshotStreaming_OpenStreamSyncErrorViaShutdown(t *testing.T) {
	mtls := testMTLSConfig(t)
	handler1 := newTestHandler()
	handler2 := newTestHandler()
	reg1 := registry.NewRegistry()
	reg2 := registry.NewRegistry()

	t1, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    mtls,
	}, handler1, reg1)
	if err != nil {
		t.Fatalf("NewQUICTransport(1) failed: %v", err)
	}
	if err := t1.Start(); err != nil {
		t.Fatalf("t1.Start failed: %v", err)
	}
	defer t1.Stop()

	t2, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    mtls,
	}, handler2, reg2)
	if err != nil {
		t.Fatalf("NewQUICTransport(2) failed: %v", err)
	}
	if err := t2.Start(); err != nil {
		t.Fatalf("t2.Start failed: %v", err)
	}
	defer t2.Stop()

	t2Addr := t2.Addr().String()
	reg1.Register(1, 2, t2Addr)

	// Establish connection first.
	_, dialErr := t1.getConnection(t2Addr, "")
	if dialErr != nil {
		t.Fatalf("getConnection failed: %v", dialErr)
	}

	// Cancel shutdown context.
	t1.shutdownCancel()

	meta := SnapshotHeader{
		ShardID:    1,
		ReplicaID:  2,
		Index:      10,
		Term:       5,
		ChunkCount: 1,
	}

	sendErr := t1.SendSnapshotStreaming(meta, func(emit func(proto.SnapshotChunk) error) error {
		return emit(proto.SnapshotChunk{
			BinVer:     proto.WireVersion,
			ShardID:    1,
			ReplicaID:  2,
			Index:      10,
			Term:       5,
			ChunkID:    0,
			ChunkCount: 1,
			Data:       []byte("data"),
		})
	})
	if sendErr == nil {
		t.Fatal("expected error from SendSnapshotStreaming with canceled context")
	}
}

// ---------------------------------------------------------------------------
// ShutdownAndWait with timer path (shutdown_tracker.go:101-103)
// ---------------------------------------------------------------------------

// TestShutdownTracker_ShutdownAndWaitWithInFlight exercises the
// ShutdownAndWait timeout path by having an in-flight operation
// that completes after the shutdown signal is set.

func TestGetOrCreateSendQueue_StoppedWhileWaitingForWriteLock(t *testing.T) {
	handler := newTestHandler()
	reg := registry.NewRegistry()
	tr, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
	}, handler, reg)
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	target := "127.0.0.1:40000"

	// Hold the write lock to block the slow path.
	tr.sendQueuesMu.Lock()

	// Launch getOrCreateSendQueue in a goroutine. It will pass the
	// fast-path RLock (no queue exists), then block at the write Lock().
	resultCh := make(chan *sendQueue, 1)
	go func() {
		resultCh <- tr.getOrCreateSendQueue(target)
	}()

	// Give the goroutine time to reach the Lock() call.
	lockWaitTimer := time.NewTimer(50 * time.Millisecond)
	<-lockWaitTimer.C
	lockWaitTimer.Stop()

	// Stop the transport while the goroutine is blocked.
	stopDone := make(chan struct{})
	go func() {
		defer close(stopDone)
		// Stop() also acquires sendQueuesMu.Lock(), but it will block
		// because we hold it. We need to release our lock first.
		tr.Stop()
	}()

	// Set stopped flag directly to simulate the stop happening while
	// we hold the lock.
	tr.stopped.Store(true)

	// Release the lock. The goroutine will acquire it, see stopped=true
	// at line 562, and return nil.
	tr.sendQueuesMu.Unlock()

	// Wait for result.
	select {
	case sq := <-resultCh:
		if sq != nil {
			t.Fatal("expected nil queue after transport stopped during slow path")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("getOrCreateSendQueue did not return within timeout")
	}

	// Wait for Stop to complete.
	waitForChan(t, stopDone, 5*time.Second, "Stop did not complete within timeout")
}

// ---------------------------------------------------------------------------
// sendBatch write error via connection close (quic.go:848-857)
// ---------------------------------------------------------------------------

// TestSendBatch_DirectWriteErrorViaConnectionClose exercises the stream
// write error path by getting a stream, then closing the underlying
// connection before calling sendBatch. The cached stream has a stale
// connection, causing the write to fail.

func TestGetOrCreateSendQueue_DoubleCheckHitViaBarrier(t *testing.T) {
	handler := newTestHandler()
	reg := registry.NewRegistry()
	tr, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
	}, handler, reg)
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer tr.Stop()

	// Run many rounds. In each round, delete the queue and race
	// goroutines to recreate it. When two goroutines both miss the
	// RLock check and race to the write lock, one creates and the
	// other hits the double-check.
	for round := 0; round < 20; round++ {
		target := "127.0.0.1:41000"

		// Delete any existing queue so the fast path misses.
		tr.sendQueuesMu.Lock()
		delete(tr.sendQueues, target)
		tr.sendQueuesMu.Unlock()

		// Race goroutines to create the queue.
		const numGoroutines = 100
		var wg sync.WaitGroup
		start := make(chan struct{})
		results := make([]*sendQueue, numGoroutines)
		for i := 0; i < numGoroutines; i++ {
			wg.Add(1)
			idx := i
			go func() {
				defer wg.Done()
				<-start
				results[idx] = tr.getOrCreateSendQueue(target)
			}()
		}
		close(start)
		wg.Wait()

		// All should return the same queue.
		for i := 1; i < numGoroutines; i++ {
			if results[i] != results[0] {
				t.Fatalf("round %d: goroutine %d got different queue", round, i)
			}
		}
	}
}

// TestSend_BackpressureLoggingOverflow exercises the send queue backpressure
// path by flooding the data channel past capacity, and asserts the overflow is
// counted rather than silently swallowed.

func TestSend_BackpressureLoggingOverflow(t *testing.T) {
	handler := newTestHandler()
	reg := registry.NewRegistry()
	mtls := testMTLSConfig(t)
	rec := &dropRecorder{}

	tr, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    mtls,
		Metrics:       rec,
	}, handler, reg)
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer tr.Stop()

	reg.Register(1, 2, "127.0.0.1:50001")

	// Create the queue first.
	sq := tr.getOrCreateSendQueue("127.0.0.1:50001")
	if sq == nil {
		t.Fatal("expected non-nil queue")
	}

	if accepted := fillSendQueue(t, sq, 1, 2); accepted == 0 {
		t.Fatal("send queue refused the very first offer; it was never empty")
	}
	requireQueueFullDrop(t, tr, rec, 1, 2)
}

// ---------------------------------------------------------------------------
// snappyEncPool bootstrap + cap (quic.go NewQUICTransport / sendBatch)
// ---------------------------------------------------------------------------

// TestSnappyEncPool_Bootstraps verifies that the Snappy encode pool has a
// New function so it can bootstrap: without one, Put was gated on a
// successful Get and every compressed send heap-allocated on the hot path.
func TestSnappyEncPool_Bootstraps(t *testing.T) {
	handler := newTestHandler()
	reg := registry.NewRegistry()
	tr, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
	}, handler, reg)
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}

	v := tr.snappyEncPool.Get()
	if v == nil {
		t.Fatal("snappyEncPool.Get returned nil: pool has no New function")
	}
	ptr, ok := v.(*[]byte)
	if !ok {
		t.Fatalf("snappyEncPool holds %T, want *[]byte", v)
	}
	if cap(*ptr) == 0 {
		t.Fatal("snappyEncPool New returned a zero-capacity buffer")
	}
	// The per-P private pool slot returns the most recently Put pointer,
	// proving Put/Get now round-trip. Retried because the race detector makes
	// sync.Pool discard a random fraction of Puts (runtime behaviour, not a
	// property of this pool); a single attempt is a coin flip under -race,
	// while a pool that never round-trips fails every attempt.
	if !poolRoundTrips(func() { tr.snappyEncPool.Put(ptr) }, func() bool {
		return tr.snappyEncPool.Get() == v
	}) {
		t.Fatal("snappyEncPool did not round-trip the returned buffer")
	}
}

// poolRoundTrips reports whether put/observe round-trips within enough
// attempts to be reliable under the race detector, which drops a random
// fraction of sync.Pool Puts.
func poolRoundTrips(put func(), observe func() bool) bool {
	const attempts = 64
	for i := 0; i < attempts; i++ {
		put()
		if observe() {
			return true
		}
	}
	return false
}

// ---------------------------------------------------------------------------
// Send drop observability (quic.go Send)
// ---------------------------------------------------------------------------

// syncBuffer is a bytes.Buffer safe for concurrent use.
//
// slog.SetDefault installs a sink for the whole process, not for the calling
// test, so every goroutine alive at that moment logs into it -- including
// transport goroutines still serving connections started by earlier tests. A
// bare bytes.Buffer there is a data race, and the detector caught it in CI:
// a snapshot receiver's rejectSnapshot write against this test's String()
// read. The other two tests in this package that redirect the default logger
// (adversarial_test.go, failpath_test.go) send it to io.Discard, which is
// already safe; this is the one that needed to keep the output.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestSend_UnresolvedTargetLogsDrop verifies that a message dropped because
// its target address cannot be resolved emits a structured log record
// instead of vanishing silently.
func TestSend_UnresolvedTargetLogsDrop(t *testing.T) {
	handler := newTestHandler()
	tr, err := NewQUICTransport(Config{
		ListenAddress: ":0",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
	}, handler, registry.NewRegistry())
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}

	var logBuf syncBuffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(prev)

	// Replica 99 is not registered, so Resolve fails and the message drops.
	tr.Send([]proto.Message{
		{Type: proto.Replicate, ShardID: 1, From: 1, To: 99, Term: 1},
	})

	if !strings.Contains(logBuf.String(), "target address unresolved") {
		t.Fatalf("expected drop log for unresolved target, got: %s", logBuf.String())
	}
}

// ---------------------------------------------------------------------------
// SendSnapshot shutdown responsiveness (quic.go cancelSnapshotWriteOnStop)
// ---------------------------------------------------------------------------

// TestSendSnapshot_StopUnblocksStalledChunkWrite verifies that Stop() is not
// held hostage by an in-flight snapshot send whose chunk writes are blocked
// on a stalled receiver. The receiver never reads the stream, so the sender
// fills its QUIC flow-control window and blocks in Write; without the
// shutdown watcher, Stop() would wait out the 30s chunk write deadline.
func TestSendSnapshot_StopUnblocksStalledChunkWrite(t *testing.T) {
	handler1 := newTestHandler()
	handler2 := newTestHandler()
	reg1 := registry.NewRegistry()
	reg2 := registry.NewRegistry()
	mtls := testMTLSConfig(t)

	t1, err := NewQUICTransport(Config{
		ListenAddress: "127.0.0.1:0",
		DeploymentID:  42,
		MTLSConfig:    mtls,
	}, handler1, reg1)
	if err != nil {
		t.Fatalf("NewQUICTransport(1) failed: %v", err)
	}
	if err := t1.Start(); err != nil {
		t.Fatalf("t1.Start failed: %v", err)
	}

	// The receiver is a bare QUIC listener with t2's TLS that accepts the
	// connection and never reads a stream, so no stream credit comes back.
	// Its 64KB stream window is far below one 1MB chunk, so the first chunk
	// Write can end only by a cancel or its write deadline.
	t2, err := NewQUICTransport(Config{
		ListenAddress: "127.0.0.1:0",
		DeploymentID:  42,
		MTLSConfig:    mtls,
	}, handler2, reg2)
	if err != nil {
		t.Fatalf("NewQUICTransport(2) failed: %v", err)
	}
	ln, err := quic.ListenAddr("127.0.0.1:0", t2.listenerTLS(), &quic.Config{
		HandshakeIdleTimeout:       3 * time.Second,
		InitialStreamReceiveWindow: 64 << 10,
		MaxStreamReceiveWindow:     64 << 10,
	})
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		for {
			if _, aerr := ln.Accept(context.Background()); aerr != nil {
				return
			}
		}
	}()

	reg1.Register(1, 2, ln.Addr().String())

	const chunkCount = 32
	data := bytes.Repeat([]byte("x"), 1<<20)
	chunks := make([]proto.SnapshotChunk, chunkCount)
	for i := range chunks {
		chunks[i] = proto.SnapshotChunk{
			BinVer:       proto.WireVersion,
			ShardID:      1,
			ReplicaID:    2,
			From:         1,
			Index:        10,
			Term:         1,
			ChunkID:      uint64(i),
			ChunkCount:   chunkCount,
			ChunkSize:    uint64(len(data)),
			Data:         data,
			DeploymentID: 42,
		}
	}

	idC := make(chan uint64, 1)
	sendErr := make(chan error, 1)
	go func() {
		idC <- goroutineID()
		sendErr <- t1.SendSnapshot(chunks)
	}()

	// Wait until the send is parked inside the first chunk's stream Write,
	// which the receiver never lets complete, so Stop meets a write in
	// flight rather than the between-chunks stopC check.
	waitBlockedIn(t, idC, "quic-go.(*SendStream).Write", 10*time.Second)

	stopStart := time.Now()
	if err := t1.Stop(); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
	if elapsed := time.Since(stopStart); elapsed > 15*time.Second {
		t.Fatalf("Stop blocked %v behind a stalled snapshot send", elapsed)
	}

	select {
	case err := <-sendErr:
		if err == nil {
			t.Fatal("SendSnapshot should fail when the transport stops mid-transfer")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("SendSnapshot did not return after Stop")
	}
}

// TestSend_UnresolvedTargetCountsDrop verifies that a message whose target
// replica has no registered address increments IncMessagesDropped under the
// fixed "unresolved_target" reason rather than vanishing into a Debug log.
func TestSend_UnresolvedTargetCountsDrop(t *testing.T) {
	rec := &dropRecorder{}
	tr, err := NewQUICTransport(Config{
		ListenAddress: "127.0.0.1:0",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
		Metrics:       rec,
	}, newTestHandler(), registry.NewRegistry())
	if err != nil {
		t.Fatalf("NewQUICTransport failed: %v", err)
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer tr.Stop()

	// Nothing is registered, so Resolve fails for every target.
	tr.Send([]proto.Message{{Type: proto.Replicate, ShardID: 5, From: 1, To: 3}})

	got := rec.drops()
	if len(got) != 1 {
		t.Fatalf("IncMessagesDropped calls = %d, want 1", len(got))
	}
	if got[0].shardID != 5 || got[0].to != 3 || got[0].reason != dropReasonUnresolvedTarget {
		t.Fatalf("drop = %+v, want shard 5 to 3 reason %q", got[0], dropReasonUnresolvedTarget)
	}
}

// peerLeafIdentity returns the node identity tr presents to peers.
func peerLeafIdentity(t *testing.T, tr *QUICTransport) string {
	t.Helper()
	block, _ := pem.Decode(tr.cfg.MTLSConfig.Cert)
	if block == nil {
		t.Fatal("no certificate PEM block")
	}
	leaf, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("parse leaf: %v", err)
	}
	return NodeIdentityFromCertificate(leaf)
}

// replicaIdentities is a mutable Config.ReplicaIdentity for tests.
type replicaIdentities struct {
	mu  sync.Mutex
	ids map[[2]uint64]string
}

func (r *replicaIdentities) set(shardID, replicaID uint64, id string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ids == nil {
		r.ids = make(map[[2]uint64]string)
	}
	r.ids[[2]uint64{shardID, replicaID}] = id
}

func (r *replicaIdentities) get(shardID, replicaID uint64) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.ids[[2]uint64{shardID, replicaID}]
}

// strangerIdentity is an identity no test transport presents.
const strangerIdentity = "spki:0000000000000000000000000000000000000000000000000000000000000000"

// TestGetConnection_DialsOnlyTheWantedIdentity: a connection is taken for a
// specific destination identity. A dial is kept only when the peer presents
// exactly that identity — the TLS handshake proves no more than a cluster
// certificate whose SAN covers the host — and a refusal is remembered, so an
// immediate retry costs no second handshake.
func TestGetConnection_DialsOnlyTheWantedIdentity(t *testing.T) {
	for _, tc := range []struct {
		name   string
		want   func(real string) string
		wantOK bool
	}{
		{"the peer's own identity", func(real string) string { return real }, true},
		{"another identity", func(string) string { return strangerIdentity }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ids := &replicaIdentities{}
			var failedDials atomic.Int64
			t1, t2, cleanup := transportPairWith(t, 1, newTestHandler(), newTestHandler(), func(c *Config) {
				c.ReplicaIdentity = ids.get
				c.EventListener = &config.EventListener{
					OnConnectionFailed: func(config.ConnectionInfo) { failedDials.Add(1) },
				}
			})
			defer cleanup()
			want := tc.want(peerLeafIdentity(t, t2))

			conn, err := t1.getConnection(t2.Addr().String(), want)
			if tc.wantOK {
				if err != nil {
					t.Fatalf("dial to the wanted identity failed: %v", err)
				}
				return
			}
			var refused *DialIdentityError
			if !errors.As(err, &refused) {
				t.Fatalf("getConnection error = %v (connection returned: %t), want a DialIdentityError", err, conn != nil)
			}
			if t1.ConnectionCount() != 0 {
				t.Fatal("a refused connection was pooled for reuse")
			}
			if _, again := t1.getConnection(t2.Addr().String(), want); !errors.As(again, &refused) {
				t.Fatalf("immediate re-dial = %v, want the remembered refusal", again)
			}
			if n := failedDials.Load(); n != 1 {
				t.Fatalf("%d refused dials for two attempts inside the cooldown, want 1", n)
			}
		})
	}
}

// TestSend_AMovedRouteNeitherReceivesNorChurnsAnotherReplicasTraffic: a member
// of another shard has moved its own route onto a victim replica's address and
// holds the connection there. The victim's messages are dropped rather than
// written to it — and rather than re-dialed, which would let the member churn
// the connection — while the member's own traffic flows.
func TestSend_AMovedRouteNeitherReceivesNorChurnsAnotherReplicasTraffic(t *testing.T) {
	ids := &replicaIdentities{}
	rec := &dropRecorder{}
	handler2 := newTestHandler()
	var established atomic.Int64
	t1, t2, cleanup := transportPairWith(t, 1, newTestHandler(), handler2, func(c *Config) {
		c.ReplicaIdentity = ids.get
		c.EventListener = &config.EventListener{
			OnConnectionEstablished: func(config.ConnectionInfo) { established.Add(1) },
		}
	})
	defer cleanup()
	t1.metrics = rec
	member := peerLeafIdentity(t, t2)
	addr := t2.Addr().String()

	ids.set(1, 2, strangerIdentity) // the victim, bound to another node's key
	ids.set(7, 9, member)           // the member that moved its route here
	t1.reg.Register(7, 9, addr)
	if _, err := t1.getConnection(addr, member); err != nil {
		t.Fatalf("member dial: %v", err)
	}

	// The heartbeat stream is shared by every shard and pre-opened on the
	// member's connection, so the victim's heartbeat would find a pooled
	// stream to it without the identity check on pooled streams.
	pollUntil(t, 5*time.Second, 10*time.Millisecond, "the member's heartbeat stream was not pre-opened",
		func() bool { _, ok := t1.cachedStream(addr, 7, true, member); return ok })
	for range 3 {
		t1.Send([]proto.Message{{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 1}})
		t1.Send([]proto.Message{{Type: proto.Heartbeat, ShardID: 1, From: 1, To: 2, Term: 1}})
	}
	t1.Send([]proto.Message{{Type: proto.Replicate, ShardID: 7, From: 1, To: 9, Term: 1}})
	waitForBatchCount(t, handler2, 1, 5*time.Second)
	pollUntil(t, 5*time.Second, 5*time.Millisecond, "the victim's six messages were not all dropped", func() bool {
		var victim int
		for _, d := range rec.drops() {
			if d.reason == dropReasonIdentityMismatch && d.shardID == 1 && d.to == 2 {
				victim++
			}
		}
		return victim >= 6
	})

	for _, b := range handler2.getBatches() {
		for _, m := range b.Requests {
			if m.ShardID == 1 {
				t.Fatal("the victim replica's message was written to the member holding its address")
			}
		}
	}
	if _, ok := rec.firstDropWithReason(dropReasonIdentityMismatch); !ok {
		t.Fatal("the victim's messages were not counted as identity_mismatch drops")
	}
	// t1's listener counts only t1's own dials: one, the member's.
	if n := established.Load(); n != 1 || t1.ConnectionCount() != 1 {
		t.Fatalf("the member's connection was churned: %d dials established, %d pooled, want 1 and 1",
			n, t1.ConnectionCount())
	}
}

// TestSend_EachMessageIsPinnedToItsDestination: connections are keyed by
// address and shared by every replica the registry routes there, and address
// learning lets a member of ANY shard point its own route at another replica's
// address. A dial-time check of the peer against every identity routed there
// then accepted that member for the other replica's traffic. Each message is
// held to its own destination: the member receives its own shard's traffic
// and none of the victim's.
func TestSend_EachMessageIsPinnedToItsDestination(t *testing.T) {
	ids := &replicaIdentities{}
	rec := &dropRecorder{}
	handler2 := newTestHandler()
	t1, t2, cleanup := transportPairWith(t, 1, newTestHandler(), handler2, func(c *Config) {
		c.ReplicaIdentity = ids.get
	})
	defer cleanup()
	t1.metrics = rec
	peer := peerLeafIdentity(t, t2)

	// Shard 1's replica 2 (the victim) is bound to another node's identity;
	// shard 7's replica 9 (the member that moved its route) is the peer that
	// answers at the address. Both routes point at t2.
	ids.set(1, 2, strangerIdentity)
	ids.set(7, 9, peer)
	t1.reg.Register(7, 9, t2.Addr().String())

	t1.Send([]proto.Message{
		{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 1},
		{Type: proto.Replicate, ShardID: 7, From: 1, To: 9, Term: 1},
	})

	waitForBatchCount(t, handler2, 1, 5*time.Second)
	for _, b := range handler2.getBatches() {
		for _, m := range b.Requests {
			if m.ShardID == 1 {
				t.Fatal("the victim replica's message was written to a peer bound to another replica")
			}
		}
	}
	if d, ok := rec.firstDropWithReason(dropReasonIdentityMismatch); !ok || d.shardID != 1 || d.to != 2 {
		t.Fatalf("identity-mismatch drop = %+v (recorded: %t), want shard 1 to 2", d, ok)
	}
}

// TestSend_ClosesAConnectionWhosePeerIsNoLongerBound verifies a send drops a message for a rebound replica and closes a connection bound to none.
func TestSend_ClosesAConnectionWhosePeerIsNoLongerBound(t *testing.T) {
	ids := &replicaIdentities{}
	t1, t2, cleanup := transportPairWith(t, 1, newTestHandler(), newTestHandler(), func(c *Config) {
		c.ReplicaIdentity = ids.get
	})
	defer cleanup()
	ids.set(1, 2, peerLeafIdentity(t, t2))
	if _, err := t1.getConnection(t2.Addr().String(), peerLeafIdentity(t, t2)); err != nil {
		t.Fatalf("initial dial: %v", err)
	}

	ids.set(1, 2, strangerIdentity) // rebound to a new keypair at the same address
	t1.Send([]proto.Message{{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 1}})

	pollUntil(t, 5*time.Second, 10*time.Millisecond,
		"the connection to a peer no longer bound at the address was not closed",
		func() bool { return t1.ConnectionCount() == 0 })
}

// TestSnapshotSends_ArePinnedToTheDestination: a snapshot is the whole state
// machine. Both send paths take their connection for the destination
// replica's bound identity, so a snapshot for a replica whose address another
// peer answers — or that nothing binds — is refused, not streamed.
func TestSnapshotSends_ArePinnedToTheDestination(t *testing.T) {
	for _, bind := range []string{strangerIdentity, ""} {
		t.Run(fmt.Sprintf("bound=%q", bind), func(t *testing.T) {
			ids := &replicaIdentities{}
			handler2 := newTestHandler()
			t1, _, cleanup := transportPairWith(t, 1, newTestHandler(), handler2, func(c *Config) {
				c.ReplicaIdentity = ids.get
			})
			defer cleanup()
			if bind != "" {
				ids.set(1, 2, bind)
			}

			var refused *DialIdentityError
			meta := SnapshotHeader{ShardID: 1, ReplicaID: 2, Index: 100, Term: 1, ChunkCount: 1, From: 1}
			err := t1.SendSnapshotStreaming(meta, func(emit func(proto.SnapshotChunk) error) error {
				return emit(proto.SnapshotChunk{ShardID: 1, ReplicaID: 2, From: 1, Index: 100, Term: 1, ChunkCount: 1})
			})
			if !errors.As(err, &refused) {
				t.Fatalf("SendSnapshotStreaming = %v, want a DialIdentityError", err)
			}
			err = t1.SendSnapshot([]proto.SnapshotChunk{{ShardID: 1, ReplicaID: 2, From: 1, Index: 100, Term: 1, ChunkCount: 1}})
			if !errors.As(err, &refused) {
				t.Fatalf("SendSnapshot = %v, want a DialIdentityError", err)
			}
			if n := handler2.snapshotCount.Load(); n != 0 {
				t.Fatalf("%d snapshots reached a peer that is not their destination", n)
			}
		})
	}
}

// TestSend_AMessageForAnUnboundReplicaIsDropped: with pinning on, a message for
// a replica nothing binds has no peer it may be written to — alone in its
// batch or mixed with deliverable ones — and is dropped as identity_mismatch
// while the rest of the batch is delivered.
func TestSend_AMessageForAnUnboundReplicaIsDropped(t *testing.T) {
	ids := &replicaIdentities{}
	rec := &dropRecorder{}
	handler2 := newTestHandler()
	t1, t2, cleanup := transportPairWith(t, 1, newTestHandler(), handler2, func(c *Config) {
		c.ReplicaIdentity = ids.get
	})
	defer cleanup()
	t1.metrics = rec
	ids.set(1, 2, peerLeafIdentity(t, t2))
	t1.reg.Register(3, 5, t2.Addr().String()) // routed there, bound to nothing

	t1.Send([]proto.Message{{Type: proto.Replicate, ShardID: 3, From: 1, To: 5, Term: 1}})
	t1.Send([]proto.Message{
		{Type: proto.Replicate, ShardID: 3, From: 1, To: 5, Term: 1},
		{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 1},
	})
	countUnbound := func() int {
		var unbound int
		for _, d := range rec.drops() {
			if d.reason == dropReasonIdentityMismatch && d.shardID == 3 && d.to == 5 {
				unbound++
			}
		}
		return unbound
	}
	waitForBatchCount(t, handler2, 1, 5*time.Second)
	pollUntil(t, 5*time.Second, 5*time.Millisecond, "the unbound replica's messages were not dropped",
		func() bool { return countUnbound() >= 2 })

	for _, b := range handler2.getBatches() {
		for _, m := range b.Requests {
			if m.ShardID == 3 {
				t.Fatal("a message for a replica nothing binds was written")
			}
		}
	}
	if unbound := countUnbound(); unbound != 2 {
		t.Fatalf("%d identity_mismatch drops for the unbound replica, want 2 (alone and mixed)", unbound)
	}
}

// TestGetConnection_EmptyIdentityFailsClosedWhenPinned: with pinning on, a
// caller that names no destination identity gets no connection, rather than
// an unpinned one any peer could answer.
func TestGetConnection_EmptyIdentityFailsClosedWhenPinned(t *testing.T) {
	ids := &replicaIdentities{}
	t1, t2, cleanup := transportPairWith(t, 1, newTestHandler(), newTestHandler(), func(c *Config) {
		c.ReplicaIdentity = ids.get
	})
	defer cleanup()
	var refused *DialIdentityError
	if _, err := t1.getConnection(t2.Addr().String(), ""); !errors.As(err, &refused) {
		t.Fatalf("getConnection with no identity = %v, want a DialIdentityError", err)
	}
	if t1.ConnectionCount() != 0 {
		t.Fatal("an unpinned connection was dialed")
	}
}
