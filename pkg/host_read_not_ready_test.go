package quicraft

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"
	"github.com/jeremyhahn/go-quicraft/test/testpki"
)

// dropTypeDeliverer passes a host's inbound Raft messages to its engine
// except those of the armed type, which it discards and counts.
type dropTypeDeliverer struct {
	engineDeliverer
	// dropType is the proto message type to discard; notDropping passes all.
	dropType atomic.Uint64
	dropped  atomic.Uint64
	// readRejects counts the ReadIndexResp with Reject set that arrived: the
	// refusals of reads this host forwarded.
	readRejects atomic.Uint64
	// sends counts what the same host sent.
	sends *readSendMetrics
}

// readSendMetrics counts two kinds of Raft messages of transferShard a host has
// written to another one.
type readSendMetrics struct {
	NoOpMetricsCollector
	reads       atomic.Uint64 // ReadIndex: the reads the host forwarded
	appendResps atomic.Uint64 // ReplicateResp: see awaitForwardsCounted
}

func (m *readSendMetrics) IncMessagesSent(shardID, _ uint64, msgType uint64) {
	if shardID != transferShard {
		return
	}
	switch msgType {
	case proto.ReadIndex:
		m.reads.Add(1)
	case proto.ReplicateResp:
		m.appendResps.Add(1)
	}
}

// notDropping is no proto message type.
const notDropping = ^uint64(0)

func (d *dropTypeDeliverer) DeliverMessage(shardID uint64, msg proto.Message) bool {
	if msg.Type == proto.ReadIndexResp && msg.Reject {
		d.readRejects.Add(1)
	}
	if msg.Type == d.dropType.Load() {
		d.dropped.Add(1)
		return true
	}
	return d.engineDeliverer.DeliverMessage(shardID, msg)
}

// filteredElectionTimeout is the election timeout steadyElections sets, in
// wall-clock time.
const filteredElectionTimeout = closeHandoffElectionRTT * transferRTTMillis * time.Millisecond

// steadyElections sets an election timeout of one second, long enough that a
// loaded machine does not start an election in the middle of a check.
func steadyElections(cfg *config.Config) { cfg.ElectionRTT = closeHandoffElectionRTT }

// newDropTypeCluster is a filteredCluster with a dropTypeDeliverer in front of
// every host's engine, armed with dropType before any shard starts. The shard's
// election timeout is closeHandoffElectionRTT, one second: its tests need a
// leader that stays, and with the default of 100ms a stall of a loaded machine
// elects another one.
func newDropTypeCluster(t *testing.T, dropType uint64) (*transferCluster, []*dropTypeDeliverer) {
	t.Helper()
	drops := make([]*dropTypeDeliverer, 3)
	c := newFilteredCluster(t, func(i int, eng engineDeliverer) engineDeliverer {
		drops[i].engineDeliverer = eng
		return drops[i]
	}, steadyElections, func(i int) HostOption {
		drops[i] = &dropTypeDeliverer{sends: &readSendMetrics{}}
		drops[i].dropType.Store(dropType)
		return WithMetrics(drops[i].sends)
	})
	return c, drops
}

// leadershipMoved reports whether any replica's Raft names another leader or
// term than the given pair. It asks Raft and not the host's view: the view is
// updated after Raft has refused the reads of a lost leadership, so right after
// such a refusal it can still name the old leader.
func (c *transferCluster) leadershipMoved(leaderID, term uint64) bool {
	for _, h := range c.hosts {
		if id, tm := h.engine.GetNode(transferShard).LeaderAndTerm(); id != leaderID || tm != term {
			return true
		}
	}
	return false
}

// readWithLeaderUnmoved does a SyncRead on the host reader picks for the agreed
// leader and returns its duration and error. A read during which the leader or
// the term changed says nothing about a leader that stays, so it is repeated,
// for up to transferWait. Every other read is returned, whatever its error: an
// ErrNotLeader from a replica that all still name as leader in the same term is
// a wrong answer. So is a served read, with or without a change.
func (c *transferCluster) readWithLeaderUnmoved(reader func(leaderID uint64) *Host, ttl time.Duration) (time.Duration, error) {
	c.t.Helper()
	for deadline := time.Now().Add(transferWait); ; {
		leaderID, term := c.agreedLeader(transferWait)
		ctx, cancel := context.WithTimeout(context.Background(), ttl)
		start := time.Now()
		_, err := reader(leaderID).SyncRead(ctx, transferShard, []byte("absent"))
		took := time.Since(start)
		cancel()
		if readServed(err) || !c.leadershipMoved(leaderID, term) {
			return took, err
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("the leader changed during every read for %v, last error: %v", transferWait, err)
		}
	}
}

// readServed reports whether err is the outcome of a served read: an answer
// about the key, present or not.
func readServed(err error) bool {
	var absent *kv.KeyNotFoundError
	return err == nil || errors.As(err, &absent)
}

// handlerGate is a PeerVerifier that accepts every peer, but only once it is
// closed. A transport runs the verifier on a connection before it reads the
// first message from it, so a write to a host's message handler made before
// the close happens before every read of the handler by a receive goroutine.
// Every host of a cluster needs one: a peer without a verifier sends no proof.
type handlerGate chan struct{}

func (g handlerGate) wait(ctx context.Context) error {
	select {
	case <-g:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("the message handlers were not in place in time: %w", ctx.Err())
	}
}

func (g handlerGate) Prove(ctx context.Context, _ []byte) ([]byte, error) {
	return []byte("in place"), g.wait(ctx)
}

func (g handlerGate) Verify(ctx context.Context, _ []*x509.Certificate, _, _ []byte) error {
	return g.wait(ctx)
}

// newFilteredCluster is newTransferCluster with every host's inbound Raft
// messages delivered to filter's result instead of the host's engine, and
// each shard's configuration passed through configure when it is not nil. Each
// of hostOpts is called for host i before filter is, and its option is applied.
func newFilteredCluster(t *testing.T, filter func(i int, eng engineDeliverer) engineDeliverer,
	configure func(*config.Config), hostOpts ...func(i int) HostOption) *transferCluster {
	t.Helper()
	leaves := testpki.NewCA(t).Leaves(t, 3)
	c := &transferCluster{t: t}
	t.Cleanup(func() {
		for _, h := range c.hosts {
			h.Close()
		}
	})
	members := make(map[uint64]string, 3)
	ids := make(map[uint64]string, 3)
	gate := make(handlerGate)
	for i := range 3 {
		opts := []HostOption{WithoutEncryption(), WithPeerVerifier(gate)}
		for _, opt := range hostOpts {
			opts = append(opts, opt(i))
		}
		h, err := NewHost(config.HostConfig{
			WALDir:          t.TempDir(),
			NodeHostDir:     t.TempDir(),
			RaftAddress:     "127.0.0.1:0",
			ListenAddress:   "127.0.0.1:0",
			RTTMillisecond:  transferRTTMillis,
			DeploymentID:    1,
			NoSyncWAL:       true,
			TransportConfig: config.TransportConfig{MTLSConfig: leaves[i]},
		}, opts...)
		if err != nil {
			t.Fatalf("NewHost[%d]: %v", i, err)
		}
		c.hosts = append(c.hosts, h)
		members[uint64(i+1)] = h.RaftAddress()
		ids[uint64(i+1)] = h.NodeIdentity()
		// The gate is still shut, so no receive goroutine has got as far as
		// reading the handler's engine.
		h.msgHandler.engine = filter(i, h.msgHandler.engine)
	}
	close(gate)
	for i, h := range c.hosts {
		scfg := testShardConfig(transferShard, uint64(i+1))
		scfg.MemberIdentities = ids
		if configure != nil {
			configure(&scfg)
		}
		if err := h.StartShard(members, false, kv.NewMemoryCreateFunc(), scfg); err != nil {
			t.Fatalf("StartShard[%d]: %v", i, err)
		}
	}
	return c
}

// awaitSyncReadServed waits until h serves a linearizable read of the shard.
func awaitSyncReadServed(t *testing.T, h *Host, what string) {
	t.Helper()
	var err error
	if !waitUntil(transferWait, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err = h.SyncRead(ctx, transferShard, []byte("absent"))
		return readServed(err)
	}) {
		t.Fatalf("%s: SyncRead was never served, last error: %v", what, err)
	}
}

// awaitForwardsCounted waits until every read host i forwarded before the call
// is in its readSendMetrics. It must be called while the cluster drops every
// Replicate, so that no host answers one.
//
// Host i is handed a Replicate of its leader that starts past the end of its
// log, which it refuses with a ReplicateResp. Raft sends that answer and a
// forwarded ReadIndex in the order it made them, and the transport writes and
// counts both in that order, so a counted answer follows every earlier read. A
// host that leads forwards nothing and is not waited for.
func awaitForwardsCounted(t *testing.T, c *transferCluster, drops []*dropTypeDeliverer, i int) {
	t.Helper()
	self, eng, answers := uint64(i+1), drops[i].engineDeliverer, &drops[i].sends.appendResps
	before := answers.Load()
	var asked uint64 // the term the host was last handed a Replicate in
	if !waitUntil(transferWait, func() bool {
		if answers.Load() != before {
			return true
		}
		leaderID, term, ok := c.agreed()
		if !ok || term == asked {
			return false
		}
		if leaderID == self {
			return true
		}
		if eng.DeliverMessage(transferShard, proto.Message{
			Type: proto.Replicate, From: leaderID, To: self, ShardID: transferShard, Term: term, LogIndex: 1000, LogTerm: term,
		}) {
			asked = term
			eng.NotifyWork(transferShard)
		}
		return false
	}) {
		t.Fatalf("host %d never sent the answer to a Replicate past the end of its log", i+1)
	}
}

// Before an entry of the term commits, a linearizable read is refused at once
// with the retryable ErrReadIndexNotReady: by the leader for its own read, and
// by a follower itself, which forwards nothing. With replication running
// again the same reads are served, and a read the follower then forwards to a
// leader in the middle of a transfer is refused by that leader, which the
// follower's caller sees as the same error.
func TestHost_SyncRead_NewLeaderNotReady_PublicError(t *testing.T) {
	c, drops := newDropTypeCluster(t, proto.Replicate)
	readers := map[string]func(leaderID uint64) *Host{
		"leader":   func(leaderID uint64) *Host { return c.hosts[leaderID-1] },
		"follower": func(leaderID uint64) *Host { return c.hosts[leaderID%3] },
	}
	const readTTL = 3 * time.Second
	for name, reader := range readers {
		took, err := c.readWithLeaderUnmoved(reader, readTTL)
		if !errors.Is(err, ErrReadIndexNotReady) {
			t.Errorf("SyncRead on the %s before a commit in the term: err = %v, want ErrReadIndexNotReady", name, err)
			continue
		}
		if !Temporary(err) {
			t.Errorf("SyncRead on the %s: Temporary(%v) = false, want true", name, err)
		}
		if took >= readTTL/2 {
			t.Errorf("SyncRead on the %s took %v to be refused, want well before its %v deadline", name, took, readTTL)
		}
	}
	for i, d := range drops {
		awaitForwardsCounted(t, c, drops, i)
		if n := d.sends.reads.Load(); n != 0 {
			t.Errorf("host %d forwarded %d reads before a commit in the term, want none", i+1, n)
		}
	}
	for _, d := range drops {
		d.dropType.Store(notDropping)
	}
	leaderID, _ := c.agreedLeader(transferWait)
	for name, reader := range readers {
		awaitSyncReadServed(t, reader(leaderID), name+" after replication resumed")
	}
	// The count above sees a forwarded read: the follower's went to the leader.
	if !waitUntil(transferWait, func() bool {
		return slices.ContainsFunc(drops, func(d *dropTypeDeliverer) bool { return d.sends.reads.Load() != 0 })
	}) {
		t.Error("no host counted a forwarded read after the follower's read was served")
	}

	assertForwardedReadRefused(t, c, drops)
}

// assertForwardedReadRefused has a leader refuse a read another replica
// forwarded: the leader is held in a transfer whose TimeoutNow is dropped, and
// the replica that is neither leader nor target reads. A transfer that ends
// before the read reaches the leader leaves the read served, so the pair is
// repeated until a read is refused.
func assertForwardedReadRefused(t *testing.T, c *transferCluster, drops []*dropTypeDeliverer) {
	t.Helper()
	for _, d := range drops {
		d.dropType.Store(proto.TimeoutNow)
	}
	defer func() {
		for _, d := range drops {
			d.dropType.Store(notDropping)
		}
	}()
	var err error
	if !waitUntil(transferWait, func() bool {
		leaderID, _ := c.agreedLeader(transferWait)
		target, reader := leaderID%3+1, (leaderID+1)%3+1
		h, rejects := c.hosts[reader-1], &drops[reader-1].readRejects
		// The reader has seen a commit of the term, so it forwards.
		awaitSyncReadServed(t, h, "reader before the transfer")

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		lost := drops[target-1].dropped.Load()
		if err = c.hosts[leaderID-1].RequestLeaderTransfer(ctx, transferShard, target); err != nil {
			return false
		}
		if !waitUntil(filteredElectionTimeout, func() bool { return drops[target-1].dropped.Load() != lost }) {
			err = errors.New("no TimeoutNow reached the transfer target")
			return false
		}
		before := rejects.Load()
		_, err = h.SyncRead(ctx, transferShard, []byte("absent"))
		return errors.Is(err, ErrReadIndexNotReady) && rejects.Load() != before
	}) {
		t.Fatalf("no forwarded read was refused by a leader in a transfer with ErrReadIndexNotReady, last result: %v", err)
	}
	if !Temporary(err) {
		t.Errorf("forwarded read: Temporary(%v) = false, want true", err)
	}
}

// A forwarded read whose request or answer is lost ends at the caller's
// deadline as a timeout, not as a not-ready refusal.
func TestHost_SyncRead_LostForwardedRead_BoundedByContext(t *testing.T) {
	c, drops := newDropTypeCluster(t, notDropping)
	for _, tc := range []struct {
		name string
		lost uint64
	}{
		{"request lost", proto.ReadIndex},
		{"answer lost", proto.ReadIndexResp},
	} {
		t.Run(tc.name, func(t *testing.T) {
			leaderID, _ := c.agreedLeader(transferWait)
			follower := c.hosts[leaderID%3]
			awaitSyncReadServed(t, follower, "before the loss")

			var before uint64
			for _, d := range drops {
				before += d.dropped.Load()
				d.dropType.Store(tc.lost)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			start := time.Now()
			_, err := follower.SyncRead(ctx, transferShard, []byte("absent"))
			took := time.Since(start)
			var after uint64
			for _, d := range drops {
				d.dropType.Store(notDropping)
				after += d.dropped.Load()
			}
			if after == before {
				t.Fatalf("no %s was dropped, so the read was not lost (err = %v)", proto.MessageTypeName(tc.lost), err)
			}
			if !errors.Is(err, ErrTimeout) || !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("SyncRead = %v, want ErrTimeout wrapping context.DeadlineExceeded", err)
			}
			if errors.Is(err, ErrReadIndexNotReady) {
				t.Errorf("SyncRead = %v, a lost read is not a not-ready refusal", err)
			}
			if took > 5*time.Second {
				t.Errorf("SyncRead returned after %v with a 500ms deadline", took)
			}
			awaitSyncReadServed(t, follower, "after the loss")
		})
	}
}
