package quicraft

import (
	"context"
	"errors"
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
}

// notDropping is no proto message type.
const notDropping = ^uint64(0)

func (d *dropTypeDeliverer) DeliverMessage(shardID uint64, msg proto.Message) bool {
	if msg.Type == d.dropType.Load() {
		d.dropped.Add(1)
		return true
	}
	return d.engineDeliverer.DeliverMessage(shardID, msg)
}

// newDropTypeCluster is a filteredCluster with a dropTypeDeliverer in front of
// every host's engine, armed with dropType before any shard starts.
func newDropTypeCluster(t *testing.T, dropType uint64) (*transferCluster, []*dropTypeDeliverer) {
	t.Helper()
	drops := make([]*dropTypeDeliverer, 3)
	c := newFilteredCluster(t, func(i int, eng engineDeliverer) engineDeliverer {
		drops[i] = &dropTypeDeliverer{engineDeliverer: eng}
		drops[i].dropType.Store(dropType)
		return drops[i]
	}, nil)
	return c, drops
}

// newFilteredCluster is newTransferCluster with every host's inbound Raft
// messages delivered to filter's result instead of the host's engine, and
// each shard's configuration passed through configure when it is not nil.
func newFilteredCluster(t *testing.T, filter func(i int, eng engineDeliverer) engineDeliverer,
	configure func(*config.Config)) *transferCluster {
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
	for i := range 3 {
		h, err := NewHost(config.HostConfig{
			WALDir:          t.TempDir(),
			NodeHostDir:     t.TempDir(),
			RaftAddress:     "127.0.0.1:0",
			ListenAddress:   "127.0.0.1:0",
			RTTMillisecond:  transferRTTMillis,
			DeploymentID:    1,
			NoSyncWAL:       true,
			TransportConfig: config.TransportConfig{MTLSConfig: leaves[i]},
		}, WithoutEncryption())
		if err != nil {
			t.Fatalf("NewHost[%d]: %v", i, err)
		}
		c.hosts = append(c.hosts, h)
		members[uint64(i+1)] = h.RaftAddress()
		ids[uint64(i+1)] = h.NodeIdentity()
		// No host dials another before a shard starts, so no message is
		// being handled while the handler's engine is replaced.
		h.msgHandler.engine = filter(i, h.msgHandler.engine)
	}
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
		// An answer about the key, present or not, is a served read.
		var absent *kv.KeyNotFoundError
		return err == nil || errors.As(err, &absent)
	}) {
		t.Fatalf("%s: SyncRead was never served, last error: %v", what, err)
	}
}

// A leader that has committed no entry of its term refuses a linearizable
// read at once with the retryable ErrReadIndexNotReady, on the leader and,
// for a forwarded read, on a follower. With replication running again the
// same reads are served.
func TestHost_SyncRead_NewLeaderNotReady_PublicError(t *testing.T) {
	c, drops := newDropTypeCluster(t, proto.Replicate)
	leaderID, _ := c.agreedLeader(transferWait)
	readers := map[string]*Host{
		"leader":   c.hosts[leaderID-1],
		"follower": c.hosts[leaderID%3],
	}
	const readTTL = 3 * time.Second
	for name, h := range readers {
		ctx, cancel := context.WithTimeout(context.Background(), readTTL)
		start := time.Now()
		_, err := h.SyncRead(ctx, transferShard, []byte("absent"))
		took := time.Since(start)
		cancel()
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
	for _, d := range drops {
		d.dropType.Store(notDropping)
	}
	for name, h := range readers {
		awaitSyncReadServed(t, h, name+" after replication resumed")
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
