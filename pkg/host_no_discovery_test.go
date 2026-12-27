package quicraft

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"
	"github.com/jeremyhahn/go-quicraft/test/testpki"
)

// strangerDropMetrics counts the messages a host refused because their sender
// is in no configuration it holds.
type strangerDropMetrics struct {
	NoOpMetricsCollector
	refused atomic.Uint64
}

func (m *strangerDropMetrics) IncUnauthorizedMessageDropped(_, _ uint64, reason string) {
	if reason == dropUnknownMember {
		m.refused.Add(1)
	}
}

// inboundCounter counts the Raft messages a host delivers to its engine.
type inboundCounter struct {
	engineDeliverer
	received atomic.Uint64
}

func (d *inboundCounter) DeliverMessage(shardID uint64, msg proto.Message) bool {
	d.received.Add(1)
	return d.engineDeliverer.DeliverMessage(shardID, msg)
}

// dialCounter counts a host's outbound connection attempts by destination
// address, whether or not the peer let the connection through.
type dialCounter struct {
	mu    sync.Mutex
	dials map[string]int
}

func (d *dialCounter) record(info config.ConnectionInfo) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.dials == nil {
		d.dials = make(map[string]int)
	}
	d.dials[info.Address]++
}

func (d *dialCounter) to(addr string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.dials[addr]
}

// listener has every dial of a host recorded in d: a dial ends in one of the
// two events.
func (d *dialCounter) listener() *config.EventListener {
	return &config.EventListener{OnConnectionEstablished: d.record, OnConnectionFailed: d.record}
}

// A shard knows the replicas of its member map and no others: a host outside
// the map that runs the same shard ID and contacts the members is not
// registered, not added and sent nothing, until a config change admits it.
func TestStartShard_RegistryHoldsOnlyMemberMap(t *testing.T) {
	const stranger = 3
	leaves := testpki.NewCA(t).Leaves(t, 3)
	var hosts []*Host
	t.Cleanup(func() {
		for _, h := range hosts {
			h.Close()
		}
	})
	var refusals [3]strangerDropMetrics
	var dials [3]dialCounter
	addrs := make(map[uint64]string, 3)
	ids := make(map[uint64]string, 3)
	gate := make(handlerGate)
	for i := range 3 {
		h, err := NewHost(config.HostConfig{
			WALDir:          t.TempDir(),
			NodeHostDir:     t.TempDir(),
			RaftAddress:     "127.0.0.1:0",
			ListenAddress:   "127.0.0.1:0",
			RTTMillisecond:  transferRTTMillis,
			DeploymentID:    1,
			NoSyncWAL:       true,
			EventListener:   dials[i].listener(),
			TransportConfig: config.TransportConfig{MTLSConfig: leaves[i]},
		}, WithoutEncryption(), WithMetrics(&refusals[i]), WithPeerVerifier(gate))
		if err != nil {
			t.Fatalf("NewHost[%d]: %v", i, err)
		}
		hosts = append(hosts, h)
		addrs[uint64(i+1)] = h.RaftAddress()
		ids[uint64(i+1)] = h.NodeIdentity()
	}
	// The gate is still shut, so no receive goroutine has got as far as reading
	// the handler's engine.
	inbound := &inboundCounter{engineDeliverer: hosts[stranger-1].msgHandler.engine}
	hosts[stranger-1].msgHandler.engine = inbound
	close(gate)

	members := map[uint64]string{1: addrs[1], 2: addrs[2]}
	start := func(replicaID uint64, members map[uint64]string) {
		scfg := testShardConfig(transferShard, replicaID)
		scfg.MemberIdentities = make(map[uint64]string, len(members))
		for id := range members {
			scfg.MemberIdentities[id] = ids[id]
		}
		if err := hosts[replicaID-1].StartShard(members, false, kv.NewMemoryCreateFunc(), scfg); err != nil {
			t.Fatalf("StartShard(replica %d): %v", replicaID, err)
		}
	}
	assertOnlyMembers := func(when string) {
		t.Helper()
		want := []string{addrs[1], addrs[2]}
		slices.Sort(want)
		for i, h := range hosts[:2] {
			got := h.registry.Addresses()
			slices.Sort(got)
			if !slices.Equal(got, want) {
				t.Errorf("%s: host %d has addresses %v registered, want exactly the member map's %v", when, i+1, got, want)
			}
			if addr, err := h.registry.Resolve(transferShard, stranger); err == nil {
				t.Errorf("%s: host %d resolves replica %d to %q, want it unknown", when, i+1, stranger, addr)
			}
			m, err := h.ShardMembership(transferShard)
			if err != nil {
				t.Fatalf("%s: ShardMembership on host %d: %v", when, i+1, err)
			}
			if len(m.Nodes) != 2 || m.Nodes[1] != addrs[1] || m.Nodes[2] != addrs[2] ||
				len(m.Observers) != 0 || len(m.Witnesses) != 0 {
				t.Errorf("%s: host %d has membership %+v, want exactly the member map", when, i+1, m)
			}
			// Counted at the member, so a contact the stranger refuses
			// before it reads a message is seen too.
			if n := dials[i].to(addrs[stranger]); n != 0 {
				t.Errorf("%s: host %d tried to connect to the stranger %d times, want none", when, i+1, n)
			}
		}
	}

	start(1, members)
	start(2, members)
	pair := &transferCluster{t: t, hosts: hosts[:2]}
	pair.agreedLeader(transferWait)
	awaitSyncReadServed(t, hosts[0], "members before the stranger starts")
	assertOnlyMembers("before the stranger starts")

	// The stranger names the members, so it contacts them.
	start(stranger, addrs)
	if !waitUntil(transferWait, func() bool {
		return refusals[0].refused.Load() >= 3 && refusals[1].refused.Load() >= 3
	}) {
		t.Fatalf("members refused %d and %d messages of the stranger, want at least 3 each: it never reached them",
			refusals[0].refused.Load(), refusals[1].refused.Load())
	}
	awaitSyncReadServed(t, hosts[0], "members while the stranger runs")
	assertOnlyMembers("while the stranger runs")
	if n := inbound.received.Load(); n != 0 {
		t.Errorf("the stranger received %d messages, want none", n)
	}

	// Admitted by a config change, the same host is registered and receives.
	leaderID, _ := pair.agreedLeader(transferWait)
	ctx, cancel := context.WithTimeout(context.Background(), transferWait)
	defer cancel()
	if err := hosts[leaderID-1].SyncRequestAddNodeWithIdentity(ctx, transferShard, stranger,
		addrs[stranger], ids[stranger], 0); err != nil {
		t.Fatalf("SyncRequestAddNodeWithIdentity: %v", err)
	}
	if !waitUntil(transferWait, func() bool { return inbound.received.Load() != 0 }) {
		t.Fatal("the admitted replica received no message")
	}
	if !waitUntil(transferWait, func() bool { return dials[leaderID-1].to(addrs[stranger]) != 0 }) {
		t.Fatal("no connection attempt of the leader to the admitted replica was counted")
	}
	if addr, err := hosts[leaderID-1].registry.Resolve(transferShard, stranger); err != nil || addr != addrs[stranger] {
		t.Errorf("leader resolves the admitted replica to %q (err %v), want %q", addr, err, addrs[stranger])
	}
}
