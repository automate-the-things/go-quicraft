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

package quicraft

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"errors"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/test/testpki"
)

// clusterKeyVerifier proves with an ed25519 key every host shares and
// accepts a proof that verifies under it. It counts both calls so the test
// can show the hook ran on the host's own connections.
type clusterKeyVerifier struct {
	key      ed25519.PrivateKey
	proves   atomic.Int32
	verifies atomic.Int32
}

func (v *clusterKeyVerifier) Prove(_ context.Context, binding []byte) ([]byte, error) {
	v.proves.Add(1)
	return ed25519.Sign(v.key, binding), nil
}

func (v *clusterKeyVerifier) Verify(_ context.Context, _ []*x509.Certificate, binding, proof []byte) error {
	v.verifies.Add(1)
	if !ed25519.Verify(v.key.Public().(ed25519.PublicKey), binding, proof) {
		return errors.New("proof does not verify under the cluster key")
	}
	return nil
}

const (
	ppShard uint64 = 1

	// The shard's timing, in ticks of ppTickMillis. A leader steps down when
	// it hears no quorum for one election timeout, 2 s here, so it keeps its
	// role over a pause of about one second on a loaded machine. An election
	// by timeout still starts within 4 s, twice the election timeout.
	ppTickMillis   uint64 = 5
	ppElectionRTT  uint64 = 400
	ppHeartbeatRTT uint64 = 20

	ppElectionTimeout = time.Duration(ppElectionRTT*ppTickMillis) * time.Millisecond

	// ppDeadline bounds all the waits of the test together: 60 s, room for
	// several elections.
	ppDeadline = 30 * ppElectionTimeout
)

// TestPeerProof_ClusterWithHooksElectsAndReplicates starts three real hosts
// on QUIC, each with the peer-verification hook on its transport, and shows
// they elect a leader, commit entries and apply them on every replica, with
// the hook run on their connections and no peer refused.
func TestPeerProof_ClusterWithHooksElectsAndReplicates(t *testing.T) {
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	const n = 3
	ca := testpki.NewCA(t)
	leaves := ca.Leaves(t, n)
	hosts := make([]*Host, 0, n)
	verifiers := make([]*clusterKeyVerifier, 0, n)
	t.Cleanup(func() {
		for _, h := range hosts {
			h.Close()
		}
	})
	ids := make(map[uint64]string, n)
	members := make(map[uint64]string, n)
	for i := range n {
		v := &clusterKeyVerifier{key: key}
		cfg := config.HostConfig{
			WALDir:          t.TempDir(),
			NodeHostDir:     t.TempDir(),
			RaftAddress:     "127.0.0.1:0",
			ListenAddress:   "127.0.0.1:0",
			RTTMillisecond:  ppTickMillis,
			DeploymentID:    1,
			NoSyncWAL:       true,
			TransportConfig: config.TransportConfig{MTLSConfig: leaves[i]},
		}
		h, err := NewHost(cfg, WithoutEncryption(), WithPeerVerifier(v))
		if err != nil {
			t.Fatalf("NewHost[%d]: %v", i, err)
		}
		hosts = append(hosts, h)
		verifiers = append(verifiers, v)
		ids[uint64(i+1)] = h.NodeIdentity()
		members[uint64(i+1)] = h.RaftAddress()
	}
	for i, h := range hosts {
		scfg := testShardConfig(ppShard, uint64(i+1))
		scfg.ElectionRTT = ppElectionRTT
		scfg.HeartbeatRTT = ppHeartbeatRTT
		scfg.MemberIdentities = ids
		if err := h.StartShard(members, false, testCreateFunc, scfg); err != nil {
			t.Fatalf("StartShard[%d]: %v", i, err)
		}
	}

	deadline := time.Now().Add(ppDeadline)
	waitCtx, cancelWait := context.WithDeadline(context.Background(), deadline)
	defer cancelWait()

	// Elect: one host leads and every host knows it.
	var leader *Host
	if !waitUntil(time.Until(deadline), func() bool {
		leader = nil
		for _, h := range hosts {
			info, err := h.ShardInfo(ppShard)
			if err != nil || info.LeaderID == 0 {
				return false
			}
			if info.IsLeader {
				leader = h
			}
		}
		return leader != nil
	}) {
		t.Fatal("no leader known to every host with the hook on both sides")
	}

	// Replicate: commit entries through the leader, retrying across a
	// re-election.
	for i := range 5 {
		tag := "peer-proof-" + strconv.Itoa(i)
		var lastErr error
		if !waitUntil(time.Until(deadline), func() bool {
			for _, h := range hosts {
				info, err := h.ShardInfo(ppShard)
				if err != nil || !info.IsLeader {
					continue
				}
				ctx, cancel := context.WithTimeout(waitCtx, 3*time.Second)
				_, lastErr = h.SyncPropose(ctx, ppShard, []byte(tag))
				cancel()
				if lastErr == nil {
					leader = h
					return true
				}
			}
			return false
		}) {
			t.Fatalf("proposal %q never committed: %v", tag, lastErr)
		}
	}
	li, err := leader.ShardInfo(ppShard)
	if err != nil {
		t.Fatalf("leader ShardInfo: %v", err)
	}
	want := li.LastApplied
	if want < 5 {
		t.Fatalf("leader applied index %d after 5 committed proposals", want)
	}
	for i, h := range hosts {
		var got uint64
		if !waitUntil(time.Until(deadline), func() bool {
			info, err := h.ShardInfo(ppShard)
			if err != nil {
				return false
			}
			got = info.LastApplied
			return got >= want
		}) {
			t.Fatalf("host %d applied index %d, want at least %d", i+1, got, want)
		}
	}

	// The hook ran on the hosts' own connections, in both roles, and
	// refused no one.
	for i, h := range hosts {
		v := verifiers[i]
		if v.proves.Load() == 0 || v.verifies.Load() == 0 {
			t.Fatalf("host %d hook: %d proofs made, %d verified; want both > 0",
				i+1, v.proves.Load(), v.verifies.Load())
		}
		if h.transport == nil {
			t.Fatalf("host %d has no transport", i+1)
		}
		if r := h.transport.PeerRefusals(); r != 0 {
			t.Fatalf("host %d refused %d peers, want 0", i+1, r)
		}
	}
}
