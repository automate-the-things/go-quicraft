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

//go:build integration

package e2e_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/test/testpki"
)

// sharedKeyVerifier is a test peer-verification hook: it signs the binding
// with a key every hooked host shares and accepts a proof that verifies under
// it. It counts its calls so a test can show the hook ran on the hosts' own
// connections. It refuses the identities in refused, and counts the Verify
// calls for each identity in seen, both under mu. No test here names a
// post-quantum algorithm: go-quicraft treats the proof as bytes.
type sharedKeyVerifier struct {
	key      ed25519.PrivateKey
	proves   atomic.Int32
	verifies atomic.Int32

	mu      sync.Mutex
	refused map[string]bool
	seen    map[string]int
}

// refuse makes the hook refuse identity (on) or accept it again (off).
func (v *sharedKeyVerifier) refuse(identity string, on bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.refused == nil {
		v.refused = make(map[string]bool)
	}
	if on {
		v.refused[identity] = true
	} else {
		delete(v.refused, identity)
	}
}

// verifiesOf returns how many Verify calls judged identity.
func (v *sharedKeyVerifier) verifiesOf(identity string) int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.seen[identity]
}

func (v *sharedKeyVerifier) Prove(_ context.Context, binding []byte) ([]byte, error) {
	v.proves.Add(1)
	return ed25519.Sign(v.key, binding), nil
}

func (v *sharedKeyVerifier) Verify(_ context.Context, chain []*x509.Certificate, binding, proof []byte) error {
	v.verifies.Add(1)
	identity := ""
	if len(chain) > 0 {
		identity = quicraft.NodeIdentityFromCertificate(chain[0])
	}
	v.mu.Lock()
	if v.seen == nil {
		v.seen = make(map[string]int)
	}
	v.seen[identity]++
	refused := v.refused[identity]
	v.mu.Unlock()
	if refused {
		return errors.New("identity refused by the test hook")
	}
	if !ed25519.Verify(v.key.Public().(ed25519.PublicKey), binding, proof) {
		return errors.New("proof does not verify under the shared key")
	}
	return nil
}

// newPeerVerifierCluster builds a cluster of len(hooks) hosts; host i runs
// hooks[i] with WithPeerVerifier, or no hook when it is nil. refusals[i]
// counts the OnPeerVerificationFailed events host i delivered.
func newPeerVerifierCluster(t *testing.T, hooks []quicraft.PeerVerifier) (*testCluster, []*atomic.Int32) {
	t.Helper()
	n := len(hooks)
	ca := testpki.NewCA(t)
	leaves := ca.Leaves(t, n)
	c := &testCluster{
		addrs:   make([]string, n),
		hosts:   make([]*quicraft.Host, n),
		configs: make([]config.HostConfig, n),
		stopped: make([]atomic.Bool, n),
		ca:      ca,
		leaves:  leaves,
		t:       t,
	}
	refusals := make([]*atomic.Int32, n)
	for i := range n {
		refused := &atomic.Int32{}
		refusals[i] = refused
		cfg := testHostConfig(t, kernelAddr, leaves[i])
		cfg.EventListener.OnPeerVerificationFailed = func(info config.ConnectionInfo) {
			if errors.Is(info.Err, quicraft.ErrPeerVerification) {
				refused.Add(1)
			}
		}
		opts := []quicraft.HostOption{quicraft.WithoutEncryption()}
		if hooks[i] != nil {
			opts = append(opts, quicraft.WithPeerVerifier(hooks[i]))
		}
		h, err := quicraft.NewHost(cfg, opts...)
		if err != nil {
			for j := range i {
				c.hosts[j].Close()
			}
			t.Fatalf("NewHost[%d]: %v", i, err)
		}
		c.addrs[i] = h.RaftAddress()
		c.hosts[i] = h
		c.configs[i] = cfg
	}
	c.ids = nodeIdentities(c.hosts)
	setDiagCluster(t, c)
	return c, refusals
}

// TestPeerVerifier_ClusterElectsAndReplicates is the row's first acceptance
// clause: with the hook on every host, a three-node cluster elects a leader
// and replicates entries to every replica, the hook proves and verifies on
// every host, and no peer is refused.
func TestPeerVerifier_ClusterElectsAndReplicates(t *testing.T) {
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	verifiers := []*sharedKeyVerifier{{key: key}, {key: key}, {key: key}}
	hooks := []quicraft.PeerVerifier{verifiers[0], verifiers[1], verifiers[2]}
	cluster, refusals := newPeerVerifierCluster(t, hooks)
	defer cluster.close()

	trackers := cluster.startShard(1)
	cluster.waitForClusterLeader(1, leaderElectionTimeout)

	for i := range 5 {
		key, value := fmt.Sprintf("pv-%d", i), fmt.Sprintf("value-%d", i)
		proposeAndWait(t, cluster, trackers, 1, key, value)
		waitForReplication(t, cluster, trackers, 1, key, value, defaultTimeout)
	}

	for i, v := range verifiers {
		if v.proves.Load() == 0 || v.verifies.Load() == 0 {
			t.Fatalf("host %d hook: %d proofs made, %d verified; want both > 0",
				i, v.proves.Load(), v.verifies.Load())
		}
		if r := refusals[i].Load(); r != 0 {
			t.Fatalf("host %d refused %d peers, want 0", i, r)
		}
	}
}

// TestPeerVerifier_NodeWithoutHookStaysOut shows a host without the hook
// cannot join hooked hosts: the two hooked hosts of a three-node shard elect
// one of themselves and replicate between them, while the host without a
// hook never learns a leader, never leads and applies no entry, and the
// hooked hosts report refusing it.
func TestPeerVerifier_NodeWithoutHookStaysOut(t *testing.T) {
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	const outsider = 2
	hooks := []quicraft.PeerVerifier{
		&sharedKeyVerifier{key: key},
		&sharedKeyVerifier{key: key},
		nil,
	}
	cluster, refusals := newPeerVerifierCluster(t, hooks)
	defer cluster.close()

	trackers := cluster.startShard(1)
	leader := cluster.waitForClusterLeader(1, leaderElectionTimeout)
	if leader == outsider {
		t.Fatal("the host without a hook leads the shard")
	}

	const n = 5
	for i := range n {
		key, value := fmt.Sprintf("out-%d", i), fmt.Sprintf("value-%d", i)
		proposeAndWait(t, cluster, trackers, 1, key, value)
		for _, idx := range []int{0, 1} {
			waitForCondition(t, defaultTimeout, fmt.Sprintf("host %d applies %s", idx, key), func() bool {
				sm := resolveStateMachine(cluster, trackers, 1, idx)
				if sm == nil {
					return false
				}
				got, ok := sm.Get(key)
				return ok && got == value
			})
		}
	}

	// The hooked hosts committed n entries with the outsider's vote never
	// counted; it saw no leader, no entry and no vote request it could answer.
	waitForCondition(t, defaultTimeout, "the hooked hosts report refusing the outsider", func() bool {
		return refusals[0].Load() > 0 && refusals[1].Load() > 0
	})
	info, err := cluster.hosts[outsider].ShardInfo(1)
	if err != nil {
		t.Fatalf("outsider ShardInfo: %v", err)
	}
	if info.IsLeader || info.LeaderID != 0 {
		t.Fatalf("outsider knows leader %d (is leader %t), want none", info.LeaderID, info.IsLeader)
	}
	// The outsider applies only what it holds on its own (its bootstrap
	// membership), never an entry the hooked hosts committed.
	led, err := cluster.hosts[cluster.waitForClusterLeader(1, leaderElectionTimeout)].ShardInfo(1)
	if err != nil {
		t.Fatalf("leader ShardInfo: %v", err)
	}
	if info.LastApplied+n > led.LastApplied {
		t.Fatalf("outsider applied index %d, leader %d: the outsider applied committed entries",
			info.LastApplied, led.LastApplied)
	}
	if sm := resolveStateMachine(cluster, trackers, 1, outsider); sm != nil {
		for i := range n {
			if _, ok := sm.Get(fmt.Sprintf("out-%d", i)); ok {
				t.Fatalf("outsider applied out-%d, an entry the hooked hosts committed", i)
			}
		}
	}
	// Leadership stays with a hooked host for a while longer.
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	hold := time.NewTimer(2 * time.Second)
	defer hold.Stop()
	for {
		if cluster.findLeader(1) == outsider {
			t.Fatal("the host without a hook became leader")
		}
		select {
		case <-hold.C:
			return
		case <-tick.C:
		}
	}
}
