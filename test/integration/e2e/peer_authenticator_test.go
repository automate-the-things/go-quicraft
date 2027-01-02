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
	"crypto/tls"
	"encoding/binary"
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

// sharedKeyAuthenticator is a hook of the second peer-verification version
// with the standard library only. A request is the role of its sender and a
// random context. An authenticator is a signature, under a key every host
// shares, over the request, the certificate its sender presented and the
// exporter value of the sender's role. go-quicraft carries both as bytes.
type sharedKeyAuthenticator struct {
	key      ed25519.PrivateKey
	answered atomic.Int32
	accepted atomic.Int32
}

type sharedKeyAuthentication struct {
	a       *sharedKeyAuthenticator
	conn    quicraft.PeerConnection
	request []byte
}

func (a *sharedKeyAuthenticator) Begin(
	_ context.Context, conn quicraft.PeerConnection,
) (quicraft.PeerAuthentication, error) {
	return &sharedKeyAuthentication{a: a, conn: conn}, nil
}

func requestRole(dialer bool) byte {
	if dialer {
		return 'C'
	}
	return 'S'
}

// signedInput is what the authenticator of the dialer, or of the acceptor,
// signs. The exporter value is read as RFC 9261 section 5.1 says.
func (p *sharedKeyAuthentication) signedInput(dialer bool, request, certificate []byte) ([]byte, error) {
	size := 32
	if p.conn.TLS.CipherSuite == tls.TLS_AES_256_GCM_SHA384 {
		size = 48
	}
	label := "EXPORTER-server authenticator handshake context"
	if dialer {
		label = "EXPORTER-client authenticator handshake context"
	}
	exported, err := p.conn.TLS.ExportKeyingMaterial(label, nil, size)
	if err != nil {
		return nil, err
	}
	var signed []byte
	for _, part := range [][]byte{request, certificate, exported} {
		signed = binary.BigEndian.AppendUint32(signed, uint32(len(part)))
		signed = append(signed, part...)
	}
	return signed, nil
}

func (p *sharedKeyAuthentication) Request(context.Context) ([]byte, error) {
	p.request = make([]byte, 33)
	p.request[0] = requestRole(p.conn.Dialer)
	if _, err := rand.Read(p.request[1:]); err != nil {
		return nil, err
	}
	return p.request, nil
}

func (p *sharedKeyAuthentication) Authenticate(_ context.Context, request []byte) ([]byte, error) {
	if len(request) != 33 || request[0] != requestRole(!p.conn.Dialer) {
		return nil, errors.New("not a request of the peer")
	}
	signed, err := p.signedInput(p.conn.Dialer, request, p.conn.TLS.LocalCertificate[0])
	if err != nil {
		return nil, err
	}
	p.a.answered.Add(1)
	return ed25519.Sign(p.a.key, signed), nil
}

func (p *sharedKeyAuthentication) Verify(_ context.Context, authenticator []byte) error {
	signed, err := p.signedInput(!p.conn.Dialer, p.request, p.conn.TLS.VerifiedChains[0][0].Raw)
	if err != nil {
		return err
	}
	if !ed25519.Verify(p.a.key.Public().(ed25519.PublicKey), signed, authenticator) {
		return errors.New("the authenticator does not verify under the shared key")
	}
	p.a.accepted.Add(1)
	return nil
}

// refusalLog keeps the refusals one host reported.
type refusalLog struct {
	mu   sync.Mutex
	seen []*quicraft.PeerVerificationError
}

func (l *refusalLog) record(info config.ConnectionInfo) {
	var refused *quicraft.PeerVerificationError
	if !errors.As(info.Err, &refused) || !errors.Is(info.Err, quicraft.ErrPeerVerification) {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.seen = append(l.seen, refused)
}

// count returns how many refusals the host reported.
func (l *refusalLog) count() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.seen)
}

// saw reports whether the host refused the peer at remote for reason on a
// connection it accepted (inbound) or dialed.
func (l *refusalLog) saw(remote string, inbound bool, reason quicraft.PeerVerificationReason) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, refused := range l.seen {
		if refused.Remote == remote && refused.Inbound == inbound && refused.Reason == reason {
			return true
		}
	}
	return false
}

// newPeerHookCluster builds a cluster of len(hooks) hosts, each with its own
// peer hook option, and returns the refusals each host reports.
func newPeerHookCluster(t *testing.T, hooks ...quicraft.HostOption) (*testCluster, []*refusalLog) {
	t.Helper()
	n := len(hooks)
	ca := testpki.NewCA(t)
	c := &testCluster{
		addrs:   make([]string, n),
		hosts:   make([]*quicraft.Host, n),
		configs: make([]config.HostConfig, n),
		stopped: make([]atomic.Bool, n),
		ca:      ca,
		leaves:  ca.Leaves(t, n),
		t:       t,
	}
	refusals := make([]*refusalLog, n)
	for i, hook := range hooks {
		refusals[i] = &refusalLog{}
		cfg := testHostConfig(t, kernelAddr, c.leaves[i])
		cfg.EventListener.OnPeerVerificationFailed = refusals[i].record
		h, err := quicraft.NewHost(cfg, quicraft.WithoutEncryption(), hook)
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

// TestPeerAuthenticator_ClusterElectsAndReplicates: with the second version's
// hook on every host, a three-node cluster elects a leader and replicates to
// every replica, every host authenticated itself and accepted a peer, and no
// peer is refused.
func TestPeerAuthenticator_ClusterElectsAndReplicates(t *testing.T) {
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	hooks := []*sharedKeyAuthenticator{{key: key}, {key: key}, {key: key}}
	cluster, refusals := newPeerHookCluster(t, quicraft.WithPeerAuthenticator(hooks[0]),
		quicraft.WithPeerAuthenticator(hooks[1]), quicraft.WithPeerAuthenticator(hooks[2]))
	defer cluster.close()

	trackers := cluster.startShard(1)
	cluster.waitForClusterLeader(1, leaderElectionTimeout)
	for i := range 5 {
		key, value := fmt.Sprintf("pa-%d", i), fmt.Sprintf("value-%d", i)
		proposeAndWait(t, cluster, trackers, 1, key, value)
		waitForReplication(t, cluster, trackers, 1, key, value, defaultTimeout)
	}

	for i, hook := range hooks {
		if hook.answered.Load() == 0 || hook.accepted.Load() == 0 {
			t.Fatalf("host %d answered %d requests and accepted %d peers; want both > 0",
				i, hook.answered.Load(), hook.accepted.Load())
		}
		if n := refusals[i].count(); n != 0 {
			t.Fatalf("host %d reported %d refusals, want 0", i, n)
		}
	}
}

// TestPeerAuthenticator_Version1MemberStaysOut: a member that runs the first
// version cannot join two members that run the second. Those two elect and
// commit; the third learns no leader and applies none of their entries. For a
// dialer of either version, both ends of the refused connection report the
// typed error, each with the reason of its role. When one of the two stops, the other steps
// down and gets no vote from the third, so the shard has no leader.
func TestPeerAuthenticator_Version1MemberStaysOut(t *testing.T) {
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	const outsider = 2
	cluster, refusals := newPeerHookCluster(t,
		quicraft.WithPeerAuthenticator(&sharedKeyAuthenticator{key: key}),
		quicraft.WithPeerAuthenticator(&sharedKeyAuthenticator{key: key}),
		quicraft.WithPeerVerifier(&sharedKeyVerifier{key: key}))
	defer cluster.close()

	trackers := cluster.startShard(1)
	if leader := cluster.waitForClusterLeader(1, leaderElectionTimeout); leader == outsider {
		t.Fatal("the member on the first version leads the shard")
	}
	const n = 5
	for i := range n {
		key, value := fmt.Sprintf("v2-%d", i), fmt.Sprintf("value-%d", i)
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

	// The acceptor reads a frame of the other version and refuses it; the
	// dialer learns from the close that its peer refused it. Every host dials
	// and accepts on its one socket, so an address names the same host at both
	// ends. The outsider campaigns, so it dials both others; of those, only
	// the leader is sure to dial the outsider.
	dialerRefused := func(dialer, acceptor int) bool {
		return refusals[dialer].saw(cluster.addrs[acceptor], false, quicraft.PeerVerificationRefusedByPeer)
	}
	acceptorRefused := func(dialer, acceptor int) bool {
		return refusals[acceptor].saw(cluster.addrs[dialer], true, quicraft.PeerVerificationUnknownVersion)
	}
	for _, member := range []int{0, 1} {
		waitForCondition(t, defaultTimeout,
			fmt.Sprintf("the outsider, which dialed host %d, reports that its peer refused it", member),
			func() bool { return dialerRefused(outsider, member) })
		waitForCondition(t, defaultTimeout,
			fmt.Sprintf("host %d, which the outsider dialed, reports an unknown version", member),
			func() bool { return acceptorRefused(outsider, member) })
	}
	waitForCondition(t, defaultTimeout,
		"a member dialed the outsider and reports that its peer refused it, and the outsider reports an unknown version",
		func() bool {
			return dialerRefused(0, outsider) && acceptorRefused(0, outsider) ||
				dialerRefused(1, outsider) && acceptorRefused(1, outsider)
		})

	// wantOut fails when the outsider knows a leader or holds an entry.
	wantOut := func() {
		t.Helper()
		info, err := cluster.hosts[outsider].ShardInfo(1)
		if err != nil {
			t.Fatalf("ShardInfo of the outsider: %v", err)
		}
		if info.IsLeader || info.LeaderID != 0 {
			t.Fatalf("the outsider knows leader %d (is leader %t), want none", info.LeaderID, info.IsLeader)
		}
		if sm := resolveStateMachine(cluster, trackers, 1, outsider); sm != nil {
			for i := range n {
				if _, ok := sm.Get(fmt.Sprintf("v2-%d", i)); ok {
					t.Fatalf("the outsider applied v2-%d, an entry of the other two", i)
				}
			}
		}
	}
	wantOut()

	// Stop the follower of the two: a leader that closes hands over first.
	leader := cluster.waitForClusterLeader(1, leaderElectionTimeout)
	cluster.stopNode(1 - leader)
	waitForCondition(t, failoverTimeout, "the leader steps down without its only peer", func() bool {
		return cluster.findLeader(1) < 0
	})
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	hold := time.NewTimer(5 * electionRound)
	defer hold.Stop()
	for {
		if idx := cluster.findLeader(1); idx >= 0 {
			t.Fatalf("host %d leads after host %d stopped: the outsider voted", idx, 1-leader)
		}
		select {
		case <-hold.C:
			wantOut()
			return
		case <-tick.C:
		}
	}
}
