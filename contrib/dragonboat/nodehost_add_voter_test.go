// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package dragonboat

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/contrib/dragonboat/config"
	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/test/testpki"
)

// addVoterPair is a one-voter shard (replica 1) and a second NodeHost for the
// replica a test adds to it as replica 2. The two talk over mutual TLS on
// loopback.
type addVoterPair struct {
	leader *NodeHost
	joiner *NodeHost
}

// newAddVoterPair starts both NodeHosts and the shard on the first one, and
// waits until replica 1 leads it and takes a membership change, which a leader
// refuses before it has committed an entry of its term. CheckQuorum is always
// on, so the leader steps down one election timeout after a test stops the
// second voter.
func newAddVoterPair(ctx context.Context, t *testing.T) *addVoterPair {
	t.Helper()
	ca := testpki.NewCA(t)
	host := func() *NodeHost {
		files, addr, dir := ca.LeafFiles(t, t.TempDir()), contractUDPAddr(ctx, t), t.TempDir()
		nh, err := NewNodeHost(config.NodeHostConfig{
			DeploymentID:   1,
			WALDir:         filepath.Join(dir, "wal"),
			NodeHostDir:    filepath.Join(dir, "data"),
			RaftAddress:    addr,
			ListenAddress:  addr,
			RTTMillisecond: 20,
			MutualTLS:      true,
			CAFile:         files.CAFile,
			CertFile:       files.CertFile,
			KeyFile:        files.KeyFile,
		})
		if err != nil {
			t.Fatalf("NewNodeHost: %v", err)
		}
		t.Cleanup(nh.Close)
		return nh
	}
	p := &addVoterPair{leader: host(), joiner: host()}
	p.start(t, p.leader, 1, map[uint64]Target{1: p.leader.RaftAddress()})
	for {
		id, _, ready, err := p.leader.host.ShardReadReady(contractShardID)
		if err == nil && ready && id == 1 {
			return p
		}
		select {
		case <-ctx.Done():
			t.Fatalf("replica 1 is no leader that takes a membership change: leader %d, ready %v, error %v", id, ready, err)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// start starts a replica on nh: as a founder with members, or joining the
// running shard when members is nil.
func (p *addVoterPair) start(t *testing.T, nh *NodeHost, replicaID uint64, members map[uint64]Target) {
	t.Helper()
	if err := nh.StartReplica(members, members == nil, recordingFactory, config.Config{
		ShardID:          contractShardID,
		ReplicaID:        replicaID,
		MemberIdentities: map[uint64]string{1: p.leader.NodeIdentity()},
		ElectionRTT:      50,
		HeartbeatRTT:     1,
		PreVote:          true,
	}); err != nil {
		t.Fatalf("StartReplica %d: %v", replicaID, err)
	}
	// Runs before the hosts close, see newContractCluster.
	t.Cleanup(func() {
		if err := nh.StopShard(contractShardID); err != nil && !errors.Is(err, ErrShardNotFound) {
			t.Errorf("StopShard on replica %d at the end of the test: %v", replicaID, err)
		}
	})
}

// startJoiner starts replica 2, which then waits for the shard to add it.
func (p *addVoterPair) startJoiner(t *testing.T) {
	t.Helper()
	p.start(t, p.joiner, 2, nil)
}

// addJoiner adds replica 2 as a voter and waits for its promotion.
func (p *addVoterPair) addJoiner(ctx context.Context, t *testing.T) {
	t.Helper()
	if err := p.leader.SyncRequestAddReplicaWithIdentity(ctx, contractShardID, 2,
		p.joiner.RaftAddress(), p.joiner.NodeIdentity(), 0); err != nil {
		t.Fatalf("SyncRequestAddReplicaWithIdentity: %v", err)
	}
}

// TestNodeHost_AddReplicaWaitsForThePromotion pins that an add of a replica
// ends only with its promotion. Without the server the asynchronous call is
// rejected and replica 2 is a non-voting member; once the server runs, the
// same call goes on from there and returns with replica 2 as a voter.
func TestNodeHost_AddReplicaWaitsForThePromotion(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), contractTimeout)
	defer cancel()
	p := newAddVoterPair(ctx, t)

	rs, err := p.leader.RequestAddReplicaWithIdentity(contractShardID, 2,
		p.joiner.RaftAddress(), p.joiner.NodeIdentity(), 0, contractTimeout)
	if err != nil {
		t.Fatalf("RequestAddReplicaWithIdentity: %v", err)
	}
	if r := awaitResult(t, "add of a replica that does not run", rs); !r.Rejected() {
		t.Fatalf("add of a replica that does not run: result code %v, want RequestRejected", r.code)
	}
	m, err := p.leader.SyncGetShardMembership(ctx, contractShardID)
	if err != nil {
		t.Fatalf("SyncGetShardMembership: %v", err)
	}
	if _, voter := m.Nodes[2]; voter || m.NonVotings[2] != p.joiner.RaftAddress() {
		t.Fatalf("after the rejected add: Nodes %v, NonVotings %v, want replica 2 as a non-voting member", m.Nodes, m.NonVotings)
	}

	p.startJoiner(t)
	p.addJoiner(ctx, t)
	qm, err := p.leader.host.ShardMembership(contractShardID)
	if err != nil {
		t.Fatalf("ShardMembership: %v", err)
	}
	if m = fromQuicraftMembership(qm); m.Nodes[2] != p.joiner.RaftAddress() || len(m.NonVotings) != 0 {
		t.Fatalf("when the add returned: Nodes %v, NonVotings %v, want replica 2 as a voter", m.Nodes, m.NonVotings)
	}
}

// TestTranslateError_CatchUp: an add the leader gave up on is a
// refusal the caller does not simply retry, and the native error stays
// reachable.
func TestTranslateError_CatchUp(t *testing.T) {
	native := &quicraft.CatchUpError{ShardID: 3, ReplicaID: 4, NoProgress: true}
	for _, in := range []error{native, fmt.Errorf("add replica: %w", native)} {
		got := translateError(in)
		if !errors.Is(got, ErrRejected) {
			t.Errorf("translateError(%v) = %v, want ErrRejected", in, got)
		}
		if !errors.Is(got, quicraft.ErrCatchUp) {
			t.Errorf("translateError(%v) = %v, want quicraft.ErrCatchUp reachable", in, got)
		}
		var ne *quicraft.CatchUpError
		if !errors.As(got, &ne) || *ne != *native {
			t.Errorf("translateError(%v): native *CatchUpError not reachable", in)
		}
		if IsTempError(got) {
			t.Errorf("translateError(%v) = %v is temporary, want a refusal", in, got)
		}
		if again := translateError(got); again != got {
			t.Errorf("translateError of a translated error = %v, want it unchanged", again)
		}
	}
}
