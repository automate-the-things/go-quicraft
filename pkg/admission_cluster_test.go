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
	"errors"
	"net"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/test/testpki"
)

const (
	admissionShard uint64 = 1
	// admissionElectionRTT is one second at the cluster's 5 ms tick, so a
	// loaded machine does not lose its leader between two heartbeats.
	admissionElectionRTT uint64 = 200
	// admissionWait bounds each wait for a condition.
	admissionWait = 60 * time.Second
)

var errTestPeerNotAdmitted = errors.New("test check: peer not admitted")

// admitAny makes switchedAdmission admit every address.
func admitAny(string) bool { return true }

// switchedAdmission asks the function it currently holds, so a test can
// change the answer while the host runs. It counts both answers.
type switchedAdmission struct {
	admits            atomic.Pointer[func(remote string) bool]
	admitted, refused atomic.Int32
}

func newSwitchedAdmission() *switchedAdmission {
	a := &switchedAdmission{}
	a.set(admitAny)
	return a
}

func (a *switchedAdmission) set(admits func(remote string) bool) { a.admits.Store(&admits) }

func (a *switchedAdmission) AdmitConnection(remote net.Addr) error {
	if (*a.admits.Load())(remote.String()) {
		a.admitted.Add(1)
		return nil
	}
	a.refused.Add(1)
	return errTestPeerNotAdmitted
}

// admissionCluster is three hosts on QUIC, each with its own admission check
// and counting state machine.
type admissionCluster struct {
	hosts  []*Host
	checks []*switchedAdmission
	sms    []*applyCountingSM
	ids    map[uint64]string
	addrs  map[uint64]string
}

func newAdmissionCluster(t *testing.T) *admissionCluster {
	t.Helper()
	const n = 3
	leaves := testpki.NewCA(t).Leaves(t, n)
	c := &admissionCluster{ids: make(map[uint64]string, n), addrs: make(map[uint64]string, n)}
	t.Cleanup(func() {
		for _, h := range c.hosts {
			h.Close()
		}
	})
	for i := range n {
		check := newSwitchedAdmission()
		h, err := NewHost(config.HostConfig{
			WALDir:         t.TempDir(),
			NodeHostDir:    t.TempDir(),
			RaftAddress:    "127.0.0.1:0",
			ListenAddress:  "127.0.0.1:0",
			RTTMillisecond: 5,
			DeploymentID:   1,
			NoSyncWAL:      true,
			TransportConfig: config.TransportConfig{
				MTLSConfig:     leaves[i],
				AdmissionCheck: check,
			},
		}, WithoutEncryption())
		if err != nil {
			t.Fatalf("NewHost[%d]: %v", i, err)
		}
		c.hosts = append(c.hosts, h)
		c.checks = append(c.checks, check)
		c.sms = append(c.sms, &applyCountingSM{counts: make(map[string]int)})
		c.ids[uint64(i+1)] = h.NodeIdentity()
		c.addrs[uint64(i+1)] = h.RaftAddress()
	}
	return c
}

// start starts the shard on every host.
func (c *admissionCluster) start(t *testing.T) {
	t.Helper()
	for i, h := range c.hosts {
		scfg := testShardConfig(admissionShard, uint64(i+1))
		scfg.ElectionRTT = admissionElectionRTT
		scfg.MemberIdentities = c.ids
		create := func(_, _ uint64) interface{} { return c.sms[i] }
		if err := h.StartShard(c.addrs, false, create, scfg); err != nil {
			t.Fatalf("StartShard[%d]: %v", i, err)
		}
	}
}

// propose commits n entries through whichever host leads and returns them.
func (c *admissionCluster) propose(t *testing.T, prefix string, n int) []string {
	t.Helper()
	cmds := make([]string, 0, n)
	for i := range n {
		cmd := prefix + strconv.Itoa(i)
		var lastErr error
		if !waitUntil(admissionWait, func() bool {
			for _, h := range c.hosts {
				info, err := h.ShardInfo(admissionShard)
				if err != nil || !info.IsLeader {
					continue
				}
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_, lastErr = h.SyncPropose(ctx, admissionShard, []byte(cmd))
				cancel()
				if lastErr == nil {
					return true
				}
			}
			return false
		}) {
			t.Fatalf("proposal %q never committed: %v", cmd, lastErr)
		}
		cmds = append(cmds, cmd)
	}
	return cmds
}

// requireApplied waits until host i's state machine has every command.
func (c *admissionCluster) requireApplied(t *testing.T, i int, cmds []string) {
	t.Helper()
	for _, cmd := range cmds {
		if !waitUntil(admissionWait, func() bool { return c.sms[i].count(cmd) > 0 }) {
			t.Fatalf("host %d never applied %q", i+1, cmd)
		}
	}
}

// TestAdmission_ClusterElectsAndReplicates: three hosts, each with an
// admission check that admits the members' addresses only, elect a leader and
// replicate to every member, and no check refuses a member.
func TestAdmission_ClusterElectsAndReplicates(t *testing.T) {
	c := newAdmissionCluster(t)
	members := make(map[string]bool, len(c.addrs))
	for _, addr := range c.addrs {
		members[addr] = true
	}
	for _, check := range c.checks {
		check.set(func(remote string) bool { return members[remote] })
	}
	c.start(t)
	cmds := c.propose(t, "admitted-", 5)
	for i := range c.hosts {
		c.requireApplied(t, i, cmds)
		if c.checks[i].admitted.Load() == 0 {
			t.Fatalf("host %d received entries without asking its admission check", i+1)
		}
		if got := c.checks[i].refused.Load(); got != 0 {
			t.Fatalf("host %d refused %d connections from members, want 0", i+1, got)
		}
	}
}

// TestAdmission_RefusedMemberCatchesUp: a member the others refuse, and which
// refuses the others, gets nothing while the majority commits, and has every
// entry once the checks admit it.
func TestAdmission_RefusedMemberCatchesUp(t *testing.T) {
	c := newAdmissionCluster(t)
	const out = 2 // index of the refused member
	outAddr := c.addrs[out+1]
	for i, check := range c.checks {
		if i == out {
			check.set(func(string) bool { return false })
		} else {
			check.set(func(remote string) bool { return remote != outAddr })
		}
	}
	c.start(t)
	cmds := c.propose(t, "while-refused-", 10)

	// The member was dialed and refused the dial, and its own dials were
	// refused, so it missed the entries because of the checks.
	if !waitUntil(admissionWait, func() bool {
		return c.checks[out].refused.Load() > 0 &&
			c.checks[0].refused.Load()+c.checks[1].refused.Load() > 0
	}) {
		t.Fatal("no connection to and from the refused member was refused")
	}
	for _, cmd := range cmds {
		if c.sms[out].count(cmd) != 0 {
			t.Fatalf("the refused member applied %q", cmd)
		}
	}

	for _, check := range c.checks {
		check.set(admitAny)
	}
	c.requireApplied(t, out, cmds)
	c.requireApplied(t, out, c.propose(t, "after-admission-", 3))
}
