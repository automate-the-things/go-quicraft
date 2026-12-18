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

package engine

import (
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// TestNewEngine_NoLimitAllocatesNoGlobalRateLimiter pins that NewEngine treats
// config.NoLimit as "never limit": no global (cross-shard) in-memory rate
// limiter is allocated, and a shard wired to the engine's limiter, as the host
// wires it, accepts an entry larger than any finite in-memory limit.
//
// Without the NoLimit guard in NewEngine, NoLimit (math.MaxUint64) passes the
// "> 0" test and a host-wide limiter is built for a limit that can never bind,
// so every append on every shard pays its accounting.
func TestNewEngine_NoLimitAllocatesNoGlobalRateLimiter(t *testing.T) {
	cfg := newTestHostConfig()
	cfg.MaxTotalInMemLogSize = config.NoLimit
	e := NewEngine(cfg, newTestLogDB(), newTestSender(), nil, nil, nil)
	global := e.GlobalRateLimiter()
	if global != nil {
		t.Fatalf("GlobalRateLimiter() = %p, want nil: MaxTotalInMemLogSize = config.NoLimit must allocate no global rate limiter", global)
	}

	const shardID = 12
	nodeCfg := config.Config{ShardID: shardID, ReplicaID: 1}
	nodeCfg.SetDefaults()

	lr := logdb.NewLogReader(shardID, 1, newTestLogDB())
	if err := lr.ApplySnapshot(proto.Snapshot{
		Membership: proto.Membership{Addresses: map[uint64]string{
			1: "localhost:0", 2: "localhost:0", 3: "localhost:0",
		}},
	}); err != nil {
		t.Fatalf("ApplySnapshot: %v", err)
	}
	peer, err := raft.NewPeer(nodeCfg, lr, global)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	node := NewNode(peer, newTestApplier(newTestSM()), lr, nodeCfg, nil, "", nil)
	e.LoadNode(node)
	t.Cleanup(func() { e.UnloadNode(shardID) })

	driveToLeader(t, peer, 1, 2)
	const entrySize = 1 << 20 // 1 MiB, above any finite in-memory limit a test or default sets
	idx, err := peer.Propose([]proto.Entry{{Term: peer.Term(), Key: 1, Cmd: make([]byte, entrySize)}})
	if err != nil {
		t.Fatalf("Propose of a %d-byte entry under NoLimit: %v", entrySize, err)
	}
	if idx == 0 {
		t.Fatal("Propose returned index 0: the entry was not appended")
	}
	if peer.RateLimited() {
		t.Fatal("peer.RateLimited() = true under NoLimit, want false")
	}
}
