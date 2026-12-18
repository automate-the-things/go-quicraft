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

package raft

import (
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// TestNewRaft_NoLimitAllocatesNoRateLimiter pins that newRaft treats
// config.NoLimit as "never limit": no in-memory rate limiter is allocated,
// neither on the raft nor on its in-memory log, and a leader accepts an entry
// larger than any finite in-memory limit a shard would be given.
//
// Without the NoLimit guard in newRaft, NoLimit (math.MaxUint64) passes the
// "> 0" test and a limiter is built for it, so the shard pays limiter
// accounting on every append for a limit that can never bind.
func TestNewRaft_NoLimitAllocatesNoRateLimiter(t *testing.T) {
	r := newTestRaftRateLimited(1, config.NoLimit)
	if r.rl != nil {
		t.Fatalf("r.rl = %p, want nil: MaxInMemLogSize = config.NoLimit must allocate no rate limiter", r.rl)
	}
	if r.log.inmem.rl != nil {
		t.Fatalf("r.log.inmem.rl = %p, want nil: MaxInMemLogSize = config.NoLimit must leave the in-memory log unlimited", r.log.inmem.rl)
	}

	electLeader(r)
	r.drainMessages()
	before := r.log.lastIndex()

	const entrySize = 1 << 20 // 1 MiB, above any finite in-memory limit a test or default sets
	if err := r.step(proto.Message{
		Type:    proto.Propose,
		Origin:  proto.OriginLocal,
		Entries: []proto.Entry{{Cmd: make([]byte, entrySize)}},
	}); err != nil {
		t.Fatalf("Propose of a %d-byte entry under NoLimit: %v", entrySize, err)
	}
	if got := r.log.lastIndex(); got != before+1 {
		t.Fatalf("lastIndex = %d after the proposal, want %d: the entry was not appended", got, before+1)
	}
	if r.rateLimited() {
		t.Fatal("rateLimited() = true under NoLimit, want false")
	}
}
