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
	"errors"
	"testing"
	"time"
)

// TestShardReadReady_RoleMismatchRefused checks that a replica started as a
// full replica but listed by the membership as a witness is refused by
// ShardReadReady, as every read on it is, while a voter still answers.
func TestShardReadReady_RoleMismatchRefused(t *testing.T) {
	c, n, _ := startRoleMismatchedReplica(t)
	ns, err := n.host.getNode(observerShard)
	if err != nil {
		t.Fatalf("getNode (replica 4): %v", err)
	}
	if !waitUntil(20*time.Second, func() bool { return n.host.roleMismatch(ns) }) {
		t.Fatal("replica 4 never latched the role mismatch of its admission as a witness")
	}

	leaderID, term, ready, err := n.host.ShardReadReady(observerShard)
	if !errors.Is(err, ErrInvalidOperation) || leaderID != 0 || term != 0 || ready {
		t.Fatalf("ShardReadReady on a role-mismatched replica = (%d, %d, %t, %v), want (0, 0, false, ErrInvalidOperation)",
			leaderID, term, ready, err)
	}

	if _, _, _, err := c.host(1).ShardReadReady(observerShard); err != nil {
		t.Fatalf("ShardReadReady on a voter = %v, want no error", err)
	}
}
