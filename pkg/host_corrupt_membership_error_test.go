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

	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// TestStartShard_CorruptMembershipEntryReturnsCorruptConfigEntry: a shard
// whose log holds a committed first configuration entry that does not decode,
// and no snapshot, does not start. StartShard returns a *HostInitError for the
// membership reconstruction step, and errors.Is finds ErrCorruptConfigEntry
// through it, so a caller can tell damaged replicated state from any other
// start failure.
func TestStartShard_CorruptMembershipEntryReturnsCorruptConfigEntry(t *testing.T) {
	valid := bootstrapLogEntry(t, 1, map[uint64]string{1: "127.0.0.1:5000"})
	cases := map[string][]byte{
		"foreign payload": []byte("this is not a marshaled membership"),
		"torn tail":       valid.Cmd[:len(valid.Cmd)-3],
		"empty cmd":       nil,
	}
	for name, cmd := range cases {
		t.Run(name, func(t *testing.T) {
			db := memdb.New()
			h, err := NewHost(testHostConfig(t), WithLogDB(db), WithoutTransport(), WithoutEncryption())
			if err != nil {
				t.Fatalf("NewHost failed: %v", err)
			}
			defer h.Close()

			entries := []logdb.Entry{
				{Index: raft.BootstrapMembershipIndex, Term: 1, Type: proto.EntryInitialMembership, Cmd: cmd},
				{Index: raft.BootstrapMembershipIndex + 1, Term: 1},
			}
			if err := db.SaveState([]logdb.Update{{
				ShardID:   1,
				ReplicaID: 1,
				State:     logdb.State{Term: 1, Vote: 1, Commit: raft.BootstrapMembershipIndex + 1},
				Entries:   entries,
			}}); err != nil {
				t.Fatalf("SaveState failed: %v", err)
			}

			err = h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false,
				testCreateFunc, testShardConfig(1, 1))
			if err == nil {
				t.Fatal("StartShard over an undecodable first configuration entry succeeded")
			}
			var initErr *HostInitError
			if !errors.As(err, &initErr) {
				t.Fatalf("StartShard = %v (%T), want a *HostInitError", err, err)
			}
			if initErr.Field != "membership_reconstruct" {
				t.Fatalf("HostInitError.Field = %q, want %q", initErr.Field, "membership_reconstruct")
			}
			if !errors.Is(err, ErrCorruptConfigEntry) {
				t.Fatalf("StartShard = %v: errors.Is(err, ErrCorruptConfigEntry) = false", err)
			}
		})
	}
}
