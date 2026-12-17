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
	"encoding/json"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
)

// silentLogDB hides the store's LogMemoryReporter: embedding the interface
// exposes only logdb.LogDB's methods.
type silentLogDB struct{ logdb.LogDB }

// TestShardInfo_LogMemoryReportsStoreBytes pins that ShardInfo.LogMemory is
// the log store's count for the replica, 0 for a store that does not report,
// and is serialized as log_memory.
func TestShardInfo_LogMemoryReportsStoreBytes(t *testing.T) {
	db := memdb.New()
	t.Cleanup(func() { _ = db.Close() })
	entries := []logdb.Entry{
		{Index: 1, Term: 1, Cmd: make([]byte, 100)},
		{Index: 2, Term: 1, Cmd: make([]byte, 30)},
	}
	if err := db.SaveState([]logdb.Update{{ShardID: 4, ReplicaID: 2, Entries: entries}}); err != nil {
		t.Fatalf("SaveState: %v", err)
	}
	want := logdb.EntryMemSize(&entries[0]) + logdb.EntryMemSize(&entries[1])

	h := &Host{logdb: db}
	if got := h.logMemory(4, 2); got != want {
		t.Fatalf("logMemory = %d, want %d", got, want)
	}
	if got := h.logMemory(4, 3); got != 0 {
		t.Fatalf("logMemory of an unknown replica = %d, want 0", got)
	}
	if got := (&Host{logdb: silentLogDB{db}}).logMemory(4, 2); got != 0 {
		t.Fatalf("logMemory with a non-reporting store = %d, want 0", got)
	}

	data, err := json.Marshal(ShardInfo{ShardID: 4, LogMemory: want})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if !strings.Contains(string(data), `"log_memory":`) {
		t.Fatalf("ShardInfo JSON has no log_memory key: %s", data)
	}
}
