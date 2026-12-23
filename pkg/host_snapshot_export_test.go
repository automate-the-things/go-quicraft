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
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb"
)

// TestExportSnapshot_NoRecordedSnapshotIsSnapshotNotFound: a shard with no
// snapshot recorded exports ErrSnapshotNotFound, as ExportSnapshot documents,
// with either log store. The store's own logdb.ErrNoSnapshot is not what a
// caller of the public API is told to match.
func TestExportSnapshot_NoRecordedSnapshotIsSnapshotNotFound(t *testing.T) {
	stores := map[string]func(t *testing.T) logdb.LogDB{
		"memdb": func(t *testing.T) logdb.LogDB { return memdb.New() },
		"waldb": func(t *testing.T) logdb.LogDB {
			db, err := waldb.Open(t.TempDir())
			if err != nil {
				t.Fatalf("waldb.Open: %v", err)
			}
			return db
		},
	}
	for name, open := range stores {
		t.Run(name, func(t *testing.T) {
			cfg := testHostConfig(t)
			h, err := NewHost(cfg, WithLogDB(open(t)), WithoutTransport(), WithoutEncryption())
			if err != nil {
				t.Fatalf("NewHost: %v", err)
			}
			defer h.Close()
			members := map[uint64]string{1: "127.0.0.1:5000"}
			if err := h.StartShard(members, false, testCreateFunc, testShardConfig(1, 1)); err != nil {
				t.Fatalf("StartShard: %v", err)
			}
			var buf bytes.Buffer
			err = h.ExportSnapshot(context.Background(), 1, &buf)
			if !errors.Is(err, ErrSnapshotNotFound) {
				t.Fatalf("ExportSnapshot error = %v, want ErrSnapshotNotFound", err)
			}
			if buf.Len() != 0 {
				t.Fatalf("ExportSnapshot wrote %d bytes for a missing snapshot", buf.Len())
			}
		})
	}
}
