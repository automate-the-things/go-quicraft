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
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

var errInjectedSnapshotRecord = errors.New("injected: snapshot record refused")

// recordRefusingLogDB refuses to record a snapshot, the step a save takes
// after its ExportPath export is published.
type recordRefusingLogDB struct {
	*snapshotTestLogDB
}

func (l *recordRefusingLogDB) SaveSnapshot(uint64, uint64, logdb.Snapshot) error {
	return errInjectedSnapshotRecord
}

// TestSaveSnapshot_ExportCleanupFollowsPublicationNotTheRequest pins what
// docs/threat-model.md T3 states: an ExportPath export removes the previous
// export's backup and sweeps the directory's leftovers once its new pair is
// published, so a request that then fails to record its snapshot returns an
// error with the new pair in place and the previous export already gone.
func TestSaveSnapshot_ExportCleanupFollowsPublicationNotTheRequest(t *testing.T) {
	snapDir := t.TempDir()
	cfg := config.Config{ShardID: 10, ReplicaID: 1, CompactionOverhead: 50}
	cfg.SetDefaults()

	snapshotter := &snapshotTestSnapshotter{}
	snapshotter.lastApplied.Store(100)
	snapshotter.state.Store(77)
	node := NewNode(nil, nil, nil, cfg, snapshotter, snapDir, nil)

	ldb := &recordRefusingLogDB{snapshotTestLogDB: newSnapshotTestLogDB()}
	pool := newSnapshotPool(1, ldb, nil, nil, nil, make(chan struct{}), nil)

	exportDir := filepath.Join(t.TempDir(), "exported")
	if err := os.MkdirAll(exportDir, 0o700); err != nil {
		t.Fatal(err)
	}
	previous := []byte("previous export data")
	if err := os.WriteFile(filepath.Join(exportDir, snapshotDataFile), previous, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(exportDir, snapshotMetadataFile), []byte("previous meta"), 0o600); err != nil {
		t.Fatal(err)
	}
	leftover := filepath.Join(exportDir, ".snapshot-export-crashed.tmp")
	if err := os.WriteFile(leftover, []byte("crashed"), 0o600); err != nil {
		t.Fatal(err)
	}

	_, err := pool.saveSnapshot(snapshotRequest{
		shardID:    10,
		replicaID:  1,
		node:       node,
		save:       true,
		exportPath: exportDir,
		exported:   true,
	})
	if !errors.Is(err, errInjectedSnapshotRecord) {
		t.Fatalf("saveSnapshot = %v, want the injected record error", err)
	}

	data, readErr := os.ReadFile(filepath.Join(exportDir, snapshotDataFile))
	if readErr != nil {
		t.Fatalf("new export missing after the failed request: %v", readErr)
	}
	if bytes.Equal(data, previous) {
		t.Fatal("export directory still holds the previous pair; want the new pair published")
	}
	entries, listErr := os.ReadDir(exportDir)
	if listErr != nil {
		t.Fatal(listErr)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".snapshot-export-") {
			t.Fatalf("export directory keeps %q after publication; want the backup and leftovers removed", e.Name())
		}
	}
}
