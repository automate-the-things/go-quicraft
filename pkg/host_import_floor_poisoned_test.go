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
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb"
)

// importFloorCompactLogDB is a LogDB whose RemoveEntriesTo succeeds and whose
// Compact returns compactErr. Every other method is left to the embedded nil
// interface: advanceImportLogFloor calls only these two.
type importFloorCompactLogDB struct {
	logdb.LogDB
	compactErr error
}

func (importFloorCompactLogDB) RemoveEntriesTo(uint64, uint64, uint64) error { return nil }

func (l importFloorCompactLogDB) Compact(uint64, uint64) error { return l.compactErr }

// TestAdvanceImportLogFloor_PoisonedCompactSaysRestart checks that a
// compaction that stopped the log store after an import's floor was advanced
// leaves the restore reported as complete, and logs at Error level that the
// log store has stopped and the host must be restarted. Any other compaction
// failure is only a warning.
func TestAdvanceImportLogFloor_PoisonedCompactSaysRestart(t *testing.T) {
	for _, tc := range []struct {
		name    string
		err     error
		restart bool
	}{
		{"store stopped", errors.Join(waldb.ErrDBPoisoned, errors.New("simulated directory flush failure")), true},
		{"other failure", errors.New("simulated garbage collection failure"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			h := &Host{
				logdb:  importFloorCompactLogDB{compactErr: tc.err},
				logger: slog.New(slog.NewTextHandler(&buf, nil)),
			}
			if err := h.advanceImportLogFloor(1, 1, 10); err != nil {
				t.Fatalf("advanceImportLogFloor = %v, want nil: the restore is complete", err)
			}
			out := buf.String()
			restart := strings.Contains(out, "level=ERROR") &&
				strings.Contains(out, "log store has stopped") &&
				strings.Contains(out, "no shard of this host can write until the host is restarted")
			if restart != tc.restart {
				t.Fatalf("restart message logged = %v, want %v; log:\n%s", restart, tc.restart, out)
			}
			if !tc.restart && !strings.Contains(out, "level=WARN") {
				t.Fatalf("a compaction failure that did not stop the store logged no warning; log:\n%s", out)
			}
		})
	}
}
