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

package waldb

import (
	"bytes"
	"errors"
	"slices"
	"testing"
)

// TestRepair_SegmentSyncFailureReportsDeletedSegments: when the sync of the cut
// segment fails, the cut is not durable and the repair has not succeeded, but
// the segments above it are gone for good and the result still names them. It
// also reports the bytes cut, beside the error.
func TestRepair_SegmentSyncFailureReportsDeletedSegments(t *testing.T) {
	c := newRepairCrashCase(t)
	cfs := loadIntoCrashFS(t, c.dir)
	rfs := newRepairCrashFS(cfs)
	syncErr := errors.New("simulated EIO syncing the cut segment")
	rfs.failSync[c.segPath] = syncErr

	res, err := Repair(c.dir, c.target, c.opts(rfs)...)
	if !errors.Is(err, syncErr) {
		t.Fatalf("Repair = %v, want the injected sync failure", err)
	}
	var recErr *RecoveryError
	if !errors.As(err, &recErr) {
		t.Fatalf("Repair = %v (%T), want a *RecoveryError", err, err)
	}
	if recErr.SegmentID != c.target.SegmentID {
		t.Fatalf("the error names segment %d, want %d", recErr.SegmentID, c.target.SegmentID)
	}
	if !slices.Equal(res.SegmentsDeleted, c.orphans) {
		t.Fatalf("failed Repair reported deleted segments %v, want %v", res.SegmentsDeleted, c.orphans)
	}
	wantCut := int64(len(c.original) - len(c.repaired))
	if res.RecordsKept != 0 || res.BytesDiscarded != wantCut {
		t.Fatalf("failed Repair reported %d records kept and %d bytes discarded, want 0 and %d",
			res.RecordsKept, res.BytesDiscarded, wantCut)
	}
	if got := cfs.nodes[c.segPath].live; !bytes.Equal(got, c.repaired) {
		t.Fatalf("before the power cut the named segment is %d bytes, want the cut %d: the sync was not what failed",
			len(got), len(c.repaired))
	}

	rfs.cut()
	if left := c.survivingOrphans(cfs); len(left) > 0 {
		t.Fatalf("segments %v are back after the power cut although the repair reported them deleted", left)
	}
	c.checkNoReadmission(t, cfs)
	if got := cfs.nodes[c.segPath].live; !bytes.Equal(got, c.original) {
		t.Fatalf("after the power cut the named segment is %d bytes, want the original %d: the cut was never synced",
			len(got), len(c.original))
	}
	c.finish(t, cfs)
}
