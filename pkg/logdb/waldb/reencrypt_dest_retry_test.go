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
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// destRetryEntries returns every live entry of one node of db.
func destRetryEntries(t *testing.T, db *DB, shardID, replicaID uint64) []logdb.Entry {
	t.Helper()
	first, length, err := db.EntryRange(shardID, replicaID)
	if err != nil {
		t.Fatalf("EntryRange(%d, %d): %v", shardID, replicaID, err)
	}
	got, _, err := db.IterateEntries(nil, 0, shardID, replicaID, first, first+length, 1<<30)
	if err != nil {
		t.Fatalf("IterateEntries(%d, %d): %v", shardID, replicaID, err)
	}
	return got
}

// requireDestRetryEntries fails the test unless got and want hold the same
// indexes, terms and commands.
func requireDestRetryEntries(t *testing.T, got, want []logdb.Entry) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("the destination holds %d entries, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].Index != want[i].Index || got[i].Term != want[i].Term || !bytes.Equal(got[i].Cmd, want[i].Cmd) {
			t.Fatalf("destination entry %d = (index %d, term %d, cmd %q), want (index %d, term %d, cmd %q)",
				i, got[i].Index, got[i].Term, got[i].Cmd, want[i].Index, want[i].Term, want[i].Cmd)
		}
	}
}

// TestReencrypt_AcceptsADestinationHoldingOnlyTheLockFile: a directory whose
// only content is the lock file holds no log, so it is as good as an empty one.
func TestReencrypt_AcceptsADestinationHoldingOnlyTheLockFile(t *testing.T) {
	const shardID, replicaID, n = 1, 1, 6
	srcDir, dstDir := t.TempDir(), t.TempDir()
	writePlainWAL(t, srcDir, shardID, replicaID, n)
	if err := os.WriteFile(filepath.Join(dstDir, walLockFilename), nil, 0o600); err != nil {
		t.Fatalf("writing the lock file: %v", err)
	}

	count, err := Reencrypt(srcDir, nil, dstDir, nil, nil)
	if err != nil {
		t.Fatalf("Reencrypt into a directory holding only the lock file = %v, want nil", err)
	}
	if count != 1 {
		t.Fatalf("Reencrypt migrated %d nodes, want 1", count)
	}

	entriesAt := func(dir string) []logdb.Entry {
		db, err := Open(dir)
		if err != nil {
			t.Fatalf("Open %s: %v", dir, err)
		}
		defer func() {
			if err := db.Close(); err != nil {
				t.Errorf("Close %s: %v", dir, err)
			}
		}()
		return destRetryEntries(t, db, shardID, replicaID)
	}
	want := entriesAt(srcDir)
	if len(want) != n {
		t.Fatalf("the source holds %d entries, want %d", len(want), n)
	}
	requireDestRetryEntries(t, entriesAt(dstDir), want)
}

// TestReencrypt_RefusesARetryIntoAFailedRunsDestination: a run that failed part
// way leaves a partly filled destination. Repeating it into the same directory
// is refused and changes nothing there; a fresh directory gets the whole log.
func TestReencrypt_RefusesARetryIntoAFailedRunsDestination(t *testing.T) {
	const shardID, replicaID = 1, 1
	srcDir, dstDir := t.TempDir(), t.TempDir()
	noneBarrier := newNoneBarrier(t)
	keyedBarrier := newTestBarrier(t)

	src := openWALAt(t, srcDir, noneBarrier)
	wantEntries, wantState := writeSampleState(t, src, shardID, replicaID, 5) // includes a snapshot record
	if err := src.Close(); err != nil {
		t.Fatalf("close src: %v", err)
	}

	hookErr := errors.New("simulated failure re-encrypting the snapshot file")
	count, err := Reencrypt(srcDir, noneBarrier, dstDir, keyedBarrier,
		func(uint64, uint64, logdb.Snapshot) (uint64, error) { return 0, hookErr })
	var re *ReencryptError
	if !errors.As(err, &re) || re.Op != "snapshot-reencrypt" {
		t.Fatalf("Reencrypt with a failing hook = %v, want a *ReencryptError with Op snapshot-reencrypt", err)
	}
	if !errors.Is(err, hookErr) {
		t.Fatalf("Reencrypt with a failing hook = %v, want it to wrap the hook's error", err)
	}
	if count != 0 {
		t.Fatalf("the failed run reported %d migrated nodes, want 0", count)
	}

	left, err := os.ReadDir(dstDir)
	if err != nil {
		t.Fatalf("ReadDir %s: %v", dstDir, err)
	}
	partlyFilled := false
	for _, de := range left {
		if de.Name() != walLockFilename {
			partlyFilled = true
		}
	}
	if !partlyFilled {
		t.Fatal("the failed run left nothing but the lock file, so a repeat has nothing to refuse")
	}
	before := treeImage(t, dstDir)

	calls := 0
	workingHook := func(uint64, uint64, logdb.Snapshot) (uint64, error) {
		calls++
		return 1, nil
	}
	count, err = Reencrypt(srcDir, noneBarrier, dstDir, keyedBarrier, workingHook)
	requireDestNotEmpty(t, err)
	if count != 0 {
		t.Fatalf("the refused run reported %d migrated nodes, want 0", count)
	}
	if calls != 0 {
		t.Fatalf("the refused run called the snapshot hook %d times, want 0", calls)
	}
	requireSameTree(t, dstDir, before)

	freshDir := t.TempDir()
	count, err = Reencrypt(srcDir, noneBarrier, freshDir, keyedBarrier, workingHook)
	if err != nil {
		t.Fatalf("Reencrypt into a fresh directory after a failed run: %v", err)
	}
	if count != 1 || calls != 1 {
		t.Fatalf("the fresh run migrated %d nodes with %d hook calls, want 1 and 1", count, calls)
	}
	dst := openWALAt(t, freshDir, keyedBarrier)
	defer func() {
		if err := dst.Close(); err != nil {
			t.Errorf("close fresh destination: %v", err)
		}
	}()
	requireDestRetryEntries(t, destRetryEntries(t, dst, shardID, replicaID), wantEntries)
	gotState, _, err := dst.ReadState(shardID, replicaID)
	if err != nil {
		t.Fatalf("ReadState: %v", err)
	}
	if gotState != wantState {
		t.Fatalf("migrated hard state = %+v, want %+v", gotState, wantState)
	}
}
