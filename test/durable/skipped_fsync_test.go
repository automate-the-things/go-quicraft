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

//go:build integration

package durable_test

import (
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb"
)

// gateTimeout bounds every wait in TestHoldDB_SkippedFsyncIsNotSaved, so a
// gate that blocks when it must not, or never blocks when it must, fails the
// test instead of hanging it.
const gateTimeout = 10 * time.Second

// openHoldDB opens one WAL in a fresh directory through its own holdFS,
// wrapped in a holdDB, with the held payload armed. The gate is released and
// the store closed when the test ends.
func openHoldDB(t *testing.T, payload []byte, opts ...waldb.Option) (*holdDB, *holdFS) {
	t.Helper()
	hfs := newHoldFS()
	db, err := waldb.Open(t.TempDir(), append([]waldb.Option{waldb.WithFS(hfs)}, opts...)...)
	if err != nil {
		t.Fatalf("waldb.Open: %v", err)
	}
	t.Cleanup(func() {
		hfs.unhold()
		if err := db.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	hfs.hold(payload)
	return &holdDB{DB: db, fs: hfs}, hfs
}

// heldUpdate is one SaveState batch for the held proposal's entry.
func heldUpdate(payload []byte) []logdb.Update {
	return []logdb.Update{{
		ShardID:   shardID,
		ReplicaID: 1,
		State:     logdb.State{Term: 1},
		Entries:   []logdb.Entry{{Index: 1, Term: 1, Cmd: payload}},
	}}
}

// TestHoldDB_SkippedFsyncIsNotSaved pins the gate the quorum fsync test relies
// on: a replica that skips its fsync is never recorded as having saved the
// held entry, and one that fsyncs is recorded only after the gated fsync was
// released and completed.
func TestHoldDB_SkippedFsyncIsNotSaved(t *testing.T) {
	payload := []byte("held-entry-payload")

	t.Run("skipped", func(t *testing.T) {
		d, hfs := openHoldDB(t, payload, waldb.WithNoSync(true))
		done := make(chan error, 1)
		go func() { done <- d.SaveState(heldUpdate(payload)) }()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("SaveState: %v", err)
			}
		case <-time.After(gateTimeout):
			t.Fatal("SaveState blocked although the store skips its fsyncs")
		}
		if got := hfs.index.Load(); got != 1 {
			t.Fatalf("held index = %d, want 1", got)
		}
		if got := hfs.fsynced.Load(); got != 0 {
			t.Fatalf("fsynced = %d, want 0: no fsync ran", got)
		}
		if hfs.saved.Load() {
			t.Fatal("saved is true for a SaveState that skipped its fsync")
		}
	})

	t.Run("synced", func(t *testing.T) {
		d, hfs := openHoldDB(t, payload)
		done := make(chan error, 1)
		go func() { done <- d.SaveState(heldUpdate(payload)) }()

		deadline := time.Now().Add(gateTimeout)
		for hfs.waiting.Load() != 1 {
			if time.Now().After(deadline) {
				t.Fatal("no fsync of the held SaveState blocked at the gate")
			}
			time.Sleep(time.Millisecond)
		}
		if hfs.saved.Load() {
			t.Fatal("saved is true while the gated fsync is still blocked")
		}
		select {
		case err := <-done:
			t.Fatalf("SaveState returned (%v) while its fsync was held", err)
		default:
		}

		hfs.unhold()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("SaveState: %v", err)
			}
		case <-time.After(gateTimeout):
			t.Fatal("SaveState did not return after the gate was released")
		}
		if got := hfs.fsynced.Load(); got <= 0 {
			t.Fatalf("fsynced = %d, want > 0", got)
		}
		if !hfs.saved.Load() {
			t.Fatal("saved is false after the gated fsync completed")
		}
	})
}
