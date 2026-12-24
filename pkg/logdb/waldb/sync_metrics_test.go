// Copyright 2025 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package waldb

import (
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// abnormalExit is how a trippingMetrics collector ends a call it trips on.
type abnormalExit int

const (
	exitPanic abnormalExit = iota + 1
	exitGoexit
)

func (e abnormalExit) String() string {
	if e == exitGoexit {
		return "Goexit"
	}
	return "panic"
}

// trippingMetrics is a LogDBMetrics collector that, once armed, ends the
// tripAt-th ObserveFsyncLatency call after arming abnormally (a panic or
// runtime.Goexit) and then disarms. It counts every fsync sample.
type trippingMetrics struct {
	exit   abnormalExit
	tripAt atomic.Int64 // 0: disarmed
	calls  atomic.Int64 // fsync calls since arming
	fired  atomic.Bool
	fsyncs atomic.Int64
}

func (m *trippingMetrics) arm(tripAt int64) {
	m.calls.Store(0)
	m.fired.Store(false)
	m.tripAt.Store(tripAt)
}

func (m *trippingMetrics) ObserveWriteLatency(time.Duration)      {}
func (m *trippingMetrics) ObserveCompactionLatency(time.Duration) {}
func (m *trippingMetrics) IncWriteBytes(int64)                    {}

func (m *trippingMetrics) ObserveFsyncLatency(time.Duration) {
	m.fsyncs.Add(1)
	at := m.tripAt.Load()
	if at == 0 || m.calls.Add(1) != at {
		return
	}
	m.tripAt.Store(0)
	m.fired.Store(true)
	if m.exit == exitGoexit {
		runtime.Goexit()
	}
	panic("tripping collector")
}

// runAbnormal runs fn in its own goroutine, recovering a panic, and waits for
// the goroutine to end (fn returning, panicking or calling Goexit).
func runAbnormal(t *testing.T, what string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { _ = recover() }()
		fn()
	}()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatalf("%s did not return within 30s after the collector ended abnormally", what)
	}
}

// syncMetricsEntry returns entry index of term 1 with a cmdLen-byte command.
func syncMetricsEntry(index uint64, cmdLen int) logdb.Entry {
	cmd := make([]byte, cmdLen)
	for i := range cmd {
		cmd[i] = byte(index)
	}
	return logdb.Entry{Index: index, Term: 1, Cmd: cmd}
}

// checkEntries fails the test unless shard/replica holds entries 1..last.
func checkEntries(t *testing.T, db *DB, shardID uint64, last uint64) {
	t.Helper()
	got, err := db.GetEntries(shardID, 1, 1, last+1, 0)
	if err != nil {
		t.Fatalf("GetEntries(shard %d, 1..%d): %v", shardID, last, err)
	}
	if uint64(len(got)) != last {
		t.Fatalf("GetEntries(shard %d) returned %d entries, want %d", shardID, len(got), last)
	}
	for i, e := range got {
		if e.Index != uint64(i)+1 {
			t.Fatalf("shard %d entry %d has index %d", shardID, i, e.Index)
		}
	}
}

// TestSaveState_AbnormalCollectorOnParallelSync checks that a collector that
// panics or calls runtime.Goexit on the fsync sample of a SaveState that
// spans two WAL shards neither blocks the batch nor leaves it unapplied:
// both updates are readable, and the next SaveState on both shards succeeds.
func TestSaveState_AbnormalCollectorOnParallelSync(t *testing.T) {
	for _, exit := range []abnormalExit{exitPanic, exitGoexit} {
		t.Run(exit.String(), func(t *testing.T) {
			sink := &trippingMetrics{exit: exit}
			dir := t.TempDir()
			db, err := Open(dir, WithBlockSize(1024), WithMaxFileSize(64*1024), WithMetrics(sink))
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			t.Cleanup(func() { _ = db.Close() })

			// Shards 1 and 2 land on WAL shards 1 and 2.
			batch := func(index uint64) []logdb.Update {
				return []logdb.Update{
					{ShardID: 1, ReplicaID: 1, State: logdb.State{Term: 1, Commit: index}, Entries: []logdb.Entry{syncMetricsEntry(index, 64)}},
					{ShardID: 2, ReplicaID: 1, State: logdb.State{Term: 1, Commit: index}, Entries: []logdb.Entry{syncMetricsEntry(index, 64)}},
				}
			}
			sink.arm(1)
			runAbnormal(t, "SaveState", func() { _ = db.SaveState(batch(1)) })
			if !sink.fired.Load() {
				t.Fatal("the collector was never called for the batch's fsync")
			}
			checkEntries(t, db, 1, 1)
			checkEntries(t, db, 2, 1)
			if err := db.SaveState(batch(2)); err != nil {
				t.Fatalf("SaveState after the collector ended abnormally: %v", err)
			}
			checkEntries(t, db, 1, 2)
			checkEntries(t, db, 2, 2)
		})
	}
}

// TestRotation_AbnormalCollectorOnCloseSample checks that a collector that
// panics or calls runtime.Goexit on the close sample of a segment rotation
// leaves the WAL shard usable: a later SaveState on it succeeds, a standalone
// SaveSnapshot fsyncs, and the store reopens with every entry.
func TestRotation_AbnormalCollectorOnCloseSample(t *testing.T) {
	for _, exit := range []abnormalExit{exitPanic, exitGoexit} {
		t.Run(exit.String(), func(t *testing.T) {
			sink := &trippingMetrics{exit: exit}
			dir := t.TempDir()
			opts := []Option{WithBlockSize(1024), WithMaxFileSize(64 * 1024)}
			db, err := Open(dir, append(opts, WithMetrics(sink))...)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			closed := false
			t.Cleanup(func() {
				if !closed {
					_ = db.Close()
				}
			})

			// A SaveState that does not rotate takes one fsync sample (its
			// sync); one that rotates takes the rotation's sync, then its
			// close, then the batch's sync. Tripping on the second sample
			// after arming therefore trips on a rotation's close sample.
			var last uint64
			for last < 200 && !sink.fired.Load() {
				last++
				index := last
				sink.arm(2)
				runAbnormal(t, "SaveState", func() {
					_ = db.SaveState([]logdb.Update{{
						ShardID: 1, ReplicaID: 1,
						State:   logdb.State{Term: 1, Commit: index},
						Entries: []logdb.Entry{syncMetricsEntry(index, 4096)},
					}})
				})
			}
			fired := sink.fired.Load()
			sink.arm(0)
			if !fired {
				t.Fatalf("no rotation within %d writes", last)
			}

			last++
			if err := db.SaveState([]logdb.Update{{
				ShardID: 1, ReplicaID: 1,
				State:   logdb.State{Term: 1, Commit: last},
				Entries: []logdb.Entry{syncMetricsEntry(last, 64)},
			}}); err != nil {
				t.Fatalf("SaveState after the collector ended abnormally on a rotation: %v", err)
			}
			before := sink.fsyncs.Load()
			if err := db.SaveSnapshot(1, 1, logdb.Snapshot{Index: 1, Term: 1}); err != nil {
				t.Fatalf("SaveSnapshot: %v", err)
			}
			if sink.fsyncs.Load() == before {
				t.Fatal("a standalone SaveSnapshot issued no fsync: the shard was left in batch mode")
			}
			checkEntries(t, db, 1, last)

			closed = true
			if err := db.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			db2, err := Open(dir, opts...)
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			defer func() { _ = db2.Close() }()
			checkEntries(t, db2, 1, last)
		})
	}
}
