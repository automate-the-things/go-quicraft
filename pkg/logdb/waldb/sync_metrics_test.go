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
	"errors"
	"runtime"
	"slices"
	"strings"
	"sync"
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
// tripAt-th ObserveFsyncLatency call after arming (arm), or the
// bytesTripAt-th IncWriteBytes call (armBytes), abnormally (a panic or
// runtime.Goexit) and then disarms. It counts every fsync sample.
type trippingMetrics struct {
	exit        abnormalExit
	tripAt      atomic.Int64 // 0: disarmed
	calls       atomic.Int64 // fsync calls since arming
	bytesTripAt atomic.Int64 // 0: disarmed
	bytesCalls  atomic.Int64 // IncWriteBytes calls since arming
	fired       atomic.Bool
	fsyncs      atomic.Int64
}

func (m *trippingMetrics) arm(tripAt int64) {
	m.calls.Store(0)
	m.fired.Store(false)
	m.tripAt.Store(tripAt)
}

func (m *trippingMetrics) armBytes(tripAt int64) {
	m.bytesCalls.Store(0)
	m.fired.Store(false)
	m.bytesTripAt.Store(tripAt)
}

// trip ends the current call abnormally.
func (m *trippingMetrics) trip() {
	m.fired.Store(true)
	if m.exit == exitGoexit {
		runtime.Goexit()
	}
	panic("tripping collector")
}

func (m *trippingMetrics) ObserveWriteLatency(time.Duration)      {}
func (m *trippingMetrics) ObserveCompactionLatency(time.Duration) {}

func (m *trippingMetrics) IncWriteBytes(int64) {
	at := m.bytesTripAt.Load()
	if at == 0 || m.bytesCalls.Add(1) != at {
		return
	}
	m.bytesTripAt.Store(0)
	m.trip()
}

func (m *trippingMetrics) ObserveFsyncLatency(time.Duration) {
	m.fsyncs.Add(1)
	at := m.tripAt.Load()
	if at == 0 || m.calls.Add(1) != at {
		return
	}
	m.tripAt.Store(0)
	m.trip()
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
		t.Fatalf("%s did not return within 30s after a call it made ended abnormally", what)
	}
}

// TestSaveState_FirstFailedSyncStopsStore fails the sync of one shard of a
// batch while the sync of another one is held. The store is stopped meanwhile:
// a write to a third shard is refused. The shards stay locked until the held
// sync has returned, also when the log call of the stop ends abnormally.
func TestSaveState_FirstFailedSyncStopsStore(t *testing.T) {
	for _, exit := range []abnormalExit{0, exitPanic, exitGoexit} {
		name := "log call returns"
		if exit != 0 {
			name = "log call ends by " + exit.String()
		}
		t.Run(name, func(t *testing.T) {
			db := openReplacedDB(t, t.TempDir())
			defer func() { _ = db.Close() }()
			var updates []logdb.Update
			for shardID := uint64(1); shardID <= 3; shardID++ {
				if err := db.SaveEntries(shardID, 1, abnormalEntries(1, 5, 16)); err != nil {
					t.Fatalf("SaveEntries: %v", err)
				}
				if shardID < 3 {
					updates = append(updates, logdb.Update{ShardID: shardID, ReplicaID: 1, Entries: abnormalEntries(6, 6, 16)})
				}
			}
			held, release, stopped := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var syncDone, doneAtEnd atomic.Bool
			hookSegment(db, 1).sync = func() error {
				<-held
				return errAbnormalFault
			}
			var holdOnce sync.Once
			hookSegment(db, 2).sync = func() error {
				holdOnce.Do(func() {
					close(held)
					<-release
					syncDone.Store(true)
				})
				return nil
			}
			trip := &tripOnce{exit: exit}
			var stopOnce sync.Once
			setLogHook(t, func(msg string) {
				if strings.HasPrefix(msg, msgStoreStopped) {
					stopOnce.Do(func() { close(stopped) })
					if exit != 0 {
						trip.trip()
					}
				}
			})

			var saveErr error
			ended := make(chan struct{})
			go func() {
				defer close(ended)
				defer func() {
					_ = recover()
					doneAtEnd.Store(syncDone.Load())
				}()
				saveErr = db.SaveState(updates)
			}()
			var releaseOnce sync.Once
			letGo := func() { releaseOnce.Do(func() { close(release) }) }
			defer func() {
				letGo()
				<-ended
			}()
			runAbnormal(t, "the stop, with a sync held,", func() { <-stopped })
			if err := db.SaveEntries(3, 1, abnormalEntries(6, 6, 16)); !errors.Is(err, ErrDBPoisoned) {
				t.Errorf("SaveEntries on a third shard = %v, want ErrDBPoisoned", err)
			}
			letGo()
			runAbnormal(t, "SaveState", func() { <-ended })
			if !doneAtEnd.Load() {
				t.Error("SaveState ended while a sync was still running")
			}
			if exit == 0 && (!errors.Is(saveErr, ErrDBPoisoned) || !errors.Is(saveErr, errAbnormalFault)) {
				t.Errorf("SaveState = %v, want ErrDBPoisoned and the cause", saveErr)
			}
		})
	}
}

// TestSaveState_FailedSyncStopsStoreBeforeResultReceived fails the sync of one
// shard of a batch, by an error or by an end of its goroutine, while the sync
// of another one and the goroutine of SaveState are held. The store is stopped
// although nobody has received the result: a write to a third shard is refused.
// The stop is logged once, with the cause of the sync that failed first.
func TestSaveState_FailedSyncStopsStoreBeforeResultReceived(t *testing.T) {
	errLaterSync := errors.New("simulated failure of a later sync")
	goexit := &tripOnce{exit: exitGoexit}
	for _, tc := range []struct {
		name  string
		fail  func() error
		cause error
	}{
		{"error", func() error { return errAbnormalFault }, errAbnormalFault},
		{"Goexit", func() error { goexit.trip(); return nil }, errWriteDidNotReturn},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := openReplacedDB(t, t.TempDir())
			defer func() { _ = db.Close() }()
			var updates []logdb.Update
			for shardID := uint64(1); shardID <= 3; shardID++ {
				if err := db.SaveEntries(shardID, 1, abnormalEntries(1, 5, 16)); err != nil {
					t.Fatalf("SaveEntries: %v", err)
				}
				if shardID < 3 {
					updates = append(updates, logdb.Update{ShardID: shardID, ReplicaID: 1, Entries: abnormalEntries(6, 6, 16)})
				}
			}
			release, sent := make(chan struct{}), make(chan struct{})
			var sentOnce sync.Once
			db.syncHook = func(stage syncStage) {
				if stage == syncReceive {
					<-release
					return
				}
				sentOnce.Do(func() { close(sent) })
			}
			hookSegment(db, 1).sync = tc.fail
			hookSegment(db, 2).sync = func() error {
				<-release
				return errLaterSync
			}
			var stops atomic.Int64
			setLogHook(t, func(msg string) {
				if strings.HasPrefix(msg, msgStoreStopped) {
					stops.Add(1)
				}
			})

			var saveErr error
			ended := make(chan struct{})
			go func() {
				defer close(ended)
				saveErr = db.SaveState(updates)
			}()
			letGo := sync.OnceFunc(func() { close(release) })
			defer func() {
				letGo()
				<-ended
			}()
			runAbnormal(t, "the failed sync", func() { <-sent })
			if err := db.SaveEntries(3, 1, abnormalEntries(6, 6, 16)); !errors.Is(err, ErrDBPoisoned) {
				t.Errorf("SaveEntries on a third shard = %v, want ErrDBPoisoned", err)
			}
			if n := stops.Load(); n != 0 {
				t.Errorf("the stop was logged %d times with SaveState held, want 0", n)
			}
			letGo()
			runAbnormal(t, "SaveState", func() { <-ended })
			if n := stops.Load(); n != 1 {
				t.Errorf("the stop was logged %d times, want 1", n)
			}
			if !errors.Is(saveErr, ErrDBPoisoned) || !errors.Is(saveErr, tc.cause) {
				t.Errorf("SaveState = %v, want ErrDBPoisoned and %v", saveErr, tc.cause)
			}
		})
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

			// Directly after the abnormal exit: a successful SaveState would
			// clear batch mode itself and hide a shard left in it.
			before := sink.fsyncs.Load()
			if err := db.SaveSnapshot(1, 1, logdb.Snapshot{Index: 1, Term: 1}); err != nil {
				t.Fatalf("SaveSnapshot: %v", err)
			}
			if sink.fsyncs.Load() == before {
				t.Fatal("a standalone SaveSnapshot issued no fsync: the shard was left in batch mode")
			}
			last++
			if err := db.SaveState([]logdb.Update{{
				ShardID: 1, ReplicaID: 1,
				State:   logdb.State{Term: 1, Commit: last},
				Entries: []logdb.Entry{syncMetricsEntry(last, 64)},
			}}); err != nil {
				t.Fatalf("SaveState after the collector ended abnormally on a rotation: %v", err)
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

// loggedIndexes returns the indexes of the entries db holds for shardID,
// replica 1, and its committed index (0 when it holds no state).
func loggedIndexes(t *testing.T, db *DB, shardID uint64) ([]uint64, uint64) {
	t.Helper()
	first, n, err := db.EntryRange(shardID, 1)
	if err != nil {
		t.Fatalf("EntryRange(shard %d): %v", shardID, err)
	}
	var got []uint64
	if n > 0 {
		entries, err := db.GetEntries(shardID, 1, first, first+n, 0)
		if err != nil {
			t.Fatalf("GetEntries(shard %d): %v", shardID, err)
		}
		for _, e := range entries {
			got = append(got, e.Index)
		}
	}
	st, err := db.GetState(shardID, 1)
	if err != nil && !errors.Is(err, logdb.ErrNoState) {
		t.Fatalf("GetState(shard %d): %v", shardID, err)
	}
	return got, st.Commit
}

// TestSaveState_AbnormalCollectorOnWriteBytes checks that a collector that
// panics or calls runtime.Goexit when it is handed the byte count of a batch
// leaves no part of the batch on disk that the store did not report: after
// another batch and a reopen, the log of both raft shards the batch touched
// (one WAL shard) is what the store reported before the reopen.
func TestSaveState_AbnormalCollectorOnWriteBytes(t *testing.T) {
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

			// Raft shards a and b share one WAL shard, so the batch below
			// writes several records to one segment, b's first. The next
			// batch writes only to a, so it cannot overwrite a record of b
			// the unfinished batch left.
			const a, b = uint64(1), uint64(1 + DefaultShardCount)
			update := func(shardID, index uint64) logdb.Update {
				return logdb.Update{
					ShardID: shardID, ReplicaID: 1,
					State:   logdb.State{Term: 1, Commit: index},
					Entries: []logdb.Entry{syncMetricsEntry(index, 64)},
				}
			}
			if err := db.SaveState([]logdb.Update{update(a, 1)}); err != nil {
				t.Fatalf("SaveState: %v", err)
			}
			sink.armBytes(1)
			runAbnormal(t, "SaveState", func() {
				_ = db.SaveState([]logdb.Update{update(b, 1), update(a, 2)})
			})
			if !sink.fired.Load() {
				t.Fatal("the collector was never handed the batch's byte count")
			}

			next, _ := loggedIndexes(t, db, a)
			if err := db.SaveState([]logdb.Update{update(a, uint64(len(next))+1)}); err != nil {
				t.Fatalf("SaveState after the collector ended abnormally: %v", err)
			}
			wantA, commitA := loggedIndexes(t, db, a)
			wantB, commitB := loggedIndexes(t, db, b)

			closed = true
			if err := db.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			db2, err := Open(dir, opts...)
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			defer func() { _ = db2.Close() }()
			gotA, gotCommitA := loggedIndexes(t, db2, a)
			gotB, gotCommitB := loggedIndexes(t, db2, b)
			if !slices.Equal(gotA, wantA) || gotCommitA != commitA {
				t.Fatalf("shard %d after reopen: entries %v commit %d, the store reported entries %v commit %d",
					a, gotA, gotCommitA, wantA, commitA)
			}
			if !slices.Equal(gotB, wantB) || gotCommitB != commitB {
				t.Fatalf("shard %d after reopen: entries %v commit %d, the store reported entries %v commit %d",
					b, gotB, gotCommitB, wantB, commitB)
			}
		})
	}
}

// TestSaveBootstrap_AbnormalCollector checks that a collector that panics or
// calls runtime.Goexit on the byte count or the fsync sample of a
// SaveBootstrap leaves the store reporting the record the write made durable,
// before and after a reopen.
func TestSaveBootstrap_AbnormalCollector(t *testing.T) {
	want := logdb.Bootstrap{Addresses: map[uint64]string{1: "a:1"}, Type: 3}
	for _, exit := range []abnormalExit{exitPanic, exitGoexit} {
		for _, onBytes := range []bool{false, true} {
			name := exit.String() + "/fsync"
			if onBytes {
				name = exit.String() + "/bytes"
			}
			t.Run(name, func(t *testing.T) {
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
				if onBytes {
					sink.armBytes(1)
				} else {
					sink.arm(1)
				}
				runAbnormal(t, "SaveBootstrap", func() { _ = db.SaveBootstrap(1, 1, want) })
				if !sink.fired.Load() {
					t.Fatal("the collector was never called for the bootstrap write")
				}
				check := func(db *DB, when string) {
					t.Helper()
					got, ok, err := db.GetBootstrap(1, 1)
					if err != nil || !ok || got.Type != want.Type || got.Addresses[1] != want.Addresses[1] {
						t.Fatalf("GetBootstrap %s = %+v, %v, %v; want %+v", when, got, ok, err, want)
					}
				}
				check(db, "after the collector ended abnormally")

				closed = true
				if err := db.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
				db2, err := Open(dir, opts...)
				if err != nil {
					t.Fatalf("reopen: %v", err)
				}
				defer func() { _ = db2.Close() }()
				check(db2, "after a reopen")
			})
		}
	}
}

// TestClose_AbnormalCollector checks that a collector that panics or calls
// runtime.Goexit on the first close sample of DB.Close leaves no segment open
// and the directory lock released: a second Open of the directory succeeds.
func TestClose_AbnormalCollector(t *testing.T) {
	for _, exit := range []abnormalExit{exitPanic, exitGoexit} {
		t.Run(exit.String(), func(t *testing.T) {
			sink := &trippingMetrics{exit: exit}
			dir := t.TempDir()
			opts := []Option{WithBlockSize(1024), WithMaxFileSize(64 * 1024)}
			db, err := Open(dir, append(opts, WithMetrics(sink))...)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			var updates []logdb.Update
			for shardID := uint64(1); shardID <= 4; shardID++ {
				updates = append(updates, logdb.Update{
					ShardID: shardID, ReplicaID: 1,
					State:   logdb.State{Term: 1, Commit: 1},
					Entries: []logdb.Entry{syncMetricsEntry(1, 64)},
				})
			}
			if err := db.SaveState(updates); err != nil {
				t.Fatalf("SaveState: %v", err)
			}
			sink.arm(1)
			runAbnormal(t, "Close", func() { _ = db.Close() })
			if !sink.fired.Load() {
				t.Fatal("the collector was never called for a close sample")
			}
			for i, shard := range db.shards {
				shard.mu.Lock()
				open := shard.activeSegment != nil
				shard.mu.Unlock()
				if open {
					t.Errorf("WAL shard %d still holds an open segment", i)
				}
			}
			db2, err := Open(dir, opts...)
			if err != nil {
				t.Fatalf("Open after the collector ended Close abnormally: %v", err)
			}
			defer func() { _ = db2.Close() }()
			for shardID := uint64(1); shardID <= 4; shardID++ {
				checkEntries(t, db2, shardID, 1)
			}
		})
	}
}

// TestOpen_AbnormalCollectorOnMergedState opens a log whose last state
// record went back, so the open writes and syncs the merged state
// (persistMergedStates), with a collector that panics or calls
// runtime.Goexit on the open's first fsync sample. The open must not end
// holding the directory lock or the shards: a second open in the same
// process succeeds and replays the merged state.
func TestOpen_AbnormalCollectorOnMergedState(t *testing.T) {
	for _, exit := range []abnormalExit{exitPanic, exitGoexit} {
		t.Run(exit.String(), func(t *testing.T) {
			dir := t.TempDir()
			opts := []Option{WithBlockSize(1024), WithMaxFileSize(64 * 1024)}
			db, err := Open(dir, opts...)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			writeRawStateRecord(t, db, 1, 1, logdb.State{Term: 5, Vote: 2, Commit: 4})
			writeRawStateRecord(t, db, 1, 1, logdb.State{Term: 3, Vote: 1, Commit: 6})
			if err := db.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			sink := &trippingMetrics{exit: exit}
			sink.arm(1)
			runAbnormal(t, "Open", func() {
				if got, err := Open(dir, append(opts, WithMetrics(sink))...); err == nil {
					_ = got.Close()
				}
			})
			if !sink.fired.Load() {
				t.Fatal("the collector was never called during the open")
			}
			db2, err := Open(dir, opts...)
			if err != nil {
				t.Fatalf("Open after the collector ended an open abnormally: %v", err)
			}
			defer func() { _ = db2.Close() }()
			want := logdb.State{Term: 5, Vote: 2, Commit: 6}
			if got, err := db2.GetState(1, 1); err != nil || got != want {
				t.Fatalf("GetState = %+v, %v; want %+v", got, err, want)
			}
		})
	}
}
