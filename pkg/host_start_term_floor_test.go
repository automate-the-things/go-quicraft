package quicraft

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"
)

const (
	startTermFloorShard     uint64 = 61
	startTermFloorSnapIndex uint64 = 40
	startTermFloorSnapTerm  uint64 = 9
)

// startTermFloorSeed opens a WAL-backed host and records a snapshot at
// startTermFloorSnapIndex/startTermFloorSnapTerm, then runs seed on the store.
func startTermFloorSeed(t *testing.T, seed func(db logdb.LogDB)) (*Host, *importCrashLogDB, func(), func() (*Host, *importCrashLogDB)) {
	t.Helper()
	cfg := testHostConfig(t)
	h, db, closeHost := openImportTermWALHost(t, cfg)
	if err := db.SaveSnapshot(startTermFloorShard, 1, logdb.Snapshot{
		Index: startTermFloorSnapIndex,
		Term:  startTermFloorSnapTerm,
	}); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	if seed != nil {
		seed(db)
	}
	reopen := func() (*Host, *importCrashLogDB) {
		closeHost()
		h2, db2, _ := openImportTermWALHost(t, cfg)
		return h2, db2
	}
	return h, db, closeHost, reopen
}

// TestStartTermFloor_RaisesAStoredTermBelowTheSnapshot covers a store whose
// recorded snapshot is at term 9 and whose hard state is missing or at a
// lower term: the start stores the snapshot's term with no vote.
func TestStartTermFloor_RaisesAStoredTermBelowTheSnapshot(t *testing.T) {
	cases := []struct {
		name       string
		seed       func(t *testing.T, db logdb.LogDB)
		wantCommit uint64
		wantWindow uint64
	}{
		{name: "no hard state"},
		{
			name: "hard state at term 2 with one later entry",
			seed: func(t *testing.T, db logdb.LogDB) {
				if err := db.SaveState([]logdb.Update{{
					ShardID:   startTermFloorShard,
					ReplicaID: 1,
					State:     logdb.State{Term: 2, Vote: 1, Commit: startTermFloorSnapIndex + 1, VoteWindow: 7},
					Entries:   []logdb.Entry{{Index: startTermFloorSnapIndex + 1, Term: 2}},
				}}); err != nil {
					t.Fatalf("SaveState: %v", err)
				}
			},
			wantCommit: startTermFloorSnapIndex + 1,
			wantWindow: 7,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, _, _, reopen := startTermFloorSeed(t, func(db logdb.LogDB) {
				if tc.seed != nil {
					tc.seed(t, db)
				}
			})
			lr := logdb.NewLogReader(startTermFloorShard, 1, h.logdb)
			persisted, err := h.recoverLogReader(lr, startTermFloorShard, 1)
			if err != nil {
				t.Fatalf("recoverLogReader: %v", err)
			}
			if !persisted {
				t.Fatal("recoverLogReader reports a first start for a replica with a recorded snapshot")
			}
			if st, _ := lr.NodeState(); st.Term < startTermFloorSnapTerm || st.Vote != 0 {
				t.Fatalf("LogReader state = %+v, want term >= %d and no vote", st, startTermFloorSnapTerm)
			}

			_, db := reopen()
			st := importTermReadState(t, db, startTermFloorShard)
			if st.Term < startTermFloorSnapTerm || st.Vote != 0 {
				t.Fatalf("stored state after a reopen = %+v, want term >= %d and no vote", st, startTermFloorSnapTerm)
			}
			if st.Commit != tc.wantCommit || st.VoteWindow != tc.wantWindow {
				t.Fatalf("stored state after a reopen = %+v, want commit %d and vote window %d kept",
					st, tc.wantCommit, tc.wantWindow)
			}
		})
	}
}

// TestStartTermFloor_KeepsAStoredTermAboveTheSnapshot covers a hard state at
// term 12 with a vote: the start writes nothing and the state stays as it was.
func TestStartTermFloor_KeepsAStoredTermAboveTheSnapshot(t *testing.T) {
	want := logdb.State{Term: 12, Vote: 3, Commit: startTermFloorSnapIndex, VoteWindow: 5}
	h, db, _, reopen := startTermFloorSeed(t, func(db logdb.LogDB) {
		if err := db.SaveState([]logdb.Update{{ShardID: startTermFloorShard, ReplicaID: 1, State: want}}); err != nil {
			t.Fatalf("SaveState: %v", err)
		}
	})
	// Any write the start makes fails, so a write would fail the recovery.
	db.arm(1)
	if _, err := h.recoverLogReader(logdb.NewLogReader(startTermFloorShard, 1, h.logdb), startTermFloorShard, 1); err != nil {
		t.Fatalf("recoverLogReader wrote to a store whose term is above the snapshot's: %v", err)
	}
	_, db = reopen()
	if got := importTermReadState(t, db, startTermFloorShard); !reflect.DeepEqual(got, want) {
		t.Fatalf("stored state after a reopen = %+v, want %+v unchanged", got, want)
	}
}

// TestStartTermFloor_ComparesWithTheSnapshotRecordedNow pins which snapshot
// the start compares the stored term with: the one the log store records now.
// A replica that recorded a snapshot at index 40 term 9 and then one at index
// 60 term 3 holds stored term 3, which is not below the term of the snapshot
// it records now, so the start leaves it at 3.
func TestStartTermFloor_ComparesWithTheSnapshotRecordedNow(t *testing.T) {
	cfg := testHostConfig(t)
	h, db, closeHost := openImportTermWALHost(t, cfg)
	for _, ss := range []logdb.Snapshot{{Index: 40, Term: 9}, {Index: 60, Term: 3}} {
		if err := db.SaveSnapshot(startTermFloorShard, 1, ss); err != nil {
			t.Fatalf("SaveSnapshot %+v: %v", ss, err)
		}
	}
	want := logdb.State{Term: 3, Commit: 60}
	if err := db.SaveState([]logdb.Update{{ShardID: startTermFloorShard, ReplicaID: 1, State: want}}); err != nil {
		t.Fatalf("SaveState: %v", err)
	}
	// Any write the start makes fails, so a raise would fail the recovery.
	db.arm(1)
	if _, err := h.recoverLogReader(logdb.NewLogReader(startTermFloorShard, 1, h.logdb), startTermFloorShard, 1); err != nil {
		t.Fatalf("recoverLogReader wrote to a store whose term is not below its snapshot's: %v", err)
	}
	closeHost()
	_, db2, _ := openImportTermWALHost(t, cfg)
	if got := importTermReadState(t, db2, startTermFloorShard); !reflect.DeepEqual(got, want) {
		t.Fatalf("stored state after a reopen = %+v, want %+v unchanged", got, want)
	}
}

// TestStartTermFloor_FailedWriteFailsTheStart: when the term write fails, the
// start returns the error.
func TestStartTermFloor_FailedWriteFailsTheStart(t *testing.T) {
	h, db, _, _ := startTermFloorSeed(t, nil)
	db.arm(1)
	if _, err := h.recoverLogReader(logdb.NewLogReader(startTermFloorShard, 1, h.logdb), startTermFloorShard, 1); !errors.Is(err, errImportTermCrash) {
		t.Fatalf("recoverLogReader with a failing state write = %v, want the write's error", err)
	}
}

// termFloorPanicHandler reports the record whose message is message on seen
// and then panics; every other record is dropped.
type termFloorPanicHandler struct {
	message string
	seen    chan struct{}
}

func (h *termFloorPanicHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *termFloorPanicHandler) Handle(_ context.Context, r slog.Record) error {
	if r.Message != h.message {
		return nil
	}
	select {
	case h.seen <- struct{}{}:
	default:
	}
	panic("term floor test: logger panics")
}

func (h *termFloorPanicHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h *termFloorPanicHandler) WithGroup(string) slog.Handler { return h }

// TestStartTermFloor_PanickingLoggerDoesNotFailTheStart: the term-floor
// warning goes to the embedder's logger, which is user code. A handler that
// panics must neither unwind the start nor stop the reader getting the raised
// term, and the warning is still emitted.
func TestStartTermFloor_PanickingLoggerDoesNotFailTheStart(t *testing.T) {
	handler := &termFloorPanicHandler{
		message: "stored term below the recorded snapshot's term; raising it",
		seen:    make(chan struct{}, 1),
	}
	db := memdb.New()
	h, err := NewHost(testHostConfig(t), WithLogDB(db), WithoutTransport(), WithoutEncryption(),
		WithLogger(slog.New(handler)))
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	defer h.Close()
	if err := db.SaveSnapshot(startTermFloorShard, 1, logdb.Snapshot{
		Index: startTermFloorSnapIndex, Term: startTermFloorSnapTerm,
	}); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}

	lr := logdb.NewLogReader(startTermFloorShard, 1, db)
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_, err = h.recoverLogReader(lr, startTermFloorShard, 1)
	}()
	if recovered != nil {
		t.Fatalf("recoverLogReader let the logger's panic reach the caller: %v", recovered)
	}
	if err != nil {
		t.Fatalf("recoverLogReader: %v", err)
	}
	if st, _ := lr.NodeState(); st.Term != startTermFloorSnapTerm || st.Vote != 0 {
		t.Fatalf("reader state = term %d vote %d, want term %d vote 0", st.Term, st.Vote, startTermFloorSnapTerm)
	}
	select {
	case <-handler.seen:
	case <-time.After(10 * time.Second):
		t.Fatal("the term-floor warning was not emitted within 10s")
	}
}

// gapOnceLogDB is a memdb store whose first EntryRange reports a log gap, so
// recovery takes the gap-repair path; later calls answer from the store.
type gapOnceLogDB struct {
	*memdb.MemDB
	mu     sync.Mutex
	gapped bool
}

func (d *gapOnceLogDB) EntryRange(shardID, replicaID uint64) (uint64, uint64, error) {
	d.mu.Lock()
	first := !d.gapped
	d.gapped = true
	d.mu.Unlock()
	if first {
		return 0, 0, logdb.ErrLogGapDetected
	}
	return d.MemDB.EntryRange(shardID, replicaID)
}

// TestRecoverEntryRange_PanickingLoggerDoesNotFailTheRepair: the two log
// lines of the gap repair go to the embedder's logger. A handler that panics
// on either must neither unwind the recovery nor fail it, and the line is
// still emitted.
func TestRecoverEntryRange_PanickingLoggerDoesNotFailTheRepair(t *testing.T) {
	for _, tc := range []struct{ name, message string }{
		{"prefix removal", "log entry index holed below a recorded snapshot; removing the subsumed prefix to repair recovery"},
		{"repaired", "log entry index repaired"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := &termFloorPanicHandler{message: tc.message, seen: make(chan struct{}, 1)}
			db := &gapOnceLogDB{MemDB: memdb.New()}
			h, err := NewHost(testHostConfig(t), WithLogDB(db), WithoutTransport(), WithoutEncryption(),
				WithLogger(slog.New(handler)))
			if err != nil {
				t.Fatalf("NewHost: %v", err)
			}
			defer h.Close()
			if err := db.SaveSnapshot(startTermFloorShard, 1, logdb.Snapshot{
				Index: startTermFloorSnapIndex, Term: startTermFloorSnapTerm,
			}); err != nil {
				t.Fatalf("SaveSnapshot: %v", err)
			}

			var recovered any
			func() {
				defer func() { recovered = recover() }()
				_, err = h.recoverLogReader(logdb.NewLogReader(startTermFloorShard, 1, db), startTermFloorShard, 1)
			}()
			if recovered != nil {
				t.Fatalf("recoverLogReader let the logger's panic reach the caller: %v", recovered)
			}
			if err != nil {
				t.Fatalf("recoverLogReader: %v", err)
			}
			select {
			case <-handler.seen:
			case <-time.After(10 * time.Second):
				t.Fatalf("%q was not emitted within 10s", tc.message)
			}
		})
	}
}

// TestStartTermFloor_PanickingLoggerOnShardStartedDoesNotFailTheStart: the
// "shard started" line is logged after the shard is published. A handler
// that panics on it must not unwind StartShard, which returns nil, and the
// shard serves a proposal.
func TestStartTermFloor_PanickingLoggerOnShardStartedDoesNotFailTheStart(t *testing.T) {
	const shardID uint64 = 65
	handler := &termFloorPanicHandler{message: "shard started", seen: make(chan struct{}, 1)}
	h, err := NewHost(testHostConfig(t), WithLogDB(memdb.New()), WithoutTransport(), WithoutEncryption(),
		WithLogger(slog.New(handler)))
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	defer h.Close()

	members := map[uint64]string{1: "127.0.0.1:5000"}
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		err = h.StartShard(members, false, kv.NewMemoryCreateFunc(), testShardConfig(shardID, 1))
	}()
	if recovered != nil {
		t.Fatalf("StartShard let the logger's panic reach the caller: %v", recovered)
	}
	if err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	select {
	case <-handler.seen:
	case <-time.After(10 * time.Second):
		t.Fatal("the shard started line was not emitted within 10s")
	}
	waitForLeader(t, h, shardID)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd, err := kv.EncodePut([]byte("after-start"), []byte("v"))
	if err != nil {
		t.Fatalf("EncodePut: %v", err)
	}
	if _, err := h.SyncPropose(ctx, shardID, cmd); err != nil {
		t.Fatalf("SyncPropose: %v", err)
	}
}

// TestStartTermFloor_ImportedReplicaProposesAboveTheSnapshotTerm reproduces
// what an import on 1.0.0-rc.2 left: the snapshot recorded and the log floor
// advanced, the hard state still at the replica's own lower term. A start
// fails when the term write fails, and otherwise writes every new entry at a
// term above the snapshot's.
func TestStartTermFloor_ImportedReplicaProposesAboveTheSnapshotTerm(t *testing.T) {
	const shardID uint64 = 62
	artifact, artifactTerm := exportHighTermSnapshot(t, shardID)
	hdr, _, err := readSnapshotArtifactHeader(bytes.NewReader(artifact))
	if err != nil {
		t.Fatalf("readSnapshotArtifactHeader: %v", err)
	}

	cfg := testHostConfig(t)
	h, db, closeHost := openStartTermFloorHost(t, cfg)
	importTermStartAlone(t, h, shardID)
	importTermStopAlone(t, h, shardID)
	lowTerm := importTermReadState(t, db, shardID).Term
	if lowTerm >= artifactTerm {
		t.Fatalf("stored term %d is not below the artifact's %d: the test would prove nothing", lowTerm, artifactTerm)
	}
	// The import as 1.0.0-rc.2 ran it: without the hard state write.
	db.setDropStateOnly(true)
	if err := h.ImportSnapshot(context.Background(), shardID, bytes.NewReader(artifact)); err != nil {
		t.Fatalf("ImportSnapshot: %v", err)
	}
	db.setDropStateOnly(false)
	if st := importTermReadState(t, db, shardID); st.Term != lowTerm {
		t.Fatalf("hard state term after the import %d, want the replica's own %d", st.Term, lowTerm)
	}
	if ss, err := db.GetSnapshot(shardID, 1); err != nil || ss.Index != hdr.Index || ss.Term != artifactTerm {
		t.Fatalf("recorded snapshot = %+v, %v; want %d/%d", ss, err, hdr.Index, artifactTerm)
	}

	db.arm(1)
	members := map[uint64]string{1: "127.0.0.1:5000"}
	if err := h.StartShard(members, false, kv.NewMemoryCreateFunc(), testShardConfig(shardID, 1)); !errors.Is(err, errImportTermCrash) {
		t.Fatalf("StartShard with a failing term write = %v, want the write's error", err)
	}
	closeHost()

	h, db, _ = openStartTermFloorHost(t, cfg)
	importTermStartAlone(t, h, shardID)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd, err := kv.EncodePut([]byte("after-start"), []byte("v"))
	if err != nil {
		t.Fatalf("EncodePut: %v", err)
	}
	if _, err := h.SyncPropose(ctx, shardID, cmd); err != nil {
		t.Fatalf("SyncPropose: %v", err)
	}
	importTermStopAlone(t, h, shardID)

	if st := importTermReadState(t, db, shardID); st.Term <= artifactTerm {
		t.Fatalf("stored term %d after the start, want above the snapshot's %d", st.Term, artifactTerm)
	}
	var above int
	_, _, entries := importTermReadLog(t, db, shardID)
	for _, e := range entries {
		if e.Index <= hdr.Index {
			continue
		}
		above++
		if e.Term <= artifactTerm {
			t.Fatalf("entry %d written at term %d, want above the snapshot's %d", e.Index, e.Term, artifactTerm)
		}
	}
	if above == 0 {
		t.Fatal("no entry above the snapshot after a proposal")
	}
}

// TestStartTermFloor_ProposalsAboveTheSnapshotTerm imports a real snapshot
// as 1.0.0-rc.2 did, without the hard state write, into (a) a replica that
// holds no hard state and (b) a replica whose hard state is at a lower term
// with one entry after the snapshot. The start, and an entry proposed after
// it, are at terms above the snapshot's.
func TestStartTermFloor_ProposalsAboveTheSnapshotTerm(t *testing.T) {
	cases := []struct {
		name       string
		shardID    uint64
		laterEntry bool
	}{
		{name: "no hard state", shardID: 63},
		{name: "lower term with one later entry", shardID: 64, laterEntry: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			artifact, snapTerm := exportHighTermSnapshot(t, tc.shardID)
			if snapTerm < startTermFloorSnapTerm {
				t.Fatalf("exported snapshot term %d, want at least %d", snapTerm, startTermFloorSnapTerm)
			}
			hdr, _, err := readSnapshotArtifactHeader(bytes.NewReader(artifact))
			if err != nil {
				t.Fatalf("readSnapshotArtifactHeader: %v", err)
			}
			cfg := testHostConfig(t)
			h, db, closeHost := openStartTermFloorHost(t, cfg)
			if tc.laterEntry {
				importTermStartAlone(t, h, tc.shardID)
				importTermStopAlone(t, h, tc.shardID)
			} else {
				// An import resolves its replica from the bootstrap record
				// (Host.importPreflight); a start writes one, and a hard
				// state with it, so the record alone is seeded here.
				if err := db.SaveBootstrap(tc.shardID, 1, logdb.Bootstrap{
					Addresses: map[uint64]string{1: "127.0.0.1:5000"},
				}); err != nil {
					t.Fatalf("SaveBootstrap: %v", err)
				}
			}
			db.setDropStateOnly(true)
			if err := h.ImportSnapshot(context.Background(), tc.shardID, bytes.NewReader(artifact)); err != nil {
				t.Fatalf("ImportSnapshot: %v", err)
			}
			db.setDropStateOnly(false)

			lastSeeded := hdr.Index
			if tc.laterEntry {
				st := importTermReadState(t, db, tc.shardID)
				if st.Term >= snapTerm {
					t.Fatalf("stored term %d is not below the snapshot's %d", st.Term, snapTerm)
				}
				lastSeeded = hdr.Index + 1
				if err := db.SaveState([]logdb.Update{{
					ShardID:   tc.shardID,
					ReplicaID: 1,
					State:     st,
					Entries:   []logdb.Entry{{Index: lastSeeded, Term: st.Term}},
				}}); err != nil {
					t.Fatalf("SaveState (later entry): %v", err)
				}
			} else if _, _, err := db.ReadState(tc.shardID, 1); !errors.Is(err, logdb.ErrNoState) {
				t.Fatalf("ReadState before the start = %v, want ErrNoState", err)
			}
			closeHost()

			h, db, _ = openStartTermFloorHost(t, cfg)
			importTermStartAlone(t, h, tc.shardID)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			cmd, err := kv.EncodePut([]byte("after-start"), []byte("v"))
			if err != nil {
				t.Fatalf("EncodePut: %v", err)
			}
			if _, err := h.SyncPropose(ctx, tc.shardID, cmd); err != nil {
				t.Fatalf("SyncPropose: %v", err)
			}
			importTermStopAlone(t, h, tc.shardID)

			if st := importTermReadState(t, db, tc.shardID); st.Term <= snapTerm {
				t.Fatalf("stored term %d after the start, want above the snapshot's %d", st.Term, snapTerm)
			}
			// Every entry the started replica wrote, above the snapshot and
			// above the seeded entry, is at a term above the snapshot's.
			var written int
			_, _, entries := importTermReadLog(t, db, tc.shardID)
			for _, e := range entries {
				if e.Index <= lastSeeded {
					continue
				}
				written++
				if e.Term <= snapTerm {
					t.Fatalf("entry %d written at term %d, want above the snapshot's %d", e.Index, e.Term, snapTerm)
				}
			}
			if written == 0 {
				t.Fatal("no entry written above the snapshot after a proposal")
			}
		})
	}
}

// startTermFloorLogDB is importCrashLogDB that can also drop, reporting
// success, every write that carries only a hard state.
type startTermFloorLogDB struct {
	*importCrashLogDB
	mu        sync.Mutex
	dropState bool
}

func (d *startTermFloorLogDB) setDropStateOnly(drop bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.dropState = drop
}

func (d *startTermFloorLogDB) SaveState(updates []logdb.Update) error {
	d.mu.Lock()
	drop := d.dropState
	d.mu.Unlock()
	if drop {
		stateOnly := true
		for _, u := range updates {
			if len(u.Entries) > 0 || u.Snapshot.Index > 0 {
				stateOnly = false
			}
		}
		if stateOnly {
			return nil
		}
	}
	return d.importCrashLogDB.SaveState(updates)
}

// openStartTermFloorHost opens a host on the WAL log store in cfg.WALDir,
// wrapped in a startTermFloorLogDB. The returned close function is safe to
// call more than once.
func openStartTermFloorHost(t *testing.T, cfg config.HostConfig) (*Host, *startTermFloorLogDB, func()) {
	t.Helper()
	wal, err := waldb.Open(cfg.WALDir)
	if err != nil {
		t.Fatalf("waldb.Open: %v", err)
	}
	db := &startTermFloorLogDB{importCrashLogDB: &importCrashLogDB{LogDB: wal}}
	h, err := NewHost(cfg, WithLogDB(db), WithoutTransport(), WithoutEncryption())
	if err != nil {
		_ = wal.Close()
		t.Fatalf("NewHost: %v", err)
	}
	var once sync.Once
	closeHost := func() {
		once.Do(func() {
			if err := h.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		})
	}
	t.Cleanup(closeHost)
	return h, db, closeHost
}
