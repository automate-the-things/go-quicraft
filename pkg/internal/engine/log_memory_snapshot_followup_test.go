package engine

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
)

// TestCompactionOverhead_ReadsSuffixWithinBudget checks that the kept
// suffix is read from the newest end in bounded batches: with a suffix far
// above the budget, the store returns about the budget, not the suffix.
func TestCompactionOverhead_ReadsSuffixWithinBudget(t *testing.T) {
	const limit = 32 << 20 // budget limit/4 = 8 MiB
	const budget = limit / 4
	ldb := newByteLogDB()
	ldb.setEntries(7, 1, uniformLens(2000, 1<<20))
	p, _ := newByteRetryPool(t, ldb)
	cfg := config.Config{ShardID: 7, ReplicaID: 1, MaxInMemLogSize: limit, CompactionOverhead: 5000}
	node := NewNode(nil, nil, nil, cfg, nil, t.TempDir(), nil)
	req := snapshotRequest{shardID: 7, replicaID: 1, node: node, save: true}

	got := p.compactionOverheadByBytes(req, cfg, 2000)
	want := budget / testEntryBytes(1<<20)
	if got != want {
		t.Fatalf("kept %d entries, want %d", got, want)
	}
	if read := ldb.returned.Load(); read > 3*budget {
		t.Fatalf("store returned %d bytes to count a budget of %d; the suffix is %d", read, budget, ldb.storedBytes(7))
	}
}

// TestCompactionOverhead_ZeroBudgetReadsNothing checks that a zero budget
// keeps nothing without reading the log.
func TestCompactionOverhead_ZeroBudgetReadsNothing(t *testing.T) {
	ldb := newByteLogDB()
	ldb.setEntries(7, 1, uniformLens(100, 1000))
	p, _ := newByteRetryPool(t, ldb)
	p.hostLogBytesLimit = 1
	cfg := config.Config{ShardID: 7, ReplicaID: 1, CompactionOverhead: 50}
	node := NewNode(nil, nil, nil, cfg, nil, t.TempDir(), nil)
	req := snapshotRequest{shardID: 7, replicaID: 1, node: node, save: true, hostTriggered: true}
	if got := p.compactionOverheadByBytes(req, cfg, 100); got != 0 {
		t.Fatalf("kept %d entries under a zero budget, want 0", got)
	}
	if read := ldb.returned.Load(); read != 0 {
		t.Fatalf("store returned %d bytes under a zero budget, want none", read)
	}
}

// TestByteSnapshot_UnverifiableRecordedArtifactRemovesNothing checks that a
// non-advancing byte-triggered save compacts against the recorded snapshot
// only when its artifact verifies: a damaged one removes no entry, fails the
// save so the shard backs off, and keeps the record.
func TestByteSnapshot_UnverifiableRecordedArtifactRemovesNothing(t *testing.T) {
	const trigger = 20_000
	ldb := newByteLogDB()
	ldb.setEntries(7, 1, uniformLens(60, 1000))
	ldb.failRemoves = 1
	p, advance := newByteRetryPool(t, ldb)
	cfg := config.Config{ShardID: 7, ReplicaID: 1, SnapshotLogBytes: trigger, CompactionOverhead: 5}
	node := NewNode(nil, nil, nil, cfg, newSnapshotTestSnapshotter(60), t.TempDir(), nil)
	node.lastApplied.Store(60)

	if !p.maybeSnapshotByBytes(node) {
		t.Fatal("no snapshot requested at the trigger")
	}
	if res := awaitSnapshotResult(t, p, "first save"); res.err != nil || res.index != 60 {
		t.Fatalf("first save = (%d, %v), want (60, nil)", res.index, res.err)
	}
	rec, err := ldb.GetSnapshot(7, 1)
	if err != nil || rec.Index != 60 || rec.Filepath == "" {
		t.Fatalf("recorded snapshot = (%+v, %v), want one at 60 with an artifact", rec, err)
	}
	dataPath := filepath.Join(rec.Filepath, snapshotDataFile)
	data, err := os.ReadFile(dataPath)
	if err != nil {
		t.Fatalf("read artifact: %v", err)
	}
	data = append(data, 0xff)
	if err := os.WriteFile(dataPath, data, 0o600); err != nil {
		t.Fatalf("damage artifact: %v", err)
	}

	advance(time.Second)
	if !p.maybeSnapshotByBytes(node) {
		t.Fatal("no retry after the backoff")
	}
	if res := awaitSnapshotResult(t, p, "retry"); res.err == nil {
		t.Fatal("retry against an unverifiable artifact reported success")
	}
	if got := ldb.removedTo(); got != 0 {
		t.Fatalf("compacted to %d against an unverifiable artifact, want nothing removed", got)
	}
	if got := ldb.storedBytes(7); got < trigger {
		t.Fatalf("stored bytes %d, want the log kept", got)
	}
	if !p.byteRetryPending(node) {
		t.Fatal("no backoff after the failed retry")
	}
	if after, err := ldb.GetSnapshot(7, 1); err != nil || after.Index != rec.Index || after.Filepath != rec.Filepath {
		t.Fatalf("record after the failed retry = (%+v, %v), want it kept", after, err)
	}
}

// hostileLogHandler is a slog handler that panics or ends its goroutine on
// the byte-trigger backoff record. It closes ran first, so a test can wait
// for it to have run before it restores the default logger.
type hostileLogHandler struct {
	goexit bool
	ran    chan struct{}
	once   *sync.Once
}

func (hostileLogHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h hostileLogHandler) Handle(_ context.Context, r slog.Record) error {
	if r.Message != "byte-triggered snapshot backing off" {
		return nil
	}
	h.once.Do(func() { close(h.ran) })
	if h.goexit {
		runtime.Goexit()
	}
	panic("hostile log handler")
}

func (h hostileLogHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h hostileLogHandler) WithGroup(string) slog.Handler      { return h }

// TestByteSnapshot_HostileLogHandlerReleasesSlots checks that the backoff
// is logged off the snapshot worker: a handler that panics or calls
// runtime.Goexit cannot keep the shard's snapshot slots held.
func TestByteSnapshot_HostileLogHandlerReleasesSlots(t *testing.T) {
	for _, tc := range []struct {
		name   string
		goexit bool
	}{{"panic", false}, {"goexit", true}} {
		t.Run(tc.name, func(t *testing.T) {
			prev := slog.Default()
			h := hostileLogHandler{goexit: tc.goexit, ran: make(chan struct{}), once: new(sync.Once)}
			slog.SetDefault(slog.New(h))
			t.Cleanup(func() { slog.SetDefault(prev) })

			ldb := newByteLogDB()
			ldb.setEntries(7, 1, uniformLens(60, 1000))
			ldb.failRemoves = 1
			p, _ := newByteRetryPool(t, ldb)
			cfg := config.Config{ShardID: 7, ReplicaID: 1, SnapshotLogBytes: 20_000, CompactionOverhead: 5}
			node := NewNode(nil, nil, nil, cfg, newSnapshotTestSnapshotter(60), t.TempDir(), nil)
			node.lastApplied.Store(60)

			if !p.maybeSnapshotByBytes(node) {
				t.Fatal("no snapshot requested at the trigger")
			}
			select {
			case <-p.CompletedC():
			case <-time.After(10 * time.Second):
				t.Fatal("save never completed: the log handler held the snapshot worker")
			}
			if node.snapshotting.Load() {
				t.Fatal("snapshotting flag still held")
			}
			if _, held := p.inFlight.Load(uint64(7)); held {
				t.Fatal("in-flight slot still held")
			}
			if !p.byteRetryPending(node) {
				t.Fatal("no backoff recorded")
			}
			// The backoff is logged off the worker: wait for the handler
			// to have run, so the cleanup restores the default logger only
			// after the record reached it.
			select {
			case <-h.ran:
			case <-time.After(10 * time.Second):
				t.Fatal("the backoff record never reached the log handler")
			}
		})
	}
}

// TestByteSnapshot_StaleOutcomeKeepsNextIncarnationBackoff checks that the
// outcome of an unloaded node's save, arriving after the shard was loaded
// again, leaves the new node's backoff in place.
func TestByteSnapshot_StaleOutcomeKeepsNextIncarnationBackoff(t *testing.T) {
	cfg := newTestHostConfig()
	cfg.NumWorkers = 1
	e := NewEngine(cfg, nil, newTestSender(), nil, nil, nil)
	p := e.snapshots
	nodeCfg := config.Config{ShardID: 7, ReplicaID: 1}
	nodeCfg.SetDefaults()
	oldNode := NewNode(nil, nil, nil, nodeCfg, nil, "", nil)
	e.LoadNode(oldNode)
	e.UnloadNode(7)
	newNode := NewNode(nil, nil, nil, nodeCfg, nil, "", nil)
	e.LoadNode(newNode)
	t.Cleanup(func() { e.UnloadNode(7) })

	p.noteByteSnapshotOutcome(snapshotRequest{shardID: 7, replicaID: 1, node: newNode, save: true, byteTriggered: true}, errors.New("save failed"))
	if !p.byteRetryPending(newNode) {
		t.Fatal("no retry recorded for the new node")
	}
	for _, outcome := range []error{errors.New("save failed"), nil} {
		p.noteByteSnapshotOutcome(snapshotRequest{shardID: 7, replicaID: 1, node: oldNode, save: true, byteTriggered: true}, outcome)
		if !p.byteRetryPending(newNode) {
			t.Fatalf("old node's outcome %v removed the new node's backoff", outcome)
		}
	}
}
