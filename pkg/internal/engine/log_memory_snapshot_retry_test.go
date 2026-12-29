package engine

import (
	"context"
	"errors"
	"io"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
)

// uniformLens returns n Cmd lengths of size bytes.
func uniformLens(n, size int) []int {
	lens := make([]int, n)
	for i := range lens {
		lens[i] = size
	}
	return lens
}

// newByteRetryPool returns a started snapshot pool over ldb whose backoff
// clock the returned function advances.
func newByteRetryPool(t *testing.T, ldb *byteLogDB) (*snapshotPool, func(time.Duration)) {
	t.Helper()
	stopC := make(chan struct{})
	p := newSnapshotPool(1, ldb, nil, nil, nil, stopC, nil)
	var clock atomic.Int64
	start := time.Unix(1_000_000, 0)
	p.now = func() time.Time { return start.Add(time.Duration(clock.Load())) }
	p.byteRetryBase = time.Second
	p.byteRetryMax = time.Hour
	var wg sync.WaitGroup
	p.start(&wg)
	t.Cleanup(func() {
		close(stopC)
		wg.Wait()
	})
	return p, func(d time.Duration) { clock.Add(int64(d)) }
}

// A byte-triggered save whose log removal fails is retried after its backoff
// against the snapshot it made, though nothing more is applied, and that
// retry frees the log.
func TestByteSnapshot_RemovalFailureRetriedWithNoNewApply(t *testing.T) {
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
	if got := ldb.storedBytes(7); got < trigger {
		t.Fatalf("stored bytes %d after a failed removal, want them still at the trigger", got)
	}
	if !p.byteRetryPending(node) {
		t.Fatal("no backoff after a save that freed nothing")
	}

	advance(time.Second)
	if !p.maybeSnapshotByBytes(node) {
		t.Fatal("no retry after the backoff, with nothing applied since the snapshot")
	}
	awaitSnapshotResult(t, p, "retry")
	if got := ldb.storedBytes(7); got >= trigger {
		t.Fatalf("stored bytes %d after the retry, want below %d", got, trigger)
	}
	if got := ldb.removedTo(); got != 55 {
		t.Fatalf("retry compacted to %d, want 55", got)
	}
	if p.byteRetryPending(node) {
		t.Fatal("backoff kept after the retry freed the log")
	}
}

// A restarted on-disk state machine has its applied index seeded, but no
// snapshot at it. Its stored log at the trigger still gets the snapshot that
// frees it, from the shard trigger and from the host trigger.
func TestByteTrigger_RestartedOnDiskStateWithNoSnapshot(t *testing.T) {
	const trigger = 20_000
	newRestarted := func(t *testing.T, p *snapshotPool) *Node {
		t.Helper()
		cfg := config.Config{ShardID: 7, ReplicaID: 1, SnapshotLogBytes: trigger, CompactionOverhead: 5}
		node := NewNode(nil, nil, nil, cfg, newSnapshotTestSnapshotter(60), t.TempDir(), nil)
		node.SeedLastApplied(60, 1)
		return node
	}

	t.Run("shard trigger", func(t *testing.T) {
		ldb := newByteLogDB()
		ldb.setEntries(7, 1, uniformLens(60, 1000))
		p, _ := newByteRetryPool(t, ldb)
		node := newRestarted(t, p)
		if !p.maybeSnapshotByBytes(node) {
			t.Fatal("restarted shard with no snapshot not asked for one")
		}
		if res := awaitSnapshotResult(t, p, "save"); res.err != nil || res.index != 60 {
			t.Fatalf("save = (%d, %v), want (60, nil)", res.index, res.err)
		}
		if got := ldb.storedBytes(7); got >= trigger {
			t.Fatalf("stored bytes %d after the save, want below %d", got, trigger)
		}
	})

	t.Run("host trigger", func(t *testing.T) {
		ldb := newByteLogDB()
		ldb.setEntries(7, 1, uniformLens(60, 1000))
		p, _ := newByteRetryPool(t, ldb)
		node := newRestarted(t, p)
		p.nodes = func() []*Node { return []*Node{node} }
		hostTrigger := ldb.storedBytes(7)
		p.hostLogBytesLimit = 2 * hostTrigger
		if !p.maybeSnapshotForHost() {
			t.Fatal("restarted shard with no snapshot not asked by the host trigger")
		}
		if res := awaitSnapshotResult(t, p, "save"); res.err != nil || res.index != 60 {
			t.Fatalf("save = (%d, %v), want (60, nil)", res.index, res.err)
		}
		if got := ldb.storedBytes(7); got >= hostTrigger {
			t.Fatalf("stored bytes %d after the save, want below the host's trigger %d", got, hostTrigger)
		}
	})
}

// A thousand small entries followed by eight large ones: the kept log is
// bounded by the bytes of the entries kept, not by the mean entry size.
func TestCompactionOverhead_LargeSuffixBoundedByRealBytes(t *testing.T) {
	const limit = 32 << 20
	lens := append(uniformLens(1000, 10), uniformLens(8, 4<<20)...)
	ldb := newByteLogDB()
	ldb.setEntries(7, 1, lens)
	p, _ := newByteRetryPool(t, ldb)
	cfg := config.Config{ShardID: 7, ReplicaID: 1, MaxInMemLogSize: limit, CompactionOverhead: 5000}
	node := NewNode(nil, nil, nil, cfg, newSnapshotTestSnapshotter(1008), t.TempDir(), nil)
	if err := p.requestSnapshot(snapshotRequest{shardID: 7, replicaID: 1, node: node, save: true}); err != nil {
		t.Fatalf("requestSnapshot: %v", err)
	}
	if res := awaitSnapshotResult(t, p, "save"); res.err != nil || res.index != 1008 {
		t.Fatalf("save = (%d, %v), want (1008, nil)", res.index, res.err)
	}
	if got := ldb.storedBytes(7); got > limit/4 {
		t.Fatalf("kept %d bytes after compaction, want at most a quarter of the limit (%d)", got, limit/4)
	}
	if got := ldb.removedTo(); got > 1008 {
		t.Fatalf("compacted to %d, past the snapshot index 1008", got)
	}
}

// With a host limit and no shard limit, a host-triggered snapshot frees
// enough of the largest shard's log to bring the host below its trigger,
// whatever CompactionOverhead keeps; and a host-triggered save that leaves the
// host above it backs the shard off, though the shard has no trigger of its
// own.
func TestHostPressure_NoShardLimit(t *testing.T) {
	t.Run("compaction frees the host", func(t *testing.T) {
		ldb := newByteLogDB()
		ldb.setEntries(7, 1, uniformLens(40, 1000))
		p, _ := newByteRetryPool(t, ldb)
		cfg := config.Config{ShardID: 7, ReplicaID: 1, CompactionOverhead: 5000}
		node := NewNode(nil, nil, nil, cfg, newSnapshotTestSnapshotter(40), t.TempDir(), nil)
		node.lastApplied.Store(40)
		p.nodes = func() []*Node { return []*Node{node} }
		limit := ldb.storedBytes(7)
		p.hostLogBytesLimit = limit
		if !p.maybeSnapshotForHost() {
			t.Fatal("no snapshot requested at half the host limit")
		}
		if res := awaitSnapshotResult(t, p, "save"); res.err != nil || res.index != 40 {
			t.Fatalf("save = (%d, %v), want (40, nil)", res.index, res.err)
		}
		if got := ldb.TotalLogMemory(); got >= limit/2 {
			t.Fatalf("host holds %d bytes after the snapshot, want below %d", got, limit/2)
		}
		if p.byteRetryPending(node) {
			t.Fatal("backoff after a snapshot that freed the host")
		}
	})

	t.Run("outcome judged against the host", func(t *testing.T) {
		stopC := make(chan struct{})
		defer close(stopC)
		ldb := newByteLogDB()
		ldb.setBytes(7, 800)
		p := newSnapshotPool(1, ldb, nil, nil, nil, stopC, nil)
		node := NewNode(nil, nil, nil, config.Config{ShardID: 7, ReplicaID: 1}, nil, "", nil)
		node.lastApplied.Store(5)
		p.nodes = func() []*Node { return []*Node{node} }
		p.hostLogBytesLimit = 1000
		if !p.maybeSnapshotForHost() {
			t.Fatal("no snapshot requested at half the host limit")
		}
		req, ok := takeRequest(p)
		if !ok {
			t.Fatal("no request queued")
		}
		// The save succeeded but freed nothing: the host is still above half.
		p.noteByteSnapshotOutcome(req, nil)
		if !p.byteRetryPending(node) {
			t.Fatal("no backoff after a host-triggered save that left the host above its trigger")
		}
	})
}

// A host-triggered save that freed its shard's log met its goal, though the
// host is still above its trigger: with many small shards no single save brings
// the host below it. A save that fails, or leaves the shard more than half of
// what it held when it was asked, backs the shard off.
func TestHostPressure_SaveJudgedByItsOwnShard(t *testing.T) {
	for _, tc := range []struct {
		name    string
		after   uint64
		err     error
		backoff bool
	}{
		{"freed all", 0, nil, false},
		{"freed half", 400, nil, false},
		{"freed less than half", 401, nil, true},
		{"freed nothing", 800, nil, true},
		{"failed", 0, errors.New("save failed"), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, ldb, nodes := newHostPressurePool(t, 1, map[uint64]uint64{7: 800, 8: 700})
			p.hostLogBytesLimit = 1000 // shard 8 alone keeps the host above half
			if !p.maybeSnapshotForHost() {
				t.Fatal("no snapshot requested at half the host limit")
			}
			req, ok := takeRequest(p)
			if !ok || req.shardID != 7 {
				t.Fatalf("request for shard %d (queued %v), want shard 7", req.shardID, ok)
			}
			ldb.setBytes(7, tc.after)
			p.noteByteSnapshotOutcome(req, tc.err)
			if got := p.byteRetryPending(nodes[7]); got != tc.backoff {
				t.Fatalf("backoff %v, want %v", got, tc.backoff)
			}
		})
	}

	t.Run("save on a running pool", func(t *testing.T) {
		ldb := newByteLogDB()
		ldb.setEntries(7, 1, uniformLens(40, 1000))
		held := ldb.storedBytes(7)
		ldb.setBytes(8, held-1)
		p, _ := newByteRetryPool(t, ldb)
		cfg := config.Config{ShardID: 7, ReplicaID: 1, CompactionOverhead: 5000}
		node := NewNode(nil, nil, nil, cfg, newSnapshotTestSnapshotter(40), t.TempDir(), nil)
		node.lastApplied.Store(40)
		p.nodes = func() []*Node { return []*Node{node} }
		p.hostLogBytesLimit = held
		if !p.maybeSnapshotForHost() {
			t.Fatal("no snapshot requested above half the host limit")
		}
		if res := awaitSnapshotResult(t, p, "save"); res.err != nil || res.index != 40 {
			t.Fatalf("save = (%d, %v), want (40, nil)", res.index, res.err)
		}
		if got := ldb.TotalLogMemory(); got < held/2 {
			t.Fatalf("host holds %d bytes, want it still above its trigger %d", got, held/2)
		}
		if p.byteRetryPending(node) {
			t.Fatal("backoff after a save that freed its shard's log")
		}
	})
}

// abnormalSnapshotter ends every save abnormally: a panic, or runtime.Goexit.
type abnormalSnapshotter struct {
	*snapshotTestSnapshotter
	goexit bool
}

func (s *abnormalSnapshotter) end() {
	if s.goexit {
		runtime.Goexit()
	}
	panic("save exploded")
}

func (s *abnormalSnapshotter) SaveSnapshot(context.Context, io.Writer, <-chan struct{}) error {
	s.end()
	return nil
}

func (s *abnormalSnapshotter) SaveSnapshotGated(context.Context, io.Writer, <-chan struct{}, func()) error {
	s.end()
	return nil
}

// A byte-triggered save that panics or calls runtime.Goexit in the state
// machine backs the shard off like one that fails, so a persistent failure
// does not take a snapshot worker on every tick.
func TestByteSnapshot_AbnormalExitBacksOff(t *testing.T) {
	for _, goexit := range []bool{false, true} {
		name := "panic"
		if goexit {
			name = "goexit"
		}
		t.Run(name, func(t *testing.T) {
			stopC := make(chan struct{})
			defer close(stopC)
			ldb := newByteLogDB()
			ldb.setBytes(1, 500)
			// Not started: the test runs the request on its own goroutine,
			// which a Goexit ends.
			p := newSnapshotPool(1, ldb, nil, nil, nil, stopC, nil)
			cfg := config.Config{ShardID: 1, ReplicaID: 1, SnapshotLogBytes: 100}
			sm := &abnormalSnapshotter{snapshotTestSnapshotter: newSnapshotTestSnapshotter(10), goexit: goexit}
			node := NewNode(nil, nil, nil, cfg, sm, t.TempDir(), nil)
			node.lastApplied.Store(10)

			if !p.maybeSnapshotByBytes(node) {
				t.Fatal("no snapshot requested at the trigger")
			}
			req, ok := takeRequest(p)
			if !ok {
				t.Fatal("request not queued")
			}
			done := make(chan struct{})
			go func() {
				defer close(done)
				p.handleRequest(req)
			}()
			<-done
			if node.snapshotting.Load() {
				t.Fatal("snapshotting still set after the abnormal exit")
			}
			if p.maybeSnapshotByBytes(node) {
				t.Fatal("retried at once after a save that ended abnormally")
			}
		})
	}
}
