package engine

import (
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// byteLogDB is a snapshotTestLogDB that reports the bytes it holds through
// logdb.LogMemoryReporter, from counters a test sets. EntryRange reports the
// stored span the counters describe.
type byteLogDB struct {
	*snapshotTestLogDB
	mu       sync.Mutex
	perShard map[uint64]uint64
	first    uint64
	count    uint64
	// reads counts LogMemory calls.
	reads atomic.Int64
	// cmdLens, when set by setEntries, are the Cmd lengths of the entries
	// stored from first on, for the shard entriesShard: IterateEntries
	// returns them, and RemoveEntriesTo drops them and moves the shard's
	// counter with them.
	cmdLens      []int
	cmd          []byte
	entriesShard uint64
	// failRemoves is how many RemoveEntriesTo calls still fail.
	failRemoves int
	// returned counts the Cmd bytes IterateEntries has returned, which a
	// production store copies.
	returned atomic.Uint64
}

// testEntryBytes is the bytes the store counts for an entry with a Cmd of n
// bytes (logmem.EntrySize).
func testEntryBytes(n int) uint64 {
	e := proto.Entry{Cmd: make([]byte, n)}
	return uint64(e.Size())
}

// setEntries stores entries with the given Cmd lengths for shardID from
// index first on, and sets the shard's counter to their bytes.
func (db *byteLogDB) setEntries(shardID, first uint64, lens []int) {
	maxLen := 0
	sizes := make(map[int]uint64)
	var total uint64
	for _, n := range lens {
		maxLen = max(maxLen, n)
		if _, ok := sizes[n]; !ok {
			sizes[n] = testEntryBytes(n)
		}
		total += sizes[n]
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	db.cmd = make([]byte, maxLen)
	db.cmdLens = append([]int(nil), lens...)
	db.entriesShard = shardID
	db.first, db.count = first, uint64(len(lens))
	db.perShard[shardID] = total
}

func (db *byteLogDB) IterateEntries(entries []logdb.Entry, size uint64, shardID, _, low, high, maxSize uint64) ([]logdb.Entry, uint64, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.cmdLens == nil || shardID != db.entriesShard {
		return entries, size, nil
	}
	if low < db.first {
		return entries, size, logdb.ErrCompacted
	}
	if high > db.first+uint64(len(db.cmdLens)) {
		return entries, size, logdb.ErrUnavailable
	}
	// maxSize as the logdb.LogDB contract states it: at least one entry,
	// then none that would push the charged total past maxSize.
	var charged uint64
	for i := low; i < high; i++ {
		n := db.cmdLens[i-db.first]
		cost := logdb.EntryOverheadBytes + uint64(n)
		if maxSize != 0 && i > low && charged+cost > maxSize {
			break
		}
		charged += cost
		entries = append(entries, logdb.Entry{Index: i, Term: 1, Cmd: db.cmd[:n]})
		size += uint64(n)
		db.returned.Add(uint64(n))
	}
	return entries, size, nil
}

func (db *byteLogDB) RemoveEntriesTo(shardID, replicaID, index uint64) error {
	db.mu.Lock()
	if db.failRemoves > 0 {
		db.failRemoves--
		db.mu.Unlock()
		return errors.New("injected removal failure")
	}
	if db.cmdLens != nil && shardID == db.entriesShard {
		for len(db.cmdLens) > 0 && db.first <= index {
			db.perShard[shardID] -= testEntryBytes(db.cmdLens[0])
			db.cmdLens = db.cmdLens[1:]
			db.first++
		}
		db.count = uint64(len(db.cmdLens))
	}
	db.mu.Unlock()
	return db.snapshotTestLogDB.RemoveEntriesTo(shardID, replicaID, index)
}

// storedBytes returns the shard's counter.
func (db *byteLogDB) storedBytes(shardID uint64) uint64 {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.perShard[shardID]
}

// removedTo returns the last index RemoveEntriesTo removed to.
func (db *byteLogDB) removedTo() uint64 {
	db.snapshotTestLogDB.mu.Lock()
	defer db.snapshotTestLogDB.mu.Unlock()
	return db.snapshotTestLogDB.removedTo
}

func newByteLogDB() *byteLogDB {
	return &byteLogDB{snapshotTestLogDB: newSnapshotTestLogDB(), perShard: make(map[uint64]uint64)}
}

func (db *byteLogDB) setBytes(shardID, n uint64) {
	db.mu.Lock()
	db.perShard[shardID] = n
	db.mu.Unlock()
}

func (db *byteLogDB) LogMemory(shardID, _ uint64) uint64 {
	db.reads.Add(1)
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.perShard[shardID]
}

func (db *byteLogDB) TotalLogMemory() uint64 {
	db.mu.Lock()
	defer db.mu.Unlock()
	var total uint64
	for _, n := range db.perShard {
		total += n
	}
	return total
}

func (db *byteLogDB) EntryRange(_, _ uint64) (uint64, uint64, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.first, db.count, nil
}

var _ logdb.LogMemoryReporter = (*byteLogDB)(nil)

// takeRequest returns the request queued on the pool's (unstarted) request
// channel, or false when none is queued.
func takeRequest(p *snapshotPool) (snapshotRequest, bool) {
	select {
	case req := <-p.requestC:
		return req, true
	default:
		return snapshotRequest{}, false
	}
}

// A shard whose stored bytes have reached SnapshotLogBytes is asked for a
// snapshot on a tick, though no entry is applied that could trigger one, and
// on apply, though too few entries were applied for SnapshotEntries. Below the
// trigger, or with the trigger off, nothing is asked.
func TestSnapshot_TriggeredByBytesWithNoNewEntries(t *testing.T) {
	newTicked := func(t *testing.T, snapshotLogBytes uint64) (*stepWorker, *snapshotPool, *byteLogDB, *Node) {
		t.Helper()
		stopC := make(chan struct{})
		t.Cleanup(func() { close(stopC) })
		ldb := newByteLogDB()
		// Not started: a request stays on requestC for the test to read.
		p := newSnapshotPool(1, ldb, nil, nil, nil, stopC, nil)
		sw := newStepWorker(0, time.Millisecond, newTestSender(), NewWorkSignal(1), make(chan *commitItem, 16), nil, stopC, nil)
		sw.snapshots = p
		peer, lr := newTestVoterPeer(t, 1, 1, 3)
		cfg := config.Config{ShardID: 1, ReplicaID: 1, SnapshotLogBytes: snapshotLogBytes}
		cfg.SetDefaults()
		node := NewNode(peer, newTestApplier(newTestSM()), lr, cfg, nil, "", nil)
		// Applied entries the last snapshot does not cover.
		node.lastApplied.Store(10)
		sw.loadNode(node)
		return sw, p, ldb, node
	}

	t.Run("tick at the trigger", func(t *testing.T) {
		sw, p, ldb, node := newTicked(t, 1000)
		ldb.setBytes(1, 1000)
		sw.tick()
		req, ok := takeRequest(p)
		if !ok {
			t.Fatal("no snapshot requested on a tick with stored bytes at SnapshotLogBytes")
		}
		if !req.save || !req.byteTriggered || req.node != node {
			t.Fatalf("request = save %v byteTriggered %v, want a byte-triggered save of the node", req.save, req.byteTriggered)
		}
		if !node.snapshotting.Load() {
			t.Fatal("snapshotting not set for the requested snapshot")
		}
	})

	t.Run("tick below the trigger", func(t *testing.T) {
		sw, p, ldb, _ := newTicked(t, 1000)
		ldb.setBytes(1, 999)
		sw.tick()
		if _, ok := takeRequest(p); ok {
			t.Fatal("snapshot requested below SnapshotLogBytes")
		}
	})

	t.Run("tick with the trigger off", func(t *testing.T) {
		for _, off := range []uint64{0, config.NoLimit} {
			sw, p, ldb, _ := newTicked(t, off)
			ldb.setBytes(1, 1<<40)
			sw.tick()
			if _, ok := takeRequest(p); ok {
				t.Fatalf("snapshot requested with SnapshotLogBytes = %d", off)
			}
		}
	})

	t.Run("tick with a snapshot in flight", func(t *testing.T) {
		sw, p, ldb, node := newTicked(t, 1000)
		node.snapshotting.Store(true)
		ldb.setBytes(1, 5000)
		sw.tick()
		if _, ok := takeRequest(p); ok {
			t.Fatal("snapshot requested while one is in flight")
		}
	})

	t.Run("apply at the trigger", func(t *testing.T) {
		applyC := make(chan *applyItem, 16)
		applyPool := &sync.Pool{New: func() interface{} { return &applyItem{} }}
		var wg sync.WaitGroup
		stopC := make(chan struct{})
		ldb := newByteLogDB()
		p := newSnapshotPool(1, ldb, nil, nil, nil, stopC, nil)
		aw := newApplyWorker(0, applyC, applyPool, 4, &wg, nil, p, NewWorkSignal(1), stopC, nil)
		cfg := config.Config{ShardID: 1, ReplicaID: 1, SnapshotEntries: 1000, SnapshotLogBytes: 64}
		node := NewNode(nil, newTestApplier(newTestSM()), nil, cfg, nil, t.TempDir(), nil)
		ldb.setBytes(1, 64)

		node.commitPending.Store(true)
		item := applyPool.Get().(*applyItem)
		item.update = proto.Update{ShardID: 1, ReplicaID: 1,
			CommittedEntries: []proto.Entry{{Term: 1, Index: 1, Cmd: []byte("a")}}}
		item.node = node
		applyC <- item
		runDone := make(chan struct{})
		go func() {
			aw.run()
			close(runDone)
		}()
		waitFor(t, 5*time.Second, time.Millisecond, "the batch was not applied",
			func() bool { return !node.commitPending.Load() })
		close(stopC)
		<-runDone

		req, ok := takeRequest(p)
		if !ok || !req.byteTriggered {
			t.Fatal("no byte-triggered snapshot requested on apply with stored bytes at SnapshotLogBytes")
		}
	})
}

// A byte-triggered snapshot that fails is retried, after a delay that doubles
// with each failure, and not on every tick in between.
func TestSnapshot_FailedByteTriggerRetries(t *testing.T) {
	stopC := make(chan struct{})
	defer close(stopC)
	ldb := newByteLogDB()
	p := newSnapshotPool(1, ldb, nil, nil, nil, stopC, nil)
	var clock atomic.Int64
	start := time.Unix(1_000_000, 0)
	p.now = func() time.Time { return start.Add(time.Duration(clock.Load())) }
	p.byteRetryBase = time.Second
	p.byteRetryMax = time.Hour

	// No snapshotter: every save fails.
	cfg := config.Config{ShardID: 1, ReplicaID: 1, SnapshotLogBytes: 100}
	node := NewNode(nil, nil, nil, cfg, nil, t.TempDir(), nil)
	node.lastApplied.Store(10)
	ldb.setBytes(1, 500)

	fail := func(attempt int) {
		t.Helper()
		if !p.maybeSnapshotByBytes(node) {
			t.Fatalf("attempt %d: no snapshot requested", attempt)
		}
		req, ok := takeRequest(p)
		if !ok {
			t.Fatalf("attempt %d: request not queued", attempt)
		}
		p.handleRequest(req)
		res := awaitSnapshotResult(t, p, "attempt %d", attempt)
		if res.err == nil {
			t.Fatalf("attempt %d: save succeeded, want a failure", attempt)
		}
		if node.snapshotting.Load() {
			t.Fatalf("attempt %d: snapshotting still set after the failure", attempt)
		}
	}
	advance := func(d time.Duration) { clock.Add(int64(d)) }

	fail(1)
	if p.maybeSnapshotByBytes(node) {
		t.Fatal("retried at once after a failure")
	}
	advance(time.Second - time.Nanosecond)
	if p.maybeSnapshotByBytes(node) {
		t.Fatal("retried before the first delay ended")
	}
	advance(time.Nanosecond)
	fail(2)
	advance(time.Second)
	if p.maybeSnapshotByBytes(node) {
		t.Fatal("second delay did not double")
	}
	advance(time.Second)
	fail(3)

	// A snapshot that brings the bytes below the trigger clears the backoff.
	ldb.setBytes(1, 0)
	p.noteByteSnapshotOutcome(snapshotRequest{shardID: 1, replicaID: 1, node: node, byteTriggered: true}, nil)
	ldb.setBytes(1, 500)
	if !p.maybeSnapshotByBytes(node) {
		t.Fatal("backoff kept after a snapshot that freed the log")
	}
}

// Compaction after a snapshot keeps CompactionOverhead entries or as many of
// the newest entries as fit in a quarter of the shard limit, whichever is
// fewer, and never removes past the snapshot index. Without a shard limit it
// keeps CompactionOverhead entries, as before.
func TestCompaction_OverheadBoundedByBytes(t *testing.T) {
	const snapshotIndex = 50
	perEntry := testEntryBytes(1000)
	for _, tc := range []struct {
		name      string
		limit     uint64
		overhead  uint64
		cmdLen    int // Cmd bytes of each of the 60 stored entries
		wantRemTo uint64
	}{
		// A quarter of the limit holds 10 entries.
		{name: "bytes bound smaller", limit: 40 * perEntry, overhead: 30, cmdLen: 1000, wantRemTo: 40},
		{name: "entry bound smaller", limit: 40 * perEntry, overhead: 5, cmdLen: 1000, wantRemTo: 45},
		{name: "limit off", limit: 0, overhead: 30, cmdLen: 1000, wantRemTo: 20},
		{name: "no limit", limit: config.NoLimit, overhead: 30, cmdLen: 1000, wantRemTo: 20},
		// One entry is larger than a quarter of the limit: none is kept, and
		// compaction stops at the snapshot index.
		{name: "entries larger than the bound", limit: 40 * perEntry, overhead: 30, cmdLen: 100_000, wantRemTo: snapshotIndex},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stopC := make(chan struct{})
			defer close(stopC)
			ldb := newByteLogDB()
			lens := make([]int, 60)
			for i := range lens {
				lens[i] = tc.cmdLen
			}
			ldb.setEntries(7, 1, lens)
			p := newSnapshotPool(1, ldb, nil, nil, nil, stopC, nil)
			var wg sync.WaitGroup
			p.start(&wg)

			cfg := config.Config{ShardID: 7, ReplicaID: 1, CompactionOverhead: tc.overhead, MaxInMemLogSize: tc.limit}
			node := NewNode(nil, nil, nil, cfg, newSnapshotTestSnapshotter(snapshotIndex), t.TempDir(), nil)
			if err := p.requestSnapshot(snapshotRequest{shardID: 7, replicaID: 1, node: node, save: true}); err != nil {
				t.Fatalf("requestSnapshot: %v", err)
			}
			if res := awaitSnapshotResult(t, p, "snapshot"); res.err != nil || res.index != snapshotIndex {
				t.Fatalf("snapshot = (%d, %v), want (%d, nil)", res.index, res.err, snapshotIndex)
			}
			if got := ldb.removedTo(); got != tc.wantRemTo {
				t.Fatalf("compacted to %d, want %d", got, tc.wantRemTo)
			}
		})
	}
}

// When the host's stored bytes reach half its limit, the shard with the most
// stored bytes is asked for a snapshot first, though no shard is at its own
// trigger. Below half the limit, or with no host limit, nothing is asked.
func TestSnapshot_HostPressureAsksLargestShardFirst(t *testing.T) {
	stopC := make(chan struct{})
	defer close(stopC)
	ldb := newByteLogDB()
	p := newSnapshotPool(1, ldb, nil, nil, nil, stopC, nil)
	var nodes []*Node
	for id, bytes := range map[uint64]uint64{1: 100, 2: 300, 3: 200} {
		cfg := config.Config{ShardID: id, ReplicaID: 1}
		n := NewNode(nil, nil, nil, cfg, nil, "", nil)
		n.lastApplied.Store(5)
		ldb.setBytes(id, bytes)
		nodes = append(nodes, n)
	}
	p.nodes = func() []*Node { return nodes }

	if p.maybeSnapshotForHost() {
		t.Fatal("snapshot requested with no host limit")
	}
	p.hostLogBytesLimit = 1202 // half is 601; the host holds 600
	if p.maybeSnapshotForHost() {
		t.Fatal("snapshot requested below half the host limit")
	}
	p.hostLogBytesLimit = 1200
	if !p.maybeSnapshotForHost() {
		t.Fatal("no snapshot requested at half the host limit")
	}
	req, ok := takeRequest(p)
	if !ok || req.shardID != 2 || !req.byteTriggered {
		t.Fatalf("request for shard %d (queued %v), want a byte-triggered request for shard 2", req.shardID, ok)
	}
}

// newHostPressurePool returns an unstarted pool with the given workers, over
// one shard for each entry of bytes (shard ID to stored bytes).
func newHostPressurePool(t *testing.T, workers int, bytes map[uint64]uint64) (*snapshotPool, *byteLogDB, map[uint64]*Node) {
	t.Helper()
	stopC := make(chan struct{})
	t.Cleanup(func() { close(stopC) })
	ldb := newByteLogDB()
	p := newSnapshotPool(workers, ldb, nil, nil, nil, stopC, nil)
	nodes := make(map[uint64]*Node, len(bytes))
	var list []*Node
	for id, n := range bytes {
		node := NewNode(nil, nil, nil, config.Config{ShardID: id, ReplicaID: 1}, nil, "", nil)
		node.lastApplied.Store(5)
		ldb.setBytes(id, n)
		nodes[id] = node
		list = append(list, node)
	}
	p.nodes = func() []*Node { return list }
	return p, ldb, nodes
}

// takeHostRequests empties the unstarted pool's queue and returns the shards
// asked, in order. Their saves stay in flight.
func takeHostRequests(t *testing.T, p *snapshotPool) []uint64 {
	t.Helper()
	var shards []uint64
	for {
		req, ok := takeRequest(p)
		if !ok {
			return shards
		}
		if !req.save || !req.byteTriggered || !req.hostTriggered {
			t.Fatalf("request %+v, want a host-triggered save", req)
		}
		shards = append(shards, req.shardID)
	}
}

// One call of the host trigger asks several shards, the largest first: as many
// as bring the host below half its limit, and no more than the snapshot pool
// has room for. Below half the limit it asks none.
func TestHostPressure_AsksSeveralShardsPerTick(t *testing.T) {
	t.Run("largest first until the host is below half", func(t *testing.T) {
		p, ldb, nodes := newHostPressurePool(t, 8, map[uint64]uint64{
			1: 100, 2: 600, 3: 300, 4: 500, 5: 200, 6: 400, 7: 1000,
		})
		nodes[7].cfg.SnapshotLogBytes = config.NoLimit // the largest, but passed over
		p.hostLogBytesLimit = 5000                     // half is 2500; the host holds 3100
		if !p.maybeSnapshotForHost() {
			t.Fatal("no snapshot requested above half the host limit")
		}
		// 3100 - 600 is still half the limit, so a second shard is asked.
		if got, want := takeHostRequests(t, p), []uint64{2, 4}; !slices.Equal(got, want) {
			t.Fatalf("asked shards %v, want %v", got, want)
		}

		// The saves that still run bring the host below half once they end.
		if p.maybeSnapshotForHost() {
			t.Fatalf("asked shards %v while the running saves free enough", takeHostRequests(t, p))
		}

		// From three quarters of the limit on they do not count: a save that
		// hangs must not keep the other shards from freeing the host.
		ldb.setBytes(1, 800)
		if !p.maybeSnapshotForHost() {
			t.Fatal("running saves keep the host from asking at three quarters of its limit")
		}
		if got, want := takeHostRequests(t, p), []uint64{1, 6, 3}; !slices.Equal(got, want) {
			t.Fatalf("asked shards %v, want %v", got, want)
		}
	})

	t.Run("room left for other requests", func(t *testing.T) {
		bytes := make(map[uint64]uint64)
		for id := uint64(1); id <= 10; id++ {
			bytes[id] = id * 100
		}
		p, _, nodes := newHostPressurePool(t, 8, bytes)
		p.hostLogBytesLimit = 2 // every shard would have to be asked
		if !p.maybeSnapshotForHost() {
			t.Fatal("no snapshot requested above half the host limit")
		}
		if p.maybeSnapshotForHost() {
			t.Fatal("asked again with the host's share of the queue in use")
		}
		if err := p.requestRecovery(1, 1, nodes[1]); err != nil {
			t.Fatalf("recovery refused after the host asked: %v", err)
		}
		if err := p.requestSnapshot(snapshotRequest{shardID: 2, replicaID: 1, node: nodes[2], save: true}); err != nil {
			t.Fatalf("requested snapshot refused after the host asked: %v", err)
		}
		var got []uint64
		for range 6 {
			req, _ := takeRequest(p)
			got = append(got, req.shardID)
		}
		if want := []uint64{10, 9, 8, 7, 6, 5}; !slices.Equal(got, want) {
			t.Fatalf("asked shards %v, want %v", got, want)
		}
	})

	t.Run("smallest pool keeps a slot free", func(t *testing.T) {
		p, _, nodes := newHostPressurePool(t, 2, map[uint64]uint64{1: 100, 2: 200, 3: 300})
		p.hostLogBytesLimit = 2
		if !p.maybeSnapshotForHost() {
			t.Fatal("no snapshot requested above half the host limit")
		}
		if err := p.requestRecovery(1, 1, nodes[1]); err != nil {
			t.Fatalf("recovery refused after the host asked: %v", err)
		}
	})

	t.Run("nothing below half", func(t *testing.T) {
		p, _, _ := newHostPressurePool(t, 8, map[uint64]uint64{1: 100, 2: 200, 3: 300})
		p.hostLogBytesLimit = 1202 // half is 601; the host holds 600
		if allocs := testing.AllocsPerRun(10, func() {
			if p.maybeSnapshotForHost() {
				t.Fatal("snapshot requested below half the host limit")
			}
		}); allocs != 0 {
			t.Fatalf("%v allocations per call below half the host limit, want none", allocs)
		}
	})
}

// NewEngine gives the snapshot pool the host's log limit, so the host check
// can run; a limit of 0 or NoLimit leaves it off.
func TestSnapshot_EngineWiresHostLogLimit(t *testing.T) {
	for _, tc := range []struct {
		name  string
		limit uint64
		want  uint64
	}{
		{"set", 1 << 20, 1 << 20},
		{"zero", 0, 0},
		{"no limit", config.NoLimit, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := newTestHostConfig()
			cfg.MaxTotalInMemLogSize = tc.limit
			e := NewEngine(cfg, newByteLogDB(), newTestSender(), nil, nil, nil)
			if got := e.snapshots.hostLogBytesLimit; got != tc.want {
				t.Fatalf("host log limit %d, want %d", got, tc.want)
			}
		})
	}
}

// Unloading a shard removes its retry record, including one recorded by a
// snapshot that finishes while the unload runs.
func TestSnapshot_UnloadRemovesByteRetry(t *testing.T) {
	cfg := newTestHostConfig()
	cfg.NumWorkers = 1
	e := NewEngine(cfg, nil, newTestSender(), nil, nil, nil)
	p := e.snapshots
	nodeCfg := config.Config{ShardID: 7, ReplicaID: 1}
	nodeCfg.SetDefaults()
	node := NewNode(nil, nil, nil, nodeCfg, nil, "", nil)
	e.LoadNode(node)

	req := snapshotRequest{shardID: 7, replicaID: 1, node: node, save: true, byteTriggered: true}
	p.noteByteSnapshotOutcome(req, errors.New("save failed"))
	if !p.byteRetryPending(node) {
		t.Fatal("no retry recorded after a failed save")
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 100 {
			p.noteByteSnapshotOutcome(req, errors.New("save failed"))
		}
	}()
	e.UnloadNode(7)
	wg.Wait()

	p.byteRetryMu.Lock()
	_, ok := p.byteRetry[7]
	p.byteRetryMu.Unlock()
	if ok {
		t.Fatal("retry record kept after the shard unloaded")
	}
}
