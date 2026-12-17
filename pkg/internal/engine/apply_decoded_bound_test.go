package engine

import (
	"bytes"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// decodedHoldApplier records, at every Apply call, how many decoded payload
// bytes the whole committed batch holds, and the entries it is handed.
type decodedHoldApplier struct {
	mu      sync.Mutex
	batch   []proto.Entry
	maxHeld int
	calls   int
	indexes []uint64
	cmds    [][]byte
}

func (a *decodedHoldApplier) Apply(entries []proto.Entry, results []sm.Result) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.calls++
	held := 0
	for i := range a.batch {
		if a.batch[i].Type&proto.EntryCompressFlag == 0 {
			held += len(a.batch[i].Cmd)
		}
	}
	if held > a.maxHeld {
		a.maxHeld = held
	}
	for i := range entries {
		a.indexes = append(a.indexes, entries[i].Index)
		a.cmds = append(a.cmds, append([]byte(nil), entries[i].Cmd...))
		results[i] = sm.Result{Value: entries[i].Index}
	}
	return nil
}

// TestApplyDecodedBound_BatchAppliedInPartsInOrder checks that a committed
// batch whose decoded payloads exceed the worker's decoded batch bound is
// applied in parts, in log order, never holding more than the bound decoded
// at once, and that every entry is applied.
func TestApplyDecodedBound_BatchAppliedInPartsInOrder(t *testing.T) {
	const (
		bound      = 32 * 1024
		entrySize  = 10 * 1024
		entryCount = 20
	)
	entries := make([]proto.Entry, entryCount)
	want := make([][]byte, entryCount)
	for i := range entries {
		want[i] = bytes.Repeat([]byte(fmt.Sprintf("decoded-%02d-", i)), entrySize/len("decoded-00-"))
		entries[i] = proto.Entry{
			Index: uint64(6 + i), Term: 1, Type: proto.EntryCompressFlag,
			Cmd: snappy.Encode(nil, want[i]),
		}
	}
	if total := entryCount * len(want[0]); total <= bound {
		t.Fatalf("decoded total %d must exceed the bound %d", total, bound)
	}

	applyC := make(chan *applyItem, 4)
	applyPool := &sync.Pool{New: func() interface{} { return &applyItem{} }}
	var wg sync.WaitGroup
	stopC := make(chan struct{})
	t.Cleanup(func() { close(stopC) })

	cb := newTestCallback()
	aw := newApplyWorker(0, applyC, applyPool, 4, &wg, cb, nil, NewWorkSignal(1), stopC, nil)
	aw.decodedBatchLimit = bound

	app := &decodedHoldApplier{batch: entries}
	cfg := config.Config{ShardID: 1, ReplicaID: 1}
	cfg.SetDefaults()
	node := NewNode(nil, app, nil, cfg, nil, "", nil)
	node.SeedLastApplied(5, 1)

	go aw.run()

	node.commitPending.Store(true)
	item := applyPool.Get().(*applyItem)
	item.update = proto.Update{ShardID: 1, ReplicaID: 1, CommittedEntries: entries}
	item.node = node
	applyC <- item
	waitFor(t, 5*time.Second, time.Millisecond,
		"timed out waiting for the batch to be processed",
		func() bool { return !node.commitPending.Load() })

	if node.IsFailed() {
		t.Fatal("node must not fail on a batch of valid entries")
	}
	if got := cb.proposalFailedCount.Load(); got != 0 {
		t.Fatalf("OnProposalFailed calls = %d, want 0", got)
	}
	app.mu.Lock()
	defer app.mu.Unlock()
	if app.maxHeld > bound {
		t.Fatalf("batch held %d decoded bytes at once, want at most %d", app.maxHeld, bound)
	}
	if app.calls < 2 {
		t.Fatalf("Apply calls = %d, want the batch applied in parts", app.calls)
	}
	if len(app.indexes) != entryCount {
		t.Fatalf("applied %d entries, want %d", len(app.indexes), entryCount)
	}
	for i, idx := range app.indexes {
		if idx != uint64(6+i) {
			t.Fatalf("applied entry %d has index %d, want %d", i, idx, 6+i)
		}
		if !bytes.Equal(app.cmds[i], want[i]) {
			t.Fatalf("entry %d command differs from its decoded payload", idx)
		}
	}
	if la := node.lastApplied.Load(); la != uint64(5+entryCount) {
		t.Fatalf("lastApplied = %d, want %d", la, 5+entryCount)
	}
}
