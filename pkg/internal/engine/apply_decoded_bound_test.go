package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"runtime"
	"sync"
	"testing"
	"time"
	"weak"

	"github.com/golang/snappy"
	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/rsm"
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

// runDecodedBatch hands entries to an apply worker bounded at bound decoded
// bytes, for a node applying with app whose last applied entry is the one
// before the batch, and returns the node once the batch is processed. cb may be nil.
func runDecodedBatch(t *testing.T, app Applier, cb Callback, bound int, entries []proto.Entry) *Node {
	t.Helper()
	applyC := make(chan *applyItem, 4)
	applyPool := &sync.Pool{New: func() interface{} { return &applyItem{} }}
	var wg sync.WaitGroup
	stopC := make(chan struct{})
	t.Cleanup(func() { close(stopC) })

	aw := newApplyWorker(0, applyC, applyPool, 4, &wg, cb, nil, NewWorkSignal(1), stopC, nil)
	aw.decodedBatchLimit = bound

	cfg := config.Config{ShardID: 1, ReplicaID: 1}
	cfg.SetDefaults()
	node := NewNode(nil, app, nil, cfg, nil, "", nil)
	node.SeedLastApplied(entries[0].Index-1, 1)

	go aw.run()

	node.commitPending.Store(true)
	item := applyPool.Get().(*applyItem)
	item.update = proto.Update{ShardID: 1, ReplicaID: 1, CommittedEntries: entries}
	item.node = node
	applyC <- item
	waitFor(t, 5*time.Second, time.Millisecond,
		"timed out waiting for the batch to be processed",
		func() bool { return !node.commitPending.Load() })
	return node
}

// residentPayload is a command payload a user state machine was handed,
// held weakly so that a collection tells whether anything still holds it.
type residentPayload struct {
	p weak.Pointer[byte]
	n int
}

// residentSM is a user state machine that measures, at every Update, the
// decoded payload bytes resident for the committed batch: the batch's
// uncompressed commands plus every payload handed to an earlier Update that
// is still reachable. It retains none of the payloads itself.
type residentSM struct {
	mu      sync.Mutex
	batch   []proto.Entry
	seen    []residentPayload
	maxHeld int
	calls   int
	indexes []uint64
	cmds    [][]byte
}

func (r *residentSM) Update(_ context.Context, entries []sm.Entry, results []sm.Result) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	runtime.GC()
	held := 0
	for i := range r.batch {
		if r.batch[i].Type&proto.EntryCompressFlag == 0 {
			held += len(r.batch[i].Cmd)
		}
	}
	for _, s := range r.seen {
		if s.p.Value() != nil {
			held += s.n
		}
	}
	if held > r.maxHeld {
		r.maxHeld = held
	}
	for i := range entries {
		r.indexes = append(r.indexes, entries[i].Index)
		r.cmds = append(r.cmds, append([]byte(nil), entries[i].Cmd...))
		r.seen = append(r.seen, residentPayload{p: weak.Make(&entries[i].Cmd[0]), n: len(entries[i].Cmd)})
		results[i] = sm.Result{Value: entries[i].Index}
	}
	return nil
}

func (r *residentSM) Lookup(context.Context, interface{}) (interface{}, error) { return nil, nil }

func (r *residentSM) SaveSnapshot(context.Context, io.Writer, <-chan struct{}) error { return nil }

func (r *residentSM) RecoverFromSnapshot(context.Context, io.Reader, <-chan struct{}) error {
	return nil
}

func (r *residentSM) Close(context.Context) error { return nil }

// TestApplyDecodedBound_MixedBatchThroughRSM checks the decoded bound through
// the production state machine adapter, with a batch mixing compressed and
// uncompressed entries: while each part is applied, the part's decoded
// payloads, the uncompressed commands still to apply and anything the adapter
// retains of earlier parts together stay within the bound.
func TestApplyDecodedBound_MixedBatchThroughRSM(t *testing.T) {
	const (
		bound      = 64 * 1024
		entrySize  = 10 * 1024
		entryCount = 10
	)
	uncompressed := map[int]bool{3: true, 7: true}
	for _, zeroCopy := range []bool{false, true} {
		t.Run(fmt.Sprintf("zeroCopy=%v", zeroCopy), func(t *testing.T) {
			entries := make([]proto.Entry, entryCount)
			want := make([][]byte, entryCount)
			for i := range entries {
				want[i] = bytes.Repeat([]byte(fmt.Sprintf("decoded-%02d-", i)), entrySize/len("decoded-00-"))
				entries[i] = proto.Entry{Index: uint64(1 + i), Term: 1}
				if uncompressed[i] {
					entries[i].Cmd = append([]byte(nil), want[i]...)
				} else {
					entries[i].Type = proto.EntryCompressFlag
					entries[i].Cmd = snappy.Encode(nil, want[i])
				}
			}

			user := &residentSM{batch: entries}
			createFn := sm.NewCreateFunc(func(shardID, replicaID uint64) sm.StateMachine { return user })
			adapter, err := rsm.NewStateMachine(1, 1, createFn, t.TempDir(),
				proto.SessionPolicy{MaxTotalSessions: 16, MaxResponsesPerSession: 16}, nil, zeroCopy)
			if err != nil {
				t.Fatalf("NewStateMachine = %v", err)
			}
			t.Cleanup(func() { _ = adapter.Close() })

			node := runDecodedBatch(t, adapter, nil, bound, entries)
			if node.IsFailed() {
				t.Fatal("node must not fail on a batch of valid entries")
			}
			user.mu.Lock()
			defer user.mu.Unlock()
			if user.maxHeld > bound {
				t.Fatalf("batch held %d decoded bytes at once, want at most %d", user.maxHeld, bound)
			}
			if user.calls < 2 {
				t.Fatalf("Update calls = %d, want the batch applied in parts", user.calls)
			}
			if len(user.indexes) != entryCount {
				t.Fatalf("applied %d entries, want %d", len(user.indexes), entryCount)
			}
			for i, idx := range user.indexes {
				if idx != uint64(1+i) || !bytes.Equal(user.cmds[i], want[i]) {
					t.Fatalf("applied entry %d is index %d with a different command", i, idx)
				}
			}
			if la := node.lastApplied.Load(); la != entryCount {
				t.Fatalf("lastApplied = %d, want %d", la, entryCount)
			}
		})
	}
}

// failPartApplier applies every part handed to it until call failOn, which
// fails without applying anything. failOn 0 never fails.
type failPartApplier struct {
	mu     sync.Mutex
	failOn int
	calls  int
}

var errPartApply = errors.New("part apply failed")

func (a *failPartApplier) Apply(entries []proto.Entry, results []sm.Result) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.calls++
	if a.calls == a.failOn {
		return errPartApply
	}
	for i := range entries {
		results[i] = sm.Result{Value: entries[i].Index}
	}
	return nil
}

// TestApplyDecodedBound_LaterPartFails checks a batch whose first part is
// applied and whose second part fails, to apply or to decode: the first
// part's proposals are answered with their results, only the unapplied
// remainder is failed, the applied markers name the first part's last entry
// and the shard is failed.
func TestApplyDecodedBound_LaterPartFails(t *testing.T) {
	const (
		bound      = 32 * 1024
		entrySize  = 10 * 1024
		entryCount = 10
		partLen    = 3 // entries of the first part: 3 * entrySize <= bound
	)
	for _, tc := range []struct {
		name    string
		failOn  int  // Apply call that fails, 0 for none
		corrupt bool // the second part's first entry does not decode
		wantErr error
	}{
		{name: "apply error", failOn: 2, wantErr: errPartApply},
		{name: "decode error", corrupt: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entries := make([]proto.Entry, entryCount)
			for i := range entries {
				payload := bytes.Repeat([]byte{byte('a' + i)}, entrySize)
				entries[i] = proto.Entry{
					Index: uint64(6 + i), Term: uint64(2 + i/2), Type: proto.EntryCompressFlag,
					Cmd: snappy.Encode(nil, payload),
				}
			}
			if tc.corrupt {
				// A valid length header declaring the decoded length, then a
				// truncated body: the size checks pass, decoding fails.
				enc := entries[partLen].Cmd
				entries[partLen].Cmd = enc[:len(enc)/2]
			}
			lastOfPart := entries[partLen-1]

			cb := newTestCallback()
			app := &failPartApplier{failOn: tc.failOn}
			node := runDecodedBatch(t, app, cb, bound, entries)

			applied := cb.getAppliedCalls()
			if len(applied) != 1 || len(applied[0].entries) != partLen {
				t.Fatalf("OnApplied calls = %+v, want one call with the first %d entries", applied, partLen)
			}
			for i, e := range applied[0].entries {
				if e.Index != uint64(6+i) || applied[0].results[i].Value != e.Index {
					t.Fatalf("applied entry %d = index %d result %d, want index %d with its result",
						i, e.Index, applied[0].results[i].Value, 6+i)
				}
			}
			failed := cb.getProposalFailedCalls()
			if len(failed) != 1 || len(failed[0].entries) != entryCount-partLen {
				t.Fatalf("OnProposalFailed calls = %d, want one call with the %d unapplied entries",
					len(failed), entryCount-partLen)
			}
			for i, e := range failed[0].entries {
				if want := uint64(6 + partLen + i); e.Index != want {
					t.Fatalf("failed entry %d has index %d, want %d", i, e.Index, want)
				}
			}
			var applyErr *ApplyError
			if !errors.As(failed[0].err, &applyErr) {
				t.Fatalf("failure error = %v, want an *ApplyError", failed[0].err)
			}
			if tc.wantErr != nil && !errors.Is(applyErr.Err, tc.wantErr) {
				t.Fatalf("failure cause = %v, want %v", applyErr.Err, tc.wantErr)
			}
			var decErr *raft.DecompressError
			if tc.corrupt && !errors.As(applyErr.Err, &decErr) {
				t.Fatalf("failure cause = %v, want a *raft.DecompressError", applyErr.Err)
			}
			if la, lt := node.lastApplied.Load(), node.lastAppliedTerm.Load(); la != lastOfPart.Index || lt != lastOfPart.Term {
				t.Fatalf("applied markers = (%d, %d), want (%d, %d)", la, lt, lastOfPart.Index, lastOfPart.Term)
			}
			if !node.IsFailed() {
				t.Fatal("shard must be failed after a later part fails")
			}
			if n := len(cb.getShardFailedCalls()); n != 1 {
				t.Fatalf("OnShardFailed calls = %d, want 1", n)
			}
		})
	}
}
