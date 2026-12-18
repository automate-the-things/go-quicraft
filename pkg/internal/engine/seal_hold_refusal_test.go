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

package engine

import (
	"errors"
	"fmt"
	"os"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// testRefusal is a store's refusal of one shard's update. shard is the
// shard it names; zero names none, as a custom LogDB may.
type testRefusal struct{ shard uint64 }

func (e *testRefusal) Error() string {
	return "test: hard state refused for shard " + strconv.FormatUint(e.shard, 10)
}

func (e *testRefusal) RefusedShard() uint64 { return e.shard }

// refusingLogDB refuses every SaveState that carries refusedShard and
// records the shards of every SaveState call.
type refusingLogDB struct {
	*testLogDB
	refusedShard uint64
	named        bool

	callsMu sync.Mutex
	calls   [][]uint64
}

func (db *refusingLogDB) SaveState(updates []logdb.Update) error {
	shards := make([]uint64, 0, len(updates))
	refuse := false
	for _, u := range updates {
		shards = append(shards, u.ShardID)
		refuse = refuse || u.ShardID == db.refusedShard
	}
	db.callsMu.Lock()
	db.calls = append(db.calls, shards)
	db.callsMu.Unlock()
	if refuse {
		named := uint64(0)
		if db.named {
			named = db.refusedShard
		}
		return fmt.Errorf("store: %w", &testRefusal{shard: named})
	}
	return db.testLogDB.SaveState(updates)
}

func (db *refusingLogDB) savedShards() map[uint64]int {
	db.mu.Lock()
	defer db.mu.Unlock()
	out := make(map[uint64]int)
	for _, u := range db.saved {
		out[u.ShardID]++
	}
	return out
}

func (db *refusingLogDB) callLog() string {
	db.callsMu.Lock()
	defer db.callsMu.Unlock()
	return fmt.Sprint(db.calls)
}

// A batch refusal that names its shard takes that shard out: it fails and
// is not submitted again, and the rest is saved. A refusal that names no
// shard saves each update once on its own, and only the refused one fails.
// The last call is shard 2's piggyback save of the commit its batch reached.
func TestShardRefusal_Batch(t *testing.T) {
	tests := []struct {
		name      string
		named     bool
		wantCalls string
	}{
		{name: "named shard", named: true, wantCalls: "[[1 2] [2] [2]]"},
		{name: "no shard named", named: false, wantCalls: "[[1 2] [1] [2] [2]]"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db := &refusingLogDB{testLogDB: newTestLogDB(), refusedShard: 1, named: tt.named}
			w := newRealWALWorker(t, db, nil)
			nodeA, uA := newLeaderNode(t, 1)
			nodeB, uB := newLeaderNode(t, 2)

			w.process([]*Node{nodeA, nodeB}, []proto.Update{uA, uB})

			if got := db.callLog(); got != tt.wantCalls {
				t.Fatalf("SaveState calls %s, want %s", got, tt.wantCalls)
			}
			if !nodeA.IsFailed() || nodeA.commitPending.Load() {
				t.Fatalf("refused shard failed=%v commitPending=%v, want failed and released",
					nodeA.IsFailed(), nodeA.commitPending.Load())
			}
			if nodeB.IsFailed() {
				t.Fatal("shard 2 failed with shard 1's refusal")
			}
			if n := w.cb.shardFailedCount.Load(); n != 1 {
				t.Fatalf("%d shard(s) failed, want 1", n)
			}
			if n := w.retries.Load(); n != 0 {
				t.Fatalf("the refusal was retried %d time(s), want none", n)
			}
			saved := db.savedShards()
			if saved[1] != 0 || saved[2] != 2 {
				t.Fatalf("saved updates per shard %v, want shard 2's batch and piggyback, shard 1 never", saved)
			}
		})
	}
}

// A refusal of the piggyback's hard state fails the shard as a refused
// batch save does: one attempt, no ordered message sent or requeued,
// nothing forwarded to apply.
func TestShardRefusal_PiggybackFailsShard(t *testing.T) {
	ldb := newTestLogDB()
	sender := newTestSender()
	cw, applyC := newPiggybackCommitWorker(t, ldb, sender)
	var retries int
	cw.retryHookForTest = func(int) { retries++ }

	peer, lr := newPiggybackFollower(t, ldb, 1, 1)
	cfg := config.Config{ShardID: 1, ReplicaID: 1}
	cfg.SetDefaults()
	node := NewNode(peer, newTestApplier(newTestSM()), lr, cfg, nil, "", nil)

	// Entries 1-3 durable, then committed, and a vote granted at term 2:
	// the piggyback carries committed entries, the hard state and an
	// ordered RequestVoteResp.
	replicateTo(t, peer, 0, 0, 0, []proto.Entry{
		{Index: 1, Term: 1, Cmd: []byte("a")},
		{Index: 2, Term: 1, Cmd: []byte("b")},
		{Index: 3, Term: 1, Cmd: []byte("c")},
	})
	saveCycle, err := peer.GetUpdate(true, 0)
	if err != nil {
		t.Fatalf("GetUpdate (cycle 1): %v", err)
	}
	node.commitPending.Store(true)
	cw.batch = append(cw.batch[:0], saveCycle)
	cw.batchNodes = []*Node{node}
	cw.processBatch()
	node.commitPending.Store(true)
	replicateTo(t, peer, 3, 1, 3, nil)
	if err := peer.Handle(proto.Message{
		Type: proto.RequestVote, ShardID: 1, From: 3, To: 1,
		Term: 2, LogIndex: 3, LogTerm: 1, Hint: 3,
	}); err != nil {
		t.Fatalf("Handle(RequestVote): %v", err)
	}
	piggyback, err := peer.GetPiggybackUpdate(node.lastApplied.Load())
	if err != nil {
		t.Fatalf("GetPiggybackUpdate: %v", err)
	}
	if len(piggyback.CommittedEntries) == 0 || piggyback.State.Vote != 3 {
		t.Fatalf("fixture: piggyback committed=%d state=%+v, want entries and vote 3",
			len(piggyback.CommittedEntries), piggyback.State)
	}

	refusing := &refusingLogDB{testLogDB: ldb, refusedShard: 1, named: true}
	cw.logdb = refusing
	savedBefore := ldb.saveCount.Load()
	sentBefore := len(sender.sentMessages())

	if !cw.executePiggyback(node, piggyback) {
		t.Fatal("executePiggyback reported shutdown")
	}
	if !node.IsFailed() || node.commitPending.Load() {
		t.Fatalf("refused piggyback: failed=%v commitPending=%v, want failed and released",
			node.IsFailed(), node.commitPending.Load())
	}
	if got := refusing.callLog(); got != "[[1]]" {
		t.Fatalf("SaveState calls %s, want one attempt", got)
	}
	if retries != 0 {
		t.Fatalf("the refusal was retried %d time(s), want none", retries)
	}
	if ldb.saveCount.Load() != savedBefore {
		t.Fatal("the refused piggyback hard state reached the store")
	}
	for _, m := range sender.sentMessages()[sentBefore:] {
		if !proto.IsFreeOrderMessage(m.Type) {
			t.Fatalf("ordered %v left the replica after the refusal", m.Type)
		}
	}
	select {
	case ai := <-applyC:
		t.Fatalf("refused piggyback forwarded %d entries to apply", len(ai.update.CommittedEntries))
	default:
	}
	// The shard is latched: the step worker never offers it again, so the
	// withheld vote must not be handed back to the peer either.
	again, err := peer.GetUpdate(true, node.lastApplied.Load())
	if err != nil {
		t.Fatalf("GetUpdate: %v", err)
	}
	for _, m := range again.Messages {
		if m.Type == proto.RequestVoteResp {
			t.Fatal("the vote owed to the refused write was requeued")
		}
	}
}

// joiningLogDB refuses a SaveState that carries a shard of refused or of
// sealed with one cause per such shard, joined into one error: a
// testRefusal naming the shard, errTestSealed, or both.
type joiningLogDB struct {
	*testLogDB
	refused, sealed map[uint64]bool
}

func (db *joiningLogDB) SaveState(updates []logdb.Update) error {
	var errs []error
	for _, u := range updates {
		if db.refused[u.ShardID] {
			errs = append(errs, fmt.Errorf("shard %d: %w", u.ShardID, &testRefusal{shard: u.ShardID}))
		}
		if db.sealed[u.ShardID] {
			errs = append(errs, fmt.Errorf("shard %d: %w", u.ShardID, errTestSealed))
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("store: %w", errors.Join(errs...))
	}
	return db.testLogDB.SaveState(updates)
}

// refusalShards returns the shards named by every testRefusal in err's
// tree, joined errors included.
func refusalShards(err error) []uint64 {
	var out []uint64
	var walk func(error)
	walk = func(e error) {
		if r, ok := e.(*testRefusal); ok {
			out = append(out, r.shard)
		}
		switch u := e.(type) {
		case interface{ Unwrap() []error }:
			for _, c := range u.Unwrap() {
				walk(c)
			}
		case interface{ Unwrap() error }:
			if c := u.Unwrap(); c != nil {
				walk(c)
			}
		}
	}
	walk(err)
	return out
}

// A joined SaveState error is taken apart: each refused shard fails with its
// own refusal and with no other shard's cause, a refusal is never read as
// sealed even when a sealed refusal is joined to it, and a shard refused
// only as sealed is held.
func TestShardRefusal_JoinedError(t *testing.T) {
	tests := []struct {
		name            string
		shards          []uint64
		refused, sealed map[uint64]bool
		wantHeld        map[uint64]bool
	}{
		{name: "two refusals", shards: []uint64{1, 2, 3},
			refused: map[uint64]bool{1: true, 2: true}},
		{name: "refusal and sealed", shards: []uint64{1, 2},
			refused: map[uint64]bool{1: true}, sealed: map[uint64]bool{2: true},
			wantHeld: map[uint64]bool{2: true}},
		{name: "batch of one refused and sealed", shards: []uint64{1},
			refused: map[uint64]bool{1: true}, sealed: map[uint64]bool{1: true}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db := &joiningLogDB{testLogDB: newTestLogDB(), refused: tt.refused, sealed: tt.sealed}
			w := newRealWALWorker(t, db, nil)
			w.cw.sealHold = SealHold{
				IsSealed:  func(err error) bool { return errors.Is(err, errTestSealed) },
				UnsealedC: func(uint64) <-chan struct{} { return make(chan struct{}) },
			}
			nodes := make([]*Node, 0, len(tt.shards))
			updates := make([]proto.Update, 0, len(tt.shards))
			for _, id := range tt.shards {
				n, u := newLeaderNode(t, id)
				nodes = append(nodes, n)
				updates = append(updates, u)
			}

			w.process(nodes, updates)

			for i, id := range tt.shards {
				n := nodes[i]
				if n.IsFailed() != tt.refused[id] {
					t.Fatalf("shard %d failed=%v, want %v", id, n.IsFailed(), tt.refused[id])
				}
				if n.sealHeld.Load() != tt.wantHeld[id] {
					t.Fatalf("shard %d held as sealed=%v, want %v", id, n.sealHeld.Load(), tt.wantHeld[id])
				}
			}
			w.cb.mu.Lock()
			calls := append([]shardFailedCall(nil), w.cb.shardFailedCalls...)
			w.cb.mu.Unlock()
			if len(calls) != len(tt.refused) {
				t.Fatalf("%d shard(s) failed, want %d", len(calls), len(tt.refused))
			}
			for _, c := range calls {
				if got := fmt.Sprint(refusalShards(c.err)); got != fmt.Sprint([]uint64{c.shardID}) {
					t.Fatalf("shard %d failed with the refusals of shards %s, want its own alone: %v", c.shardID, got, c.err)
				}
				if errors.Is(c.err, errTestSealed) {
					t.Fatalf("shard %d failed with a sealed cause joined to its refusal: %v", c.shardID, c.err)
				}
			}
			if n := w.retries.Load(); n != 0 {
				t.Fatalf("the refusals were retried %d time(s), want none", n)
			}
		})
	}
}

// namingJoin is a refusal that names one shard and joins the refusals of
// several, as a LogDB wrapper may: its own RefusedShard is the first shard,
// its Unwrap the joined causes.
type namingJoin struct {
	shard uint64
	errs  []error
}

func (e *namingJoin) Error() string        { return errors.Join(e.errs...).Error() }
func (e *namingJoin) RefusedShard() uint64 { return e.shard }
func (e *namingJoin) Unwrap() []error      { return e.errs }

// namingJoinLogDB refuses a batch that carries a refused shard with one
// namingJoin naming the first refused shard, and records every call.
type namingJoinLogDB struct {
	*testLogDB
	refused map[uint64]bool
	// name, when set, is the shard the wrapper names instead of the first
	// refused one, and kind, when set, is joined first as the wrapper's
	// own error kind.
	name uint64
	kind error

	callsMu sync.Mutex
	calls   [][]uint64
}

func (db *namingJoinLogDB) SaveState(updates []logdb.Update) error {
	shards := make([]uint64, 0, len(updates))
	var errs []error
	var named uint64
	for _, u := range updates {
		shards = append(shards, u.ShardID)
		if db.refused[u.ShardID] {
			if named == 0 {
				named = u.ShardID
			}
			errs = append(errs, &testRefusal{shard: u.ShardID})
		}
	}
	db.callsMu.Lock()
	db.calls = append(db.calls, shards)
	db.callsMu.Unlock()
	if len(errs) > 0 {
		if db.name != 0 {
			named = db.name
		}
		if db.kind != nil {
			errs = append([]error{db.kind}, errs...)
		}
		return fmt.Errorf("store: %w", &namingJoin{shard: named, errs: errs})
	}
	return db.testLogDB.SaveState(updates)
}

// refusalFor looks through a refusal that names one shard but joins the
// refusals of several: each shard gets its own refusal, and a shard named
// only inside the wrapper is found too.
func TestRefusalFor_NamingJoin(t *testing.T) {
	r1, r2 := &testRefusal{shard: 1}, &testRefusal{shard: 2}
	err := fmt.Errorf("store: %w", &namingJoin{shard: 1, errs: []error{r1, r2}})
	if got := refusalFor(err, 1); got != r1 {
		t.Fatalf("refusalFor(1) = %v, want shard 1's own refusal", got)
	}
	if got := refusalFor(err, 2); got != r2 {
		t.Fatalf("refusalFor(2) = %v, want shard 2's own refusal", got)
	}
	if got := refusalFor(err, 3); got != nil {
		t.Fatalf("refusalFor(3) = %v, want nil", got)
	}
	// A wrapper that names a shard none of its causes names, and carries
	// another shard's refusal, gives that shard a refusal of its own.
	lone := &namingJoin{shard: 4, errs: []error{r2}}
	if got := refusalFor(lone, 4); got == nil || got == error(lone) || errors.Is(got, r2) {
		t.Fatalf("refusalFor(4) = %v, want a refusal of shard 4's own", got)
	}
}

// errTestRefusalKind is the error kind a test refusal wrapper carries, as
// the store's regression error carries its sentinel.
var errTestRefusalKind = errors.New("test: refusal kind")

// A wrapper that names shard 1 and carries shard 2's refusal: shard 1 gets
// a refusal that names it, keeps the wrapper's kind and holds nothing of
// shard 2's; shard 2 gets its own; a wrapper that carries no other shard's
// refusal is returned as it is.
func TestRefusalFor_WrapperOwnCause(t *testing.T) {
	r2 := &testRefusal{shard: 2}
	w := fmt.Errorf("store: %w", &namingJoin{shard: 1, errs: []error{errTestRefusalKind, r2}})
	got := refusalFor(w, 1)
	if got == nil {
		t.Fatal("refusalFor(1) = nil, want shard 1's refusal")
	}
	r, ok := got.(shardRefusal)
	if !ok || r.RefusedShard() != 1 {
		t.Fatalf("refusalFor(1) = %v (%T), want a refusal naming shard 1", got, got)
	}
	if !errors.Is(got, errTestRefusalKind) {
		t.Fatalf("refusalFor(1) = %v, want errors.Is the wrapper's kind", got)
	}
	if strings.Contains(got.Error(), r2.Error()) {
		t.Fatalf("refusalFor(1).Error() = %q, carries shard 2's refusal", got.Error())
	}
	var tr *testRefusal
	if errors.As(got, &tr) {
		t.Fatalf("refusalFor(1) holds the refusal of shard %d", tr.shard)
	}
	if errors.Is(got, r2) {
		t.Fatal("refusalFor(1) is shard 2's refusal")
	}
	if got := refusalFor(w, 2); got != r2 {
		t.Fatalf("refusalFor(2) = %v, want shard 2's own refusal", got)
	}
	alone := &namingJoin{shard: 3, errs: []error{errTestRefusalKind}}
	if got := refusalFor(alone, 3); got != error(alone) {
		t.Fatalf("refusalFor(3) = %v, want the wrapper as it is", got)
	}
}

// TestRefusalFor_WrapperKeepsWrappedKinds checks that a wrapper's named shard
// keeps every error of the wrapper's tree that holds no other shard's
// refusal whole: a wrapped *os.PathError around ENOSPC still matches
// errors.Is and errors.As, and shard 2's refusal is not carried.
func TestRefusalFor_WrapperKeepsWrappedKinds(t *testing.T) {
	r2 := &testRefusal{shard: 2}
	pe := fmt.Errorf("wal: %w", &os.PathError{Op: "write", Path: "/wal/seg", Err: syscall.ENOSPC})
	w := &namingJoin{shard: 1, errs: []error{r2, pe}}
	got := refusalFor(w, 1)
	if got == nil {
		t.Fatal("refusalFor(1) = nil, want shard 1's refusal")
	}
	if r, ok := got.(shardRefusal); !ok || r.RefusedShard() != 1 {
		t.Fatalf("refusalFor(1) = %v (%T), want a refusal naming shard 1", got, got)
	}
	if !errors.Is(got, syscall.ENOSPC) {
		t.Fatalf("refusalFor(1) = %v, want errors.Is ENOSPC", got)
	}
	if !errors.Is(got, pe) {
		t.Fatalf("refusalFor(1) = %v, want errors.Is the wrapped error itself", got)
	}
	var p *os.PathError
	if !errors.As(got, &p) || p.Path != "/wal/seg" {
		t.Fatalf("refusalFor(1) = %v, want errors.As *os.PathError", got)
	}
	if strings.Contains(got.Error(), r2.Error()) {
		t.Fatalf("refusalFor(1).Error() = %q, carries shard 2's refusal", got.Error())
	}
	var tr *testRefusal
	if errors.As(got, &tr) {
		t.Fatalf("refusalFor(1) holds the refusal of shard %d", tr.shard)
	}
}

// TestRefusalFor_WrapperKeepsKindsInMixedBranch checks that the filter
// descends through a single-error wrapper around a join that holds both an
// error of the named shard's own and another shard's refusal: the own error
// is kept whole, and the other refusal and its text are not carried.
func TestRefusalFor_WrapperKeepsKindsInMixedBranch(t *testing.T) {
	r2 := &testRefusal{shard: 2}
	pe := fmt.Errorf("wal: %w", &os.PathError{Op: "write", Path: "/wal/seg", Err: syscall.ENOSPC})
	mixed := fmt.Errorf("batch: %w", errors.Join(pe, r2))
	w := &namingJoin{shard: 1, errs: []error{mixed}}
	got := refusalFor(w, 1)
	if got == nil {
		t.Fatal("refusalFor(1) = nil, want shard 1's refusal")
	}
	if r, ok := got.(shardRefusal); !ok || r.RefusedShard() != 1 {
		t.Fatalf("refusalFor(1) = %v (%T), want a refusal naming shard 1", got, got)
	}
	if !errors.Is(got, syscall.ENOSPC) {
		t.Fatalf("refusalFor(1) = %v, want errors.Is ENOSPC", got)
	}
	if !errors.Is(got, pe) {
		t.Fatalf("refusalFor(1) = %v, want errors.Is the wrapped error itself", got)
	}
	var p *os.PathError
	if !errors.As(got, &p) || p.Path != "/wal/seg" {
		t.Fatalf("refusalFor(1) = %v, want errors.As *os.PathError", got)
	}
	if strings.Contains(got.Error(), r2.Error()) {
		t.Fatalf("refusalFor(1).Error() = %q, carries shard 2's refusal", got.Error())
	}
	var tr *testRefusal
	if errors.As(got, &tr) {
		t.Fatalf("refusalFor(1) holds the refusal of shard %d", tr.shard)
	}
	if errors.Is(got, r2) {
		t.Fatal("refusalFor(1) is shard 2's refusal")
	}
	if got := refusalFor(w, 2); got != r2 {
		t.Fatalf("refusalFor(2) = %v, want shard 2's own refusal", got)
	}
}

// isNamingJoin is a namingJoin with an Is method of its own.
type isNamingJoin struct{ namingJoin }

var errTestIsKind = errors.New("test: is kind")

// Is matches errTestIsKind.
func (e *isNamingJoin) Is(target error) bool { return target == errTestIsKind }

// TestRefusalFor_OwnRefusalHoldsNoWrapper checks that the refusal a wrapper's
// named shard gets holds no reference to the wrapper or to another shard's
// refusal, not even through a method value of the wrapper's Is.
func TestRefusalFor_OwnRefusalHoldsNoWrapper(t *testing.T) {
	r2 := &testRefusal{shard: 2}
	w := &isNamingJoin{namingJoin{shard: 1, errs: []error{errTestRefusalKind, r2}}}
	got := refusalFor(w, 1)
	own, ok := got.(*ownRefusal)
	if !ok {
		t.Fatalf("refusalFor(1) = %v (%T), want an *ownRefusal", got, got)
	}
	if len(own.kinds) != 1 || own.kinds[0] != errTestRefusalKind {
		t.Fatalf("ownRefusal kinds = %v, want only the wrapper's kind", own.kinds)
	}
	if errors.Is(got, errTestIsKind) {
		t.Fatal("refusalFor(1) matches errTestIsKind, which only the wrapper's Is matches")
	}
	banned := map[uintptr]string{
		reflect.ValueOf(w).Pointer():  "the wrapper",
		reflect.ValueOf(r2).Pointer(): "shard 2's refusal",
	}
	seen := map[uintptr]bool{}
	var walk func(v reflect.Value, path string)
	walk = func(v reflect.Value, path string) {
		switch v.Kind() {
		case reflect.Func:
			if !v.IsNil() {
				t.Fatalf("%s is a func value, which may hold the wrapper", path)
			}
		case reflect.Interface:
			if !v.IsNil() {
				walk(v.Elem(), path)
			}
		case reflect.Pointer:
			if v.IsNil() {
				return
			}
			ptr := v.Pointer()
			if what, bad := banned[ptr]; bad {
				t.Fatalf("%s refers to %s", path, what)
			}
			if seen[ptr] {
				return
			}
			seen[ptr] = true
			walk(v.Elem(), path)
		case reflect.Struct:
			for i := range v.NumField() {
				walk(v.Field(i), path+"."+v.Type().Field(i).Name)
			}
		case reflect.Slice, reflect.Array:
			for i := range v.Len() {
				walk(v.Index(i), path+"["+strconv.Itoa(i)+"]")
			}
		case reflect.Map:
			t.Fatalf("%s is a map, not expected in an ownRefusal", path)
		}
	}
	walk(reflect.ValueOf(own), "ownRefusal")
}

// A batch refused by a wrapper that names shard 1 and carries the refusal
// of shard 2: each fails with its own cause, neither is submitted again,
// and shard 3 is saved.
func TestShardRefusal_WrapperOwnCauseNotResubmitted(t *testing.T) {
	db := &namingJoinLogDB{testLogDB: newTestLogDB(), refused: map[uint64]bool{2: true}, name: 1, kind: errTestRefusalKind}
	w := newRealWALWorker(t, db, nil)
	shards := []uint64{1, 2, 3}
	nodes := make([]*Node, 0, len(shards))
	updates := make([]proto.Update, 0, len(shards))
	for _, id := range shards {
		n, u := newLeaderNode(t, id)
		nodes = append(nodes, n)
		updates = append(updates, u)
	}

	w.process(nodes, updates)

	for i, id := range shards {
		if want := id != 3; nodes[i].IsFailed() != want {
			t.Fatalf("shard %d failed=%v, want %v", id, nodes[i].IsFailed(), want)
		}
	}
	w.cb.mu.Lock()
	calls := append([]shardFailedCall(nil), w.cb.shardFailedCalls...)
	w.cb.mu.Unlock()
	if len(calls) != 2 {
		t.Fatalf("%d shard(s) failed, want 2", len(calls))
	}
	for _, c := range calls {
		var r shardRefusal
		if !errors.As(c.err, &r) || r.RefusedShard() != c.shardID {
			t.Fatalf("shard %d failed with %v, want a refusal naming it", c.shardID, c.err)
		}
		var want []uint64
		if c.shardID == 2 {
			want = []uint64{2}
		}
		if got := fmt.Sprint(refusalShards(c.err)); got != fmt.Sprint(want) {
			t.Fatalf("shard %d failed with the refusals of shards %s, want %v: %v", c.shardID, got, want, c.err)
		}
	}
	db.callsMu.Lock()
	saveCalls := append([][]uint64(nil), db.calls...)
	db.callsMu.Unlock()
	log := fmt.Sprint(saveCalls)
	for _, call := range saveCalls[1:] {
		for _, id := range call {
			if id != 3 {
				t.Fatalf("shard %d was submitted again after its refusal: calls %s", id, log)
			}
		}
	}
	assertShardSaved(t, db.testLogDB, 3)
}

// A batch refused by one wrapper that names shard 1 and joins the refusals
// of shards 1 and 2: both fail, each with its own refusal, neither is
// submitted again, and shard 3 is saved.
func TestShardRefusal_NamingJoinNotResubmitted(t *testing.T) {
	db := &namingJoinLogDB{testLogDB: newTestLogDB(), refused: map[uint64]bool{1: true, 2: true}}
	w := newRealWALWorker(t, db, nil)
	shards := []uint64{1, 2, 3}
	nodes := make([]*Node, 0, len(shards))
	updates := make([]proto.Update, 0, len(shards))
	for _, id := range shards {
		n, u := newLeaderNode(t, id)
		nodes = append(nodes, n)
		updates = append(updates, u)
	}

	w.process(nodes, updates)

	for i, id := range shards {
		if want := id != 3; nodes[i].IsFailed() != want {
			t.Fatalf("shard %d failed=%v, want %v", id, nodes[i].IsFailed(), want)
		}
	}
	w.cb.mu.Lock()
	calls := append([]shardFailedCall(nil), w.cb.shardFailedCalls...)
	w.cb.mu.Unlock()
	if len(calls) != 2 {
		t.Fatalf("%d shard(s) failed, want 2", len(calls))
	}
	for _, c := range calls {
		if got := fmt.Sprint(refusalShards(c.err)); got != fmt.Sprint([]uint64{c.shardID}) {
			t.Fatalf("shard %d failed with the refusals of shards %s, want its own alone: %v", c.shardID, got, c.err)
		}
	}
	db.callsMu.Lock()
	saveCalls := append([][]uint64(nil), db.calls...)
	db.callsMu.Unlock()
	log := fmt.Sprint(saveCalls)
	for _, call := range saveCalls[1:] {
		for _, id := range call {
			if id != 3 {
				t.Fatalf("shard %d was submitted again after its refusal: calls %s", id, log)
			}
		}
	}
	assertShardSaved(t, db.testLogDB, 3)
}

// assertShardSaved fails t unless db saved an update of shard id.
func assertShardSaved(t *testing.T, db *testLogDB, id uint64) {
	t.Helper()
	db.mu.Lock()
	defer db.mu.Unlock()
	for _, u := range db.saved {
		if u.ShardID == id {
			return
		}
	}
	t.Fatalf("shard %d was not saved: %d update(s) saved", id, len(db.saved))
}

// asRefusal exposes the refusal of shard through its own As method only: it
// is no shardRefusal itself and the refusal is not in its Unwrap tree. That
// is the misuse the shardRefusal contract names: it names no shard to the
// engine, and it is kept as it is. err, when set, is what it unwraps to.
type asRefusal struct {
	shard uint64
	err   error
}

func (e *asRefusal) Error() string { return "test: as-only refusal" }
func (e *asRefusal) Unwrap() error { return e.err }

// As fills a shardRefusal or *testRefusal target with the refusal of shard.
func (e *asRefusal) As(target any) bool {
	switch t := target.(type) {
	case *shardRefusal:
		*t = &testRefusal{shard: e.shard}
		return true
	case **testRefusal:
		*t = &testRefusal{shard: e.shard}
		return true
	}
	return false
}

// assertNoAsRefusalOf fails when errors.As on err, or on any error an
// ownRefusal keeps, yields a refusal naming shard.
func assertNoAsRefusalOf(t *testing.T, err error, shard uint64) {
	t.Helper()
	check := []error{err}
	if own, ok := err.(*ownRefusal); ok {
		check = append(check, own.kinds...)
	}
	for _, e := range check {
		var tr *testRefusal
		if errors.As(e, &tr) && tr.shard == shard {
			t.Fatalf("errors.As on %v yields the refusal of shard %d", e, shard)
		}
		var r shardRefusal
		if errors.As(e, &r) && r.RefusedShard() == shard {
			t.Fatalf("errors.As on %v yields a shardRefusal naming shard %d", e, shard)
		}
	}
}

// An error whose As alone exposes shard 2's refusal is no refusal path: under
// a wrapper that names shard 1 and carries shard 3's refusal in its tree,
// shard 1's cause keeps that error whole, with its type, text and errors.Is,
// and drops only shard 3's refusal. Shard 2 is named by nothing.
func TestRefusalFor_AsOnlyOtherRefusal(t *testing.T) {
	child := &asRefusal{shard: 2}
	w := fmt.Errorf("store: %w", &namingJoin{shard: 1, errs: []error{errTestRefusalKind, child, &testRefusal{shard: 3}}})
	got := refusalFor(w, 1)
	own, ok := got.(*ownRefusal)
	if !ok {
		t.Fatalf("refusalFor(1) = %v (%T), want an *ownRefusal", got, got)
	}
	if own.shard != 1 || !errors.Is(got, errTestRefusalKind) || !errors.Is(got, child) {
		t.Fatalf("refusalFor(1) = %v, want shard 1's refusal with its kind and the As-only error", got)
	}
	var kept *asRefusal
	if !errors.As(got, &kept) || kept != child {
		t.Fatalf("refusalFor(1) = %v, want errors.As to yield the As-only error", got)
	}
	if !strings.Contains(got.Error(), child.Error()) {
		t.Fatalf("refusalFor(1).Error() = %q, want the As-only error's text", got.Error())
	}
	if shards := refusalShards(got); len(shards) != 0 {
		t.Fatalf("refusalFor(1) = %v holds the refusals of shards %v", got, shards)
	}
	if r := refusalFor(w, 2); r != nil {
		t.Fatalf("refusalFor(2) = %v, want nil: an As names no shard", r)
	}
}

// With no other shard's refusal in the tree, the wrapper that names shard 1
// is its cause as it is, the As-only child and what it unwraps to included.
func TestRefusalFor_AsOnlyOtherRefusalKeepsUnwrapped(t *testing.T) {
	plain := errors.New("test: plain under as")
	child := &asRefusal{shard: 2, err: plain}
	w := &namingJoin{shard: 1, errs: []error{errTestRefusalKind, child}}
	got := refusalFor(w, 1)
	if got != error(w) {
		t.Fatalf("refusalFor(1) = %v (%T), want the wrapper as it is", got, got)
	}
	if !errors.Is(got, plain) || !errors.Is(got, child) {
		t.Fatalf("refusalFor(1) = %v, want errors.Is the As child and its plain error", got)
	}
}

// asRefusalLogDB refuses every batch that carries shard 1 with a wrapper
// that names shard 1 and joins a child whose As alone exposes shard 2's
// refusal.
type asRefusalLogDB struct {
	*testLogDB
}

func (db *asRefusalLogDB) SaveState(updates []logdb.Update) error {
	for _, u := range updates {
		if u.ShardID == 1 {
			return fmt.Errorf("store: %w", &namingJoin{shard: 1, errs: []error{errTestRefusalKind, &asRefusal{shard: 2}}})
		}
	}
	return db.testLogDB.SaveState(updates)
}

// A batch refused by a wrapper that names shard 1 and exposes shard 2's
// refusal only through a child's As (the documented misuse): shard 1 fails
// with the wrapper as its cause; shard 2 is named by nothing, so it is
// written again on its own and saved, as is shard 3.
func TestShardRefusal_AsOnlyOtherRefusal(t *testing.T) {
	db := &asRefusalLogDB{testLogDB: newTestLogDB()}
	w := newRealWALWorker(t, db, nil)
	shards := []uint64{1, 2, 3}
	nodes := make([]*Node, 0, len(shards))
	updates := make([]proto.Update, 0, len(shards))
	for _, id := range shards {
		n, u := newLeaderNode(t, id)
		nodes = append(nodes, n)
		updates = append(updates, u)
	}

	w.process(nodes, updates)

	for i, id := range shards {
		if want := id == 1; nodes[i].IsFailed() != want {
			t.Fatalf("shard %d failed=%v, want %v", id, nodes[i].IsFailed(), want)
		}
	}
	w.cb.mu.Lock()
	calls := append([]shardFailedCall(nil), w.cb.shardFailedCalls...)
	w.cb.mu.Unlock()
	if len(calls) != 1 || calls[0].shardID != 1 {
		t.Fatalf("failed shards %v, want shard 1 alone", calls)
	}
	var nj *namingJoin
	if !errors.As(calls[0].err, &nj) || nj.shard != 1 || !errors.Is(calls[0].err, errTestRefusalKind) {
		t.Fatalf("shard 1 failed with %v, want the store's wrapper", calls[0].err)
	}
	assertShardSaved(t, db.testLogDB, 2)
	assertShardSaved(t, db.testLogDB, 3)
}

// singleWrapper is a refusal wrapper with a single Unwrap() error, as a
// LogDB wrapper may return: it names one shard and wraps err.
type singleWrapper struct {
	shard uint64
	err   error
}

func (e *singleWrapper) Error() string        { return "wrapper: " + e.err.Error() }
func (e *singleWrapper) RefusedShard() uint64 { return e.shard }
func (e *singleWrapper) Unwrap() error        { return e.err }

// singleSaveLogDB refuses every batch of more than one update with a
// refusal that names no shard, so each update is written again on its own,
// and fails the single save of a shard in errs with that error.
type singleSaveLogDB struct {
	*testLogDB
	errs map[uint64]error
}

func (db *singleSaveLogDB) SaveState(updates []logdb.Update) error {
	if len(updates) > 1 {
		return fmt.Errorf("store: %w", &testRefusal{})
	}
	if err := db.errs[updates[0].ShardID]; err != nil {
		return err
	}
	return db.testLogDB.SaveState(updates)
}

// The error of an individual save is taken apart as a batch refusal is: a
// named wrapper with a single Unwrap around a join of a sealed cause and
// another shard's refusal fails its shard with its own cause, carrying none
// of the other shard's refusal.
func TestShardRefusal_SingleSaveWrapperOwnCause(t *testing.T) {
	wrapper := &singleWrapper{shard: 1, err: errors.Join(
		fmt.Errorf("shard 1: %w", errTestSealed), &testRefusal{shard: 2})}
	db := &singleSaveLogDB{testLogDB: newTestLogDB(), errs: map[uint64]error{1: wrapper}}
	w := newRealWALWorker(t, db, nil)
	w.cw.sealHold = SealHold{
		IsSealed:  func(err error) bool { return errors.Is(err, errTestSealed) },
		UnsealedC: func(uint64) <-chan struct{} { return make(chan struct{}) },
	}
	shards := []uint64{1, 2, 3}
	nodes := make([]*Node, 0, len(shards))
	updates := make([]proto.Update, 0, len(shards))
	for _, id := range shards {
		n, u := newLeaderNode(t, id)
		nodes = append(nodes, n)
		updates = append(updates, u)
	}

	w.process(nodes, updates)

	for i, id := range shards {
		if want := id == 1; nodes[i].IsFailed() != want {
			t.Fatalf("shard %d failed=%v, want %v", id, nodes[i].IsFailed(), want)
		}
		if nodes[i].sealHeld.Load() {
			t.Fatalf("shard %d held as sealed, want its refusal to fail it", id)
		}
	}
	w.cb.mu.Lock()
	calls := append([]shardFailedCall(nil), w.cb.shardFailedCalls...)
	w.cb.mu.Unlock()
	if len(calls) != 1 || calls[0].shardID != 1 {
		t.Fatalf("failed shards %v, want shard 1 alone", calls)
	}
	cause := calls[0].err
	var r shardRefusal
	if !errors.As(cause, &r) || r.RefusedShard() != 1 {
		t.Fatalf("shard 1 failed with %v, want a refusal naming it", cause)
	}
	if got := refusalShards(cause); len(got) != 0 {
		t.Fatalf("shard 1 failed with the refusals of shards %v, want none of another shard's: %v", got, cause)
	}
	assertShardSaved(t, db.testLogDB, 2)
	assertShardSaved(t, db.testLogDB, 3)
}

// concreteAsRefusal exposes the refusal of shard through its own As method
// to a *testRefusal target only, and nowhere else: it is no shardRefusal
// itself and has no Unwrap. That is the misuse the shardRefusal contract
// names: it names no shard to the engine.
type concreteAsRefusal struct{ shard uint64 }

func (e *concreteAsRefusal) Error() string { return "test: concrete-as refusal" }

// As fills a *testRefusal target with the refusal of shard.
func (e *concreteAsRefusal) As(target any) bool {
	if t, ok := target.(**testRefusal); ok {
		*t = &testRefusal{shard: e.shard}
		return true
	}
	return false
}

// concreteAsNamingJoin is a namingJoin whose own As fills a *testRefusal
// target with the refusal of other; its errs carry that refusal too, as
// the LogDB contract requires.
type concreteAsNamingJoin struct {
	namingJoin
	other uint64
}

// As fills a *testRefusal target with the refusal of other.
func (e *concreteAsNamingJoin) As(target any) bool {
	return (&concreteAsRefusal{shard: e.other}).As(target)
}

// A wrapper that names shard 1 and carries shard 2's refusal in its tree,
// with a custom As that also gives shard 2's refusal to a concrete target:
// shard 1's cause holds neither, and keeps the wrapper's own kind. A child
// that gives shard 2's refusal through its As only (the misuse) names no
// shard: the wrapper is shard 1's cause as it is.
func TestRefusalFor_ConcreteAsOtherRefusal(t *testing.T) {
	wrapper := fmt.Errorf("store: %w",
		&concreteAsNamingJoin{namingJoin: namingJoin{shard: 1, errs: []error{errTestRefusalKind, &testRefusal{shard: 2}}}, other: 2})
	got := refusalFor(wrapper, 1)
	if r, ok := got.(shardRefusal); !ok || r.RefusedShard() != 1 {
		t.Fatalf("refusalFor(1) = %v (%T), want a refusal naming shard 1", got, got)
	}
	if !errors.Is(got, errTestRefusalKind) {
		t.Fatalf("refusalFor(1) = %v, want errors.Is the wrapper's kind", got)
	}
	assertNoAsRefusalOf(t, got, 2)

	nj := &namingJoin{shard: 1, errs: []error{errTestRefusalKind, &concreteAsRefusal{shard: 2}}}
	misuse := fmt.Errorf("store: %w", nj)
	if got := refusalFor(misuse, 1); got != error(nj) {
		t.Fatalf("refusalFor(1) = %v (%T), want the wrapper as it is", got, got)
	}
	if got := refusalFor(misuse, 2); got != nil {
		t.Fatalf("refusalFor(2) = %v, want nil: an As names no shard", got)
	}
}

// refusalFor never finds a shard named only through a custom As: that shard
// has no refusal, and the shard the tree names has its own.
func TestRefusalFor_AsNamedShard(t *testing.T) {
	r1 := &testRefusal{shard: 1}
	err := fmt.Errorf("store: %w", errors.Join(r1, &asRefusal{shard: 2}))
	if got := refusalFor(err, 2); got != nil {
		t.Fatalf("refusalFor(2) = %v, want nil: an As names no shard", got)
	}
	if got := refusalFor(err, 1); got != error(r1) {
		t.Fatalf("refusalFor(1) = %v (%T), want shard 1's own refusal", got, got)
	}
	if got := refusalFor(err, 3); got != nil {
		t.Fatalf("refusalFor(3) = %v, want nil", got)
	}
}

// diagInfo is a local diagnostic a LogDB error exposes through its own As.
type diagInfo struct{ segment string }

func (d *diagInfo) Error() string { return "test: diagnostic " + d.segment }

// diagAsError exposes a *diagInfo through its own As method and no shard
// refusal: it is no refusal path, and a shard's cause keeps it whole.
type diagAsError struct{ info diagInfo }

func (e *diagAsError) Error() string { return "test: wal diagnostic " + e.info.segment }

// As fills a *diagInfo target with the diagnostic.
func (e *diagAsError) As(target any) bool {
	if t, ok := target.(**diagInfo); ok {
		*t = &e.info
		return true
	}
	return false
}

// diagNamingJoin is a namingJoin whose own As exposes a *diagInfo only.
type diagNamingJoin struct {
	namingJoin
	info diagInfo
}

// As fills a *diagInfo target with the diagnostic.
func (e *diagNamingJoin) As(target any) bool {
	return (&diagAsError{info: e.info}).As(target)
}

// An error whose own As exposes only a local diagnostic is no refusal path
// (#1606): under a wrapper that names shard 1 and carries shard 2's
// refusal, shard 1's cause keeps it whole, with its text, errors.Is and
// errors.As; a standalone wrapper with such an As is returned as it is.
func TestRefusalFor_DiagnosticAsKeptWhole(t *testing.T) {
	diag := &diagAsError{info: diagInfo{segment: "seg-7"}}
	w := fmt.Errorf("store: %w", &namingJoin{shard: 1, errs: []error{diag, &testRefusal{shard: 2}}})
	got := refusalFor(w, 1)
	if r, ok := got.(shardRefusal); !ok || r.RefusedShard() != 1 {
		t.Fatalf("refusalFor(1) = %v (%T), want a refusal naming shard 1", got, got)
	}
	if !errors.Is(got, diag) {
		t.Fatalf("refusalFor(1) = %v, want errors.Is the diagnostic error", got)
	}
	var info *diagInfo
	if !errors.As(got, &info) || info.segment != "seg-7" {
		t.Fatalf("refusalFor(1) = %v, want errors.As to yield the diagnostic", got)
	}
	if !strings.Contains(got.Error(), diag.Error()) {
		t.Fatalf("refusalFor(1).Error() = %q, want the diagnostic's text", got.Error())
	}
	assertNoAsRefusalOf(t, got, 2)

	alone := &diagNamingJoin{namingJoin: namingJoin{shard: 3, errs: []error{errTestRefusalKind}}, info: diagInfo{segment: "seg-9"}}
	if got := refusalFor(fmt.Errorf("store: %w", alone), 3); got != error(alone) {
		t.Fatalf("refusalFor(3) = %v (%T), want the wrapper as it is", got, got)
	}
}

// diagRefusalLogDB refuses every batch that carries shard 1 with a wrapper
// that names shard 1 and whose own As exposes only a diagnostic.
type diagRefusalLogDB struct {
	*testLogDB
	refusal error
}

func (db *diagRefusalLogDB) SaveState(updates []logdb.Update) error {
	for _, u := range updates {
		if u.ShardID == 1 {
			return fmt.Errorf("store: %w", db.refusal)
		}
	}
	return db.testLogDB.SaveState(updates)
}

// A batch refused by a wrapper whose As exposes only a diagnostic (#1606):
// shard 1 fails with that wrapper as its cause, kind and diagnostic intact,
// and shard 2 is saved.
func TestShardRefusal_DiagnosticAsCauseKept(t *testing.T) {
	refusal := &diagNamingJoin{namingJoin: namingJoin{shard: 1, errs: []error{errTestRefusalKind}}, info: diagInfo{segment: "seg-3"}}
	db := &diagRefusalLogDB{testLogDB: newTestLogDB(), refusal: refusal}
	w := newRealWALWorker(t, db, nil)
	nodeA, uA := newLeaderNode(t, 1)
	nodeB, uB := newLeaderNode(t, 2)

	w.process([]*Node{nodeA, nodeB}, []proto.Update{uA, uB})

	if !nodeA.IsFailed() || nodeB.IsFailed() {
		t.Fatalf("shard 1 failed=%v shard 2 failed=%v, want shard 1 alone", nodeA.IsFailed(), nodeB.IsFailed())
	}
	w.cb.mu.Lock()
	calls := append([]shardFailedCall(nil), w.cb.shardFailedCalls...)
	w.cb.mu.Unlock()
	if len(calls) != 1 || calls[0].shardID != 1 {
		t.Fatalf("failed shards %v, want shard 1 alone", calls)
	}
	var jr *diagNamingJoin
	if !errors.As(calls[0].err, &jr) || jr != refusal {
		t.Fatalf("shard 1 failed with %v, want the store's wrapper", calls[0].err)
	}
	var info *diagInfo
	if !errors.As(calls[0].err, &info) || info.segment != "seg-3" || !errors.Is(calls[0].err, errTestRefusalKind) {
		t.Fatalf("shard 1 failed with %v, want its kind and diagnostic", calls[0].err)
	}
	assertShardSaved(t, db.testLogDB, 2)
}

// A batch refused by a wrapper with an As for local diagnostics that names
// shard 1 and shows shard 2's refusal through its Unwrap tree settles both:
// each fails with a refusal naming it and none of the other's, shard 2 is
// not written again (the store would save it alone), and shard 3 is saved.
func TestShardRefusal_DiagnosticAsShowsTwoShards(t *testing.T) {
	refusal := &diagNamingJoin{namingJoin: namingJoin{shard: 1, errs: []error{errTestRefusalKind, &testRefusal{shard: 2}}}, info: diagInfo{segment: "seg-5"}}
	db := &diagRefusalLogDB{testLogDB: newTestLogDB(), refusal: refusal}
	w := newRealWALWorker(t, db, nil)
	shards := []uint64{1, 2, 3}
	nodes := make([]*Node, 0, len(shards))
	updates := make([]proto.Update, 0, len(shards))
	for _, id := range shards {
		n, u := newLeaderNode(t, id)
		nodes = append(nodes, n)
		updates = append(updates, u)
	}

	w.process(nodes, updates)

	for i, id := range shards {
		if want := id != 3; nodes[i].IsFailed() != want {
			t.Fatalf("shard %d failed=%v, want %v", id, nodes[i].IsFailed(), want)
		}
	}
	w.cb.mu.Lock()
	calls := append([]shardFailedCall(nil), w.cb.shardFailedCalls...)
	w.cb.mu.Unlock()
	if len(calls) != 2 {
		t.Fatalf("failed shards %v, want shards 1 and 2", calls)
	}
	for _, c := range calls {
		var r shardRefusal
		if !errors.As(c.err, &r) || r.RefusedShard() != c.shardID {
			t.Fatalf("shard %d failed with %v, want a refusal naming it", c.shardID, c.err)
		}
		var want []uint64
		if c.shardID == 2 {
			want = []uint64{2}
		}
		if got := fmt.Sprint(refusalShards(c.err)); got != fmt.Sprint(want) {
			t.Fatalf("shard %d failed with the refusals of shards %s, want %v: %v", c.shardID, got, want, c.err)
		}
	}
	db.mu.Lock()
	for _, s := range db.saved {
		if s.ShardID == 2 {
			db.mu.Unlock()
			t.Fatal("shard 2 was written again on its own and saved")
		}
	}
	db.mu.Unlock()
	assertShardSaved(t, db.testLogDB, 3)
}

// concreteAsLogDB refuses every batch that carries shard 1 with a wrapper
// that names shard 1 and joins a child whose As alone gives shard 2's
// refusal to a concrete target (the misuse).
type concreteAsLogDB struct {
	*testLogDB
}

func (db *concreteAsLogDB) SaveState(updates []logdb.Update) error {
	for _, u := range updates {
		if u.ShardID == 1 {
			return fmt.Errorf("store: %w", &namingJoin{shard: 1, errs: []error{errTestRefusalKind, &concreteAsRefusal{shard: 2}}})
		}
	}
	return db.testLogDB.SaveState(updates)
}

// A batch refused by a wrapper that names shard 1 and joins a child giving
// shard 2's refusal through a concrete-type As only (the documented
// misuse): shard 1 fails with the store's wrapper, and shard 2 is named by
// no refusal, so it does not fail; shard 3 is saved.
func TestShardRefusal_ConcreteAsMisuse(t *testing.T) {
	db := &concreteAsLogDB{testLogDB: newTestLogDB()}
	w := newRealWALWorker(t, db, nil)
	shards := []uint64{1, 2, 3}
	nodes := make([]*Node, 0, len(shards))
	updates := make([]proto.Update, 0, len(shards))
	for _, id := range shards {
		n, u := newLeaderNode(t, id)
		nodes = append(nodes, n)
		updates = append(updates, u)
	}

	w.process(nodes, updates)

	for i, id := range shards {
		if want := id == 1; nodes[i].IsFailed() != want {
			t.Fatalf("shard %d failed=%v, want %v", id, nodes[i].IsFailed(), want)
		}
	}
	w.cb.mu.Lock()
	calls := append([]shardFailedCall(nil), w.cb.shardFailedCalls...)
	w.cb.mu.Unlock()
	if len(calls) != 1 || calls[0].shardID != 1 {
		t.Fatalf("failed shards %v, want shard 1 alone", calls)
	}
	var nj *namingJoin
	if !errors.As(calls[0].err, &nj) || nj.shard != 1 {
		t.Fatalf("shard 1 failed with %v, want the store's wrapper", calls[0].err)
	}
	assertShardSaved(t, db.testLogDB, 3)
}

// yieldAs fills a shardRefusal target, through its own As only, with
// yield: it is no shardRefusal itself and has no Unwrap.
type yieldAs struct{ yield shardRefusal }

func (e *yieldAs) Error() string { return "test: as gives a refusal tree" }

// As fills a shardRefusal target with yield.
func (e *yieldAs) As(target any) bool {
	if t, ok := target.(*shardRefusal); ok {
		*t = e.yield
		return true
	}
	return false
}

// asWrapperErr is a batch error naming shard 1 that joins a child whose As
// gives a wrapper naming shard 2 around shard 3's refusal.
func asWrapperErr(r3 error) error {
	return fmt.Errorf("store: %w", &namingJoin{shard: 1, errs: []error{
		errTestRefusalKind, &yieldAs{yield: &singleWrapper{shard: 2, err: r3}}}})
}

// The refusal an As gives is not looked at: neither the wrapper naming
// shard 2 it gives nor shard 3's refusal inside it names a shard, and the
// wrapper naming shard 1 is that shard's cause as it is.
func TestRefusalFor_AsGivesRefusalTree(t *testing.T) {
	err := asWrapperErr(&testRefusal{shard: 3})
	for _, id := range []uint64{2, 3} {
		if got := refusalFor(err, id); got != nil {
			t.Fatalf("refusalFor(%d) = %v, want nil: an As names no shard", id, got)
		}
	}
	var nj *namingJoin
	if !errors.As(err, &nj) {
		t.Fatal("no namingJoin in the batch error")
	}
	if got := refusalFor(err, 1); got != error(nj) {
		t.Fatalf("refusalFor(1) = %v (%T), want the wrapper as it is", got, got)
	}
}

// selfAs is a refusal of shard whose As gives itself.
type selfAs struct{ shard uint64 }

func (e *selfAs) Error() string        { return "test: self-as refusal" }
func (e *selfAs) RefusedShard() uint64 { return e.shard }
func (e *selfAs) As(target any) bool {
	if t, ok := target.(*shardRefusal); ok {
		*t = e
		return true
	}
	return false
}

// countAs counts the calls of its As, which fills a shardRefusal target
// with a refusal of shard 2.
type countAs struct{ calls int }

func (e *countAs) Error() string { return "test: counted as" }
func (e *countAs) As(target any) bool {
	e.calls++
	if t, ok := target.(*shardRefusal); ok {
		*t = &testRefusal{shard: 2}
		return true
	}
	return false
}

// An As method is never called to look for refusals: not by refusalFor, on
// any shard, nor by isShardRefusal. A refusal whose As gives itself is
// found by its RefusedShard, as it is.
func TestRefusalFor_AsNeverCalled(t *testing.T) {
	self := &selfAs{shard: 1}
	if got := refusalFor(fmt.Errorf("store: %w", self), 1); got != error(self) {
		t.Fatalf("refusalFor(1) = %v (%T), want the self-as refusal as it is", got, got)
	}
	ca := &countAs{}
	if isShardRefusal(fmt.Errorf("store: %w", ca)) {
		t.Fatal("isShardRefusal reads a refusal an As gives")
	}
	w := &namingJoin{shard: 1, errs: []error{errTestRefusalKind, ca, &testRefusal{shard: 3}}}
	for _, id := range []uint64{1, 2, 3} {
		refusalFor(w, id)
	}
	if !isShardRefusal(w) {
		t.Fatal("isShardRefusal misses the refusals in the tree")
	}
	if ca.calls != 0 {
		t.Fatalf("an As was called %d time(s) to look for refusals", ca.calls)
	}
}

// asWrapperLogDB refuses every batch that carries shard 1 with asWrapperErr.
type asWrapperLogDB struct {
	*testLogDB
}

func (db *asWrapperLogDB) SaveState(updates []logdb.Update) error {
	for _, u := range updates {
		if u.ShardID == 1 {
			return asWrapperErr(&testRefusal{shard: 3})
		}
	}
	return db.testLogDB.SaveState(updates)
}

// A batch refused by an error whose child's As gives a wrapper naming
// shard 2 around shard 3's refusal (the misuse): shard 1 fails with the
// store's wrapper, and shards 2, 3 and 4, named by no refusal, are written
// again on their own and saved.
func TestShardRefusal_AsGivesRefusalTreeNotResubmitted(t *testing.T) {
	db := &asWrapperLogDB{testLogDB: newTestLogDB()}
	w := newRealWALWorker(t, db, nil)
	shards := []uint64{1, 2, 3, 4}
	nodes := make([]*Node, 0, len(shards))
	updates := make([]proto.Update, 0, len(shards))
	for _, id := range shards {
		n, u := newLeaderNode(t, id)
		nodes = append(nodes, n)
		updates = append(updates, u)
	}

	w.process(nodes, updates)

	for i, id := range shards {
		if want := id == 1; nodes[i].IsFailed() != want {
			t.Fatalf("shard %d failed=%v, want %v", id, nodes[i].IsFailed(), want)
		}
	}
	w.cb.mu.Lock()
	failed := append([]shardFailedCall(nil), w.cb.shardFailedCalls...)
	w.cb.mu.Unlock()
	if len(failed) != 1 || failed[0].shardID != 1 {
		t.Fatalf("failed shards %v, want shard 1 alone", failed)
	}
	for _, id := range []uint64{2, 3, 4} {
		assertShardSaved(t, db.testLogDB, id)
	}
}
