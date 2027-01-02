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

package quicraft

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/engine"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/seal"
)

const (
	sealedInstallShard = uint64(81)
	sealedInstallLocal = uint64(1)
	sealedInstallFrom  = uint64(2)
	sealedInstallIndex = uint64(700)
)

// sealedInstallLogDB refuses every write while its barrier is sealed, as the
// WAL does, and announces the first refused log write on stateRefused.
type sealedInstallLogDB struct {
	*memdb.MemDB
	barrier *seal.Barrier

	stateRefused     chan struct{}
	stateRefusedOnce sync.Once

	// duringSealedState, when set, runs in every log write that meets the
	// sealed barrier, before the write is refused.
	duringSealedState func()

	mu sync.Mutex
	// onSaveSnapshot runs at the start of every SaveSnapshot; an error it
	// returns is the call's result.
	onSaveSnapshot func(call int) error
	saveCalls      int
	floor          uint64
	term           uint64
}

func (db *sealedInstallLogDB) refusal() error {
	if db.barrier.IsSealed() {
		return fmt.Errorf("wal: %w", ErrBarrierSealed)
	}
	return nil
}

func (db *sealedInstallLogDB) SaveState(updates []logdb.Update) error {
	if err := db.refusal(); err != nil {
		if db.duringSealedState != nil {
			db.duringSealedState()
		}
		db.stateRefusedOnce.Do(func() { close(db.stateRefused) })
		return err
	}
	if err := db.MemDB.SaveState(updates); err != nil {
		return err
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	for i := range updates {
		db.term = max(db.term, updates[i].State.Term)
	}
	return nil
}

func (db *sealedInstallLogDB) savedTerm() uint64 {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.term
}

func (db *sealedInstallLogDB) SaveSnapshot(shardID, replicaID uint64, snap logdb.Snapshot) error {
	db.mu.Lock()
	db.saveCalls++
	call, hook := db.saveCalls, db.onSaveSnapshot
	db.mu.Unlock()
	if hook != nil {
		if err := hook(call); err != nil {
			return err
		}
	}
	if err := db.refusal(); err != nil {
		return err
	}
	return db.MemDB.SaveSnapshot(shardID, replicaID, snap)
}

func (db *sealedInstallLogDB) RemoveEntriesTo(shardID, replicaID, index uint64) error {
	if err := db.MemDB.RemoveEntriesTo(shardID, replicaID, index); err != nil {
		return err
	}
	db.mu.Lock()
	db.floor = max(db.floor, index)
	db.mu.Unlock()
	return nil
}

func (db *sealedInstallLogDB) compactedTo() uint64 {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.floor
}

// recordWrites returns how often SaveSnapshot was called.
func (db *sealedInstallLogDB) recordWrites() int {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.saveCalls
}

// sealedInstallSM keeps the state the last recovery read.
type sealedInstallSM struct {
	rearmSnapshotter
	mu    sync.Mutex
	state string
}

func (s *sealedInstallSM) RecoverFromSnapshot(_ context.Context, r io.Reader, _ <-chan struct{}) error {
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.state = string(b)
	s.mu.Unlock()
	s.recoveries.Add(1)
	return nil
}

func (s *sealedInstallSM) recovered() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state
}

// sealedInstallDeliverer runs beforeInstall once, before the first install a
// receive awaits reaches the node.
type sealedInstallDeliverer struct {
	engineDeliverer
	once          sync.Once
	beforeInstall func()
}

func (d *sealedInstallDeliverer) DeliverLocalTo(node *engine.Node, msg proto.Message) bool {
	if msg.Type != proto.InstallSnapshot {
		return d.engineDeliverer.DeliverLocalTo(node, msg)
	}
	d.once.Do(func() {
		if d.beforeInstall != nil {
			d.beforeInstall()
		}
	})
	return d.engineDeliverer.DeliverLocalTo(node, msg)
}

// sealedInstallFixture is a host with a live barrier, a log store that
// refuses writes while the barrier is sealed, and one loaded replica.
type sealedInstallFixture struct {
	host     *Host
	handler  *hostMessageHandler
	deliver  *sealedInstallDeliverer
	node     *engine.Node
	sm       *sealedInstallSM
	db       *sealedInstallLogDB
	barrier  *seal.Barrier
	strategy seal.SealingStrategy
}

func newSealedInstallFixture(t *testing.T) *sealedInstallFixture {
	t.Helper()
	t.Cleanup(seal.AllowWeakKDFParams())
	bcfg := seal.DefaultBarrierConfig(1)
	bcfg.StatePersister = func(*seal.SealedRootKey) error { return nil }
	barrier := seal.MustNewBarrier(bcfg)
	strategy, err := newTestSealStrategy([]byte("test-sealed-install"))
	if err != nil {
		t.Fatalf("newTestSealStrategy: %v", err)
	}
	if err := barrier.Initialize(context.Background(), strategy, seal.Credentials{}); err != nil {
		t.Fatalf("barrier.Initialize: %v", err)
	}

	db := &sealedInstallLogDB{MemDB: memdb.New(), barrier: barrier, stateRefused: make(chan struct{})}
	h, err := NewHost(testHostConfig(t), WithLogDB(db), WithoutTransport(), WithBarrier(barrier))
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	t.Cleanup(func() { _ = h.Close() })

	voters := snapshotPathMembership(sealedInstallLocal, sealedInstallFrom).Addresses
	lr := logdb.NewLogReader(sealedInstallShard, sealedInstallLocal, db)
	lr.ApplySnapshot(proto.Snapshot{Membership: proto.Membership{
		Addresses:  voters,
		Identities: fixtureIdentities(voters),
	}})
	cfg := config.Config{ShardID: sealedInstallShard, ReplicaID: sealedInstallLocal}
	cfg.SetDefaults()
	peer, err := raft.NewPeer(cfg, lr, nil)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	sm := &sealedInstallSM{}
	node := engine.NewNode(peer, nil, lr, cfg, sm, t.TempDir(), nil)
	h.engine.LoadNode(node)
	h.registry.Register(sealedInstallShard, sealedInstallFrom, snapshotPathSenderAddr)

	deliver := &sealedInstallDeliverer{engineDeliverer: h.engine}
	return &sealedInstallFixture{
		host:     h,
		handler:  &hostMessageHandler{engine: deliver, host: h},
		deliver:  deliver,
		node:     node,
		sm:       sm,
		db:       db,
		barrier:  barrier,
		strategy: strategy,
	}
}

func (f *sealedInstallFixture) seal(t *testing.T) {
	t.Helper()
	if err := f.barrier.Seal(); err != nil {
		t.Errorf("Seal: %v", err)
	}
}

func (f *sealedInstallFixture) unseal(t *testing.T) {
	t.Helper()
	if err := f.barrier.Unseal(context.Background(), f.strategy, seal.Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
}

// heartbeat makes the sending replica the shard's leader at term.
func (f *sealedInstallFixture) heartbeat(term uint64) {
	f.host.engine.DeliverMessage(sealedInstallShard, proto.Message{
		Type: proto.Heartbeat, ShardID: sealedInstallShard,
		From: sealedInstallFrom, To: sealedInstallLocal, Term: term,
	})
	f.host.engine.NotifyWork(sealedInstallShard)
}

// sealWithHeldWrite seals the barrier and returns once it has refused a log
// write of the shard, which the engine then holds.
func (f *sealedInstallFixture) sealWithHeldWrite(t *testing.T) {
	t.Helper()
	f.seal(t)
	f.heartbeat(1000)
	select {
	case <-f.db.stateRefused:
	case <-time.After(30 * time.Second):
		t.Error("the sealed barrier refused no log write within 30s")
	}
}

func (f *sealedInstallFixture) chunks() []proto.SnapshotChunk {
	return rearmSnapshotChunks(sealedInstallShard, sealedInstallLocal, sealedInstallFrom, sealedInstallIndex)
}

// requireInstalled waits until the replica has the snapshot's state, and then
// checks that it is recorded, that its directory is there and that the shard
// has not failed.
func (f *sealedInstallFixture) requireInstalled(t *testing.T) {
	t.Helper()
	waitRearm(t, "the state machine to recover from the snapshot", func() bool {
		return f.node.LastApplied() >= sealedInstallIndex
	})
	if got, want := f.sm.recovered(), string(f.chunks()[0].Data); got != want {
		t.Errorf("recovered state = %q, want %q", got, want)
	}
	f.requireRecorded(t)
	if f.node.IsFailed() {
		t.Error("the shard failed")
	}
}

func (f *sealedInstallFixture) requireRecorded(t *testing.T) {
	t.Helper()
	snap, err := f.db.GetSnapshot(sealedInstallShard, sealedInstallLocal)
	if err != nil || snap.Index != sealedInstallIndex {
		t.Errorf("GetSnapshot = index %d, %v; want index %d", snap.Index, err, sealedInstallIndex)
	}
	if _, err := os.Stat(f.node.SnapshotSaveDir(sealedInstallIndex)); err != nil {
		t.Errorf("the directory of the recorded snapshot: %v", err)
	}
	waitRearm(t, "the log floor at the recorded snapshot", func() bool {
		return f.db.compactedTo() == sealedInstallIndex
	})
}

// TestHandleSnapshot_SealBeforeInstallIsSteppedReturnsAndRecovers: the barrier
// seals after the snapshot is encrypted and a log write of the shard is held,
// so raft steps nothing until the unseal. The receive returns while the
// barrier is still sealed and discards its artifact, the install it gave up is
// not adopted after the unseal, and the leader's next send installs.
func TestHandleSnapshot_SealBeforeInstallIsSteppedReturnsAndRecovers(t *testing.T) {
	f := newSealedInstallFixture(t)
	f.deliver.beforeInstall = func() { f.sealWithHeldWrite(t) }

	err := receiveSnapshotWithin(t, f.handler, f.chunks())
	var recvErr *SnapshotReceiveError
	if !errors.As(err, &recvErr) || recvErr.Op != "install" || !errors.Is(err, ErrSnapshotBarrierSealed) {
		t.Fatalf("HandleSnapshot while the barrier is sealed = %v, want an install refused with "+
			"ErrSnapshotBarrierSealed", err)
	}
	if !f.barrier.IsSealed() {
		t.Fatal("the barrier is unsealed, so the receive did not return during the seal")
	}
	if _, statErr := os.Stat(f.node.SnapshotSaveDir(sealedInstallIndex)); !errors.Is(statErr, os.ErrNotExist) {
		t.Errorf("stat the artifact of the install given up = %v, want it not to exist", statErr)
	}

	f.unseal(t)
	f.heartbeat(1001)
	waitRearm(t, "the log write held during the seal", func() bool {
		return f.db.savedTerm() >= 1001
	})
	if got := f.node.CommittedIndex(); got >= sealedInstallIndex {
		t.Fatalf("committed index = %d after the unseal: raft adopted the install whose artifact "+
			"the receive discarded", got)
	}

	if err := receiveSnapshotWithin(t, f.handler, f.chunks()); err != nil {
		t.Fatalf("HandleSnapshot after the unseal: %v", err)
	}
	f.requireInstalled(t)
}

// sealedWaitEnds are the ways a shard goes away while a receive waits for a
// sealed barrier.
var sealedWaitEnds = []struct {
	name string
	end  func(f *sealedInstallFixture) error
}{
	{"stop", func(f *sealedInstallFixture) error { f.node.Stop(); return nil }},
	{"unload", func(f *sealedInstallFixture) error { f.host.engine.UnloadNode(sealedInstallShard); return nil }},
	{"host close", func(f *sealedInstallFixture) error { return f.host.Close() }},
}

// endWithin runs end and fails the test if it does not return in time.
func (f *sealedInstallFixture) endWithin(t *testing.T, end func(*sealedInstallFixture) error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- end(f) }()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("the end of the shard: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the shard did not end within 30s while the barrier is sealed")
	}
}

// TestHandleSnapshot_ShardEndsDuringSealedInstallWait: the barrier is sealed
// and a log write of the shard is still in progress, so the install can be
// neither stepped nor withdrawn. The receive looks at the seal again and again
// and goes on waiting; then a stop, an unload or a host close ends the wait
// before that write returns, and the artifact is kept.
func TestHandleSnapshot_ShardEndsDuringSealedInstallWait(t *testing.T) {
	for _, tt := range sealedWaitEnds {
		t.Run(tt.name, func(t *testing.T) {
			f := newSealedInstallFixture(t)
			writing, release := make(chan struct{}), make(chan struct{})
			releaseWrite := sync.OnceFunc(func() { close(release) })
			t.Cleanup(releaseWrite)
			announce := sync.OnceFunc(func() { close(writing) })
			f.db.duringSealedState = func() {
				announce()
				<-release
			}
			f.deliver.beforeInstall = func() {
				f.seal(t)
				f.heartbeat(1000)
				select {
				case <-writing:
				case <-time.After(30 * time.Second):
					t.Error("no log write met the sealed barrier within 30s")
				}
			}
			looks := make(chan bool, 2)
			f.handler.sealCheckInterval = time.Millisecond
			f.handler.onSealCheck = func(withdrawn bool) {
				select {
				case looks <- withdrawn:
				default:
				}
			}

			recvC := make(chan error, 1)
			go func() { recvC <- f.handler.HandleSnapshot(f.chunks(), authorizeAllSenders) }()
			// The second look shows that the receive went on after the first.
			for look := 1; look <= 2; look++ {
				select {
				case withdrawn := <-looks:
					if withdrawn {
						t.Fatal("the install was withdrawn while the log write was in progress")
					}
				case err := <-recvC:
					t.Fatalf("HandleSnapshot returned %v before look %d at the sealed barrier", err, look)
				case <-time.After(30 * time.Second):
					t.Fatalf("the receive did not take look %d at the sealed barrier within 30s", look)
				}
			}

			endC := make(chan error, 1)
			go func() { endC <- tt.end(f) }()
			select {
			case err := <-recvC:
				var recvErr *SnapshotReceiveError
				if !errors.As(err, &recvErr) || recvErr.Op != "install" || !errors.Is(err, ErrSystemBusy) {
					t.Errorf("HandleSnapshot = %v, want the abandoned install reported", err)
				}
			case <-time.After(30 * time.Second):
				t.Fatal("the receive did not return within 30s of the end of its shard")
			}
			// An unload and a host close wait for the write in progress.
			releaseWrite()
			f.endWithin(t, func(*sealedInstallFixture) error { return <-endC })
			if _, err := os.Stat(f.node.SnapshotSaveDir(sealedInstallIndex)); err != nil {
				t.Errorf("the artifact of an abandoned install: %v", err)
			}
		})
	}
}

// sealAtFirstRecord seals the barrier between raft's adoption of the install
// and the first write of its record. later answers the writes that follow.
func (f *sealedInstallFixture) sealAtFirstRecord(t *testing.T, later func() error) {
	t.Helper()
	f.db.onSaveSnapshot = func(call int) error {
		if call == 1 {
			f.seal(t)
			return nil
		}
		return later()
	}
}

// receiveWithHeldRecord receives the snapshot and requires that the receive
// has returned with the barrier still sealed and the shard not failed.
func (f *sealedInstallFixture) receiveWithHeldRecord(t *testing.T) {
	t.Helper()
	if err := receiveSnapshotWithin(t, f.handler, f.chunks()); err != nil {
		t.Fatalf("HandleSnapshot of an adopted snapshot whose record the seal refused: %v", err)
	}
	if !f.barrier.IsSealed() {
		t.Fatal("the barrier is unsealed, so the receive did not return during the seal")
	}
	if f.node.IsFailed() {
		t.Fatal("the sealed refusal of the snapshot's record failed the shard")
	}
}

// requireSettled waits until no receive of the host is in flight, a held
// record included.
func (f *sealedInstallFixture) requireSettled(t *testing.T) {
	t.Helper()
	waitRearm(t, "the held record to end", func() bool {
		empty := true
		f.handler.inflightSnapshotRecv.Range(func(any, any) bool {
			empty = false
			return false
		})
		return empty
	})
}

// TestHandleSnapshot_SealBeforeRecordIsHeld: the barrier seals after raft
// adopted the snapshot and before its record is written. The shard is not
// failed, the receive returns during the seal, and the record, the log floor
// and the recovery follow the unseal, also when a second seal refuses the
// record once more.
func TestHandleSnapshot_SealBeforeRecordIsHeld(t *testing.T) {
	f := newSealedInstallFixture(t)
	f.handler.sealCheckInterval = time.Millisecond
	resealed := false
	f.sealAtFirstRecord(t, func() error {
		if !resealed {
			resealed = true
			return fmt.Errorf("wal: %w", ErrBarrierSealed)
		}
		return nil
	})
	f.receiveWithHeldRecord(t)
	if f.db.compactedTo() != 0 {
		t.Error("the log floor moved before the snapshot was recorded")
	}

	f.unseal(t)
	f.requireInstalled(t)
	f.requireSettled(t)
	if got := f.db.recordWrites(); got != 3 {
		t.Errorf("the receive wrote its record %d times, want the two refused writes and one more", got)
	}
}

// TestHandleSnapshot_ShardEndsDuringHeldRecord: a stop, an unload and a host
// close end the wait of a held record, which is then not written, and keep the
// artifact raft adopted.
func TestHandleSnapshot_ShardEndsDuringHeldRecord(t *testing.T) {
	for _, tt := range sealedWaitEnds {
		t.Run(tt.name, func(t *testing.T) {
			f := newSealedInstallFixture(t)
			f.handler.sealCheckInterval = time.Hour
			f.sealAtFirstRecord(t, func() error { return nil })
			f.receiveWithHeldRecord(t)

			f.endWithin(t, tt.end)
			f.requireSettled(t)
			if got := f.db.recordWrites(); got != 1 {
				t.Errorf("the record was written %d times, want only the refused write", got)
			}
			if _, err := os.Stat(f.node.SnapshotSaveDir(sealedInstallIndex)); err != nil {
				t.Errorf("the artifact of an adopted snapshot: %v", err)
			}
		})
	}
}

// TestHandleSnapshot_RecordFaultFailsShard: only a clean sealed refusal is
// held. Every other failure of the record fails the shard, on the first write
// and on the write after the unseal.
func TestHandleSnapshot_RecordFaultFailsShard(t *testing.T) {
	faults := []struct {
		name string
		err  func() error
	}{
		{"disk fault", func() error { return errors.New("write: input/output error") }},
		{"disk fault joined with a sealed refusal", func() error {
			return errors.Join(ErrBarrierSealed, waldb.ErrDBPoisoned)
		}},
		{"panic", func() error { panic("the log store failed") }},
	}
	for _, tt := range faults[:2] {
		t.Run("first write/"+tt.name, func(t *testing.T) {
			f := newSealedInstallFixture(t)
			f.db.onSaveSnapshot = func(int) error { return tt.err() }
			err := receiveSnapshotWithin(t, f.handler, f.chunks())
			var recvErr *SnapshotReceiveError
			if !errors.As(err, &recvErr) || recvErr.Op != "logdb_save" {
				t.Errorf("HandleSnapshot = %v, want the failed record reported", err)
			}
			if !f.node.IsFailed() {
				t.Error("the shard did not fail")
			}
		})
	}
	for _, tt := range faults {
		t.Run("after the unseal/"+tt.name, func(t *testing.T) {
			f := newSealedInstallFixture(t)
			f.sealAtFirstRecord(t, tt.err)
			f.receiveWithHeldRecord(t)
			f.unseal(t)
			waitRearm(t, "the shard to fail", f.node.IsFailed)
			f.requireSettled(t)
		})
	}
}

// TestHandleSnapshot_HeldRecordWaitsForResume: a held record does not keep a
// pause of its shard from settling, and a record due during the pause follows
// the resume.
func TestHandleSnapshot_HeldRecordWaitsForResume(t *testing.T) {
	f := newSealedInstallFixture(t)
	f.handler.sealCheckInterval = time.Millisecond
	f.sealAtFirstRecord(t, func() error {
		if f.node.IsPaused() {
			t.Error("the record was written while the shard was paused")
		}
		return nil
	})
	f.receiveWithHeldRecord(t)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := f.host.engine.PauseNode(ctx, f.node); err != nil {
		t.Fatalf("PauseNode while the record is held: %v", err)
	}
	f.unseal(t)
	f.host.engine.ResumeNode(f.node)
	f.requireInstalled(t)
	f.requireSettled(t)
}
