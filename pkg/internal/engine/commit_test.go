package engine

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// gatedSaveLogDB holds every SaveState until release is closed, then
// returns err, or stores the update when err is nil. entered is closed by
// the first call.
type gatedSaveLogDB struct {
	*testLogDB
	entered chan struct{}
	release chan struct{}
	err     error
	once    sync.Once
}

func (db *gatedSaveLogDB) SaveState(updates []logdb.Update) error {
	db.once.Do(func() { close(db.entered) })
	<-db.release
	if db.err != nil {
		return db.err
	}
	return db.testLogDB.SaveState(updates)
}

// TestExecutePiggyback_LogMemoryRefusalLeavesBeforeSave: a leader's
// log-memory refusal (a RateLimit with the full hint) depends on nothing the
// piggyback saves, so the piggyback path sends it before the hard state is
// written, and a failed write neither holds nor drops it.
func TestExecutePiggyback_LogMemoryRefusalLeavesBeforeSave(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"blocked save", nil},
		{"failed save", errors.New("injected save failure")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ldb := newTestLogDB()
			sender := newTestSender()
			cw, _ := newPiggybackCommitWorker(t, ldb, sender)
			cw.retryHookForTest = func(int) {}
			peer, lr := newPiggybackFollower(t, ldb, 1, 1)
			cfg := config.Config{ShardID: 1, ReplicaID: 1}
			cfg.SetDefaults()
			node := NewNode(peer, newTestApplier(newTestSM()), lr, cfg, nil, "", nil)

			replicateTo(t, peer, 0, 0, 0, []proto.Entry{
				{Index: 1, Term: 1, Cmd: []byte("a")},
				{Index: 2, Term: 1, Cmd: []byte("b")},
			})
			saveCycle, err := peer.GetUpdate(true, 0)
			if err != nil {
				t.Fatalf("GetUpdate: %v", err)
			}
			node.commitPending.Store(true)
			cw.batch = append(cw.batch[:0], saveCycle)
			cw.batchNodes = []*Node{node}
			cw.processBatch()
			node.commitPending.Store(true)
			replicateTo(t, peer, 2, 1, 2, nil)
			piggyback, err := peer.GetPiggybackUpdate(node.lastApplied.Load())
			if err != nil {
				t.Fatalf("GetPiggybackUpdate: %v", err)
			}
			refusal := proto.Message{Type: proto.RateLimit, ShardID: 1, From: 1, To: 2, Hint: ^uint64(0)}
			piggyback.Messages = append(piggyback.Messages, refusal)

			gated := &gatedSaveLogDB{testLogDB: ldb, entered: make(chan struct{}), release: make(chan struct{}), err: tc.err}
			cw.logdb = gated
			before := sender.sentCount()
			done := make(chan struct{})
			go func() {
				defer close(done)
				cw.executePiggyback(node, piggyback)
			}()
			select {
			case <-gated.entered:
			case <-time.After(10 * time.Second):
				close(gated.release)
				t.Fatal("the piggyback never reached SaveState")
			}
			refusals := func() int {
				n := 0
				for _, m := range sender.sentMessages()[before:] {
					if m.Type == proto.RateLimit && m.To == 2 && m.Hint == ^uint64(0) {
						n++
					}
				}
				return n
			}
			sentWhileBlocked := refusals()
			close(gated.release)
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				t.Fatal("executePiggyback did not return after the save was released")
			}
			if sentWhileBlocked != 1 {
				t.Fatalf("refusals sent while the save was blocked: %d, want 1", sentWhileBlocked)
			}
			if got := refusals(); got != 1 {
				t.Fatalf("refusals sent in all: %d, want 1", got)
			}
		})
	}
}
