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

package quicraft

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// incarnationGate holds back the apply of every state machine incarnation
// after the first while it is armed.
type incarnationGate struct {
	armed       atomic.Bool
	release     chan struct{}
	releaseOnce sync.Once
}

func (g *incarnationGate) open() { g.releaseOnce.Do(func() { close(g.release) }) }

// incarnationKV is a key-value state machine: each entry's command is a key
// stored with the value "v". Lookup returns the key's value, nil when absent.
// An incarnation after the first waits in Update while the gate is armed.
type incarnationKV struct {
	mockStateMachine
	gate  *incarnationGate
	later bool
	mu    sync.Mutex
	data  map[string][]byte
}

func (s *incarnationKV) Update(ctx context.Context, entries []sm.Entry, results []sm.Result) error {
	if s.later && s.gate.armed.Load() {
		select {
		case <-s.gate.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	s.mu.Lock()
	for _, e := range entries {
		if len(e.Cmd) > 0 {
			s.data[string(e.Cmd)] = []byte("v")
		}
	}
	s.mu.Unlock()
	return s.mockStateMachine.Update(ctx, entries, results)
}

func (s *incarnationKV) Lookup(_ context.Context, query interface{}) (interface{}, error) {
	key, _ := query.([]byte)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.data[string(key)], nil
}

// startIncarnationShard starts shard 1 on a fresh host, writes key "k" and
// adds observer 2, and installs syncReadLookupHook so that the first read to
// reach its lookup stage restarts the shard, with the new incarnation's
// apply held back, between its confirmed read index and its lookup. The
// returned flag is set once the hook has restarted the shard.
func startIncarnationShard(t *testing.T) (*Host, *atomic.Bool) {
	t.Helper()
	gate := &incarnationGate{release: make(chan struct{})}
	var created atomic.Int64
	create := func(uint64, uint64) interface{} {
		return &incarnationKV{gate: gate, later: created.Add(1) > 1, data: make(map[string][]byte)}
	}
	h := newTestHost(t)
	// Registered after newTestHost's Close, so it runs first: Close waits
	// for the held Update.
	t.Cleanup(gate.open)
	members := map[uint64]string{1: "127.0.0.1:5000"}
	if err := h.StartShard(members, false, create, testShardConfig(1, 1)); err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	waitForLeader(t, h, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := h.SyncPropose(ctx, 1, []byte("k")); err != nil {
		t.Fatalf("SyncPropose: %v", err)
	}
	if err := h.SyncRequestAddObserver(ctx, 1, 2, "127.0.0.1:5001", 0); err != nil {
		t.Fatalf("SyncRequestAddObserver: %v", err)
	}

	var once sync.Once
	ran := new(atomic.Bool)
	hook := func() {
		once.Do(func() {
			ran.Store(true)
			if err := h.StopShard(1); err != nil {
				t.Errorf("StopShard in the lookup stage: %v", err)
				return
			}
			gate.armed.Store(true)
			if err := h.StartShard(members, false, create, testShardConfig(1, 1)); err != nil {
				t.Errorf("StartShard in the lookup stage: %v", err)
			}
		})
	}
	syncReadLookupHook.Store(&hook)
	t.Cleanup(func() { syncReadLookupHook.Store(nil) })
	return h, ran
}

// TestSyncRead_ShardRestartedBeforeLookup_NeverReadsLaterIncarnation: a
// linearizable read whose shard restarts between the confirmed read index
// and the lookup is answered by the node it was confirmed on, which was
// stopped, so it fails with ErrClosed; it never answers from the restarted
// incarnation, which has not applied the confirmed index and has no "k".
func TestSyncRead_ShardRestartedBeforeLookup_NeverReadsLaterIncarnation(t *testing.T) {
	reads := map[string]func(ctx context.Context, h *Host) ([]byte, error){
		"SyncRead": func(ctx context.Context, h *Host) ([]byte, error) {
			v, err := h.SyncRead(ctx, 1, []byte("k"))
			b, _ := v.([]byte)
			return b, err
		},
		"SyncReadBuf": func(ctx context.Context, h *Host) ([]byte, error) {
			v, release, err := h.SyncReadBuf(ctx, 1, []byte("k"))
			b := append([]byte(nil), v...)
			release()
			return b, err
		},
	}
	for name, read := range reads {
		t.Run(name, func(t *testing.T) {
			h, ran := startIncarnationShard(t)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			v, err := read(ctx, h)
			if !ran.Load() {
				t.Fatalf("%s did not reach the lookup stage hook", name)
			}
			if !errors.Is(err, ErrClosed) {
				t.Fatalf("%s returned %q, err = %v, want ErrClosed: the node the read was confirmed on was stopped", name, v, err)
			}
		})
	}
}

// TestSyncGetShardMembership_ShardRestartedBeforeRead_NeverReadsLaterIncarnation:
// the membership read is answered by the node its read index was confirmed
// on, which was stopped, so it fails with ErrClosed; it never returns the restarted incarnation's membership,
// which lacks the committed observer.
func TestSyncGetShardMembership_ShardRestartedBeforeRead_NeverReadsLaterIncarnation(t *testing.T) {
	h, ran := startIncarnationShard(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	m, err := h.SyncGetShardMembership(ctx, 1)
	if !ran.Load() {
		t.Fatal("SyncGetShardMembership did not reach the lookup stage hook")
	}
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("SyncGetShardMembership returned %+v, err = %v, want ErrClosed: the node the read was confirmed on was stopped", m, err)
	}
}
