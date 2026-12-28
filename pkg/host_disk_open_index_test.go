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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// openIndexWrite is one key=value write an on-disk test store applied.
type openIndexWrite struct {
	index      uint64
	key, value string
}

// openIndexDiskSM is an on-disk state machine whose "database" is a map that
// survives a host restart only as the test hands it to the next instance:
// Open reports openAt as the durably applied index, and the map it starts
// with holds exactly the writes at or below that index.
type openIndexDiskSM struct {
	openAt uint64

	mu       sync.Mutex
	data     map[string]string
	history  []openIndexWrite
	recovers atomic.Int32
}

func newOpenIndexDiskSM(openAt uint64, history []openIndexWrite) *openIndexDiskSM {
	m := &openIndexDiskSM{openAt: openAt, data: make(map[string]string)}
	for _, w := range history {
		if w.index <= openAt {
			m.data[w.key] = w.value
			m.history = append(m.history, w)
		}
	}
	return m
}

func (m *openIndexDiskSM) Open(context.Context, string, <-chan struct{}) (uint64, error) {
	return m.openAt, nil
}

func (m *openIndexDiskSM) Update(_ context.Context, entries []sm.Entry, results []sm.Result) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i, e := range entries {
		results[i].Value = e.Index
		key, value, ok := bytes.Cut(e.Cmd, []byte("="))
		if !ok {
			continue
		}
		m.data[string(key)] = string(value)
		m.history = append(m.history, openIndexWrite{index: e.Index, key: string(key), value: string(value)})
	}
	return nil
}

func (m *openIndexDiskSM) Lookup(_ context.Context, query interface{}) (interface{}, error) {
	key, ok := query.(string)
	if !ok {
		return nil, fmt.Errorf("query %T is not a key", query)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.data[key], nil
}

func (m *openIndexDiskSM) Sync() error { return nil }

func (m *openIndexDiskSM) PrepareSnapshot() (interface{}, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return maps.Clone(m.data), nil
}

func (m *openIndexDiskSM) SaveSnapshot(_ context.Context, snapCtx interface{}, w io.Writer, _ <-chan struct{}) error {
	return json.NewEncoder(w).Encode(snapCtx)
}

func (m *openIndexDiskSM) RecoverFromSnapshot(_ context.Context, r io.Reader, _ <-chan struct{}) error {
	var data map[string]string
	if err := json.NewDecoder(r).Decode(&data); err != nil {
		return err
	}
	m.recovers.Add(1)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data = data
	return nil
}

func (m *openIndexDiskSM) Close(context.Context) error { return nil }

func (m *openIndexDiskSM) writes() []openIndexWrite {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]openIndexWrite(nil), m.history...)
}

var _ sm.DiskStateMachine = (*openIndexDiskSM)(nil)

func startOpenIndexHost(t *testing.T, cfg config.HostConfig, m *openIndexDiskSM) *Host {
	t.Helper()
	h, err := NewHost(cfg, WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	// Close may be called twice: the test closes the host itself to restart
	// it, and this closes one that a failed step left running.
	t.Cleanup(func() { h.Close() })
	create := func(uint64, uint64) interface{} { return m }
	if err := h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false, create, testShardConfig(1, 1)); err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	waitForLeader(t, h, 1)
	return h
}

// putOpenIndex writes key=value and returns the index it applied at.
func putOpenIndex(t *testing.T, h *Host, key, value string) uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	res, err := h.SyncPropose(ctx, 1, []byte(key+"="+value))
	if err != nil {
		t.Fatalf("SyncPropose %s=%s: %v", key, value, err)
	}
	return res.Value
}

func readOpenIndex(t *testing.T, h *Host, key, want string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	got, err := h.SyncRead(ctx, 1, key)
	if err != nil {
		t.Fatalf("SyncRead %s: %v", key, err)
	}
	if got != want {
		t.Fatalf("SyncRead %s = %v, want %q", key, got, want)
	}
}

// TestDiskOpenIndex_RecoversOnlyWhenBehindSnapshot pins the restart rule of
// docs/state-machines (engineering.md, "The interfaces" > "`DiskStateMachine`"):
// an index from Open below the local snapshot means the store is behind it,
// and StartShard recovers the store from the snapshot exactly once; an index
// at or above the snapshot means the store already holds it, and
// RecoverFromSnapshot is never called. Either way the restarted shard serves every write made before
// the restart and accepts and serves new ones.
func TestDiskOpenIndex_RecoversOnlyWhenBehindSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name         string
		open         string // "behind", "at" or "above" the snapshot index
		wantRecovers int32
	}{
		{name: "open below the snapshot index", open: "behind", wantRecovers: 1},
		{name: "open at the snapshot index", open: "at", wantRecovers: 0},
		{name: "open above the snapshot index", open: "above", wantRecovers: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testHostConfig(t)
			first := newOpenIndexDiskSM(0, nil)
			h := startOpenIndexHost(t, cfg, first)

			want := map[string]string{}
			var behindAt uint64
			for i := 1; i <= 4; i++ {
				key, value := fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i)
				idx := putOpenIndex(t, h, key, value)
				want[key] = value
				if i == 2 {
					behindAt = idx
				}
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			snapIdx, err := h.SyncRequestSnapshot(ctx, 1, SnapshotOption{
				OverrideCompactionOverhead: true,
				CompactionOverhead:         0,
			})
			cancel()
			if err != nil {
				t.Fatalf("SyncRequestSnapshot: %v", err)
			}
			if behindAt == 0 || behindAt >= snapIdx {
				t.Fatalf("write k2 applied at %d, want above 0 and below the snapshot index %d", behindAt, snapIdx)
			}
			var aboveAt uint64
			for i := 5; i <= 6; i++ {
				key, value := fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i)
				aboveAt = putOpenIndex(t, h, key, value)
				want[key] = value
			}
			if aboveAt <= snapIdx {
				t.Fatalf("write k6 applied at %d, want above the snapshot index %d", aboveAt, snapIdx)
			}
			h.Close()

			openAt := snapIdx
			switch tc.open {
			case "behind":
				openAt = behindAt
			case "above":
				openAt = aboveAt
			}
			second := newOpenIndexDiskSM(openAt, first.writes())
			h = startOpenIndexHost(t, cfg, second)

			if got := second.recovers.Load(); got != tc.wantRecovers {
				t.Fatalf("Open returned %d with a snapshot at %d: RecoverFromSnapshot called %d times, want %d",
					openAt, snapIdx, got, tc.wantRecovers)
			}
			// A read index needs an entry committed in the leader's term, so the
			// write after the restart goes first.
			putOpenIndex(t, h, "k7", "v7")
			want["k7"] = "v7"
			for key, value := range want {
				readOpenIndex(t, h, key, value)
			}
			if got := second.recovers.Load(); got != tc.wantRecovers {
				t.Fatalf("RecoverFromSnapshot called %d times after the restart's writes, want %d", got, tc.wantRecovers)
			}
		})
	}
}
