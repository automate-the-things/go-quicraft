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

package raft

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// refusalOrderHandler is a slog handler that notes every record written while
// a watched config-change binding (Peer.BindConfigChange) is still held, and,
// when panics is set, panics at the first record at Warn or above.
type refusalOrderHandler struct {
	p      *Peer
	watch  []uint64
	panics bool

	mu   sync.Mutex
	held []string
}

type refusalOrderPanic struct{}

func (h *refusalOrderHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *refusalOrderHandler) Handle(_ context.Context, rec slog.Record) error {
	h.mu.Lock()
	for _, k := range h.watch {
		if _, ok := h.p.boundConfigChanges.Load(k); ok {
			h.held = append(h.held, rec.Message)
			break
		}
	}
	h.mu.Unlock()
	if h.panics && rec.Level >= slog.LevelWarn {
		panic(refusalOrderPanic{})
	}
	return nil
}

func (h *refusalOrderHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *refusalOrderHandler) WithGroup(string) slog.Handler      { return h }

func refusalOrderPropose(entries ...proto.Entry) proto.Message {
	return proto.Message{Type: proto.Propose, Origin: proto.OriginLocal, Entries: entries}
}

func refusalOrderCC(t *testing.T, key uint64, cc proto.ConfigChange) proto.Entry {
	t.Helper()
	return proto.Entry{Type: proto.EntryConfigChange, Key: key, Cmd: marshalConfigChange(t, cc)}
}

type refusalOrderCase struct {
	name string
	// setup runs before the handler is installed.
	setup func(t *testing.T, p *Peer)
	batch func(t *testing.T) []proto.Entry
	// refusedKeys are the bound keys of the entries the leader refuses.
	refusedKeys []uint64
}

func refusalOrderCases() []refusalOrderCase {
	add := func(id uint64, addr string) proto.ConfigChange {
		return proto.ConfigChange{Type: proto.AddNode, ReplicaID: id, Address: addr}
	}
	normal := proto.Entry{Type: proto.EntryNormal, Key: 1, Cmd: []byte("n")}
	return []refusalOrderCase{
		{
			name: "second_change_in_batch",
			batch: func(t *testing.T) []proto.Entry {
				return []proto.Entry{refusalOrderCC(t, 11, add(7, "addr7")), refusalOrderCC(t, 12, add(8, "addr8"))}
			},
			refusedKeys: []uint64{12},
		},
		{
			name: "undecodable",
			batch: func(t *testing.T) []proto.Entry {
				return []proto.Entry{normal, {Type: proto.EntryConfigChange, Key: 21, Cmd: []byte{0xff, 0xff, 0xff}}}
			},
			refusedKeys: []uint64{21},
		},
		{
			name: "trailing_bytes",
			batch: func(t *testing.T) []proto.Entry {
				e := refusalOrderCC(t, 31, add(7, "addr7"))
				e.Cmd = append(e.Cmd, 0)
				return []proto.Entry{normal, e}
			},
			refusedKeys: []uint64{31},
		},
		{
			name: "fails_membership_validation",
			batch: func(t *testing.T) []proto.Entry {
				return []proto.Entry{normal, refusalOrderCC(t, 41, add(1, "addr1"))}
			},
			refusedKeys: []uint64{41},
		},
		{
			// Two bound malformed changes: the first one's log line must not
			// be written while the second one's binding is still held.
			name: "two_malformed_changes",
			batch: func(t *testing.T) []proto.Entry {
				e := refusalOrderCC(t, 62, add(7, "addr7"))
				e.Cmd = append(e.Cmd, 0)
				return []proto.Entry{normal, {Type: proto.EntryConfigChange, Key: 61, Cmd: []byte{0xff, 0xff, 0xff}}, e}
			},
			refusedKeys: []uint64{61, 62},
		},
		{
			// Two bound malformed changes: the first one's log line must not
			// be written while the second one's binding is still held.
			name: "two_malformed_changes",
			batch: func(t *testing.T) []proto.Entry {
				e := refusalOrderCC(t, 62, add(7, "addr7"))
				e.Cmd = append(e.Cmd, 0)
				return []proto.Entry{normal, {Type: proto.EntryConfigChange, Key: 61, Cmd: []byte{0xff, 0xff, 0xff}}, e}
			},
			refusedKeys: []uint64{61, 62},
		},
		{
			name: "change_pending",
			setup: func(t *testing.T, p *Peer) {
				if err := p.Handle(refusalOrderPropose(refusalOrderCC(t, 50, add(9, "addr9")))); err != nil {
					t.Fatalf("fixture: first change refused: %v", err)
				}
			},
			batch: func(t *testing.T) []proto.Entry {
				return []proto.Entry{normal, refusalOrderCC(t, 51, add(7, "addr7"))}
			},
			refusedKeys: []uint64{51},
		},
	}
}

func refusalOrderPeer(t *testing.T, tc refusalOrderCase) *Peer {
	t.Helper()
	quietLogs(t)
	p := leaderPeerWithMembership(t, proto.Membership{Addresses: map[uint64]string{1: "addr1"}})
	if tc.setup != nil {
		tc.setup(t, p)
	}
	for _, e := range tc.batch(t) {
		if e.Type == proto.EntryConfigChange {
			p.BindConfigChange(e.Key)
		}
	}
	return p
}

// TestPeerHandle_RefusalRecordedBeforeLog: a config change the leader refuses
// in a proposal batch gives up its binding before any log line is written,
// so nothing a log handler does can observe or strand it.
func TestPeerHandle_RefusalRecordedBeforeLog(t *testing.T) {
	for _, tc := range refusalOrderCases() {
		t.Run(tc.name, func(t *testing.T) {
			p := refusalOrderPeer(t, tc)
			h := &refusalOrderHandler{p: p, watch: tc.refusedKeys}
			slog.SetDefault(slog.New(h))

			var refused *ProposalEntriesRefusedError
			if err := p.Handle(refusalOrderPropose(tc.batch(t)...)); !errors.As(err, &refused) {
				t.Fatalf("Handle = %v, want *ProposalEntriesRefusedError", err)
			}
			if len(h.held) != 0 {
				t.Fatalf("log lines written while a refused binding of %v was held: %q", tc.refusedKeys, h.held)
			}
			for _, k := range tc.refusedKeys {
				if _, ok := p.boundConfigChanges.Load(k); ok {
					t.Fatalf("refused binding %d still held after Handle", k)
				}
			}
		})
	}
}

// TestPeerHandle_RefusalRecordedBeforePanic: a panic at the first log line
// of a refusal leaves no refused binding of the batch behind: per-entry lines
// are written only after the whole batch is classified.
func TestPeerHandle_RefusalRecordedBeforePanic(t *testing.T) {
	for _, tc := range refusalOrderCases() {
		t.Run(tc.name, func(t *testing.T) {
			p := refusalOrderPeer(t, tc)
			h := &refusalOrderHandler{p: p, panics: true}
			slog.SetDefault(slog.New(h))

			panicked := func() (got bool) {
				defer func() {
					if v := recover(); v != nil {
						if _, ok := v.(refusalOrderPanic); !ok {
							panic(v)
						}
						got = true
					}
				}()
				_ = p.Handle(refusalOrderPropose(tc.batch(t)...))
				return false
			}()
			if !panicked {
				t.Fatal("fixture: the refusal wrote no Warn line")
			}
			for _, k := range tc.refusedKeys {
				if _, ok := p.boundConfigChanges.Load(k); ok {
					t.Fatalf("refused binding %d held after a panic at the first log line", k)
				}
			}
		})
	}
}

// TestPeerHandle_MixedBatchRefusesOnlyInvalidChange: a batch holding a
// change that fails membership validation (an AddNode for a replica already
// in the membership) refuses that change alone. The rest of the batch,
// including a valid change after it, is appended exactly as a control peer
// appends the batch without it, and pends the same way.
func TestPeerHandle_MixedBatchRefusesOnlyInvalidChange(t *testing.T) {
	quietLogs(t)
	ms := proto.Membership{Addresses: map[uint64]string{1: "addr1"}}
	p := leaderPeerWithMembership(t, ms)
	control := leaderPeerWithMembership(t, ms)

	a := proto.Entry{Type: proto.EntryNormal, Key: 1, Cmd: []byte("a")}
	invalid := refusalOrderCC(t, 2, proto.ConfigChange{Type: proto.AddNode, ReplicaID: 1, Address: "addr1"})
	b := proto.Entry{Type: proto.EntryNormal, Key: 3, Cmd: []byte("b")}
	valid := refusalOrderCC(t, 4, proto.ConfigChange{Type: proto.AddNode, ReplicaID: 7, Address: "addr7"})
	p.BindConfigChange(invalid.Key)

	before, controlBefore := p.r.log.lastIndex(), control.r.log.lastIndex()
	if before != controlBefore {
		t.Fatalf("fixture: last index %d, control %d", before, controlBefore)
	}

	err := p.Handle(refusalOrderPropose(a, invalid, b, valid))
	var refused *ProposalEntriesRefusedError
	if !errors.As(err, &refused) {
		t.Fatalf("Handle = %v, want *ProposalEntriesRefusedError", err)
	}
	if len(refused.Refused) != 1 || refused.Refused[0].Pos != 1 || refused.Refused[0].Entry.Key != invalid.Key {
		t.Fatalf("refused = %+v, want only the invalid change at position 1", refused.Refused)
	}
	if !errors.Is(refused.Refused[0].Err, ErrNodeAlreadyExists) {
		t.Fatalf("refusal error = %v, want ErrNodeAlreadyExists", refused.Refused[0].Err)
	}
	if _, ok := p.boundConfigChanges.Load(invalid.Key); ok {
		t.Fatal("the refused change's binding is still held")
	}
	if err := control.Handle(refusalOrderPropose(a, b, valid)); err != nil {
		t.Fatalf("control Handle = %v", err)
	}

	last, controlLast := p.r.log.lastIndex(), control.r.log.lastIndex()
	if last != controlLast || last != before+3 {
		t.Fatalf("last index %d, control %d, want %d", last, controlLast, before+3)
	}
	got, err := p.r.log.entries(before+1, last+1, 0)
	if err != nil {
		t.Fatalf("entries: %v", err)
	}
	want, err := control.r.log.entries(before+1, last+1, 0)
	if err != nil {
		t.Fatalf("control entries: %v", err)
	}
	for i := range want {
		g, w := got[i], want[i]
		if g.Index != w.Index || g.Term != w.Term || g.Type != w.Type || g.Key != w.Key || string(g.Cmd) != string(w.Cmd) {
			t.Fatalf("entry %d = %+v, control %+v", i, g, w)
		}
	}
	if p.r.pendingConfigChange != control.r.pendingConfigChange || !p.r.pendingConfigChange {
		t.Fatalf("pendingConfigChange %v, control %v, want both true", p.r.pendingConfigChange, control.r.pendingConfigChange)
	}
	if p.r.log.committed != control.r.log.committed {
		t.Fatalf("committed %d, control %d", p.r.log.committed, control.r.log.committed)
	}
}


// TestPeerHandle_TwoRefusedChangesReleasedBeforeWarn: with two bound,
// malformed config changes in one batch, both bindings are released before
// any per-entry diagnostic is written. A handler that watches both keys sees
// no line while either is held, and a panic at the first warning leaves
// neither held.
func TestPeerHandle_TwoRefusedChangesReleasedBeforeWarn(t *testing.T) {
	batch := func(t *testing.T) []proto.Entry {
		undecodable := proto.Entry{Type: proto.EntryConfigChange, Key: 61, Cmd: []byte{0xff, 0xff, 0xff}}
		trailing := refusalOrderCC(t, 62, proto.ConfigChange{Type: proto.AddNode, ReplicaID: 7, Address: "addr7"})
		trailing.Cmd = append(trailing.Cmd, 0)
		return []proto.Entry{undecodable, trailing}
	}
	tc := refusalOrderCase{name: "two_malformed", batch: batch}
	keys := []uint64{61, 62}
	for _, panics := range []bool{false, true} {
		p := refusalOrderPeer(t, tc)
		h := &refusalOrderHandler{p: p, watch: keys, panics: panics}
		slog.SetDefault(slog.New(h))

		panicked := func() (got bool) {
			defer func() {
				if v := recover(); v != nil {
					if _, ok := v.(refusalOrderPanic); !ok {
						panic(v)
					}
					got = true
				}
			}()
			_ = p.Handle(refusalOrderPropose(batch(t)...))
			return false
		}()
		if panics && !panicked {
			t.Fatal("fixture: the refusal wrote no Warn line")
		}
		if len(h.held) != 0 {
			t.Fatalf("panics=%v: log lines written while a refused binding was held: %q", panics, h.held)
		}
		for _, k := range keys {
			if _, ok := p.boundConfigChanges.Load(k); ok {
				t.Fatalf("panics=%v: refused binding %d still held after Handle", panics, k)
			}
		}
	}
}
