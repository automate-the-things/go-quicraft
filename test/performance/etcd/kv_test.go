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

package etcd_perf

import (
	"bytes"
	"encoding/binary"
	"testing"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

// These tests carry no build tag, so the module's test gate runs them: the
// command encoding and the request waiters decide what every benchmark
// measures.

func TestKVCmd_RoundTrip(t *testing.T) {
	for _, tc := range []struct {
		name       string
		key, value []byte
	}{
		{"key and value", []byte("bench-key"), []byte("some value")},
		{"empty value", []byte("k"), nil},
		{"empty key", nil, []byte("v")},
	} {
		cmd := encodeKVCmd(tc.key, tc.value)
		if want := 3 + len(tc.key) + len(tc.value); len(cmd) != want {
			t.Errorf("%s: encoded %d bytes, want %d", tc.name, len(cmd), want)
		}
		op, key, value := parseKVCmd(cmd)
		if op != opPut {
			t.Errorf("%s: op %#x, want %#x", tc.name, op, opPut)
		}
		if !bytes.Equal(key, tc.key) || !bytes.Equal(value, tc.value) {
			t.Errorf("%s: parsed key %q value %q, want %q %q", tc.name, key, value, tc.key, tc.value)
		}
	}
}

func TestKVCmd_Malformed(t *testing.T) {
	if op, key, value := parseKVCmd(nil); op != 0 || key != nil || value != nil {
		t.Errorf("nil command parsed as op %#x key %q value %q", op, key, value)
	}
	if op, key, value := parseKVCmd([]byte{opPut, 0}); op != 0 || key != nil || value != nil {
		t.Errorf("a command shorter than its header parsed as op %#x key %q value %q", op, key, value)
	}
	// The header claims a 10-byte key but only 2 bytes follow.
	short := []byte{opPut, 0, 10, 'a', 'b'}
	if op, key, value := parseKVCmd(short); op != opPut || key != nil || value != nil {
		t.Errorf("a truncated key parsed as op %#x key %q value %q", op, key, value)
	}
}

func TestMakeRequestCmd_CarriesRequestID(t *testing.T) {
	key := []byte("key-3")
	const id uint64 = 0x0102030405060708
	cmd := makeRequestCmd(key, id)
	if len(cmd) != proposalBytes {
		t.Fatalf("request command is %d bytes, want %d", len(cmd), proposalBytes)
	}
	op, gotKey, _ := parseKVCmd(cmd)
	if op != opPut || !bytes.Equal(gotKey, key) {
		t.Errorf("request command parsed as op %#x key %q", op, gotKey)
	}
	got, ok := requestID(cmd)
	if !ok || got != id {
		t.Errorf("requestID = %#x, %v; want %#x, true", got, ok, id)
	}
	// The id occupies the padding only: the plain command has the same size.
	if plain := makeKVCmd(key); len(plain) != len(cmd) {
		t.Errorf("makeKVCmd is %d bytes, makeRequestCmd %d", len(plain), len(cmd))
	}
}

func TestRequestID_NoRequest(t *testing.T) {
	for _, tc := range []struct {
		name string
		cmd  []byte
	}{
		{"nil", nil},
		{"value shorter than an id", encodeKVCmd([]byte("k"), []byte{1, 2, 3})},
		{"key fills the command", makeKVCmd(bytes.Repeat([]byte("k"), proposalBytes-3))},
		{"not a put", append([]byte{0x02}, makeRequestCmd([]byte("k"), 9)[1:]...)},
		{"truncated key", []byte{opPut, 0, 10, 'a'}},
	} {
		if id, ok := requestID(tc.cmd); ok {
			t.Errorf("%s: requestID = %d, true; want no request", tc.name, id)
		}
	}
}

func TestWaiters_CompleteDeliversOnce(t *testing.T) {
	w := newWaiters()
	ch := w.register(7)
	other := w.register(8)
	w.complete(7, 42)
	select {
	case v := <-ch:
		if v != 42 {
			t.Errorf("waiter got %d, want 42", v)
		}
	default:
		t.Fatal("complete delivered nothing to the registered waiter")
	}
	// A second completion of the same id finds no waiter and must not block.
	w.complete(7, 43)
	select {
	case v := <-ch:
		t.Errorf("waiter got a second value %d", v)
	default:
	}
	select {
	case v := <-other:
		t.Errorf("another request's waiter got %d", v)
	default:
	}
}

func TestWaiters_CancelledGetsNothing(t *testing.T) {
	w := newWaiters()
	ch := w.register(1)
	w.cancel(1)
	w.complete(1, 5)
	select {
	case v := <-ch:
		t.Errorf("cancelled waiter got %d", v)
	default:
	}
}

func TestWaiters_UnknownIDIsHarmless(t *testing.T) {
	w := newWaiters()
	w.complete(99, 1)
	w.cancel(99)
	ch := w.register(100)
	w.complete(99, 2)
	select {
	case v := <-ch:
		t.Errorf("waiter of 100 got %d from a completion of 99", v)
	default:
	}
}

func TestWaiters_CompleteEntries(t *testing.T) {
	w := newWaiters()
	ch := w.register(11)
	conf := w.register(12)
	entry := func(typ raftpb.EntryType, index uint64, data []byte) *raftpb.Entry {
		return &raftpb.Entry{Type: &typ, Index: &index, Data: data}
	}
	w.completeEntries([]*raftpb.Entry{
		entry(raftpb.EntryNormal, 3, nil),
		entry(raftpb.EntryNormal, 4, makeKVCmd([]byte("k"))),
		entry(raftpb.EntryConfChange, 5, makeRequestCmd([]byte("k"), 12)),
		entry(raftpb.EntryNormal, 6, makeRequestCmd([]byte("k"), 11)),
	})
	select {
	case v := <-ch:
		if v != 6 {
			t.Errorf("waiter got index %d, want 6", v)
		}
	default:
		t.Fatal("the applied entry carrying request 11 completed nothing")
	}
	select {
	case v := <-conf:
		t.Errorf("a conf-change entry completed a waiter with %d", v)
	default:
	}
}

func TestWaiters_CompleteReadStates(t *testing.T) {
	w := newWaiters()
	ch := w.register(21)
	ctx := make([]byte, 8)
	binary.BigEndian.PutUint64(ctx, 21)
	w.completeReadStates([]raft.ReadState{
		{Index: 1, RequestCtx: []byte("short")},
		{Index: 9, RequestCtx: ctx},
	})
	select {
	case v := <-ch:
		if v != 9 {
			t.Errorf("read waiter got index %d, want 9", v)
		}
	default:
		t.Fatal("the ReadState for request 21 completed nothing")
	}
}
