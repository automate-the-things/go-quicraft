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

package quicraft_perf

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"testing"

	qsm "github.com/jeremyhahn/go-quicraft/pkg/sm"
)

func TestEncodeParseKVCmdRoundTrip(t *testing.T) {
	key := []byte("bench-key")
	value := []byte("bench-value")
	cmd := encodeKVCmd(key, value)
	if len(cmd) != 3+len(key)+len(value) {
		t.Fatalf("encoded length = %d, want %d", len(cmd), 3+len(key)+len(value))
	}
	op, gotKey, gotValue := parseKVCmd(cmd)
	if op != opPut {
		t.Fatalf("op = %#x, want %#x", op, opPut)
	}
	if !bytes.Equal(gotKey, key) {
		t.Fatalf("key = %q, want %q", gotKey, key)
	}
	if !bytes.Equal(gotValue, value) {
		t.Fatalf("value = %q, want %q", gotValue, value)
	}
}

func TestMakeKVCmdFixedSize(t *testing.T) {
	cmd := makeKVCmd([]byte("k-0001"))
	if len(cmd) != proposalBytes {
		t.Fatalf("len = %d, want %d", len(cmd), proposalBytes)
	}
	op, key, value := parseKVCmd(cmd)
	if op != opPut || string(key) != "k-0001" || len(value) != proposalBytes-3-len("k-0001") {
		t.Fatalf("parse = (%#x, %q, %d bytes)", op, key, len(value))
	}
}

func TestParseKVCmdTruncated(t *testing.T) {
	for _, cmd := range [][]byte{nil, {}, {opPut}, {opPut, 0x00}} {
		op, key, value := parseKVCmd(cmd)
		if op != 0 || key != nil || value != nil {
			t.Fatalf("parseKVCmd(%v) = (%#x, %v, %v), want zero", cmd, op, key, value)
		}
	}
	// Header claims a 10-byte key but only 2 key bytes follow.
	cmd := []byte{opPut, 0x00, 0x0a, 'a', 'b'}
	op, key, value := parseKVCmd(cmd)
	if op != opPut {
		t.Fatalf("op = %#x, want %#x", op, opPut)
	}
	if key != nil || value != nil {
		t.Fatalf("truncated key parsed as key=%q value=%q", key, value)
	}
}

func getCmd(key []byte) []byte {
	cmd := make([]byte, 3+len(key))
	cmd[0] = opGet
	binary.BigEndian.PutUint16(cmd[1:3], uint16(len(key)))
	copy(cmd[3:], key)
	return cmd
}

func TestKVSMUpdateThenLookup(t *testing.T) {
	ctx := context.Background()
	s := newQuicraftKVSM()
	value := []byte("v1")
	entries := []qsm.Entry{
		{Cmd: encodeKVCmd([]byte("a"), value)},
		{Cmd: getCmd([]byte("a"))},
		{Cmd: getCmd([]byte("missing"))},
		{Cmd: []byte{0x7f, 0x00, 0x00}},
	}
	results := make([]qsm.Result, len(entries))
	if err := s.Update(ctx, entries, results); err != nil {
		t.Fatalf("Update: %v", err)
	}
	if results[0].Value != uint64(len(value)) {
		t.Fatalf("put result = %d, want %d", results[0].Value, len(value))
	}
	if results[1].Value != 1 || !bytes.Equal(results[1].Data, value) {
		t.Fatalf("get result = %+v, want value 1 data %q", results[1], value)
	}
	if results[2].Value != 0 || results[2].Data != nil {
		t.Fatalf("missing get result = %+v, want zero", results[2])
	}
	if results[3].Value != 0 {
		t.Fatalf("unknown op result = %+v, want zero", results[3])
	}

	// The stored value must not alias the entry's command buffer.
	entries[0].Cmd[len(entries[0].Cmd)-1] = 'X'

	got, err := s.Lookup(ctx, []byte("a"))
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if b, ok := got.([]byte); !ok || !bytes.Equal(b, value) {
		t.Fatalf("Lookup = %v, want %q", got, value)
	}
	nb, err := s.BytesLookup([]byte("a"))
	if err != nil || !bytes.Equal(nb, value) {
		t.Fatalf("BytesLookup = %q, %v, want %q", nb, err, value)
	}
	got, err = s.Lookup(ctx, "not-bytes")
	if err != nil || got != nil {
		t.Fatalf("Lookup(non-bytes) = %v, %v, want nil, nil", got, err)
	}
	if err := s.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestKVSMSnapshotRoundTrip(t *testing.T) {
	ctx := context.Background()
	src := newQuicraftKVSM()
	want := map[string][]byte{
		"alpha": []byte("1"),
		"beta":  []byte("two"),
		"empty": {},
		"big":   bytes.Repeat([]byte{0xab}, 300),
	}
	entries := make([]qsm.Entry, 0, len(want))
	for k, v := range want {
		entries = append(entries, qsm.Entry{Cmd: encodeKVCmd([]byte(k), v)})
	}
	if err := src.Update(ctx, entries, make([]qsm.Result, len(entries))); err != nil {
		t.Fatalf("Update: %v", err)
	}

	var buf bytes.Buffer
	if err := src.SaveSnapshot(ctx, &buf, nil); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	snap := buf.Bytes()

	dst := newQuicraftKVSM()
	// Pre-existing state must be replaced, not merged.
	if err := dst.Update(ctx, []qsm.Entry{{Cmd: encodeKVCmd([]byte("stale"), []byte("x"))}}, make([]qsm.Result, 1)); err != nil {
		t.Fatalf("Update: %v", err)
	}
	if err := dst.RecoverFromSnapshot(ctx, bytes.NewReader(snap), nil); err != nil {
		t.Fatalf("RecoverFromSnapshot: %v", err)
	}
	if len(dst.data) != len(want) {
		t.Fatalf("recovered %d keys, want %d", len(dst.data), len(want))
	}
	for k, v := range want {
		got, ok := dst.data[k]
		if !ok || !bytes.Equal(got, v) {
			t.Fatalf("key %q = %q (present %v), want %q", k, got, ok, v)
		}
	}

	// A truncated snapshot must fail rather than recover partial state.
	for _, n := range []int{0, 2, len(snap) - 1} {
		err := newQuicraftKVSM().RecoverFromSnapshot(ctx, bytes.NewReader(snap[:n]), nil)
		if err != io.ErrUnexpectedEOF && err != io.EOF {
			t.Fatalf("truncated at %d: err = %v, want EOF", n, err)
		}
	}
}
