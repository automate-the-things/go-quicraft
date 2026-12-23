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
	"errors"
	"io"
	"testing"

	qsm "github.com/jeremyhahn/go-quicraft/pkg/sm"
)

func TestEncodeParseKVCmdRoundTrip(t *testing.T) {
	cases := []struct {
		name       string
		key, value []byte
	}{
		{"key and value", []byte("alpha"), []byte("one")},
		{"empty value", []byte("k"), []byte{}},
		{"empty key", []byte{}, []byte("v")},
		{"binary", []byte{0x00, 0xff}, []byte{0x01, 0x00, 0x02}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cmd := encodeKVCmd(tc.key, tc.value)
			if want := 3 + len(tc.key) + len(tc.value); len(cmd) != want {
				t.Fatalf("encoded length = %d, want %d", len(cmd), want)
			}
			op, key, value := parseKVCmd(cmd)
			if op != opPut {
				t.Fatalf("op = %#x, want %#x", op, opPut)
			}
			if !bytes.Equal(key, tc.key) {
				t.Fatalf("key = %q, want %q", key, tc.key)
			}
			if !bytes.Equal(value, tc.value) {
				t.Fatalf("value = %q, want %q", value, tc.value)
			}
		})
	}
}

func TestMakeKVCmdIsProposalSized(t *testing.T) {
	key := []byte("bench-key")
	cmd := makeKVCmd(key)
	if len(cmd) != proposalBytes {
		t.Fatalf("len = %d, want %d", len(cmd), proposalBytes)
	}
	op, gotKey, value := parseKVCmd(cmd)
	if op != opPut || !bytes.Equal(gotKey, key) {
		t.Fatalf("parsed op=%#x key=%q, want op=%#x key=%q", op, gotKey, opPut, key)
	}
	if want := proposalBytes - 3 - len(key); len(value) != want {
		t.Fatalf("value length = %d, want %d", len(value), want)
	}
}

func TestParseKVCmdMalformed(t *testing.T) {
	// Key length 5 but only 2 key bytes present.
	short := []byte{opPut, 0x00, 0x05, 'a', 'b'}
	cases := []struct {
		name   string
		cmd    []byte
		wantOp byte
	}{
		{"nil", nil, 0},
		{"one byte", []byte{opPut}, 0},
		{"two bytes", []byte{opPut, 0x00}, 0},
		{"key length past end", short, opPut},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			op, key, value := parseKVCmd(tc.cmd)
			if op != tc.wantOp {
				t.Fatalf("op = %#x, want %#x", op, tc.wantOp)
			}
			if key != nil || value != nil {
				t.Fatalf("key=%q value=%q, want both nil", key, value)
			}
		})
	}
}

func TestUpdateThenLookups(t *testing.T) {
	ctx := context.Background()
	s := newQuicraftKVSM()

	value := []byte("v1")
	put := encodeKVCmd([]byte("k1"), value)
	get := append([]byte(nil), put...)
	get[0] = opGet
	missing := encodeKVCmd([]byte("absent"), nil)
	missing[0] = opGet
	unknown := encodeKVCmd([]byte("k2"), []byte("x"))
	unknown[0] = 0x7f

	entries := []qsm.Entry{
		{Index: 1, Cmd: put},
		{Index: 2, Cmd: get},
		{Index: 3, Cmd: missing},
		{Index: 4, Cmd: unknown},
		{Index: 5, Cmd: []byte{opPut}},
	}
	results := make([]qsm.Result, len(entries))
	if err := s.Update(ctx, entries, results); err != nil {
		t.Fatalf("Update: %v", err)
	}
	if results[0].Value != uint64(len(value)) {
		t.Fatalf("put result = %d, want %d", results[0].Value, len(value))
	}
	if results[1].Value != 1 || !bytes.Equal(results[1].Data, value) {
		t.Fatalf("get result = %+v, want Value 1 Data %q", results[1], value)
	}
	if results[2].Value != 0 || results[2].Data != nil {
		t.Fatalf("missing get result = %+v, want zero", results[2])
	}
	if results[3].Value != 0 || results[4].Value != 0 {
		t.Fatalf("unknown/malformed results = %+v %+v, want zero", results[3], results[4])
	}

	// The state machine owns its copy: changing the proposal does not
	// change the stored value.
	put[3+2] = 'X'

	got, err := s.BytesLookup([]byte("k1"))
	if err != nil || !bytes.Equal(got, value) {
		t.Fatalf("BytesLookup = %q, %v; want %q", got, err, value)
	}
	res, err := s.Lookup(ctx, []byte("k1"))
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if b, ok := res.([]byte); !ok || !bytes.Equal(b, value) {
		t.Fatalf("Lookup = %#v, want %q", res, value)
	}
	if got, _ := s.BytesLookup([]byte("k2")); got != nil {
		t.Fatalf("unknown op stored k2 = %q", got)
	}
	if v, err := s.Lookup(ctx, "k1"); v != nil || err != nil {
		t.Fatalf("Lookup with non-[]byte query = %#v, %v; want nil, nil", v, err)
	}
}

func TestSnapshotRecoverIntoFreshSM(t *testing.T) {
	ctx := context.Background()
	src := newQuicraftKVSM()
	want := map[string][]byte{
		"a":     []byte("1"),
		"bb":    []byte("22"),
		"empty": {},
	}
	var entries []qsm.Entry
	i := uint64(1)
	for k, v := range want {
		entries = append(entries, qsm.Entry{Index: i, Cmd: encodeKVCmd([]byte(k), v)})
		i++
	}
	if err := src.Update(ctx, entries, make([]qsm.Result, len(entries))); err != nil {
		t.Fatalf("Update: %v", err)
	}

	var buf bytes.Buffer
	if err := src.SaveSnapshot(ctx, &buf, nil); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	if got := binary.BigEndian.Uint32(buf.Bytes()[:4]); got != uint32(len(want)) {
		t.Fatalf("snapshot count = %d, want %d", got, len(want))
	}

	dst := newQuicraftKVSM()
	// A key present before recovery is gone after it.
	stale := []qsm.Entry{{Index: 1, Cmd: encodeKVCmd([]byte("stale"), []byte("s"))}}
	if err := dst.Update(ctx, stale, make([]qsm.Result, 1)); err != nil {
		t.Fatalf("Update: %v", err)
	}
	if err := dst.RecoverFromSnapshot(ctx, bytes.NewReader(buf.Bytes()), nil); err != nil {
		t.Fatalf("RecoverFromSnapshot: %v", err)
	}
	if len(dst.data) != len(want) {
		t.Fatalf("recovered %d keys, want %d", len(dst.data), len(want))
	}
	for k, v := range want {
		got, err := dst.BytesLookup([]byte(k))
		if err != nil || !bytes.Equal(got, v) {
			t.Fatalf("key %q = %q, %v; want %q", k, got, err, v)
		}
	}
	if got, _ := dst.BytesLookup([]byte("stale")); got != nil {
		t.Fatalf("stale key survived recovery: %q", got)
	}
	if err := dst.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestRecoverFromTruncatedSnapshot(t *testing.T) {
	ctx := context.Background()
	src := newQuicraftKVSM()
	entries := []qsm.Entry{{Index: 1, Cmd: encodeKVCmd([]byte("key"), []byte("value"))}}
	if err := src.Update(ctx, entries, make([]qsm.Result, 1)); err != nil {
		t.Fatalf("Update: %v", err)
	}
	var buf bytes.Buffer
	if err := src.SaveSnapshot(ctx, &buf, nil); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	full := buf.Bytes()
	for n := 0; n < len(full); n++ {
		err := newQuicraftKVSM().RecoverFromSnapshot(ctx, bytes.NewReader(full[:n]), nil)
		if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("truncated at %d: err = %v, want EOF", n, err)
		}
	}
}
