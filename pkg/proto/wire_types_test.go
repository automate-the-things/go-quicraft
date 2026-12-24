// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package proto

import (
	"errors"
	"fmt"
	"math/bits"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// wireTypesGolden records the message, entry and config-change types this
// build accepts on the wire. scripts/check-wire-version.sh compares it with
// the last release: a changed set, or a changed name for a value, needs a
// WireVersion bump. An old node refuses every batch that carries a message or
// entry type it does not know; a config change of a type it does not know is
// stored, inside an entry it accepts, and fails the shard when it is applied.
const wireTypesGolden = "testdata/wire_types.golden"

// wireTypesProbeLimit is the exclusive upper bound of the low type values
// probed. It must be a power of two: each low value is probed again with one
// higher bit set, from wireTypesProbeFirstBit to 63, so an accepted flag far
// above the limit is seen. A value accepted only with two or more bits at or
// above wireTypesProbeFirstBit set is not seen.
const wireTypesProbeLimit = 1024

// wireTypesProbeFirstBit is the lowest bit above every low probed value.
var wireTypesProbeFirstBit = bits.TrailingZeros64(wireTypesProbeLimit)

const wireTypesHeader = `# Wire types: the Message.Type, Entry.Type and ConfigChange.Type values
# MarshalTo and UnmarshalFrom accept, probed from 0 to 1023, and each of
# those with one higher bit set (a value valid only with two or more bits
# above bit 9 set is not seen), and on a <kind>-name line each accepted
# value with the name of its constant in pkg/proto. Regenerate with
#   go test ./pkg/proto/ -run TestWireTypesGolden -update
# A changed set or name needs a WireVersion bump; scripts/check-wire-version.sh
# fails the release otherwise.
`

// wireTypeProbe asks the production encoder and decoder whether one type
// value is accepted. It returns an error when the two directions disagree or
// when either fails with anything but the kind's refusal error.
type wireTypeProbe struct {
	kind    string
	refused error
	marshal func(v uint64) error
	// valid is a valid encoding and offset the byte offset of its type field.
	valid     func(t *testing.T) []byte
	offset    int
	unmarshal func(buf []byte) error
	// name is the name of the constant in pkg/proto an accepted value is, or
	// false when none is known.
	name func(v uint64) (string, bool)
}

// entryTypeNames names the entry type constants; an accepted entry type is
// one of them, with EntryCompressFlag or without it.
var entryTypeNames = map[uint64]string{
	EntryNormal:            "EntryNormal",
	EntryConfigChange:      "EntryConfigChange",
	EntryEncodedEntry:      "EntryEncodedEntry",
	EntryMetadata:          "EntryMetadata",
	EntryInitialMembership: "EntryInitialMembership",
}

func entryTypeName(v uint64) (string, bool) {
	if v&^(EntryTypeMask|EntryCompressFlag) != 0 {
		return "", false
	}
	name, ok := entryTypeNames[v&EntryTypeMask]
	if ok && v&EntryCompressFlag != 0 {
		name += "|EntryCompressFlag"
	}
	return name, ok
}

func mapName(names map[uint64]string) func(uint64) (string, bool) {
	return func(v uint64) (string, bool) {
		name, ok := names[v]
		return name, ok
	}
}

func wireTypeProbes() []wireTypeProbe {
	return []wireTypeProbe{
		{
			kind:    "message",
			refused: ErrInvalidMessageType,
			marshal: func(v uint64) error {
				m := Message{Type: v, From: 1, To: 2, ShardID: 1, Term: 1}
				buf := make([]byte, m.Size())
				_, err := m.MarshalTo(buf)
				return err
			},
			valid: func(t *testing.T) []byte {
				m := Message{Type: Heartbeat, From: 1, To: 2, ShardID: 1, Term: 1,
					Entries: []Entry{{Term: 1, Index: 1, Cmd: []byte("x")}}}
				buf := make([]byte, m.Size())
				if _, err := m.MarshalTo(buf); err != nil {
					t.Fatalf("message MarshalTo: %v", err)
				}
				return buf
			},
			offset: 0,
			unmarshal: func(buf []byte) error {
				var m Message
				_, err := m.UnmarshalFrom(buf)
				return err
			},
			name: mapName(messageTypeNames),
		},
		{
			kind:    "entry",
			refused: ErrInvalidEntryType,
			marshal: func(v uint64) error {
				e := Entry{Type: v, Term: 1, Index: 1, Cmd: []byte("x")}
				buf := make([]byte, e.Size())
				_, err := e.MarshalTo(buf)
				return err
			},
			valid: func(t *testing.T) []byte {
				e := Entry{Type: EntryNormal, Term: 1, Index: 1, Cmd: []byte("x")}
				buf := make([]byte, e.Size())
				if _, err := e.MarshalTo(buf); err != nil {
					t.Fatalf("entry MarshalTo: %v", err)
				}
				return buf
			},
			offset: 16,
			unmarshal: func(buf []byte) error {
				var e Entry
				_, err := e.UnmarshalFrom(buf)
				return err
			},
			name: entryTypeName,
		},
		{
			kind:    "config-change",
			refused: ErrInvalidConfigChangeType,
			marshal: func(v uint64) error {
				cc := ConfigChange{Type: v, ConfigChangeID: 1, ReplicaID: 2, Address: "a:1"}
				buf := make([]byte, cc.Size())
				_, err := cc.MarshalTo(buf)
				return err
			},
			valid: func(t *testing.T) []byte {
				cc := ConfigChange{Type: AddNode, ConfigChangeID: 1, ReplicaID: 2, Address: "a:1"}
				buf := make([]byte, cc.Size())
				if _, err := cc.MarshalTo(buf); err != nil {
					t.Fatalf("config change MarshalTo: %v", err)
				}
				return buf
			},
			offset: 8,
			unmarshal: func(buf []byte) error {
				var cc ConfigChange
				_, err := cc.UnmarshalFrom(buf)
				return err
			},
			name: mapName(configChangeTypeNames),
		},
	}
}

// accepted probes every value below wireTypesProbeLimit, and each of those
// with one bit at or above wireTypesProbeFirstBit set, and returns, in
// ascending order, those both directions accept.
func (p wireTypeProbe) accepted(t *testing.T) []uint64 {
	t.Helper()
	valid := p.valid(t)
	if err := p.unmarshal(valid); err != nil {
		t.Fatalf("%s: UnmarshalFrom of a valid encoding: %v", p.kind, err)
	}
	var out []uint64
	probe := func(v uint64) {
		mErr := p.marshal(v)
		buf := append([]byte(nil), valid...)
		putUint64(buf[p.offset:], v)
		uErr := p.unmarshal(buf)
		for dir, err := range map[string]error{"MarshalTo": mErr, "UnmarshalFrom": uErr} {
			if err != nil && !errors.Is(err, p.refused) {
				t.Fatalf("%s type %d: %s: %v, want nil or %v", p.kind, v, dir, err, p.refused)
			}
		}
		if (mErr == nil) != (uErr == nil) {
			t.Fatalf("%s type %d: MarshalTo says %v, UnmarshalFrom says %v; the directions must agree",
				p.kind, v, mErr, uErr)
		}
		if mErr == nil {
			out = append(out, v)
		}
	}
	for v := uint64(0); v < wireTypesProbeLimit; v++ {
		probe(v)
	}
	for bit := wireTypesProbeFirstBit; bit < 64; bit++ {
		for low := uint64(0); low < wireTypesProbeLimit; low++ {
			probe(low | 1<<bit)
		}
	}
	return out
}

// wireTypeRanges writes sorted values as comma-separated ranges: 0-4,16-20.
func wireTypeRanges(vs []uint64) string {
	var parts []string
	for i := 0; i < len(vs); {
		j := i
		for j+1 < len(vs) && vs[j+1] == vs[j]+1 {
			j++
		}
		if i == j {
			parts = append(parts, fmt.Sprintf("%d", vs[i]))
		} else {
			parts = append(parts, fmt.Sprintf("%d-%d", vs[i], vs[j]))
		}
		i = j + 1
	}
	if len(parts) == 0 {
		return "none"
	}
	return strings.Join(parts, ",")
}

func wireTypesGoldenContent(t *testing.T) string {
	t.Helper()
	var b strings.Builder
	b.WriteString(wireTypesHeader)
	for _, p := range wireTypeProbes() {
		vs := p.accepted(t)
		fmt.Fprintf(&b, "%s %s\n", p.kind, wireTypeRanges(vs))
		for _, v := range vs {
			name, ok := p.name(v)
			if !ok {
				t.Fatalf("%s type %d is accepted but names no constant in pkg/proto; add it to the %s names",
					p.kind, v, p.kind)
			}
			fmt.Fprintf(&b, "%s-name %d %s\n", p.kind, v, name)
		}
	}
	return b.String()
}

// TestWireTypesGolden pins the set of message, entry and config-change types
// this build accepts, as the production encoder and decoder report it, in
// testdata/wire_types.golden.
func TestWireTypesGolden(t *testing.T) {
	want := wireTypesGoldenContent(t)
	if *updateWireLayout {
		if err := os.MkdirAll(filepath.Dir(wireTypesGolden), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(wireTypesGolden, []byte(want), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	got, err := os.ReadFile(wireTypesGolden)
	if err != nil {
		t.Fatalf("read %s: %v; generate it with go test ./pkg/proto/ -run TestWireTypesGolden -update",
			wireTypesGolden, err)
	}
	if string(got) != want {
		t.Fatalf("the accepted wire types differ from %s.\n"+
			"Regenerate it with: go test ./pkg/proto/ -run TestWireTypesGolden -update\n"+
			"A release that changes the set must also bump WireVersion, set PreviousWireVersion "+
			"and send the new type only on a switched shard; scripts/check-wire-version.sh "+
			"fails the release otherwise.\ngot:\n%s\nwant:\n%s", wireTypesGolden, got, want)
	}
}

func TestWireTypeRanges(t *testing.T) {
	for _, tc := range []struct {
		in   []uint64
		want string
	}{
		{nil, "none"},
		{[]uint64{3}, "3"},
		{[]uint64{0, 1, 2, 3, 4, 16, 17, 18, 19, 20}, "0-4,16-20"},
		{[]uint64{0, 2, 3}, "0,2-3"},
	} {
		if got := wireTypeRanges(tc.in); got != tc.want {
			t.Errorf("wireTypeRanges(%v) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

// TestWireTypeProbeSeesHighBits checks the probe sees an entry type accepted
// only with one bit far above wireTypesProbeLimit set: a stub encoder and
// decoder accept EntryNormal and EntryNormal|1<<bit, and the probe must
// return exactly those two values.
func TestWireTypeProbeSeesHighBits(t *testing.T) {
	var entry wireTypeProbe
	for _, p := range wireTypeProbes() {
		if p.kind == "entry" {
			entry = p
		}
	}
	if entry.kind == "" {
		t.Fatal("wireTypeProbes has no entry probe")
	}
	for _, bit := range []uint{10, 32, 63} {
		high := uint64(EntryNormal) | 1<<bit
		accept := func(v uint64) error {
			if v == EntryNormal || v == high {
				return nil
			}
			return ErrInvalidEntryType
		}
		p := entry
		p.marshal = accept
		p.unmarshal = func(buf []byte) error {
			return accept(getUint64(buf[p.offset:]))
		}
		got := p.accepted(t)
		if len(got) != 2 || got[0] != EntryNormal || got[1] != high {
			t.Errorf("bit %d: accepted = %v, want [%d %d]", bit, got, uint64(EntryNormal), high)
		}
	}
}
