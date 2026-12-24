// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package proto

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// wireTypesGolden records the message, entry and config-change types this
// build accepts on the wire. scripts/check-wire-version.sh compares it with
// the last release: a changed set needs a WireVersion bump, because an old
// node refuses every batch that carries a type it does not know.
const wireTypesGolden = "testdata/wire_types.golden"

// wireTypesProbeLimit is the exclusive upper bound of the type values probed.
const wireTypesProbeLimit = 1024

const wireTypesHeader = `# Wire types: the Message.Type, Entry.Type and ConfigChange.Type values
# MarshalTo and UnmarshalFrom accept, probed from 0 to 1023. Regenerate with
#   go test ./pkg/proto/ -run TestWireTypesGolden -update
# A changed set needs a WireVersion bump; scripts/check-wire-version.sh fails
# the release otherwise.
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
		},
	}
}

// accepted probes every value below wireTypesProbeLimit and returns those
// both directions accept.
func (p wireTypeProbe) accepted(t *testing.T) []uint64 {
	t.Helper()
	valid := p.valid(t)
	if err := p.unmarshal(valid); err != nil {
		t.Fatalf("%s: UnmarshalFrom of a valid encoding: %v", p.kind, err)
	}
	var out []uint64
	for v := uint64(0); v < wireTypesProbeLimit; v++ {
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
		fmt.Fprintf(&b, "%s %s\n", p.kind, wireTypeRanges(p.accepted(t)))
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
