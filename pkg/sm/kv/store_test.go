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

package kv

import (
	"bytes"
	"errors"
	"io"
	"math"
	"testing"
)

// TestReadSnapshot_CapsHint checks that a declared count over the cap reaches
// the store as the cap, that a smaller one reaches it as is, and that a stream
// with fewer pairs than declared is refused.
func TestReadSnapshot_CapsHint(t *testing.T) {
	cases := []struct {
		name   string
		stream []byte
		hint   int
	}{
		{"over_cap", []byte{0xFF, 0xFF, 0xFF, 0xFF}, maxSnapshotMapHint},
		{"under_cap", []byte{0x02, 0x01, 0x00, 0x00}, 258},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var hints []int
			err := readSnapshot(bytes.NewReader(tc.stream), nil,
				func(hint int) { hints = append(hints, hint) },
				func(key, val []byte) { t.Errorf("put(%q, %q) from a stream without pairs", key, val) },
			)
			if !errors.Is(err, io.EOF) {
				t.Errorf("readSnapshot = %v, want io.EOF", err)
			}
			if len(hints) != 1 || hints[0] != tc.hint {
				t.Errorf("hints = %v, want [%d]", hints, tc.hint)
			}
		})
	}
}

// TestReadSnapshot_NoCountNoStart checks that start is not called when the
// stream ends inside the count.
func TestReadSnapshot_NoCountNoStart(t *testing.T) {
	err := readSnapshot(bytes.NewReader([]byte{0x01, 0x00}), nil,
		func(hint int) { t.Errorf("start(%d) without a count", hint) },
		func(_, _ []byte) { t.Error("put without a count") },
	)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("readSnapshot = %v, want io.ErrUnexpectedEOF", err)
	}
}

// TestDecodeEntry_RefusesUnknownOps checks that decodeEntry accepts the four
// commands and refuses every other op byte.
func TestDecodeEntry_RefusesUnknownOps(t *testing.T) {
	for op := 0; op <= math.MaxUint8; op++ {
		_, ok := decodeEntry([]byte{byte(op), 0x00, 0x00})
		want := op >= int(OpPut) && op <= int(OpPutIfAbsent)
		if ok != want {
			t.Errorf("decodeEntry(op %d) ok = %v, want %v", op, ok, want)
		}
	}
}
