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
	"context"
	"testing"
)

// TestByteFormat_Commands checks the exact bytes of each encoded command
// with an absent value, an empty value and an empty key.
func TestByteFormat_Commands(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name       string
		key, value []byte
		want       []byte // without the op byte
	}{
		{"nil_value", []byte("k"), nil, []byte{0x01, 0x00, 'k'}},
		{"empty_value", []byte("k"), []byte{}, []byte{0x01, 0x00, 'k'}},
		{"empty_key", nil, nil, []byte{0x00, 0x00}},
	}
	for _, enc := range wireEncoders() {
		for _, tc := range cases {
			t.Run(enc.name+"/"+tc.name, func(t *testing.T) {
				got := mustWireEncode(ctx, t, enc, tc.key, tc.value)
				want := append([]byte{enc.op}, tc.want...)
				if !bytes.Equal(got, want) {
					t.Errorf("encoded = %#v, want %#v", got, want)
				}
			})
		}
	}
}

// TestByteFormat_Snapshot checks the exact bytes each store writes: a
// four-byte little-endian count, then every pair in key order with a
// four-byte little-endian length before the key and before the value. A store
// recovered from those bytes writes them again.
func TestByteFormat_Snapshot(t *testing.T) {
	long := bytes.Repeat([]byte{'v'}, 258)
	cases := []struct {
		name string
		kvs  []string
		want []byte
	}{
		{"empty", nil, []byte{0, 0, 0, 0}},
		{
			"pairs", []string{"b", "xyz", "ab", string(long), "a", "", "", "0"},
			bytes.Join([][]byte{
				{4, 0, 0, 0},
				{0, 0, 0, 0}, {1, 0, 0, 0}, []byte("0"),
				{1, 0, 0, 0}, []byte("a"), {0, 0, 0, 0},
				{2, 0, 0, 0}, []byte("ab"), {2, 1, 0, 0}, long,
				{1, 0, 0, 0}, []byte("b"), {3, 0, 0, 0}, []byte("xyz"),
			}, nil),
		},
	}
	for _, tc := range cases {
		restored := backends()
		for i, b := range backends() {
			t.Run(b.name+"/"+tc.name, func(t *testing.T) {
				ctx := context.Background()
				putAll(t, b, tc.kvs...)
				var first bytes.Buffer
				if err := b.save(ctx, &first, nil); err != nil {
					t.Fatalf("SaveSnapshot = %v", err)
				}
				if !bytes.Equal(first.Bytes(), tc.want) {
					t.Fatalf("snapshot = %#v, want %#v", first.Bytes(), tc.want)
				}
				if err := restored[i].recov(ctx, bytes.NewReader(tc.want), nil); err != nil {
					t.Fatalf("RecoverFromSnapshot = %v", err)
				}
				var second bytes.Buffer
				if err := restored[i].save(ctx, &second, nil); err != nil {
					t.Fatalf("SaveSnapshot after recovery = %v", err)
				}
				if !bytes.Equal(second.Bytes(), tc.want) {
					t.Fatalf("snapshot after recovery = %#v, want %#v", second.Bytes(), tc.want)
				}
			})
		}
	}
}
