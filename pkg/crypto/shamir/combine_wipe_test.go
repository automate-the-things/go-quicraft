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

package shamir

import (
	"bytes"
	"errors"
	"testing"
)

// TestCombineBytes_WipesDecodedOnReject keeps every buffer CombineBytes
// decodes a share into and reads it after the return: all of them are zero
// when a share is refused, when one is only partly decoded, and when the
// secret is returned. It swaps a package variable, so it must not run in
// parallel.
func TestCombineBytes_WipesDecodedOnReject(t *testing.T) {
	secret := []byte("a secret long enough for a few base64 groups")
	values, err := SplitBytes(secret, 2, 3)
	if err != nil {
		t.Fatalf("SplitBytes: %v", err)
	}
	broken := bytes.Clone(values[1])
	broken[16] = '!' // four whole groups decode before this one

	for _, tt := range []struct {
		name   string
		values [][]byte
		reject bool
	}{
		{"duplicate share", [][]byte{values[0], values[0]}, true},
		{"bad base64 share", [][]byte{values[0], broken}, true},
		{"success", [][]byte{values[0], values[1]}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var kept [][]byte
			t.Cleanup(testOnlyDecodeBuffers(func(b []byte) { kept = append(kept, b) }))

			got, err := CombineBytes(tt.values, 2)
			if tt.reject {
				var combineErr *CombineError
				if !errors.As(err, &combineErr) {
					t.Fatalf("CombineBytes error = %v, want *CombineError", err)
				}
				if got != nil {
					t.Fatalf("CombineBytes returned %d bytes with its error, want none", len(got))
				}
			} else if err != nil || !bytes.Equal(got, secret) {
				t.Fatalf("CombineBytes = %q, %v; want the secret", got, err)
			}

			if len(kept) != len(tt.values) {
				t.Fatalf("CombineBytes made %d decode buffers, want one for each of the %d shares", len(kept), len(tt.values))
			}
			for i, b := range kept {
				if len(b) < rawShareOverhead+len(secret) {
					t.Fatalf("decode buffer %d has %d bytes, too few for a share", i, len(b))
				}
				if !bytes.Equal(b, make([]byte, len(b))) {
					t.Errorf("decode buffer %d holds %x after CombineBytes returned, want zeros", i, b)
				}
			}
		})
	}
}
