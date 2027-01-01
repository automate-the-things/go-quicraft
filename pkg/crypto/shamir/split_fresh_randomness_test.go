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
	"testing"
)

// checkFreshSplits checks two splits of one secret: at every index the values
// differ, and no share carries the secret itself.
func checkFreshSplits(t *testing.T, secret []byte, first, second [][]byte) {
	t.Helper()
	if len(first) != 3 || len(second) != 3 {
		t.Fatalf("the splits have %d and %d shares, want 3 each", len(first), len(second))
	}
	for i := range first {
		if bytes.Equal(first[i], second[i]) {
			t.Errorf("share %d is the same in both splits", i+1)
		}
		for n, value := range [][]byte{first[i], second[i]} {
			if bytes.Equal(decodeValue(t, value)[rawShareOverhead:], secret) {
				t.Errorf("share %d of split %d carries the secret itself", i+1, n+1)
			}
		}
	}
}

// TestSplit_UsesFreshRandomnessEachTime checks the package's own random
// source: two splits of one secret give a different value at every index.
// It replaces no reader, and is not parallel because other tests do.
func TestSplit_UsesFreshRandomnessEachTime(t *testing.T) {
	const threshold, total = 2, 3
	secret := []byte("0123456789abcdef0123456789ABCDEF")

	t.Run("SplitBytes", func(t *testing.T) {
		first := splitValues(t, secret, threshold, total)
		second := splitValues(t, secret, threshold, total)
		checkFreshSplits(t, secret, first, second)
		for n, values := range [][][]byte{first, second} {
			got, err := CombineBytes(values[:threshold], threshold)
			if err != nil {
				t.Fatalf("combine split %d: %v", n+1, err)
			}
			if !bytes.Equal(got, secret) {
				t.Errorf("split %d does not rebuild the secret", n+1)
			}
		}
	})

	t.Run("SplitProtected", func(t *testing.T) {
		var values [2][][]byte
		for n := range values {
			shares := splitProtectedShares(t, secret, threshold, total) // destroyed at the end
			for _, share := range shares {
				values[n] = append(values[n], encCopy(share.value))
			}
			got, err := CombineProtected(shares[:threshold])
			if err != nil {
				t.Fatalf("combine split %d: %v", n+1, err)
			}
			if !bytes.Equal(encCopy(got), secret) {
				t.Errorf("split %d does not rebuild the secret", n+1)
			}
			got.Destroy()
		}
		checkFreshSplits(t, secret, values[0], values[1])
	})
}

// checkSplitUsesBlock checks every byte of every share against the polynomials
// whose coefficients are block, threshold-1 bytes for each secret byte.
func checkSplitUsesBlock(t *testing.T, n int, secret, block []byte, threshold, total int, values [][]byte) {
	t.Helper()
	if len(values) != total {
		t.Fatalf("split %d has %d shares, want %d", n, len(values), total)
	}
	for i, value := range values {
		raw := decodeValue(t, value)
		if len(raw) != rawShareOverhead+len(secret) {
			t.Fatalf("split %d share %d has %d bytes, want %d", n, i+1, len(raw), rawShareOverhead+len(secret))
		}
		for b := range secret {
			coeffs := append([]byte{secret[b]}, block[b*(threshold-1):(b+1)*(threshold-1)]...)
			if got, want := raw[rawShareOverhead+b], gfPolyEval(coeffs, byte(i+1)); got != want {
				t.Errorf("split %d share %d byte %d is %#x, want %#x from the split's own coefficients", n, i+1, b, got, want)
			}
		}
	}
}

// TestSplit_ConsumesItsOwnCoefficientBlock checks that each of two splits
// reads one full block of coefficients and uses every byte of that block. It
// is not parallel: it replaces the package's random source.
func TestSplit_ConsumesItsOwnCoefficientBlock(t *testing.T) {
	const threshold, total = 3, 5
	secret := []byte{0x00, 0x01, 0x7F, 0xFF, 0x42}
	blockLen := len(secret) * (threshold - 1)

	for _, tc := range []struct {
		name  string
		split func(t *testing.T) [][]byte
	}{
		{"SplitBytes", func(t *testing.T) [][]byte {
			return splitValues(t, secret, threshold, total)
		}},
		{"SplitProtected", func(t *testing.T) [][]byte {
			var values [][]byte
			for _, share := range splitProtectedShares(t, secret, threshold, total) {
				values = append(values, encCopy(share.value))
			}
			return values
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Two blocks and a few spare bytes, no two bytes alike.
			random := make([]byte, 2*blockLen+7)
			for i := range random {
				random[i] = byte(0xA7 + i)
			}
			reader := bytes.NewReader(random)
			t.Cleanup(testOnlyRandReader(reader))

			for n := range 2 {
				before := reader.Len()
				values := tc.split(t)
				if got := before - reader.Len(); got != blockLen {
					t.Errorf("split %d read %d random bytes, want %d", n+1, got, blockLen)
				}
				checkSplitUsesBlock(t, n+1, secret, random[n*blockLen:(n+1)*blockLen], threshold, total, values)
			}
		})
	}
}
