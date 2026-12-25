// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package shamir

import (
	"bytes"
	"testing"
)

// wipeContractReader fills every buffer it is given with a non-zero byte and
// keeps the buffer itself, so a test can read it after the caller is done.
type wipeContractReader struct {
	kept [][]byte
}

func (r *wipeContractReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = 0x5a
	}
	r.kept = append(r.kept, p)
	return len(p), nil
}

// TestSplitBytes_WipesCoefficientScratch checks that the buffer of random
// coefficients is zero when SplitBytes returns: with one share, the
// coefficients give the secret.
func TestSplitBytes_WipesCoefficientScratch(t *testing.T) {
	reader := &wipeContractReader{}
	t.Cleanup(testOnlyRandReader(reader))

	shares, err := SplitBytes([]byte("k"), 3, 5)
	if err != nil {
		t.Fatalf("SplitBytes: %v", err)
	}
	if len(shares) != 5 {
		t.Fatalf("SplitBytes returned %d shares, want 5", len(shares))
	}
	// One secret byte with threshold 3 takes two coefficients.
	if len(reader.kept) != 1 || len(reader.kept[0]) != 2 {
		t.Fatalf("SplitBytes read its coefficients into %d buffers (%v), want one of 2 bytes",
			len(reader.kept), reader.kept)
	}
	if !bytes.Equal(reader.kept[0], make([]byte, 2)) {
		t.Fatalf("the coefficient buffer holds %x after SplitBytes returned, want zeros", reader.kept[0])
	}
}
