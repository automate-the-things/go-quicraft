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
	"encoding/json"
	"errors"
	"maps"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-enclave"
)

// contractNoFreezer is locked memory without the Freezer capability: the
// embedded interface promotes ByteAccess and nothing else.
type contractNoFreezer struct{ enclave.ByteAccess }

// contractSizedSeam installs a sized allocator that records every buffer.
// before runs ahead of each allocation with its index. The buffer at index
// noFreezeAt is handed out without a Freezer; -1 selects none.
func contractSizedSeam(t *testing.T, noFreezeAt int, before func(call int)) *[]enclave.ByteAccess {
	t.Helper()
	var built []enclave.ByteAccess
	call := -1
	restore := testOnlySizedProtectedMemory(func(n int) (enclave.ByteAccess, error) {
		call++
		if before != nil {
			before(call)
		}
		e, err := enclave.NewMemorySized(n)
		if err != nil {
			return nil, err
		}
		built = append(built, e)
		if call == noFreezeAt {
			return contractNoFreezer{e}, nil
		}
		return e, nil
	})
	t.Cleanup(restore)
	return &built
}

// assertContractBuffersReleased checks that want buffers were allocated and
// that none is still alive.
func assertContractBuffersReleased(t *testing.T, built []enclave.ByteAccess, want int) {
	t.Helper()
	if len(built) != want {
		t.Fatalf("the seam built %d buffers, want %d", len(built), want)
	}
	for i, e := range built {
		if e.IsAlive() {
			t.Errorf("buffer %d is still alive after the refusal", i)
		}
	}
}

// assertContractOp checks that err is a *ProtectedMemoryError with Op op.
func assertContractOp(t *testing.T, err error, op string) {
	t.Helper()
	var pme *ProtectedMemoryError
	if !errors.As(err, &pme) {
		t.Fatalf("error = %T (%v), want *ProtectedMemoryError", err, err)
	}
	if pme.Op != op {
		t.Fatalf("Op = %q, want %q", pme.Op, op)
	}
}

// TestSplitProtected_FreezeRefusalTearsDownEverything checks that a buffer
// that cannot be made read-only is not handed out, and that the refusal
// destroys every buffer the call allocated.
func TestSplitProtected_FreezeRefusalTearsDownEverything(t *testing.T) {
	secret := []byte("a-secret-worth-splitting-32-byte")

	t.Run("split", func(t *testing.T) {
		// Three setup buffers come first, so index 4 is the second share.
		built := contractSizedSeam(t, 4, nil)
		shares, err := SplitProtected(secret, 2, 3)
		if shares != nil {
			destroyAll(shares)
			t.Fatal("SplitProtected returned shares after a refused freeze")
		}
		assertContractOp(t, err, "freezing share value")
		assertContractBuffersReleased(t, *built, 5)
	})

	t.Run("combine", func(t *testing.T) {
		shares := splitProtectedShares(t, secret, 2, 3)
		// Index 0 is the decode buffer, index 1 the secret.
		built := contractSizedSeam(t, 1, nil)
		got, err := CombineProtected(shares)
		if got != nil {
			release(got)
			t.Fatal("CombineProtected returned a secret after a refused freeze")
		}
		assertContractOp(t, err, "freezing reconstructed secret")
		assertContractBuffersReleased(t, *built, 2)
	})
}

// TestCombineProtected_ShareDestroyedBetweenPasses destroys a share while
// CombineProtected allocates a buffer: the call must fail and release its
// buffers, not return a secret built from the other shares.
func TestCombineProtected_ShareDestroyedBetweenPasses(t *testing.T) {
	cases := []struct {
		name      string
		destroyAt int
	}{
		{"at the decode buffer", 0},
		{"at the secret buffer", 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			shares := splitProtectedShares(t, []byte("a-secret-worth-splitting-32-byte"), 2, 3)
			built := contractSizedSeam(t, -1, func(call int) {
				if call == tc.destroyAt {
					shares[1].Destroy()
				}
			})
			got, err := CombineProtected(shares)
			if got != nil {
				release(got)
				t.Fatal("CombineProtected returned a secret after a share was destroyed")
			}
			if !errors.Is(err, enclave.ErrEnclaveDestroyed) {
				t.Fatalf("CombineProtected error = %v, want ErrEnclaveDestroyed", err)
			}
			assertContractBuffersReleased(t, *built, tc.destroyAt+1)
		})
	}
}

// TestProtectedShare_UnmarshalJSON_FailureKeepsPreviousValue checks that a
// refused document leaves a share that already holds a value as it was.
func TestProtectedShare_UnmarshalJSON_FailureKeepsPreviousValue(t *testing.T) {
	share := splitProtectedShares(t, []byte("a-secret-worth-splitting-32-byte"), 2, 3)[0]
	share.Metadata["holder"] = "first"
	index, threshold, total := share.Index, share.Threshold, share.Total
	metadata := maps.Clone(share.Metadata)
	value := valueCopy(share)
	if len(value) == 0 {
		t.Fatal("the share has no value before the decode")
	}

	if err := share.UnmarshalJSON([]byte(`{"index":9,"threshold":2,"total":3,"value":"AQEC"}`)); err == nil {
		t.Fatal("UnmarshalJSON accepted an index above the total")
	}
	if share.Index != index || share.Threshold != threshold || share.Total != total {
		t.Errorf("header = %d/%d/%d after a refused decode, want %d/%d/%d",
			share.Index, share.Threshold, share.Total, index, threshold, total)
	}
	if !maps.Equal(share.Metadata, metadata) {
		t.Errorf("metadata = %v after a refused decode, want %v", share.Metadata, metadata)
	}
	if !bytes.Equal(valueCopy(share), value) {
		t.Error("the previous value is not readable or changed after a refused decode")
	}
}

// TestUnmarshalShareSetWith_RefusalNamesElementAndKeepsCause checks that a
// budget refusal in the middle of a set names the element and keeps the cause.
func TestUnmarshalShareSetWith_RefusalNamesElementAndKeepsCause(t *testing.T) {
	doc := marshalShareSet(t, splitProtectedShares(t, []byte("set secret"), 2, 4))

	// One page per share: the third element is the first one refused.
	got, err := UnmarshalShareSetWith(newBudget(t, 2), doc)
	if got != nil {
		destroyAll(got)
		t.Fatal("UnmarshalShareSetWith returned shares beyond the budget")
	}
	assertBudgetExhausted(t, err)
	var pme *ProtectedMemoryError
	if !errors.As(err, &pme) || !strings.HasPrefix(pme.Op, "share 2:") {
		t.Fatalf("error = %v, want an Op that starts with %q", err, "share 2:")
	}
}

// TestProtectedShare_UnmarshalJSON_WipesDecodedValueOnRefusal checks that the
// decoded value is wiped by UnmarshalJSON itself when the allocator refuses it
// and leaves the bytes in place.
func TestProtectedShare_UnmarshalJSON_WipesDecodedValueOnRefusal(t *testing.T) {
	shares := splitProtectedShares(t, []byte("a-secret-worth-splitting-32-byte"), 2, 3)
	value := valueCopy(shares[0])
	doc, err := json.Marshal(shares[0])
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}

	var seen []byte
	matched := false
	restore := testOnlyProtectedMemory(func(data []byte) (enclave.ByteAccess, error) {
		seen = data
		matched = bytes.Equal(data, value)
		return nil, errLockRefused
	})
	defer restore()

	var share ProtectedShare
	if err := share.UnmarshalJSON(doc); !errors.Is(err, errLockRefused) {
		t.Fatalf("UnmarshalJSON error = %v, want the allocator's refusal", err)
	}
	if !matched {
		t.Fatal("the allocator was not offered the share value")
	}
	for i, b := range seen {
		if b != 0 {
			t.Fatalf("byte %d of the decoded value is not zero after the refusal", i)
		}
	}
}
