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

package seal

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-enclave"
)

// contractKDFParams are cheap parameters for PBKDF2-SHA256, which is approved
// in FIPS mode and present in every build.
func contractKDFParams() KDFParams {
	return KDFParams{Iterations: 1000, KeyLen: 32, SaltLen: 32}
}

// contractStrategy returns a strategy with a cheap KDF that works with FIPS
// mode on, in a build with and without -tags fips. It is closed when the test
// ends.
func contractStrategy(t *testing.T) *SoftwareStrategy {
	t.Helper()
	s, err := NewSoftwareStrategyFIPS(context.Background(), []byte("test-passphrase"), contractKDFParams().Iterations)
	if err != nil {
		t.Fatalf("NewSoftwareStrategyFIPS: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// TestNoneStrategyContext pins that no-encryption mode refuses a context it
// cannot authenticate, and that a nil context asks for nothing and round-trips.
func TestNoneStrategyContext(t *testing.T) {
	b := MustNewBarrier(testBarrierConfig(1))
	if err := b.Initialize(context.Background(), NewNoneStrategy(), Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	plaintext, frame := []byte("plaintext frame"), []byte("segment=1|seq=2")

	ct, err := b.EncryptWithContext(nil, plaintext, nil)
	if err != nil {
		t.Fatalf("EncryptWithContext(nil context): %v", err)
	}
	got, err := b.DecryptWithContext(nil, ct, nil)
	if err != nil {
		t.Fatalf("DecryptWithContext(nil context): %v", err)
	}
	if !bytes.Equal(got, plaintext) {
		t.Fatalf("round trip = %q, want %q", got, plaintext)
	}

	if _, err := b.EncryptWithContext(nil, plaintext, frame); !errors.Is(err, ErrHardwareMode) {
		t.Fatalf("EncryptWithContext = %v, want ErrHardwareMode", err)
	}
	if _, err := b.DecryptWithContext(nil, ct, frame); !errors.Is(err, ErrHardwareMode) {
		t.Fatalf("DecryptWithContext = %v, want ErrHardwareMode", err)
	}
}

// TestDeferredDestroyedCredentialRefused pins that a deferred strategy given a
// credential its caller already destroyed answers ErrStrategyClosed from all
// four root-key methods.
func TestDeferredDestroyedCredentialRefused(t *testing.T) {
	ctx := context.Background()
	s, err := NewDeferredSoftwareStrategyWithParams(KDFPbkdf2SHA256, contractKDFParams())
	if err != nil {
		t.Fatalf("NewDeferredSoftwareStrategyWithParams: %v", err)
	}
	defer func() { _ = s.Close() }()
	creds, err := NewCredentials(ctx, []byte("a-destroyed-passphrase"))
	if err != nil {
		t.Fatalf("NewCredentials: %v", err)
	}
	protected, plain := protectedRootKey(t)
	sealed, err := s.SealRootKey(ctx, plain, creds)
	if err != nil {
		t.Fatalf("SealRootKey with a live credential: %v", err)
	}
	if err := creds.Secret.Destroy(); err != nil {
		t.Fatalf("Destroy: %v", err)
	}

	for _, tc := range []struct {
		name string
		call func() (returned bool, err error)
	}{
		{"SealRootKey", func() (bool, error) {
			k, err := s.SealRootKey(ctx, plain, creds)
			return k != nil, err
		}},
		{"SealRootKeyProtected", func() (bool, error) {
			k, err := s.SealRootKeyProtected(ctx, protected, creds)
			return k != nil, err
		}},
		{"UnsealRootKey", func() (bool, error) {
			k, err := s.UnsealRootKey(ctx, sealed, creds)
			return k != nil, err
		}},
		{"UnsealRootKeyProtected", func() (bool, error) {
			k, err := s.UnsealRootKeyProtected(ctx, sealed, creds)
			if k != nil {
				k.Destroy()
			}
			return k != nil, err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			returned, err := tc.call()
			if !errors.Is(err, ErrStrategyClosed) {
				t.Fatalf("%s with a destroyed credential = %v, want ErrStrategyClosed", tc.name, err)
			}
			if returned {
				t.Fatalf("%s returned a result with its refusal", tc.name)
			}
		})
	}
}

// TestSealRootKeyProtectedRandFailureAndCancelledCtx pins that a protected seal
// without a salt, or with an ended context, returns its error and no blob.
func TestSealRootKeyProtectedRandFailureAndCancelledCtx(t *testing.T) {
	t.Run("random reader fails", func(t *testing.T) {
		s := contractStrategy(t)
		s.randReader = &errReader{err: io.ErrUnexpectedEOF}
		rootKey, _ := protectedRootKey(t)
		sealed, err := s.SealRootKeyProtected(context.Background(), rootKey, Credentials{})
		var sealErr *Error
		if !errors.As(err, &sealErr) || !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("SealRootKeyProtected = %v (%T), want an *Error wrapping the reader's error", err, err)
		}
		if sealed != nil {
			t.Fatal("a failed SealRootKeyProtected returned a blob")
		}
	})

	t.Run("context cancelled", func(t *testing.T) {
		s := contractStrategy(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		rootKey, _ := protectedRootKey(t)
		sealed, err := s.SealRootKeyProtected(ctx, rootKey, Credentials{})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("SealRootKeyProtected = %v, want context.Canceled", err)
		}
		if sealed != nil {
			t.Fatal("a cancelled SealRootKeyProtected returned a blob")
		}
	})
}

// strategyContractWarnedLengths returns the length attribute of every
// weak-passphrase warning in h.
func strategyContractWarnedLengths(h *recordingHandler) []int64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	var lengths []int64
	for _, r := range h.records {
		if r.Level != slog.LevelWarn || !strings.Contains(r.Message, "passphrase is shorter") {
			continue
		}
		length := int64(-1)
		r.Attrs(func(a slog.Attr) bool {
			if a.Key == "length" {
				length = a.Value.Int64()
			}
			return true
		})
		lengths = append(lengths, length)
	}
	return lengths
}

// TestWeakPassphraseWarns pins the recommended minimum from both sides: 11
// bytes are accepted with one warning that names the length, 12 with none.
func TestWeakPassphraseWarns(t *testing.T) {
	prev := allowWeakKDFParams.Swap(false)
	t.Cleanup(func() { allowWeakKDFParams.Store(prev) })

	for _, tc := range []struct {
		name       string
		passphrase string
		want       []int64
	}{
		{"11 bytes", "elevenbytes", []int64{11}},
		{"12 bytes", "twelve-bytes", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureLogs(t)
			s, err := NewSoftwareStrategy(context.Background(), []byte(tc.passphrase))
			if err != nil {
				t.Fatalf("NewSoftwareStrategy: %v", err)
			}
			defer func() { _ = s.Close() }()
			got := strategyContractWarnedLengths(logs)
			if len(got) != len(tc.want) || (len(got) == 1 && got[0] != tc.want[0]) {
				t.Fatalf("warned lengths = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestNewSoftwareStrategyEndedContextRefused pins that a constructor given an
// ended context returns no strategy.
func TestNewSoftwareStrategyEndedContextRefused(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	s, err := NewSoftwareStrategy(ctx, []byte("a-long-enough-passphrase"))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("NewSoftwareStrategy = %v, want context.Canceled", err)
	}
	if s != nil {
		t.Fatal("NewSoftwareStrategy returned a strategy with its refusal")
	}
}

// strategyContractCloseReader closes the strategy while a seal draws its salt:
// after the seal has loaded the passphrase and before it opens it.
type strategyContractCloseReader struct{ s *SoftwareStrategy }

func (r strategyContractCloseReader) Read(p []byte) (int, error) {
	if err := r.s.Close(); err != nil {
		return 0, err
	}
	return rand.Read(p)
}

// TestProtectedPathsCloseRace pins that a Close during the protected seal and
// unseal gives each operation a whole result or ErrStrategyClosed.
func TestProtectedPathsCloseRace(t *testing.T) {
	ctx := context.Background()
	rootKey, want := protectedRootKey(t)
	// PBKDF2 with one iteration: every build has it, and a cheap derivation
	// keeps the Close close to the Open it races.
	newStrategy := func(t *testing.T) *SoftwareStrategy {
		t.Helper()
		s, err := NewSoftwareStrategyFIPS(ctx, []byte("close-race-passphrase"), 1)
		if err != nil {
			t.Fatalf("NewSoftwareStrategyFIPS: %v", err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	}

	t.Run("close between load and open", func(t *testing.T) {
		s := newStrategy(t)
		s.randReader = strategyContractCloseReader{s}
		sealed, err := s.SealRootKeyProtected(ctx, rootKey, Credentials{})
		if !errors.Is(err, ErrStrategyClosed) {
			t.Fatalf("SealRootKeyProtected = %v, want ErrStrategyClosed", err)
		}
		if sealed != nil {
			t.Fatal("a refused SealRootKeyProtected returned a blob")
		}
	})

	t.Run("concurrent", func(t *testing.T) {
		const rounds, sealers, unsealers = 25, 4, 4
		blob, err := newStrategy(t).SealRootKeyProtected(ctx, rootKey, Credentials{})
		if err != nil {
			t.Fatalf("SealRootKeyProtected: %v", err)
		}
		for range rounds {
			s := newStrategy(t)
			contractRunTogether(t, "protected paths against Close", sealers+unsealers+1, func(i int) {
				switch {
				case i < sealers:
					sealed, err := s.SealRootKeyProtected(ctx, rootKey, Credentials{})
					if err != nil && !errors.Is(err, ErrStrategyClosed) {
						t.Errorf("SealRootKeyProtected = %v, want nil or ErrStrategyClosed", err)
					}
					if (sealed == nil) != (err != nil) {
						t.Errorf("SealRootKeyProtected returned blob %t with error %v", sealed != nil, err)
					}
				case i < sealers+unsealers:
					key, err := s.UnsealRootKeyProtected(ctx, blob, Credentials{})
					if err != nil {
						if !errors.Is(err, ErrStrategyClosed) {
							t.Errorf("UnsealRootKeyProtected = %v, want nil or ErrStrategyClosed", err)
						}
						if key != nil {
							key.Destroy()
							t.Error("a refused UnsealRootKeyProtected returned a key")
						}
						return
					}
					strategyContractCheckKey(t, key, want)
				default:
					if err := s.Close(); err != nil {
						t.Errorf("Close: %v", err)
					}
				}
			})
		}
	})
}

// strategyContractCheckKey compares and destroys an unsealed key. It reports
// with Errorf, so it may run on a goroutine that is not the test's.
func strategyContractCheckKey(t *testing.T, key enclave.ByteAccess, want []byte) {
	t.Helper()
	defer key.Destroy()
	if err := key.WithBytes(func(got []byte) error {
		if !bytes.Equal(got, want) {
			return errors.New("the unsealed key does not match the sealed one")
		}
		return nil
	}); err != nil {
		t.Errorf("UnsealRootKeyProtected: %v", err)
	}
}
