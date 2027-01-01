// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package seal

import (
	"bytes"
	"context"
	"crypto/fips140"
	"errors"
	"testing"
)

// keptKeyStrategy unseals to the slice it holds, not to a copy, so a test can
// read what the barrier left in it.
type keptKeyStrategy struct {
	fixedKeyStrategy
	key []byte
}

func (s *keptKeyStrategy) UnsealRootKey(context.Context, *SealedRootKey, Credentials) ([]byte, error) {
	return s.key, nil
}

// TestBarrier_UnsealWrongSizeRootKeyIsCountedAndWiped checks what a root key of
// the wrong length leaves behind: one counted failure, handed to the persister
// once, and a key slice that is wiped before the persister runs.
func TestBarrier_UnsealWrongSizeRootKeyIsCountedAndWiped(t *testing.T) {
	strategy := &keptKeyStrategy{key: bytes.Repeat([]byte{0xa5}, 16)}
	wiped := func() bool { return bytes.Equal(strategy.key, make([]byte, 16)) }

	var persisted []int64
	wipedFirst := false
	cfg := DefaultBarrierConfig(1)
	cfg.StatePersister = func(s *SealedRootKey) error {
		persisted = append(persisted, s.FailedAttempts)
		wipedFirst = wiped()
		return nil
	}
	b := MustNewBarrier(cfg)

	if err := b.SetSealedRootKey(&SealedRootKey{
		Strategy:    "test",
		Epoch:       1,
		Salt:        make([]byte, 32),
		HKDFVersion: HKDFV2,
		Algorithm:   AlgAES256GCM,
		Ciphertext:  make([]byte, 64),
		KnownEpochs: []uint64{1},
	}); err != nil {
		t.Fatalf("SetSealedRootKey: %v", err)
	}

	if err := b.Unseal(context.Background(), strategy, Credentials{}); !errors.Is(err, ErrInvalidRootKeySize) {
		t.Fatalf("Unseal with a 16-byte root key = %v, want ErrInvalidRootKeySize", err)
	}
	if b.failedAttempts != 1 {
		t.Errorf("failedAttempts = %d after one wrong-size root key, want 1", b.failedAttempts)
	}
	if len(persisted) != 1 || persisted[0] != 1 {
		t.Errorf("the persister received failure counts %v, want exactly [1]", persisted)
	}
	if !wipedFirst {
		t.Error("the persister ran before the root key slice was zeroed")
	}
	if !wiped() {
		t.Error("the root key slice the strategy returned is not zeroed")
	}
}

// TestRequireFIPS_MissingModuleIsReportedBeforeTheAlgorithm checks the order of
// Validate's two FIPS rules: with the module off, RequireFIPS reports the
// missing module for every algorithm, also for one that is not approved.
func TestRequireFIPS_MissingModuleIsReportedBeforeTheAlgorithm(t *testing.T) {
	if fips140.Enabled() {
		t.Skip("this binary has the FIPS module active; the module-off case cannot be constructed here")
	}
	// With this set the algorithm rule applies too, so the order decides.
	t.Setenv(envGOFIPS140, "on")
	for _, tc := range knownAlgorithms {
		t.Run(tc.alg.String(), func(t *testing.T) {
			cfg := DefaultBarrierConfig(1)
			cfg.Algorithm = tc.alg
			cfg.RequireFIPS = true
			if err := cfg.Validate(); !errors.Is(err, ErrFIPSUnavailable) {
				t.Errorf("Validate = %v, want ErrFIPSUnavailable", err)
			}
			if _, err := NewBarrier(cfg); !errors.Is(err, ErrFIPSUnavailable) {
				t.Errorf("NewBarrier = %v, want ErrFIPSUnavailable", err)
			}
		})
	}
}

// TestSoftwareStrategy_LeavesCallerPassphraseUnchanged checks that the
// constructor wipes only its own copy: the caller's slice stays the caller's.
func TestSoftwareStrategy_LeavesCallerPassphraseUnchanged(t *testing.T) {
	const want = "my-secret-passphrase"
	passphrase := []byte(want)
	s, err := newTestStrategy(passphrase)
	if err != nil {
		t.Fatalf("newTestStrategy: %v", err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	if string(passphrase) != want {
		t.Fatal("the constructor changed the caller's passphrase slice")
	}
}
