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

//go:build !fips

package seal

import (
	"errors"
	"testing"
)

// TestUnsetAlgorithm_RuntimeFIPSPolicyRefusesARecordedChaCha20 checks that the
// run-time FIPS policy refuses a sealed root key that names a ChaCha20 cipher
// when no algorithm is configured. A build with -tags fips lacks these ciphers
// and refuses them earlier, so only this build reaches the policy check.
func TestUnsetAlgorithm_RuntimeFIPSPolicyRefusesARecordedChaCha20(t *testing.T) {
	// Made under AES-256-GCM and renamed below: a process that already runs in
	// FIPS mode cannot make one under ChaCha20.
	blob, _, _ := sealedUnder(t, AlgAES256GCM, []byte("data"))
	t.Setenv(envGOFIPS140, "on")

	for _, alg := range []SymmetricAlgorithm{AlgChaCha20Poly1305, AlgXChaCha20Poly1305} {
		t.Run(alg.String(), func(t *testing.T) {
			recorded := cloneSealedRootKey(blob)
			recorded.Algorithm = alg
			b := MustNewBarrier(testBarrierConfig(1))
			if err := b.SetSealedRootKey(recorded); !errors.Is(err, ErrAlgorithmNotFIPSApproved) {
				t.Fatalf("SetSealedRootKey naming %s = %v, want ErrAlgorithmNotFIPSApproved", alg, err)
			}
			// The policy refuses the cipher and not the sealed root key.
			if err := b.SetSealedRootKey(blob); err != nil {
				t.Fatalf("SetSealedRootKey naming %s: %v", blob.Algorithm, err)
			}
		})
	}
}
