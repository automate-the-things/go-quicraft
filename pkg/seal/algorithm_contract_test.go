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
	"runtime"
	"testing"

	"golang.org/x/sys/cpu"
)

// TestMaxPlaintextLiterals pins the per-invocation ceilings as written-out
// numbers, so a change of the constants the registry is built from is seen.
func TestMaxPlaintextLiterals(t *testing.T) {
	const wantGCM = 68719476704 // (2^32 - 2) blocks of 16 bytes
	wantChaCha := uint64(274877906880)
	if softwareFallbackAlgorithm() == AlgAES256GCM {
		// Built with -tags fips: the ChaCha20 family is not registered.
		wantChaCha = 0
	}
	for _, tc := range []struct {
		name string
		alg  SymmetricAlgorithm
		want uint64
	}{
		{"AES-128-GCM", AlgAES128GCM, wantGCM},
		{"AES-192-GCM", AlgAES192GCM, wantGCM},
		{"AES-256-GCM", AlgAES256GCM, wantGCM},
		{"ChaCha20-Poly1305", AlgChaCha20Poly1305, wantChaCha},
		{"XChaCha20-Poly1305", AlgXChaCha20Poly1305, wantChaCha},
	} {
		if got := tc.alg.MaxPlaintextSize(); got != tc.want {
			t.Errorf("%s MaxPlaintextSize() = %d, want %d", tc.name, got, tc.want)
		}
	}
}

// TestSelectOptimal_NoAESNI pins the choice on a CPU without hardware AES,
// which a test host normally never takes. It clears the CPU flag of the
// architecture, so it must not run in parallel with other tests.
func TestSelectOptimal_NoAESNI(t *testing.T) {
	x86, arm := cpu.X86.HasAES, cpu.ARM64.HasAES
	t.Cleanup(func() { cpu.X86.HasAES, cpu.ARM64.HasAES = x86, arm })
	cpu.X86.HasAES, cpu.ARM64.HasAES = false, false

	if HasAESNI() {
		t.Fatalf("HasAESNI() on %s = true with the CPU flag cleared", runtime.GOARCH)
	}
	want := softwareFallbackAlgorithm()
	if FIPSEnabled() {
		want = AlgAES256GCM
	}
	if got := SelectOptimalAlgorithm(false); got != want {
		t.Fatalf("SelectOptimalAlgorithm(false) without hardware AES = %s, want %s", got, want)
	}
	if got := SelectOptimalAlgorithm(true); got != AlgAES256GCM {
		t.Fatalf("SelectOptimalAlgorithm(true) without hardware AES = %s, want %s", got, AlgAES256GCM)
	}
}
