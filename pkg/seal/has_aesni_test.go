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

// TestHasAESNI_MatchesCPUFlagForArchitecture asserts the documented contract:
// on amd64 HasAESNI reports the AES-NI flag, on arm64 the cryptographic
// extension AES flag, and on every other architecture false.
func TestHasAESNI_MatchesCPUFlagForArchitecture(t *testing.T) {
	var want bool
	switch runtime.GOARCH {
	case "amd64":
		want = cpu.X86.HasAES
	case "arm64":
		want = cpu.ARM64.HasAES
	default:
		want = false
	}
	if got := HasAESNI(); got != want {
		t.Fatalf("HasAESNI() on %s = %v, want %v", runtime.GOARCH, got, want)
	}
}

// TestHasAESNI_Stable asserts that repeated calls return the same value: the
// CPU feature flags are detected once and never change during the process.
func TestHasAESNI_Stable(t *testing.T) {
	first := HasAESNI()
	for i := 0; i < 100; i++ {
		if got := HasAESNI(); got != first {
			t.Fatalf("HasAESNI() call %d = %v, first call = %v", i, got, first)
		}
	}
}

// TestHasAESNI_SelectOptimalAlgorithm asserts that SelectOptimalAlgorithm
// picks AES-256-GCM whatever HasAESNI reports and whether or not the operation
// is hardware backed.
func TestHasAESNI_SelectOptimalAlgorithm(t *testing.T) {
	for _, hw := range []bool{false, true} {
		if got := SelectOptimalAlgorithm(hw); got != AlgAES256GCM {
			t.Fatalf("SelectOptimalAlgorithm(%v) with HasAESNI()=%v = %s, want %s",
				hw, HasAESNI(), got, AlgAES256GCM)
		}
	}
}
