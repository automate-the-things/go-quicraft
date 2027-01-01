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

//go:build fips

package waldb

import (
	"context"
	"errors"

	"github.com/jeremyhahn/go-quicraft/pkg/seal"
)

// chachaCompiledIn reports whether this build contains ChaCha20-Poly1305. It
// comes from the build tag, not from the seal package, so a cipher missing from
// that package's registry is a failure and not an expected refusal.
const chachaCompiledIn = false

// openChaChaFrame has no cipher to open a frame with in this build; see the
// !fips variant of this file. The tests stop at the barrier's refusal before
// they reach it.
func openChaChaFrame(_ []byte, _ uint64, _, _ []byte) ([]byte, error) {
	return nil, errors.New("ChaCha20-Poly1305 is not part of a FIPS build")
}

// newTestSealStrategy returns a passphrase sealing strategy with a low-cost
// KDF setting, below the production floor of 100,000 iterations. See the !fips
// variant of this file: Argon2id is not compiled into a -tags fips build, so
// tests seal with PBKDF2-SHA256 there.
// Callers must have enabled seal.AllowWeakKDFParams.
func newTestSealStrategy(passphrase []byte) (*seal.SoftwareStrategy, error) {
	return seal.NewSoftwareStrategyFIPS(context.Background(), passphrase, 1000)
}
