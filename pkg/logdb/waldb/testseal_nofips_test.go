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

package waldb

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/fips140"
	"encoding/binary"
	"fmt"
	"strings"
	"testing"

	"golang.org/x/crypto/chacha20poly1305"

	"github.com/jeremyhahn/go-quicraft/pkg/seal"
)

// chachaCompiledIn reports whether this build contains ChaCha20-Poly1305; see
// the fips variant of this file.
const chachaCompiledIn = true

// openChaChaFrame opens one sealed frame,
// [epoch:8 big-endian][algorithm:1][nonce:12][ciphertext and tag], with a
// ChaCha20-Poly1305 of its own and not with the barrier's. The additional data
// is the epoch in little-endian followed by the caller's context. An error means
// the frame was not sealed by that cipher under that key, epoch and context.
func openChaChaFrame(key []byte, epoch uint64, frame, callerContext []byte) ([]byte, error) {
	const headerSize = 8 + 1
	if len(frame) < headerSize+chacha20poly1305.NonceSize+chacha20poly1305.Overhead {
		return nil, fmt.Errorf("a frame of %d bytes is too short for ChaCha20-Poly1305", len(frame))
	}
	header := append(binary.BigEndian.AppendUint64(nil, epoch), byte(seal.AlgChaCha20Poly1305))
	if !bytes.Equal(frame[:headerSize], header) {
		return nil, fmt.Errorf("the frame starts with % x, want the ChaCha20-Poly1305 header % x", frame[:headerSize], header)
	}
	aead, err := chacha20poly1305.New(key)
	if err != nil {
		return nil, err
	}
	nonce, body := frame[headerSize:headerSize+aead.NonceSize()], frame[headerSize+aead.NonceSize():]
	aad := append(binary.LittleEndian.AppendUint64(nil, epoch), callerContext...)
	return aead.Open(nil, nonce, body, aad)
}

// TestOpenChaChaFrame_RefusesAnotherCipher seals one plaintext twice under one
// key, nonce, header and context. Only the frame ChaCha20-Poly1305 sealed may
// open; the AES-256-GCM one carries the same header and must be reported.
// In FIPS 140-only mode the library refuses ChaCha20-Poly1305, and the test
// asserts that openChaChaFrame returns that refusal for a well-formed frame. The
// zeroed frame would fail authentication too, so the text of the error is what
// tells the two apart. The AES-GCM half takes a nonce from its caller, which
// that mode does not allow either, and is not reached there. In every other
// mode, FIPS mode without enforcement included, the test runs in full.
func TestOpenChaChaFrame_RefusesAnotherCipher(t *testing.T) {
	const epoch = 7
	key := bytes.Repeat([]byte{0x42}, chacha20poly1305.KeySize)
	callerContext, plaintext := []byte("position"), []byte("what was written")
	if fips140.Enforced() {
		frame := append(binary.BigEndian.AppendUint64(nil, epoch), byte(seal.AlgChaCha20Poly1305))
		frame = append(frame, make([]byte, chacha20poly1305.NonceSize+chacha20poly1305.Overhead)...)
		_, err := openChaChaFrame(key, epoch, frame, callerContext)
		if err == nil || !strings.Contains(err.Error(), "FIPS 140-only mode") {
			t.Fatalf("openChaChaFrame in FIPS 140-only mode: %v, want the cipher refused", err)
		}
		return
	}
	sealWith := func(aead cipher.AEAD) []byte {
		nonce := bytes.Repeat([]byte{0x24}, aead.NonceSize())
		frame := append(binary.BigEndian.AppendUint64(nil, epoch), byte(seal.AlgChaCha20Poly1305))
		frame = append(frame, nonce...)
		return aead.Seal(frame, nonce, plaintext, append(binary.LittleEndian.AppendUint64(nil, epoch), callerContext...))
	}

	chacha, err := chacha20poly1305.New(key)
	if err != nil {
		t.Fatalf("chacha20poly1305.New: %v", err)
	}
	got, err := openChaChaFrame(key, epoch, sealWith(chacha), callerContext)
	if err != nil || !bytes.Equal(got, plaintext) {
		t.Fatalf("a ChaCha20-Poly1305 frame opened as %q, %v; want %q", got, err, plaintext)
	}

	block, err := aes.NewCipher(key)
	if err != nil {
		t.Fatalf("aes.NewCipher: %v", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatalf("cipher.NewGCM: %v", err)
	}
	if got, err := openChaChaFrame(key, epoch, sealWith(gcm), callerContext); err == nil {
		t.Fatalf("an AES-256-GCM frame with the ChaCha20-Poly1305 header opened as %q, want an error", got)
	}
}

// newTestSealStrategy returns a passphrase sealing strategy with a low-cost
// KDF this build supports, so tests do not each hard-code one that a FIPS build
// cannot derive with.
//
// Argon2id here. A binary built with -tags fips has no Argon2id DERIVER — it is
// behind //go:build !fips in pkg/seal — so this constructor, which exists in
// every build, cannot succeed there and the fips variant of this file uses
// PBKDF2-SHA256 instead. Callers must have enabled seal.AllowWeakKDFParams.
func newTestSealStrategy(passphrase []byte) (*seal.SoftwareStrategy, error) {
	return seal.NewSoftwareStrategyWithParams(context.Background(), passphrase, 1, 64*1024, 1)
}
