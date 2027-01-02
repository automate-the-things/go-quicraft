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
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"encoding/json"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/golden"
)

// The fixed golden inputs. None of them is a secret: they exist so the
// encrypted layouts can be reproduced byte for byte.
var (
	goldenDEK        = bytes.Repeat([]byte{0x5a}, 32)
	goldenRootKey    = bytes.Repeat([]byte{0x3c}, 32)
	goldenSalt       = bytes.Repeat([]byte{0xa5}, kdfSaltLen)
	goldenNonce      = []byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11}
	goldenPassphrase = []byte("golden fixture passphrase")
	goldenContextAAD = []byte("wal/segment/000042")
)

const (
	goldenEpoch        = 9
	goldenDeploymentID = 0xfeedface
	goldenPlaintext    = "golden barrier frame plaintext"
)

// fixedNonceAEAD is the test-only seam the encrypted fixtures are written
// through. Production AES-GCM draws its nonce inside the FIPS module
// (cipher.NewGCMWithRandomNonce), reports NonceSize() == 0 and prepends the
// nonce to its Seal output. This wrapper has that exact shape but prepends a
// fixed nonce, so the bytes it writes are the bytes production writes, minus
// the randomness.
type fixedNonceAEAD struct {
	gcm   cipher.AEAD
	nonce []byte
}

// newFixedNonceAEAD returns the seam, or skips t when the build refuses a
// caller-supplied GCM nonce (FIPS 140-only mode). Decoding never needs it.
func newFixedNonceAEAD(t *testing.T, key []byte) cipher.AEAD {
	t.Helper()
	block, err := aes.NewCipher(key)
	if err != nil {
		t.Fatalf("aes.NewCipher: %v", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		t.Skipf("re-encoding needs a caller-nonce GCM, which this mode refuses: %v", err)
	}
	return fixedNonceAEAD{gcm: gcm, nonce: goldenNonce}
}

func (a fixedNonceAEAD) NonceSize() int { return 0 }
func (a fixedNonceAEAD) Overhead() int  { return len(a.nonce) + a.gcm.Overhead() }

func (a fixedNonceAEAD) Seal(dst, _, plaintext, aad []byte) []byte {
	dst = append(dst, a.nonce...)
	return a.gcm.Seal(dst, a.nonce, plaintext, aad)
}

func (a fixedNonceAEAD) Open(dst, _, ciphertext, aad []byte) ([]byte, error) {
	n := len(a.nonce)
	return a.gcm.Open(dst, ciphertext[:n], ciphertext[n:], aad)
}

func checkGoldenReencoded(t *testing.T, name string, got []byte) {
	t.Helper()
	if raw := golden.Load(t, name); !bytes.Equal(got, raw) {
		t.Fatalf("re-encoding the decoded %s changed its bytes:\n got  %x\n want %x", name, got, raw)
	}
}

func encodeGoldenFrame(t *testing.T, key, nonce, plaintext []byte) []byte {
	t.Helper()
	b := MustNewBarrier(DefaultBarrierConfig(goldenDeploymentID))
	aead := newFixedNonceAEAD(t, key).(fixedNonceAEAD)
	aead.nonce = nonce
	out, err := b.encryptLocked(nil, plaintext, goldenEpoch, aead, goldenContextAAD)
	if err != nil {
		t.Fatalf("encryptLocked: %v", err)
	}
	return out
}

// TestGoldenBarrierFrame pins the barrier ciphertext frame: big-endian epoch,
// algorithm byte, nonce, ciphertext and tag, authenticated under the epoch
// and the caller's context.
func TestGoldenBarrierFrame(t *testing.T) {
	if golden.Updating() {
		golden.Check(t, "barrier-frame.bin", encodeGoldenFrame(t, goldenDEK, goldenNonce, []byte(goldenPlaintext)))
	}

	raw := golden.Load(t, "barrier-frame.bin")
	b := MustNewBarrier(DefaultBarrierConfig(goldenDeploymentID))
	// Decoding goes through the production module-nonce AEAD, which works in
	// every mode; only re-encoding needs the fixed-nonce seam.
	prod, err := newAESGCM(goldenDEK)
	if err != nil {
		t.Fatalf("newAESGCM: %v", err)
	}
	alg := SymmetricAlgorithm(raw[epochSize])
	if alg != AlgAES256GCM {
		t.Fatalf("algorithm byte = %#x, want %#x", byte(alg), byte(AlgAES256GCM))
	}
	pt, err := b.decryptLocked(nil, raw, prod, alg, goldenContextAAD)
	if err != nil {
		t.Fatalf("decryptLocked: %v", err)
	}
	if string(pt) != goldenPlaintext {
		t.Fatalf("plaintext = %q, want %q", pt, goldenPlaintext)
	}
	if epoch := binary.BigEndian.Uint64(raw[:epochSize]); epoch != goldenEpoch {
		t.Fatalf("frame epoch = %d, want %d", epoch, goldenEpoch)
	}
	nonce := raw[epochSize+algIDSize : epochSize+algIDSize+len(goldenNonce)]
	if !bytes.Equal(nonce, goldenNonce) {
		t.Fatalf("nonce = %x, want %x", nonce, goldenNonce)
	}
	checkGoldenReencoded(t, "barrier-frame.bin", encodeGoldenFrame(t, goldenDEK, nonce, pt))
}

func goldenStrategy(t *testing.T) *SoftwareStrategy {
	t.Helper()
	s, err := NewSoftwareStrategyFIPS(context.Background(), goldenPassphrase, minPBKDF2Iter)
	if err != nil {
		t.Fatalf("NewSoftwareStrategyFIPS: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// goldenPassphraseMetadata is the Metadata goldenStrategy writes: the version
// byte of PBKDF2 and the record of its costs.
const goldenPassphraseMetadata = "\x02" +
	`{"aead":"AES-256-GCM","algorithm":"PBKDF2","iterations":100000,"hash":"SHA-256","key_length":32}`

func encodeGoldenSealedRootKey(t *testing.T, s *SoftwareStrategy, salt, nonce, rootKey []byte) []byte {
	t.Helper()
	metadata, err := s.sealMetadata()
	if err != nil {
		t.Fatalf("sealMetadata: %v", err)
	}
	if string(metadata) != goldenPassphraseMetadata {
		t.Fatalf("Metadata = %q, want %q", metadata, goldenPassphraseMetadata)
	}
	key, err := DeriveKey(goldenPassphrase, salt, s.KDFVersion(), s.KDFParams())
	if err != nil {
		t.Fatalf("DeriveKey: %v", err)
	}
	aead := newFixedNonceAEAD(t, key).(fixedNonceAEAD)
	aead.nonce = nonce
	return s.sealedFromCipher(aead, metadata, salt, rootKey).Ciphertext
}

// TestGoldenSealedRootKey pins the passphrase strategy's sealed root key
// ciphertext: KDF salt, nonce, wrapped key and tag, authenticated under the
// strategy's name and the Metadata.
func TestGoldenSealedRootKey(t *testing.T) {
	s := goldenStrategy(t)
	if golden.Updating() {
		golden.Check(t, "sealed-root-key.bin", encodeGoldenSealedRootKey(t, s, goldenSalt, goldenNonce, goldenRootKey))
	}

	raw := golden.Load(t, "sealed-root-key.bin")
	sealed := &SealedRootKey{
		Strategy:   StrategyPassphrase,
		Ciphertext: raw,
		Metadata:   []byte(goldenPassphraseMetadata),
	}
	got, err := s.UnsealRootKey(context.Background(), sealed, Credentials{})
	if err != nil {
		t.Fatalf("UnsealRootKey: %v", err)
	}
	if !bytes.Equal(got, goldenRootKey) {
		t.Fatalf("root key = %x, want %x", got, goldenRootKey)
	}
	salt := raw[:kdfSaltLen]
	nonce := raw[kdfSaltLen : kdfSaltLen+wrappingGCMNonceSize]
	if !bytes.Equal(salt, goldenSalt) || !bytes.Equal(nonce, goldenNonce) {
		t.Fatalf("salt/nonce = %x/%x, want %x/%x", salt, nonce, goldenSalt, goldenNonce)
	}
	if len(raw) != kdfSaltLen+wrappingGCMNonceSize+len(goldenRootKey)+wrappingGCMTagSize {
		t.Fatalf("fixture is %d bytes", len(raw))
	}
	checkGoldenReencoded(t, "sealed-root-key.bin", encodeGoldenSealedRootKey(t, s, salt, nonce, got))
}

// TestGoldenSealedRootKey_LastCandidate opens the ciphertext v1.0.0-rc.2 wrote:
// one byte of Metadata, and the strategy's name alone as the associated data.
// The fixture is never regenerated. The strategy is made here and not by
// goldenStrategy, so that scripts/check-disk-format.sh recognises the test as a
// reader of the kept bytes.
func TestGoldenSealedRootKey_LastCandidate(t *testing.T) {
	s, err := NewSoftwareStrategyFIPS(context.Background(), goldenPassphrase, minPBKDF2Iter)
	if err != nil {
		t.Fatalf("NewSoftwareStrategyFIPS: %v", err)
	}
	defer s.Close()
	raw := golden.Load(t, "sealed-root-key.v1.0.0-rc.2.bin")
	sealed := &SealedRootKey{
		Strategy:   StrategyPassphrase,
		Ciphertext: raw,
		Metadata:   []byte{byte(KDFPbkdf2SHA256)},
	}
	got, err := s.UnsealRootKey(context.Background(), sealed, Credentials{})
	if err != nil {
		t.Fatalf("UnsealRootKey: %v", err)
	}
	if !bytes.Equal(got, goldenRootKey) {
		t.Fatalf("root key = %x, want %x", got, goldenRootKey)
	}
}

func goldenSealedState() *SealedRootKey {
	return &SealedRootKey{
		Strategy: StrategyPassphrase, Version: 1, Epoch: goldenEpoch, LoadGeneration: 4,
		Salt:        bytes.Repeat([]byte{0x11}, 32),
		KnownEpochs: []uint64{7, 8, 9},
		HKDFVersion: 1, Algorithm: AlgAES256GCM,
		Ciphertext:      bytes.Repeat([]byte{0x22}, 92),
		Metadata:        []byte{byte(KDFPbkdf2SHA256)},
		Nonce:           goldenNonce,
		HardwarePayload: []byte("hw"),
	}
}

// goldenRecordedState is goldenSealedState in the current form, with two
// entries in its record.
func goldenRecordedState() *SealedRootKey {
	s := goldenSealedState()
	s.HKDFVersion = HKDFV3
	s.Parameters = defaultRecord(defaultEpoch(7, AlgAES128GCM), defaultEpoch(9, AlgAES256GCM))
	return s
}

// checkGoldenStateMAC checks that the barrier verifies raw over state, and not
// over state with another load generation.
func checkGoldenStateMAC(t *testing.T, raw []byte, state *SealedRootKey) {
	t.Helper()
	b := MustNewBarrier(DefaultBarrierConfig(goldenDeploymentID))
	b.sealed = state
	b.sealed.StateMAC = raw
	if err := b.verifySealedStateMAC(goldenRootKey); err != nil {
		t.Fatalf("verifySealedStateMAC: %v", err)
	}
	b.sealed.LoadGeneration++
	if err := b.verifySealedStateMAC(goldenRootKey); err == nil {
		t.Fatal("verifySealedStateMAC accepted the fixture over a changed load generation")
	}
}

// TestGoldenSealedStateMAC pins the version-3 sealed-state MAC: the MAC the
// record names, under a key HKDF-derived from the root key, over every
// authenticated field of the sealed root key and the record.
func TestGoldenSealedStateMAC(t *testing.T) {
	mac, err := sealedStateMAC(goldenRootKey, goldenDeploymentID, goldenRecordedState())
	if err != nil {
		t.Fatalf("sealedStateMAC: %v", err)
	}
	golden.Check(t, "sealed-state-mac.bin", mac)
	checkGoldenStateMAC(t, golden.Load(t, "sealed-state-mac.bin"), goldenRecordedState())
}

// TestGoldenSealedStateMAC_LastCandidate reads the version-2 MAC v1.0.0-rc.2
// wrote: HMAC-SHA256 over the same fields without a record. The fixture is
// never regenerated. It calls the verifier's own computation, which
// scripts/check-disk-format.sh recognises as a reader of the kept bytes;
// TestGoldenSealedStateMAC_LastCandidateVerifies goes through the barrier.
func TestGoldenSealedStateMAC_LastCandidate(t *testing.T) {
	raw := golden.Load(t, "sealed-state-mac.v1.0.0-rc.2.bin")
	state := goldenSealedState()
	state.StateMAC = raw
	want, err := sealedStateMAC(goldenRootKey, goldenDeploymentID, state)
	if err != nil {
		t.Fatalf("sealedStateMAC: %v", err)
	}
	if !bytes.Equal(raw, want) {
		t.Fatalf("state MAC of the last candidate = %x, computed %x", raw, want)
	}
}

// TestGoldenSealedStateMAC_LastCandidateVerifies checks the kept MAC through
// the barrier.
func TestGoldenSealedStateMAC_LastCandidateVerifies(t *testing.T) {
	checkGoldenStateMAC(t, golden.Load(t, "sealed-state-mac.v1.0.0-rc.2.bin"), goldenSealedState())
}

// goldenSealedJSON returns the stored form of a whole sealed root key that the
// golden passphrase opens: the current one with params and the record of the
// passphrase strategy, or the one v1.0.0-rc.2 wrote without either.
func goldenSealedJSON(t *testing.T, version HKDFVersion, params *Parameters) []byte {
	t.Helper()
	s := goldenSealedState()
	s.CreatedAt = time.Date(2026, time.December, 1, 2, 3, 4, 0, time.UTC)
	if version == HKDFV2 {
		s.Ciphertext = golden.Load(t, "sealed-root-key.v1.0.0-rc.2.bin")
	} else {
		s.Ciphertext = golden.Load(t, "sealed-root-key.bin")
		s.Metadata = []byte(goldenPassphraseMetadata)
	}
	s.Nonce, s.HardwarePayload = nil, nil
	s.HKDFVersion, s.Parameters = version, params
	if err := StampSealedStateMACWithRootKey(goldenRootKey, goldenDeploymentID, s); err != nil {
		t.Fatalf("StampSealedStateMACWithRootKey: %v", err)
	}
	raw, err := json.Marshal(s)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	return raw
}

// decodeGoldenSealedJSON returns the sealed root key stored as raw.
func decodeGoldenSealedJSON(raw []byte) (*SealedRootKey, error) {
	sealed := &SealedRootKey{}
	err := json.Unmarshal(raw, sealed)
	return sealed, err
}

// TestGoldenSealedRootKeyJSON pins the stored JSON of a sealed root key, in the
// current form and in the one v1.0.0-rc.2 wrote, and opens the current one.
func TestGoldenSealedRootKeyJSON(t *testing.T) {
	record := defaultRecord(defaultEpoch(7, AlgAES128GCM), defaultEpoch(9, AlgAES256GCM))
	golden.Check(t, "sealed-root-key-json.bin", goldenSealedJSON(t, HKDFV3, record))
	sealed, err := decodeGoldenSealedJSON(golden.Load(t, "sealed-root-key-json.bin"))
	if err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	checkRecord(t, "the fixture", sealed, record)
	b := MustNewBarrier(testBarrierConfig(goldenDeploymentID))
	if err := b.SetSealedRootKey(sealed); err != nil {
		t.Fatalf("SetSealedRootKey: %v", err)
	}
	if err := b.Unseal(context.Background(), goldenStrategy(t), Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	checkRecord(t, "the opened fixture", b.SealedRootKeyData(), record)

	checkGoldenReencoded(t, "sealed-root-key-json.v1.0.0-rc.2.bin", goldenSealedJSON(t, HKDFV2, nil))
}

// TestGoldenSealedRootKeyJSON_LastCandidate decodes the sealed root key
// v1.0.0-rc.2 stored and checks its state MAC. The fixture is never regenerated.
// It calls the verifier's own computation, which scripts/check-disk-format.sh
// recognises as a reader of the kept bytes;
// TestGoldenSealedRootKeyJSON_LastCandidateOpens goes through the barrier.
func TestGoldenSealedRootKeyJSON_LastCandidate(t *testing.T) {
	sealed, err := decodeGoldenSealedJSON(golden.Load(t, "sealed-root-key-json.v1.0.0-rc.2.bin"))
	if err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	want, err := sealedStateMAC(goldenRootKey, goldenDeploymentID, sealed)
	if err != nil {
		t.Fatalf("sealedStateMAC: %v", err)
	}
	if !bytes.Equal(sealed.StateMAC, want) {
		t.Fatalf("state MAC of the last candidate = %x, computed %x", sealed.StateMAC, want)
	}
}

// TestGoldenSealedRootKeyJSON_LastCandidateOpens loads the sealed root key
// v1.0.0-rc.2 stored into a barrier and opens it.
func TestGoldenSealedRootKeyJSON_LastCandidateOpens(t *testing.T) {
	sealed, err := decodeGoldenSealedJSON(golden.Load(t, "sealed-root-key-json.v1.0.0-rc.2.bin"))
	if err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if sealed.HKDFVersion != HKDFV2 || sealed.Parameters != nil {
		t.Fatalf("the kept fixture has version %d with record %+v", sealed.HKDFVersion, sealed.Parameters)
	}
	b := MustNewBarrier(testBarrierConfig(goldenDeploymentID))
	if err := b.SetSealedRootKey(sealed); err != nil {
		t.Fatalf("SetSealedRootKey: %v", err)
	}
	if err := b.Unseal(context.Background(), goldenStrategy(t), Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	checkRecord(t, "the opened kept fixture", b.SealedRootKeyData(), defaultRecord(defaultEpoch(7, AlgAES256GCM)))
}
