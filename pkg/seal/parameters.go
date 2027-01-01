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
	"crypto/aes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"hash"
	"slices"
)

// Parameters names every algorithm a barrier used under one root key: the
// AEAD and the key derivation of each epoch, and the MAC over the sealed root
// key. It is stored in SealedRootKey.Parameters, which an HKDFV3 sealed root key
// must have and every other one must not. Names are matched exactly, case
// included.
type Parameters struct {
	// Epochs holds the parameters of the epochs in ascending order of From. An
	// entry holds from its epoch up to the next entry, so epochs in a row with
	// the same parameters share one.
	Epochs []EpochParameters `json:"epochs"`

	// StateMAC names the MAC of SealedRootKey.StateMAC.
	StateMAC MACParameters `json:"state_mac"`
}

// EpochParameters names the algorithms of an epoch and those after it, up to
// the next entry of Parameters.Epochs.
type EpochParameters struct {
	// From is the first epoch these parameters hold for.
	From uint64 `json:"from"`

	// AEAD names the cipher of the epoch, as SymmetricAlgorithm.String does.
	AEAD string `json:"aead"`

	// KDF names the derivation of the epoch's key from the root key.
	KDF string `json:"kdf"`
}

// MACParameters names the MAC over a sealed root key and the derivation of its
// key.
type MACParameters struct {
	// MAC names the MAC.
	MAC string `json:"mac"`

	// KDF names the derivation of the MAC's key from the root key.
	KDF string `json:"kdf"`
}

const (
	kdfNameHKDFSHA256 = "HKDF-SHA-256"
	macNameHMACSHA256 = "HMAC-SHA-256"
)

// The values of UnsupportedParameterError.Kind.
const (
	parameterKindAEAD = "aead"
	parameterKindKDF  = "kdf"
	parameterKindMAC  = "mac"
	parameterKindHash = "hash"
)

// epochKeyDerivation derives the key of one epoch; deriveDEK describes it.
type epochKeyDerivation func(rootKey, salt []byte, deploymentID, epoch uint64, alg SymmetricAlgorithm, version HKDFVersion) ([]byte, error)

// keyDerivation is a key derivation this build has.
type keyDerivation struct {
	// hash is the hash HKDF runs on when it derives the state MAC's key.
	hash func() hash.Hash
	// epochKey derives an epoch's key with the same hash.
	epochKey epochKeyDerivation
}

// keyDerivations and stateMACs are the closed lists a recorded name selects
// from. Nothing outside them can be reached by a sealed root key.
var (
	keyDerivations = map[string]keyDerivation{
		kdfNameHKDFSHA256: {hash: sha256.New, epochKey: deriveDEK},
	}
	stateMACs = map[string]func() hash.Hash{
		macNameHMACSHA256: sha256.New,
	}
)

// epochAlgorithms is an entry of Parameters.Epochs with its names resolved.
type epochAlgorithms struct {
	EpochParameters
	alg       SymmetricAlgorithm
	deriveKey epochKeyDerivation
}

// sealAlgorithms is a Parameters record whose names this build has. It is never
// changed after it is built.
type sealAlgorithms struct {
	epochs   []epochAlgorithms
	stateMAC MACParameters
}

// defaultParameters returns the default names for the AEAD alg, from the epoch
// from on. It is also what a sealed root key without a record means.
func defaultParameters(alg SymmetricAlgorithm, from uint64) *sealAlgorithms {
	return &sealAlgorithms{
		epochs: []epochAlgorithms{{
			EpochParameters: EpochParameters{From: from, AEAD: alg.String(), KDF: kdfNameHKDFSHA256},
			alg:             alg,
			deriveKey:       keyDerivations[kdfNameHKDFSHA256].epochKey,
		}},
		stateMAC: MACParameters{MAC: macNameHMACSHA256, KDF: kdfNameHKDFSHA256},
	}
}

// resolveParameters looks every name of p up in the build's closed lists. The
// error for a name that is not there is an *UnsupportedParameterError.
func resolveParameters(p *Parameters) (*sealAlgorithms, error) {
	a := &sealAlgorithms{epochs: make([]epochAlgorithms, 0, len(p.Epochs)), stateMAC: p.StateMAC}
	for _, e := range p.Epochs {
		alg, err := SymmetricAlgorithmByName(e.AEAD)
		if err != nil {
			return nil, &UnsupportedParameterError{Kind: parameterKindAEAD, Name: e.AEAD}
		}
		if err := checkFIPSApproved(alg); err != nil {
			return nil, err
		}
		kdf, ok := keyDerivations[e.KDF]
		if !ok {
			return nil, &UnsupportedParameterError{Kind: parameterKindKDF, Name: e.KDF}
		}
		a.epochs = append(a.epochs, epochAlgorithms{EpochParameters: e, alg: alg, deriveKey: kdf.epochKey})
	}
	if _, _, err := p.StateMAC.hashes(); err != nil {
		return nil, err
	}
	return a, nil
}

// hashes returns the hash of the MAC and the hash its key is derived with.
func (m MACParameters) hashes() (mac, kdf func() hash.Hash, err error) {
	mac, ok := stateMACs[m.MAC]
	if !ok {
		return nil, nil, &UnsupportedParameterError{Kind: parameterKindMAC, Name: m.MAC}
	}
	derivation, ok := keyDerivations[m.KDF]
	if !ok {
		return nil, nil, &UnsupportedParameterError{Kind: parameterKindKDF, Name: m.KDF}
	}
	return mac, derivation.hash, nil
}

// recordedParameters checks the record of an HKDFV3 sealed root key and returns
// it resolved. It uses no key. StrategyNone, which uses no algorithm, has no
// record. A name the build does not have is refused before the shape of the
// record is judged.
func recordedParameters(s *SealedRootKey) (*sealAlgorithms, error) {
	if s.Strategy == StrategyNone {
		return nil, ErrInvalidSealedParameters
	}
	p := s.Parameters
	// Each entry covers a known epoch, so there are never more entries than
	// epochs. Checked first: it bounds the work below.
	if p == nil || len(p.Epochs) == 0 || len(p.Epochs) > len(s.KnownEpochs) {
		return nil, ErrInvalidSealedParameters
	}
	a, err := resolveParameters(p)
	if err != nil {
		return nil, err
	}
	// forEpochs drops an entry that covers no known epoch and one that repeats
	// its neighbour, so a record that has either gets shorter. An entry not below
	// the next one covers none, so the entries left are in ascending order.
	if a.epochs[0].From > slices.Min(s.KnownEpochs) ||
		len(a.forEpochs(s.KnownEpochs).epochs) != len(a.epochs) {
		return nil, ErrInvalidSealedParameters
	}
	if a.epochs[len(a.epochs)-1].alg != s.Algorithm {
		if err := checkUsable(s.Algorithm); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidSealedParameters, err)
		}
		return nil, ErrInvalidSealedParameters
	}
	return a, nil
}

// record returns a as the names a sealed root key stores.
func (a *sealAlgorithms) record() *Parameters {
	p := &Parameters{Epochs: make([]EpochParameters, 0, len(a.epochs)), StateMAC: a.stateMAC}
	for _, e := range a.epochs {
		p.Epochs = append(p.Epochs, e.EpochParameters)
	}
	return p
}

// at returns the algorithms of epoch. It reports false for an epoch below the
// first entry, and for every epoch when a is nil.
func (a *sealAlgorithms) at(epoch uint64) (epochAlgorithms, bool) {
	if a == nil {
		return epochAlgorithms{}, false
	}
	for i := len(a.epochs) - 1; i >= 0; i-- {
		if a.epochs[i].From <= epoch {
			return a.epochs[i], true
		}
	}
	return epochAlgorithms{}, false
}

// sameAt reports whether a and other both name algorithms for epoch, and the
// same ones.
func (a *sealAlgorithms) sameAt(epoch uint64, other *sealAlgorithms) bool {
	x, ok := a.at(epoch)
	y, known := other.at(epoch)
	return ok && known && x.alg == y.alg && x.KDF == y.KDF
}

// forEpochs returns a without the entries that none of the known epochs uses.
// Two entries that are neighbours only after that, and name the same
// algorithms, become one. Every known epoch keeps its algorithms.
func (a *sealAlgorithms) forEpochs(known []uint64) *sealAlgorithms {
	known = slices.Sorted(slices.Values(known))
	kept := make([]epochAlgorithms, 0, len(a.epochs))
	for i, e := range a.epochs {
		first, _ := slices.BinarySearch(known, e.From)
		if first == len(known) || (i+1 < len(a.epochs) && known[first] >= a.epochs[i+1].From) {
			continue
		}
		if n := len(kept); n > 0 && kept[n-1].AEAD == e.AEAD && kept[n-1].KDF == e.KDF {
			continue
		}
		kept = append(kept, e)
	}
	return &sealAlgorithms{epochs: kept, stateMAC: a.stateMAC}
}

// writeParameters gives s the current form: HKDFV3 with the record a and the
// AEAD of the current epoch. The caller stamps the state MAC afterwards.
func writeParameters(s *SealedRootKey, a *sealAlgorithms) {
	s.HKDFVersion = sealedRootKeyVersion
	s.Parameters = a.record()
	s.Algorithm = a.epochs[len(a.epochs)-1].alg
}

// clone returns a deep copy of p, or nil for nil.
func (p *Parameters) clone() *Parameters {
	if p == nil {
		return nil
	}
	return &Parameters{Epochs: slices.Clone(p.Epochs), StateMAC: p.StateMAC}
}

// equal reports whether p and q hold the same record.
func (p *Parameters) equal(q *Parameters) bool {
	if p == nil || q == nil {
		return p == q
	}
	return p.StateMAC == q.StateMAC && slices.Equal(p.Epochs, q.Epochs)
}

// sameFor reports whether p and q name the same state MAC and, for every known
// epoch, the same algorithms. Where an entry starts is not compared. The entries of
// both must be in ascending order.
func (p *Parameters) sameFor(known []uint64, q *Parameters) bool {
	if p == nil || q == nil || p.StateMAC != q.StateMAC || len(p.Epochs) == 0 || len(q.Epochs) == 0 {
		return false
	}
	i, j := 0, 0
	for _, epoch := range slices.Sorted(slices.Values(known)) {
		i, j = entryFor(p.Epochs, i, epoch), entryFor(q.Epochs, j, epoch)
		x, y := p.Epochs[i], q.Epochs[j]
		if x.From > epoch || y.From > epoch || x.AEAD != y.AEAD || x.KDF != y.KDF {
			return false
		}
	}
	return true
}

// entryFor returns the index of the entry that holds for epoch, searching up
// from entry i.
func entryFor(entries []EpochParameters, i int, epoch uint64) int {
	for i+1 < len(entries) && entries[i+1].From <= epoch {
		i++
	}
	return i
}

// sameParameters reports whether loaded names the algorithms claimed names.
// loaded may be the earlier form of claimed: an unseal writes the record
// together with its claim, so the state from before the claim has none.
func sameParameters(loaded, claimed *SealedRootKey) bool {
	if loaded.HKDFVersion == claimed.HKDFVersion {
		return loaded.Algorithm == claimed.Algorithm && loaded.Parameters.equal(claimed.Parameters)
	}
	if loaded.HKDFVersion != HKDFV2 || claimed.HKDFVersion != HKDFV3 || loaded.Parameters != nil || len(loaded.KnownEpochs) == 0 {
		return false
	}
	// A record of the earlier form may lack the algorithm; the claim names it.
	if loaded.Algorithm != 0 && loaded.Algorithm != claimed.Algorithm {
		return false
	}
	return defaultParameters(claimed.Algorithm, slices.Min(loaded.KnownEpochs)).record().equal(claimed.Parameters)
}

// stateMACSize returns the length the StateMAC of s must have: that of the MAC
// its record names, and of HMAC-SHA-256 without a record.
func stateMACSize(s *SealedRootKey) int {
	if s.HKDFVersion == HKDFV3 && s.Parameters != nil {
		if mac, ok := stateMACs[s.Parameters.StateMAC.MAC]; ok {
			return mac().Size()
		}
	}
	return sha256.Size
}

// PassphraseParameters is the record the passphrase strategy keeps of how it
// wrapped a root key: the cipher, and the derivation of the wrapping key from
// the passphrase with its costs. It is stored as JSON in
// SealedRootKey.Metadata, behind the byte with the KDFVersion. Names are matched
// exactly, case included.
type PassphraseParameters struct {
	// AEAD names the cipher the root key is wrapped with: AES-256-GCM, or
	// AES-192-GCM or AES-128-GCM for a shorter KeyLength.
	AEAD string `json:"aead"`

	// Algorithm names the derivation: "Argon2id" or "PBKDF2". It decides which
	// of the fields below are set.
	Algorithm string `json:"algorithm"`

	// Time, MemoryKiB and Threads are the costs of Argon2id.
	Time      uint32 `json:"time,omitempty"`
	MemoryKiB uint32 `json:"memory_kib,omitempty"`
	Threads   uint8  `json:"threads,omitempty"`

	// Iterations is the cost of PBKDF2, and Hash names the hash it runs on.
	Iterations int    `json:"iterations,omitempty"`
	Hash       string `json:"hash,omitempty"`

	// KeyLength is the length of the wrapping key in bytes, which is the key
	// size of AEAD.
	KeyLength uint32 `json:"key_length"`
}

const (
	passphraseKDFNameArgon2id = "Argon2id"
	passphraseKDFNamePBKDF2   = "PBKDF2"
	hashNameSHA256            = "SHA-256"
)

// passphraseKDFs and wrappingAEADs are the closed lists a PassphraseParameters
// selects from. passphraseKDFs has Argon2id in every build: what a build cannot
// derive with is refused by DeriveKey, like the version byte that names it.
var (
	passphraseKDFs = map[string]KDFVersion{
		passphraseKDFNameArgon2id: KDFArgon2id,
		passphraseKDFNamePBKDF2:   KDFPbkdf2SHA256,
	}
	wrappingAEADs = []SymmetricAlgorithm{AlgAES128GCM, AlgAES192GCM, AlgAES256GCM}
)

// newPassphraseParameters returns the record of a wrapping key derived with
// params. A cost of zero is never recorded, so that a record without one is
// known to be incomplete.
func newPassphraseParameters(version KDFVersion, params KDFParams) (PassphraseParameters, error) {
	i := slices.IndexFunc(wrappingAEADs, func(alg SymmetricAlgorithm) bool {
		return uint64(alg.KeySize()) == uint64(params.KeyLen) //nolint:gosec // a key size is small and positive
	})
	if i < 0 {
		// The error newAESGCM gives for such a key, before one is derived.
		return PassphraseParameters{}, &CipherError{Err: aes.KeySizeError(params.KeyLen)}
	}
	p := PassphraseParameters{AEAD: wrappingAEADs[i].String(), KeyLength: params.KeyLen}
	complete := false
	switch version {
	case KDFArgon2id:
		p.Algorithm = passphraseKDFNameArgon2id
		p.Time, p.MemoryKiB, p.Threads = params.Time, params.Memory, params.Threads
		complete = p.Time != 0 && p.MemoryKiB != 0 && p.Threads != 0
	case KDFPbkdf2SHA256:
		p.Algorithm, p.Hash = passphraseKDFNamePBKDF2, hashNameSHA256
		p.Iterations = params.Iterations
		complete = p.Iterations > 0
	}
	if !complete {
		return PassphraseParameters{}, ErrKDFWeakParams
	}
	return p, nil
}

// kdf returns the derivation p names and its costs. It does not judge the
// costs: DeriveKey does, before every derivation. A name this build does not
// have is refused before the shape of the record is judged.
func (p PassphraseParameters) kdf() (KDFVersion, KDFParams, error) {
	version, ok := passphraseKDFs[p.Algorithm]
	if !ok {
		return 0, KDFParams{}, &UnsupportedParameterError{Kind: parameterKindKDF, Name: p.Algorithm}
	}
	if !slices.ContainsFunc(wrappingAEADs, func(alg SymmetricAlgorithm) bool { return alg.String() == p.AEAD }) {
		return 0, KDFParams{}, &UnsupportedParameterError{Kind: parameterKindAEAD, Name: p.AEAD}
	}
	if version == KDFPbkdf2SHA256 && p.Hash != "" && p.Hash != hashNameSHA256 {
		return 0, KDFParams{}, &UnsupportedParameterError{Kind: parameterKindHash, Name: p.Hash}
	}
	params := KDFParams{
		KeyLen: p.KeyLength, SaltLen: kdfSaltLen,
		Time: p.Time, Memory: p.MemoryKiB, Threads: p.Threads,
		Iterations: p.Iterations,
	}
	// The record of these costs has every field of the derivation and none of
	// the other one, and the AEAD its key length is for.
	if want, err := newPassphraseParameters(version, params); err != nil || p != want {
		return 0, KDFParams{}, ErrInvalidSealedParameters
	}
	return version, params, nil
}

// metadata returns p as SealedRootKey.Metadata stores it, for the version that
// p names.
func (p PassphraseParameters) metadata(version KDFVersion) ([]byte, error) {
	record, err := json.Marshal(p)
	if err != nil {
		return nil, err
	}
	return append([]byte{byte(version)}, record...), nil
}

// passphraseKDFVersion returns the KDF the first byte of metadata names.
func passphraseKDFVersion(metadata []byte) (KDFVersion, error) {
	if len(metadata) < metadataKDFVersionLen {
		return 0, ErrKDFUnsupportedVersion
	}
	switch version := KDFVersion(metadata[0]); version {
	case KDFPbkdf2SHA256, KDFArgon2id:
		return version, nil
	default:
		return 0, ErrKDFUnsupportedVersion
	}
}

// parsePassphraseParameters reads the record in metadata, which a strategy may
// not have written. Only the exact bytes the strategy writes for a record are
// one: an unknown, missing or repeated field, one of the other derivation, and a
// version byte that names another derivation than the record are all refused.
func parsePassphraseParameters(metadata []byte) (PassphraseParameters, KDFVersion, KDFParams, error) {
	refuse := func(err error) (PassphraseParameters, KDFVersion, KDFParams, error) {
		return PassphraseParameters{}, 0, KDFParams{}, err
	}
	if _, err := passphraseKDFVersion(metadata); err != nil {
		return refuse(err)
	}
	var p PassphraseParameters
	if err := json.Unmarshal(metadata[metadataKDFVersionLen:], &p); err != nil {
		return refuse(ErrInvalidSealedParameters)
	}
	version, params, err := p.kdf()
	if err != nil {
		return refuse(err)
	}
	if written, err := p.metadata(version); err != nil || !bytes.Equal(written, metadata) {
		return refuse(ErrInvalidSealedParameters)
	}
	return p, version, params, nil
}

// PassphraseParameters returns the record of how the passphrase strategy
// wrapped the root key. NewDeferredSoftwareStrategyFromParameters makes a
// strategy from it, so that a change of the passphrase keeps the costs.
//
// The record is what the sealed root key claims. It is authentic once the root
// key was unsealed, because it is part of what the wrap authenticates.
//
// A sealed root key of another strategy is refused with ErrStrategyMismatch and
// one without a known KDFVersion with ErrKDFUnsupportedVersion.
// ErrInvalidSealedParameters means that there is no valid record. The passphrase
// strategy of v1.0.0-rc.2 and earlier wrote none, so for a sealed root key that
// opens it means the earlier form, whose costs only the strategy that opened it
// knows (see SoftwareStrategy.KDFParams).
func (s *SealedRootKey) PassphraseParameters() (PassphraseParameters, error) {
	if s == nil {
		return PassphraseParameters{}, ErrBarrierNotInit
	}
	if s.Strategy != StrategyPassphrase {
		return PassphraseParameters{}, ErrStrategyMismatch
	}
	p, _, _, err := parsePassphraseParameters(s.Metadata)
	return p, err
}
