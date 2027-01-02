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
	"crypto/sha256"
	"crypto/sha512"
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
	kdfNameHKDFSHA384 = "HKDF-SHA-384"
	kdfNameHKDFSHA512 = "HKDF-SHA-512"
	macNameHMACSHA256 = "HMAC-SHA-256"
	macNameHMACSHA384 = "HMAC-SHA-384"
	macNameHMACSHA512 = "HMAC-SHA-512"
)

// The values of UnsupportedParameterError.Kind.
const (
	parameterKindAEAD = "aead"
	parameterKindKDF  = "kdf"
	parameterKindMAC  = "mac"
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
// from. Nothing outside them can be reached by a sealed root key. Every build has
// all of them: FIPS 140 approves each.
var (
	keyDerivations = map[string]keyDerivation{
		kdfNameHKDFSHA256: {hash: sha256.New, epochKey: deriveDEK},
		kdfNameHKDFSHA384: {hash: sha512.New384, epochKey: epochKeyWith(sha512.New384)},
		kdfNameHKDFSHA512: {hash: sha512.New, epochKey: epochKeyWith(sha512.New)},
	}
	stateMACs = map[string]func() hash.Hash{
		macNameHMACSHA256: sha256.New,
		macNameHMACSHA384: sha512.New384,
		macNameHMACSHA512: sha512.New,
	}
)

// epochKeyWith returns deriveDEK with the hash h in place of SHA-256.
func epochKeyWith(h func() hash.Hash) epochKeyDerivation {
	return func(rootKey, salt []byte, deploymentID, epoch uint64, alg SymmetricAlgorithm, version HKDFVersion) ([]byte, error) {
		return deriveEpochKey(h, rootKey, salt, deploymentID, epoch, alg, version)
	}
}

// checkParameterNames refuses a configured name the build does not have with an
// *UnsupportedParameterError. An empty name is an unset one.
func checkParameterNames(kdf, mac string) error {
	if _, ok := keyDerivations[kdf]; !ok && kdf != "" {
		return &UnsupportedParameterError{Kind: parameterKindKDF, Name: kdf}
	}
	if _, ok := stateMACs[mac]; !ok && mac != "" {
		return &UnsupportedParameterError{Kind: parameterKindMAC, Name: mac}
	}
	return nil
}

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

// withKDF returns a with the key derivation kdf for the epoch from, which is not
// below the last entry, and those after it. The key of the state MAC takes it in
// the same write. Earlier epochs keep theirs. An empty name, which is an unset
// BarrierConfig.KDF, changes nothing; Validate has checked every other one.
func (a *sealAlgorithms) withKDF(kdf string, from uint64) *sealAlgorithms {
	if kdf == "" {
		return a
	}
	next := &sealAlgorithms{epochs: slices.Clone(a.epochs), stateMAC: MACParameters{MAC: a.stateMAC.MAC, KDF: kdf}}
	e := next.epochs[len(next.epochs)-1]
	if e.KDF == kdf {
		return next
	}
	if e.From == from { // a new barrier: no epoch has the default yet
		next.epochs = next.epochs[:len(next.epochs)-1]
	}
	e.From, e.KDF, e.deriveKey = from, kdf, keyDerivations[kdf].epochKey
	next.epochs = append(next.epochs, e)
	return next
}

// withEpochOf returns a with the algorithms other has for epoch, which is above
// every epoch a has an entry for, and those after it. Earlier epochs keep theirs.
func (a *sealAlgorithms) withEpochOf(other *sealAlgorithms, epoch uint64) *sealAlgorithms {
	e, ok := other.at(epoch)
	if !ok || a.sameAt(epoch, other) {
		return a
	}
	e.From = epoch
	return &sealAlgorithms{epochs: append(slices.Clone(a.epochs), e), stateMAC: a.stateMAC}
}

// withMAC returns a with the state MAC mac. An empty name, which is an unset
// BarrierConfig.MAC, keeps the recorded one; Validate has checked every other.
func (a *sealAlgorithms) withMAC(mac string) *sealAlgorithms {
	if mac == "" || mac == a.stateMAC.MAC {
		return a
	}
	return &sealAlgorithms{epochs: a.epochs, stateMAC: MACParameters{MAC: mac, KDF: a.stateMAC.KDF}}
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

// sameButMAC reports whether p and q hold the same record apart from the name of
// the state MAC.
func (p *Parameters) sameButMAC(q *Parameters) bool {
	if p == nil || q == nil {
		return p == q
	}
	other := *q
	other.StateMAC.MAC = p.StateMAC.MAC
	return p.equal(&other)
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

// sameParameters reports whether loaded names the algorithms claimed names for
// every epoch and for the key of the state MAC. The state MAC itself may differ: the
// write of a claim takes the configured one. loaded may also be the earlier form of claimed: an unseal
// writes the record together with its claim, so the state from before the claim
// has none.
func sameParameters(loaded, claimed *SealedRootKey) bool {
	if loaded.HKDFVersion == claimed.HKDFVersion {
		return loaded.Algorithm == claimed.Algorithm && loaded.Parameters.sameButMAC(claimed.Parameters)
	}
	if loaded.HKDFVersion != HKDFV2 || claimed.HKDFVersion != HKDFV3 || loaded.Parameters != nil || len(loaded.KnownEpochs) == 0 {
		return false
	}
	// A record of the earlier form may lack the algorithm; the claim names it.
	if loaded.Algorithm != 0 && loaded.Algorithm != claimed.Algorithm {
		return false
	}
	return defaultParameters(claimed.Algorithm, slices.Min(loaded.KnownEpochs)).record().sameButMAC(claimed.Parameters)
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
