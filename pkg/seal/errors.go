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
	"errors"
	"fmt"
)

// Sentinel errors for barrier operations. These are the canonical definitions;
// the top-level quicraft package re-exports them for convenience.
var (
	// ErrBarrierSealed is returned when an encrypt/decrypt operation is
	// attempted while the barrier is sealed.
	ErrBarrierSealed = errors.New("quicraft/seal: barrier is sealed")

	// ErrNoRootKeyAvailable is returned by RootKey(ctx) when the barrier holds no
	// root key material — i.e. no-encryption mode (StrategyNone), where the
	// identity encryptor needs no key.
	ErrNoRootKeyAvailable = errors.New("quicraft/seal: no root key in no-encryption mode")

	// ErrBarrierNotInit is returned when the barrier has not been
	// initialized with a sealing strategy.
	ErrBarrierNotInit = errors.New("quicraft/seal: barrier not initialized")

	// ErrDecryptionFailed is returned when a decryption operation fails,
	// typically due to a corrupted ciphertext or incorrect key.
	ErrDecryptionFailed = errors.New("quicraft/seal: decryption failed")
)

// Sentinel errors specific to the crypto package.
var (
	// ErrBarrierAlreadyInit is returned when Initialize is called on a
	// barrier that has already been initialized, whether it is sealed or
	// unsealed.
	ErrBarrierAlreadyInit = errors.New("quicraft/seal: barrier already initialized")

	// ErrBarrierUnsealed is returned when Unseal or Reset is called on a
	// barrier that is already unsealed.
	ErrBarrierUnsealed = errors.New("quicraft/seal: barrier already unsealed")

	// ErrInvalidSealedKey is returned when a SealedRootKey argument is
	// nil or otherwise structurally invalid.
	ErrInvalidSealedKey = errors.New("quicraft/seal: invalid sealed root key")

	// ErrStrategyMismatch is returned when a SealingStrategy is asked to
	// unseal a SealedRootKey that was produced by a different strategy.
	ErrStrategyMismatch = errors.New("quicraft/seal: sealed key strategy does not match unseal strategy")

	// ErrInvalidRootKeySize is returned when a root key does not have
	// the required 32-byte length.
	ErrInvalidRootKeySize = errors.New("quicraft/seal: invalid root key size")

	// ErrInvalidPassphrase is returned when an empty passphrase is
	// provided to the software sealing strategy.
	ErrInvalidPassphrase = errors.New("quicraft/seal: passphrase must not be empty")

	// ErrStrategyClosed is returned when a seal/unseal operation is
	// attempted on a SealingStrategy whose key material has already been
	// released by Close. Close is idempotent but not reversible; a closed
	// strategy must be re-created, not reused.
	ErrStrategyClosed = errors.New("quicraft/seal: sealing strategy is closed")

	// ErrNoneStrategyEncryptedData is returned when the no-encryption
	// strategy is asked to decrypt data carrying a non-zero epoch prefix,
	// which indicates the data was written by a real sealing strategy. A
	// barrier was misconfigured to None after running encrypted; decoding
	// would yield garbage (no AEAD tag exists to fail on), so this fails
	// closed.
	ErrNoneStrategyEncryptedData = errors.New(
		"quicraft/seal: none strategy cannot decrypt data with a non-zero epoch (data was encrypted by a real strategy)")

	// ErrCiphertextTooShort is returned when a ciphertext is too short
	// to contain the required epoch, nonce, and authentication tag.
	ErrCiphertextTooShort = errors.New("quicraft/seal: ciphertext too short")

	// ErrPlaintextTooLarge is returned by the Encrypt family when a single
	// frame exceeds the configured algorithm's per-invocation ceiling
	// (SymmetricAlgorithm.MaxPlaintextSize): ~64 GiB for AES-GCM, ~256 GiB for
	// the ChaCha20-Poly1305 family.
	//
	// It exists because the underlying implementations do not return an error
	// there — crypto/cipher and x/crypto both panic — so without this check an
	// over-long frame would crash the embedding process from inside the cipher.
	// A library must not kill its host over an input it can reject.
	ErrPlaintextTooLarge = errors.New("quicraft/seal: plaintext exceeds the algorithm's maximum message size")

	// ErrBarrierSuperseded is returned by every write path (the Encrypt family,
	// Rotate, PurgeEpochsBefore, Unseal) once the barrier has observed a sealed
	// blob whose LoadGeneration is above the one it claimed. Another loader has
	// taken this sealed state, so continuing to encrypt would put two
	// independent random-nonce sequences under one epoch DEK — the exact
	// condition the NIST SP 800-38D invocation cap exists to bound.
	//
	// It is terminal for the barrier instance and deliberately not recoverable
	// in-process: which loader should own the blob is an operator decision, and
	// a barrier that re-claimed it automatically would produce two instances
	// taking turns stealing it back. Decryption is unaffected — a superseded
	// node can still read and serve its data.
	//
	// Errors from SetSealedRootKey wrap *SupersededError, which carries the two
	// generations; errors.Is against this sentinel matches either form.
	ErrBarrierSuperseded = errors.New(
		"quicraft/seal: sealed root key was claimed by another loader; this barrier may no longer encrypt")

	// ErrUnsealBackoff is returned when an Unseal attempt is rejected
	// due to brute-force protection backoff.
	ErrUnsealBackoff = errors.New("quicraft/seal: unseal rejected, backoff active")

	// ErrPurgeCurrentEpoch is returned when PurgeEpochsBefore attempts
	// to purge the current active epoch.
	ErrPurgeCurrentEpoch = errors.New("quicraft/seal: cannot purge current epoch")

	// ErrEpochsInFlight is returned by Reset when any epoch still holds an
	// in-flight reference (RegisterInFlightEpoch, or an EncryptWithEpochPinned*
	// call not yet matched by DeregisterInFlightEpoch). A pin means a caller is
	// still relying on that epoch's DEK, and Reset would discard the root key
	// the DEK derives from.
	ErrEpochsInFlight = errors.New("quicraft/seal: cannot reset barrier while epochs are pinned in flight")

	// ErrResetNotFirstBoot is returned by Reset when the barrier is not an
	// uncompleted first boot: its root key was loaded with SetSealedRootKey
	// rather than created by this process's Initialize, or its epoch has
	// advanced past the first (Rotate, or Unseal's forced rotation). Resetting
	// such a barrier would discard SetSealedRootKey's in-process rollback floor
	// and let an older blob re-derive an already-used DEK with fresh counters.
	ErrResetNotFirstBoot = errors.New("quicraft/seal: reset only rolls back an uncompleted first-boot initialization")

	// ErrInvalidSealedEpoch is returned when SetSealedRootKey receives a
	// sealed key with Epoch == 0, or with 0 among its KnownEpochs. Epochs start
	// at 1 (Initialize) and only ever increment, so nothing was sealed under
	// epoch 0 and a DEK for it can never be legitimate.
	//
	// It names only the epoch of a loaded blob. A Rotate that has no next epoch
	// returns ErrEpochExhausted.
	ErrInvalidSealedEpoch = errors.New("quicraft/seal: sealed root key has invalid epoch (must be > 0)")

	// ErrInvalidSealedSalt is returned when SetSealedRootKey receives a
	// sealed key whose Salt length does not match the expected hkdfSaltSize.
	ErrInvalidSealedSalt = errors.New("quicraft/seal: sealed root key has invalid salt length")

	// ErrInvalidSealedEpochs is returned when SetSealedRootKey receives a
	// sealed key whose KnownEpochs does not contain the current Epoch.
	ErrInvalidSealedEpochs = errors.New("quicraft/seal: sealed root key KnownEpochs missing current epoch")

	// ErrTooManyKnownEpochs is returned when SetSealedRootKey receives a sealed
	// key naming more than MaxKnownEpochs epochs. KnownEpochs is plaintext,
	// unauthenticated metadata and Unseal derives one HKDF DEK, one AEAD and
	// one mlock'd enclave per entry, so an inflated set is a durable
	// denial-of-service against every subsequent start — no passphrase needed.
	ErrTooManyKnownEpochs = errors.New("quicraft/seal: sealed root key names too many known epochs")

	// ErrKnownEpochsExhausted is returned by Rotate when the known-epoch set
	// already names MaxKnownEpochs epochs. One more would persist a blob that
	// SetSealedRootKey refuses with ErrTooManyKnownEpochs, so the rotation is
	// refused before anything is derived or persisted. PurgeEpochsBefore, called
	// with the minimum live epoch, can make room: it drops the older epochs that
	// no operation is using. When the active epoch is math.MaxUint64, room does
	// not help and Rotate returns ErrEpochExhausted instead.
	ErrKnownEpochsExhausted = errors.New("quicraft/seal: known-epoch set is at MaxKnownEpochs; call PurgeEpochsBefore before rotating")

	// ErrKnownEpochAboveCurrent is returned when SetSealedRootKey receives a
	// sealed key whose KnownEpochs contains an epoch greater than its Epoch.
	// Epochs only ever advance, and the blob records the highest one reached,
	// so a larger entry can never be legitimate — it is either corruption or a
	// forged blob padding the derivation set.
	ErrKnownEpochAboveCurrent = errors.New("quicraft/seal: sealed root key names an epoch above its current epoch")

	// ErrSealedStateUnauthenticated is returned by Unseal when the persisted
	// SealedRootKey's metadata does not authenticate under the root key: either
	// the StateMAC does not match the metadata, or the blob carries no StateMAC
	// at all. A wrong DeploymentID gives the same error. Check it first, then
	// restore the genuine sealed state; wipe and reseal only a blob in a format
	// this build does not read.
	//
	// Only the root-key ciphertext is covered by the wrapping AEAD; Epoch,
	// KnownEpochs, Salt, HKDFVersion, Algorithm and Strategy sit beside it in
	// plaintext. The MAC is what binds them to the key they describe, so a
	// mismatch means the state was edited by something that does not hold the
	// root key.
	ErrSealedStateUnauthenticated = errors.New(
		"quicraft/seal: sealed root key metadata failed authentication (StateMAC mismatch or absent)")

	// ErrSealedEpochRollback is returned by SetSealedRootKey when the blob's
	// Epoch is below BarrierConfig.MinEpoch. Authentication cannot detect the
	// replay of an older, genuinely authenticated blob; only a floor the
	// embedder derives from data the attacker would have to roll back in the
	// same step can. After a replayed blob, Unseal (default counter, with a
	// StatePersister) rotates to the next epoch, whose DEK is re-derived from
	// the same root key and salt: a key already used, counted again from zero
	// with an empty nonce tracker.
	ErrSealedEpochRollback = errors.New("quicraft/seal: sealed root key epoch is below the configured rollback floor")

	// ErrLiveReloadKeyChange is returned by SetSealedRootKey on an unsealed
	// barrier when the loaded root key does not verify the blob's StateMAC (the
	// error then also matches the cause, e.g. ErrSealedStateUnauthenticated), or
	// when the blob changes what derives a data key the barrier holds: Epoch,
	// Salt, an HKDFVersion this build does not read, or the algorithms of a known
	// epoch. Nothing changes. The barrier keeps the keys it derived at Unseal, so
	// adopting new derivation inputs live would describe ciphertext by a key or
	// cipher it was not written under. Seal, load the blob, then Unseal.
	ErrLiveReloadKeyChange = errors.New("quicraft/seal: an unsealed barrier takes no blob that its root key does not verify or that changes the epoch, the salt, the HKDF version or the algorithms of a known epoch; seal first")

	// ErrEpochExhausted is returned (wrapped) by Rotate when the current epoch is
	// the largest representable one (math.MaxUint64): one more would wrap to
	// epoch 0, which SetSealedRootKey refuses to load. Nothing is derived or
	// persisted. The remedy is a new barrier, not a purge and not another blob;
	// that holds whether or not the set of known epochs is also full. Below
	// math.MaxUint64 a full set is ErrKnownEpochsExhausted.
	ErrEpochExhausted = errors.New("quicraft/seal: the current epoch is the largest representable one; it cannot rotate")

	// ErrInvocationBudgetUnknown is logged (not returned) when a restart cannot
	// establish how much of the current epoch's NIST SP 800-38D invocation
	// budget has already been spent and cannot rotate to a fresh epoch. It is
	// defined so tests and embedders can name the condition; the barrier's
	// observable behaviour is that Encrypt fails with
	// ErrInvocationLimitExceeded until the epoch is rotated.
	ErrInvocationBudgetUnknown = errors.New(
		"quicraft/seal: AEAD invocation budget for the current epoch is unrecoverable and the epoch cannot rotate")

	// ErrFIPSUnavailable is returned by BarrierConfig.Validate when
	// RequireFIPS is set but the FIPS 140-3 module is not active
	// (crypto/fips140.Enabled() is false). GOFIPS140 in the run-time
	// environment does not count. Without this the two
	// states "FIPS not requested" and "FIPS requested but unavailable" are
	// indistinguishable and the second fails open.
	ErrFIPSUnavailable = errors.New("quicraft/seal: RequireFIPS is set but the FIPS 140-3 module is not active")

	// ErrKDFNotFIPSApproved is returned by DeriveKey (and by the software
	// strategy constructors) when Argon2id is selected while FIPS mode is
	// active. Argon2id is not a FIPS-approved KDF, and wrapping the root key
	// with it in a "FIPS" deployment is exactly the silent non-compliance the
	// mode exists to prevent.
	ErrKDFNotFIPSApproved = errors.New("quicraft/seal: KDF is not FIPS-approved (Argon2id) while FIPS mode is active")

	// ErrKDFUnsupportedVersion is returned when DeriveKey receives an
	// unknown KDFVersion value.
	ErrKDFUnsupportedVersion = errors.New("quicraft/seal: unsupported KDF version")

	// ErrUnsupportedHKDFVersion is returned when a SealedRootKey names a
	// DEK-derivation info layout this build does not implement.
	ErrUnsupportedHKDFVersion = errors.New("quicraft/seal: unsupported HKDF info version")

	// ErrInvalidSealedParameters is returned when the record of algorithms in a
	// SealedRootKey is missing, is present where the version or StrategyNone
	// allows none, or does not fit the epochs and the Algorithm beside it. A stamp
	// returns it for a blob, with a record or without, that describes the epochs
	// otherwise than the barrier. It is also returned when the passphrase strategy's
	// record in Metadata is malformed, and by PassphraseParameters when Metadata
	// has none. A name this build does not have is an *UnsupportedParameterError
	// instead.
	ErrInvalidSealedParameters = errors.New("quicraft/seal: sealed root key has invalid algorithm parameters")

	// ErrKDFInvalidPassphrase is returned when DeriveKey receives an
	// empty passphrase.
	ErrKDFInvalidPassphrase = errors.New("quicraft/seal: KDF passphrase must not be empty")

	// ErrKDFInvalidSalt is returned when DeriveKey receives a nil or
	// too-short salt (minimum 16 bytes).
	ErrKDFInvalidSalt = errors.New("quicraft/seal: KDF salt too short (minimum 16 bytes)")

	// ErrKDFWeakParams is returned when DeriveKey receives work-factor
	// parameters below the production floor (e.g. Argon2 Time=1,
	// Memory=1KiB, or PBKDF2 Iterations=1). The sealed root key is an
	// offline attack target, so a near-free wrapping key is rejected.
	ErrKDFWeakParams = errors.New("quicraft/seal: KDF parameters below the production work-factor floor")

	// ErrKDFExcessiveParams is returned when DeriveKey receives work-factor
	// parameters above the ceiling: Argon2id with more than 4 GiB of memory or
	// 100 passes, PBKDF2 with more than 100,000,000 iterations. A sealed root
	// key names its own costs, so the ceiling bounds what a changed one can ask
	// of a host.
	ErrKDFExcessiveParams = errors.New("quicraft/seal: KDF parameters above the work-factor ceiling")

	// ErrNoStatePersister is returned by Rotate (and by a PurgeEpochsBefore
	// that would actually purge) when BarrierConfig.StatePersister is nil.
	// Both operations change state that must survive a restart, and
	// activating a new epoch that was never persisted makes every byte
	// written under it undecryptable after the restart. Failing closed keeps
	// the previous epoch active and fully usable.
	ErrNoStatePersister = errors.New("quicraft/seal: no state persister configured; refusing to change unpersistable barrier state")

	// ErrNoBarrierEncryptor is returned when a strategy that must supply its
	// own encryptor (no-encryption mode, hardware mode) returns none. The
	// barrier would otherwise report itself unsealed with no cipher and
	// nil-dereference on the first Encrypt.
	ErrNoBarrierEncryptor = errors.New("quicraft/seal: strategy provided no barrier encryptor")

	// ErrHardwareMode is returned when an operation (e.g., Rotate,
	// PurgeEpochsBefore) is not supported because the barrier is using a
	// hardware encryptor that manages its own key material.
	ErrHardwareMode = errors.New("quicraft/seal: operation not supported in hardware encryptor mode")

	// ErrContextAADUnsupported is returned by Initialize and Unseal when
	// BarrierConfig.RequireContextAAD is set but the constructed barrier cannot
	// authenticate a caller-supplied context: either the strategy delegates to
	// an encryptor that does not implement AADSymmetricEncrypter, or the
	// strategy is StrategyNone, which performs no encryption at all and
	// therefore has no AEAD that could bind a position. The barrier fails closed
	// at setup rather than on the first context-bearing write.
	ErrContextAADUnsupported = errors.New(
		"quicraft/seal: barrier cannot authenticate caller context but RequireContextAAD is set " +
			"(delegated encryptor does not implement AADSymmetricEncrypter, or no-encryption mode is selected)")

	// ErrAADProbeRoundTrip reports that a delegated encryptor claiming
	// AADSymmetricEncrypter could not even round-trip a probe under the same
	// aad — it is broken, not merely unbinding.
	ErrAADProbeRoundTrip = errors.New("quicraft/seal: AAD probe did not round-trip under the same AAD")

	// ErrAADProbeNotBound reports that a delegated encryptor claiming
	// AADSymmetricEncrypter decrypted a probe under a different aad than it was
	// sealed with: the aad argument is accepted and dropped, so the positional
	// binding the interface promises does not exist.
	ErrAADProbeNotBound = errors.New(
		"quicraft/seal: AAD is not authenticated (ciphertext opened under a different AAD than it was sealed with)")

	// ErrShamirThresholdInvalid is returned when the Shamir threshold is
	// less than 2 or greater than the total number of shares.
	ErrShamirThresholdInvalid = errors.New("quicraft/seal: shamir threshold must be >= 2 and <= total shares")

	// ErrEmptyCredentials is returned when a deferred-passphrase strategy
	// receives empty credentials at Seal/Unseal time.
	ErrEmptyCredentials = errors.New("quicraft/seal: empty credentials for deferred-passphrase strategy")

	// Shamir sealing-strategy errors. Nothing in this module returns the
	// ErrShamir* errors: they are exported for the Shamir sealing strategy and
	// the recovery/rekey/quorum flows that go-qrdb owns, since custody does not
	// live in this module. ErrNilSealedData is also the Barrier's own error for
	// missing sealed root-key state.

	// ErrNilSealedData is returned when sealed root-key data is nil.
	ErrNilSealedData = errors.New("quicraft/seal: sealed data is nil")

	// ErrShamirNilStorage is returned when a nil storage backend is provided.
	ErrShamirNilStorage = errors.New("quicraft/seal: shamir storage backend must not be nil")

	// ErrShamirSplitFailed is returned when splitting the root key into shares fails.
	ErrShamirSplitFailed = errors.New("quicraft/seal: failed to split root key into shares")

	// ErrShamirCombineFailed is returned when reconstructing the root key from shares fails.
	ErrShamirCombineFailed = errors.New("quicraft/seal: failed to combine shares")

	// ErrShamirSerializationFailed is returned when (de)serializing a share fails.
	ErrShamirSerializationFailed = errors.New("quicraft/seal: shamir share (de)serialization failed")

	// ErrShamirStorageFailed is returned when a share storage operation fails.
	ErrShamirStorageFailed = errors.New("quicraft/seal: shamir storage operation failed")

	// ErrShamirShareNotFound is returned when a requested share is absent.
	ErrShamirShareNotFound = errors.New("quicraft/seal: shamir share not found")

	// ErrShamirNoSharesFound is returned when no shares are present in storage.
	ErrShamirNoSharesFound = errors.New("quicraft/seal: no shamir shares found")

	// ErrShamirVerificationFailed is returned when persisted shares fail consistency checks.
	ErrShamirVerificationFailed = errors.New("quicraft/seal: shamir share verification failed")

	// ErrShamirQuorumIncomplete is returned when fewer than threshold shares are available.
	ErrShamirQuorumIncomplete = errors.New("quicraft/seal: quorum not yet complete, need more shares")
)

// TrackerError is returned when a tracker operation (reset, clear, close)
// fails. This allows persistent or hardware-backed tracker implementations
// to propagate failures through the barrier.
type TrackerError struct {
	// Tracker identifies the tracker type: "invocation" or "nonce".
	Tracker string
	// Op is the operation that failed (e.g., "reset", "clear", "close", "seed").
	Op string
	// Err is the underlying error.
	Err error
}

// Error returns a human-readable description of the tracker failure.
func (e *TrackerError) Error() string {
	return fmt.Sprintf("quicraft/seal: tracker %s %s failed: %v", e.Tracker, e.Op, e.Err)
}

// Unwrap returns the underlying error.
func (e *TrackerError) Unwrap() error {
	return e.Err
}

// StatePersistError is returned when BarrierConfig.StatePersister fails to
// durably write the sealed root-key state. The operation that triggered the
// write (rotation, purge, the load-generation claim of Unseal or of a live
// SetSealedRootKey) is aborted with the previous epoch fully intact.
type StatePersistError struct {
	// Op is the aborted operation: "rotate", "purge", or "claim" (the
	// load-generation claim that Unseal, or SetSealedRootKey on an unsealed
	// barrier, persists).
	Op string
	// Epoch is the epoch the aborted operation tried to persist.
	Epoch uint64
	// Err is the underlying persistence error.
	Err error

	// text is the finished text of an error a Barrier method returned. It is
	// empty in a value built elsewhere.
	text string
	// unfinished marks a value whose text the running Barrier method still has to
	// build (Barrier.finishPersistError). It is false in every returned value.
	unfinished bool
}

// Error returns a human-readable description of the persistence failure. In an
// error returned by a Barrier method the text is fixed, so any number of
// goroutines may read it at once, whatever the text method of Err does. In a
// value built elsewhere each call formats Err.
func (e *StatePersistError) Error() string {
	if e.text != "" {
		return e.text
	}
	return statePersistText(e.Op, e.Epoch, e.Err)
}

// statePersistText is the text of a StatePersistError; cause is its Err, or the
// text of it.
func statePersistText(op string, epoch uint64, cause any) string {
	return fmt.Sprintf("quicraft/seal: %s aborted, sealed state for epoch %d not persisted: %v", op, epoch, cause)
}

// Unwrap returns the underlying error.
func (e *StatePersistError) Unwrap() error {
	return e.Err
}

// SupersededError reports that a sealed blob was claimed by another loader,
// naming both generations so an embedder can tell "another process took this
// data directory" apart from an I/O failure, a rollback, or a corrupt blob —
// and can log which claim it lost to.
//
// It unwraps to ErrBarrierSuperseded, so errors.Is(err, ErrBarrierSuperseded)
// matches both this and the bare sentinel the hot paths return.
type SupersededError struct {
	// Observed is the LoadGeneration this barrier lost its claim to. It is the
	// one the blob just presented carries when that blob supersedes the
	// barrier. When the barrier was superseded before this call and the blob is
	// below its claim, it is the highest one an earlier call presented, not
	// this blob's.
	Observed uint64
	// Claimed is the generation this barrier claimed when it last loaded or
	// initialized the blob.
	Claimed uint64
}

// Error returns a human-readable description of the lost claim.
func (e *SupersededError) Error() string {
	return fmt.Sprintf(
		"quicraft/seal: sealed root key load generation %d supersedes this barrier's claim of %d; "+
			"another loader holds this sealed state and this barrier may no longer encrypt",
		e.Observed, e.Claimed)
}

// Unwrap returns ErrBarrierSuperseded so errors.Is matches the sentinel.
func (e *SupersededError) Unwrap() error { return ErrBarrierSuperseded }

// AlgorithmMismatchError is returned by SetSealedRootKey when the sealed blob
// records a data-path algorithm different from the one this barrier is
// configured with.
//
// It exists because the algorithm is not a preference but part of the key
// derivation: it is an HKDFV2 domain separator and the cipher Decrypt selects
// by epoch (never from the ciphertext header's algID). Loading a blob under the
// wrong algorithm therefore produces a different DEK, or the same DEK used as a
// key for a different primitive, and every read fails with the deliberately
// generic ErrDecryptionFailed — indistinguishable from tampering.
//
// The message names both algorithms so the operator can set
// BarrierConfig.Algorithm to the right one rather than guess. A barrier with no
// configured algorithm follows the sealed root key and never returns it.
type AlgorithmMismatchError struct {
	// Sealed is the algorithm recorded in the persisted sealed root key.
	Sealed SymmetricAlgorithm
	// Configured is the algorithm this barrier was constructed with.
	Configured SymmetricAlgorithm
}

// Error returns a human-readable description of the algorithm mismatch.
func (e *AlgorithmMismatchError) Error() string {
	return fmt.Sprintf(
		"quicraft/seal: sealed root key was written with %s but this barrier is configured for %s; "+
			"set BarrierConfig.Algorithm to %s to read this data",
		e.Sealed.String(), e.Configured.String(), e.Sealed.String())
}

// UnsupportedParameterError is returned when a sealed root key names an algorithm
// this build does not have. It matches ErrUnsupportedAlgorithm.
type UnsupportedParameterError struct {
	// Kind is what the name stands for: "aead", "kdf", "mac" or "hash".
	Kind string
	// Name is the name as it was recorded.
	Name string
}

// Error returns a description that names the unknown algorithm.
func (e *UnsupportedParameterError) Error() string {
	return fmt.Sprintf("quicraft/seal: sealed root key names the %s %q, which this build does not have", e.Kind, e.Name)
}

// Unwrap returns ErrUnsupportedAlgorithm.
func (e *UnsupportedParameterError) Unwrap() error { return ErrUnsupportedAlgorithm }

// AADBindingProbeError reports why the one-shot behavioural probe of a
// delegated encryptor's AAD binding did not hold. The barrier classifies such
// an encryptor as ContextBindingUnsupported rather than trusting its declared
// AADSymmetricEncrypter method set; see verifyAADBinding.
type AADBindingProbeError struct {
	// Stage is the step that failed: "probe-entropy", "encrypt",
	// "decrypt-matching-aad", or "decrypt-wrong-aad".
	Stage string
	// Err is the underlying cause.
	Err error
}

// Error returns a human-readable description of the probe failure.
func (e *AADBindingProbeError) Error() string {
	return fmt.Sprintf("quicraft/seal: delegated AAD binding probe failed at %s: %v", e.Stage, e.Err)
}

// Unwrap returns the underlying error.
func (e *AADBindingProbeError) Unwrap() error {
	return e.Err
}

// KeyDerivationError is returned when HKDF key derivation fails.
type KeyDerivationError struct {
	Epoch uint64
	Err   error
}

// Error returns a human-readable description of the key derivation failure.
func (e *KeyDerivationError) Error() string {
	return fmt.Sprintf("quicraft/seal: key derivation failed for epoch %d: %v", e.Epoch, e.Err)
}

// Unwrap returns the underlying error.
func (e *KeyDerivationError) Unwrap() error {
	return e.Err
}

// Error is returned when the sealing strategy fails to seal a root key.
type Error struct {
	Strategy string
	Err      error
}

// Error returns a human-readable description of the seal failure.
func (e *Error) Error() string {
	return fmt.Sprintf("quicraft/seal: seal failed (strategy=%s): %v", e.Strategy, e.Err)
}

// Unwrap returns the underlying error.
func (e *Error) Unwrap() error {
	return e.Err
}

// UnsealError is returned when the sealing strategy fails to unseal a root key.
type UnsealError struct {
	Strategy string
	Err      error
}

// Error returns a human-readable description of the unseal failure.
func (e *UnsealError) Error() string {
	return fmt.Sprintf("quicraft/seal: unseal failed (strategy=%s): %v", e.Strategy, e.Err)
}

// Unwrap returns the underlying error.
func (e *UnsealError) Unwrap() error {
	return e.Err
}

// CipherError is returned when AES-GCM cipher creation fails.
type CipherError struct {
	Err error
}

// Error returns a human-readable description of the cipher creation failure.
func (e *CipherError) Error() string {
	return fmt.Sprintf("quicraft/seal: cipher creation failed: %v", e.Err)
}

// Unwrap returns the underlying error.
func (e *CipherError) Unwrap() error {
	return e.Err
}
