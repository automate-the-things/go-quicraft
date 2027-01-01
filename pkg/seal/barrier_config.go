// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package seal

import "crypto/fips140"

// StatePersister durably writes the barrier's sealed root-key state to the
// embedder's storage. The barrier owns no storage of its own: go-qrdb (or
// whichever embedder loads the blob at boot via SetSealedRootKey) owns the
// file/KV record and its fsync.
//
// Contract:
//
//   - The Epoch it is handed is not always one a root key has verified: a
//     failed Unseal writes its backoff counters through this persister with
//     the epoch of the stored blob unchanged. Raise a MinEpoch floor record
//     only from BarrierConfig.VerifiedEpochHook, never from a blob seen here.
//
//   - Returning nil MUST mean the blob is durable — it will be read back
//     verbatim after a crash. The barrier activates the new epoch only after
//     a nil return, so a premature nil re-introduces the data-loss window this
//     hook exists to close.
//
//   - The argument is a private copy; the persister may retain or mutate it.
//
//   - The persister is invoked with the barrier's write lock HELD. It MUST NOT
//     call back into the same Barrier (Encrypt, Rotate, SealedRootKeyData, …)
//     or it will deadlock.
//
//   - Returning an error aborts the operation with the previous epoch intact.
//
//   - EXCLUSIVITY: only ONE live barrier may write a given sealed blob. This is
//     a cryptographic requirement, not an operational preference. Every DEK
//     input (root key, salt, deployment ID, epoch) is a function of the blob,
//     and Unseal's forced rotation moves to epoch+1, so two barriers loaded from
//     the same blob derive the SAME DEK, each with a zeroed invocation counter
//     and an empty nonce tracker. Both then believe they own the full NIST
//     SP 800-38D budget for that key and neither can see the other's nonces —
//     the exact duplicate-key condition the invocation cap exists to bound.
//
//     WHAT THE BARRIER NOW ENFORCES — the load-generation fence. This persister
//     is the mechanism: every Unseal writes back a SealedRootKey.LoadGeneration
//     one above both the blob's and the highest this barrier has held, through
//     it BEFORE the barrier will encrypt, so each load leaves a claim in the
//     blob. SetSealedRootKey on an unsealed barrier writes a verified blob below
//     the barrier's claim back with the claimed generation before it adopts it.
//     A barrier later handed a blob whose generation is above its own
//     claim knows another loader has taken the state and fails closed,
//     permanently, with ErrBarrierSuperseded — Encrypt, Rotate and
//     PurgeEpochsBefore all refuse, while Decrypt keeps working. The persister
//     is therefore called at least once per Unseal even when nothing else
//     changed.
//
//     WHAT IT DOES NOT DETECT. The fence is checked when state is LOADED
//     (SetSealedRootKey) and enforced when state is WRITTEN or USED; the barrier
//     never re-reads the blob on its own, because that would put a disk read on
//     the encrypt hot path. So a barrier superseded while running keeps
//     encrypting until the embedder hands it the newer state, and two loaders
//     that both read the same generation before either writes both claim the
//     same number and neither can tell. The fence converts the common case — a
//     second process starting on a data directory that is already in use — from
//     silent DEK sharing into a loud, attributable failure; it is not a lock.
//
//     For a hard guarantee, keep enforcing exclusivity outside: an exclusive
//     data-directory lock, or a persister backed by a compare-and-swap that
//     rejects a write whose expected prior generation no longer matches.
type StatePersister func(*SealedRootKey) error

// BarrierConfig configures the algorithm-agile epoch barrier.
type BarrierConfig struct {
	// Algorithm selects the symmetric encryption algorithm used for barrier
	// data encryption. Unset (the zero value) follows the sealed root key: a new
	// barrier uses AES-256-GCM, and a barrier that loads a sealed root key uses
	// the algorithm of its current epoch, so data moved to another host or
	// restarted with default settings stays readable.
	//
	// When it is set, SetSealedRootKey refuses a sealed root key that records
	// another algorithm with *AlgorithmMismatchError. Set it to load a sealed
	// root key that records none: with none configured either, that one is
	// refused with ErrUnsupportedAlgorithm, except the marker of StrategyNone,
	// which encrypts nothing.
	//
	// Barrier.Config leaves an unset value unset; Barrier.Algorithm returns the
	// algorithm in force.
	Algorithm SymmetricAlgorithm

	// KDF names the derivation of an epoch's key from the root key:
	// "HKDF-SHA-256", "HKDF-SHA-384" or "HKDF-SHA-512". Unset follows the sealed
	// root key, and is "HKDF-SHA-256" for a new barrier.
	//
	// A set name is used from the next epoch on: by Initialize, and otherwise by
	// the next rotation, the one Unseal makes after a restart included. The same
	// write derives the key of the state MAC with it. An epoch that exists keeps
	// the derivation SealedRootKey.Parameters names for it, so a sealed root key
	// that records another name loads and its data stays readable.
	//
	// It has no effect while the sealed root key keeps the HKDFV2 form, which has
	// no place for the name: without a StatePersister, without a recorded
	// Algorithm, with a strategy that encrypts for the barrier, and in the marker
	// of StrategyNone. Once the form is HKDFV3 it is used from the next epoch on.
	KDF string

	// MAC names the MAC of SealedRootKey.StateMAC: "HMAC-SHA-256",
	// "HMAC-SHA-384" or "HMAC-SHA-512". Unset follows the sealed root key, and is
	// "HMAC-SHA-256" for a new barrier.
	//
	// A set name is used from the next time the barrier writes the sealed root
	// key. With a StatePersister that is the next Unseal. A sealed root key that
	// records another name loads and is verified with that one.
	//
	// It has no effect while the sealed root key keeps the HKDFV2 form, as KDF
	// has none. The write that gives it the HKDFV3 form uses it.
	MAC string

	// DeploymentID is bound into the HKDF info parameter to ensure that two
	// clusters sharing the same root key produce independent DEKs.
	DeploymentID uint64

	// NonceTracking enables per-nonce reuse detection. It is a *bool so that
	// the ZERO VALUE means "unset, use the default" rather than "off": a plain
	// bool made every hand-built BarrierConfig — the normal case for an
	// embedder that pins Algorithm and DeploymentID explicitly — silently
	// construct a barrier with NO nonce tracker at all. Nil defaults to TRUE;
	// use GetNonceTracking to read the effective value and BoolPtr(false) to
	// disable deliberately.
	//
	// MEMORY: the in-memory tracker retains EVERY unique nonce for the life of
	// the epoch, so its memory grows LINEARLY with the number of encrypt
	// operations. It is therefore inconsistent with riding the default
	// InvocationLimit of 2^32 to its end (that would retain ~4x10^9 nonces, well
	// over 100 GB). When tracking is on, you MUST rotate the epoch far earlier
	// than the invocation limit (the random 96-bit nonce + invocation cap alone
	// already bound reuse probability per NIST SP 800-38D); the tracker is
	// belt-and-suspenders detection for that pre-rotation window, NOT a license
	// to approach the invocation limit. Disable it (and rely on the
	// random-nonce + invocation-cap argument) for extreme-throughput, long-epoch
	// deployments where per-epoch memory must stay flat.
	//
	// CEILING — tracking covers a PREFIX of the epoch, never the whole of it.
	// The default tracker enforces the memory bound above rather than only
	// documenting it: past DefaultMaxTrackedNonces (4Mi nonces, ~160 MB) it logs
	// at error level and SATURATES — it admits no further nonces, so memory
	// stays flat, and keeps rejecting repeats of the ones it already holds,
	// which costs nothing. Exact detection therefore covers the first
	// DefaultMaxTrackedNonces encryptions of each epoch and no more: with the
	// default 2^32 invocation limit that is 0.0977% of the epoch's permitted
	// invocations, and the remaining 99.9% rests on the random-96-bit-nonce plus
	// invocation-cap argument alone. Read the coverage state from
	// InMemoryNonceTracker.Saturated and Count, not from IsEnabled, which
	// reports only the operator's switch. Raise or remove the ceiling with
	// InMemoryNonceTracker.SetMaxTrackedNonces (via NonceTrackerProvider) when
	// the epoch is guaranteed to rotate well before memory becomes a concern.
	// NewBarrier additionally warns when tracking is on with neither a
	// StatePersister nor an InvocationCounter — the combination that provably
	// cannot rotate, and therefore can never release the tracked set, so the
	// ceiling is reached and detection stops for good.
	NonceTracking *bool

	// InvocationLimit is the max encrypt operations per key epoch.
	// Default: 2^32 (NIST SP 800-38D for random 96-bit nonces).
	// Set to 0 for default; -1 to disable. See NonceTracking: with tracking on,
	// the epoch must rotate well before this limit, or the default nonce
	// tracker reaches its limit of entries and saturates: it then records no
	// new nonce, so only a repeat of one it already holds is detected for the
	// rest of the epoch.
	InvocationLimit int64

	// RotationThreshold is the percentage of InvocationLimit at which
	// ShouldRotate() returns true. Default: 95.0.
	RotationThreshold float64

	// StatePersister durably persists the sealed root-key state. It is
	// REQUIRED for Rotate, for UNSEAL AFTER A RESTART (which rotates, because
	// the loaded epoch's spent NIST SP 800-38D invocation budget is unknowable
	// — see Barrier.resolveInvocationBudget; without a persister the barrier
	// unseals read-only and every Encrypt fails closed), and for any
	// PurgeEpochsBefore that actually purges. All three change state that must
	// survive a restart (the active epoch, the KnownEpochs set), and data
	// written under an epoch the persisted blob does not name is undecryptable
	// after that restart. When nil, they fail closed with ErrNoStatePersister
	// and the current epoch stays active for READS; writes under it are refused
	// from the first post-restart unseal onward, because a budget nobody can
	// prove is not a budget.
	//
	// Initialize does NOT call the persister: the embedder persists
	// SealedRootKeyData() directly at bootstrap. Unseal DOES, when it rotates.
	// The persister is invoked with the barrier's write lock held on every one
	// of these paths and must not re-enter the barrier.
	StatePersister StatePersister

	// InvocationCounter allows injection of a custom counter.
	// Nil = default InMemoryInvocationCounter.
	//
	// Contract: an injected counter OWNS the persistence of per-epoch
	// invocation counts across process restarts (Seed it from durable
	// state before Unseal). When nil, the barrier cannot know how many
	// AEAD invocations the current epoch has already performed after a
	// restart, so Unseal moves to a FRESH epoch whose count is provably zero
	// (and refuses to encrypt under the loaded one if it cannot) to keep the
	// NIST SP 800-38D 2^32 budget sound across process lifetimes. See
	// Barrier.resolveInvocationBudget.
	//
	// CONSEQUENCE — a deployment that leaves this nil MUST configure
	// StatePersister, because every restart costs it an epoch: the barrier
	// rotates during Unseal rather than keep writing against an unprovable
	// budget. Inject a counter that persists its own count to avoid the forced
	// rotation; it then owns the correctness of that count, and seeding it too
	// low is exactly as unsound as not counting at all.
	InvocationCounter InvocationCounter

	// NonceTrackerProvider allows injection of a custom nonce tracker.
	// Nil = default InMemoryNonceTracker.
	NonceTrackerProvider NonceTrackerProvider

	// AEADProvider allows injection of a custom cipher.AEAD factory.
	// Nil = default SoftwareAEADProvider.
	AEADProvider AEADProvider

	// RequireContextAAD declares that this deployment REQUIRES positional
	// binding of at-rest ciphertext: every frame the embedder seals with a
	// caller context (a snapshot frame's shard/replica/index/ordinal, a WAL
	// record's shard/segment/ordinal) must have that context authenticated, so
	// a same-epoch frame cannot be moved, spliced, or truncated undetected.
	//
	// When true, Initialize and Unseal FAIL CLOSED with ErrContextAADUnsupported
	// if the constructed barrier cannot provide the binding. The check runs at
	// barrier setup — not at the first encrypt — so a misconfigured deployment
	// is refused before it writes a single unbound byte. Per mode:
	//
	//   - Software (the strategy supplies no BarrierEncryptor): satisfied. The
	//     barrier folds the context into its own AEAD AAD.
	//   - Delegated/hardware whose encryptor implements AADSymmetricEncrypter:
	//     satisfied. The context is authenticated by the encryptor.
	//   - Delegated/hardware whose encryptor implements only SymmetricEncrypter:
	//     REFUSED. There is no way to carry the context, and a non-empty context
	//     would fail with ErrHardwareMode on every write.
	//   - StrategyNone (no encryption at all): REFUSED. None mode stores
	//     plaintext, so there is no AEAD, no tag, and nothing that could
	//     authenticate a position. Requiring authenticated positional binding
	//     while selecting no encryption is a misconfiguration, not a
	//     satisfiable request, and it is rejected rather than silently treated
	//     as "nothing to bind".
	//
	// Default false preserves the historical behavior: a barrier that cannot
	// bind context is constructed normally and callers suppress their context
	// (see Barrier.SupportsContextAAD and Barrier.ContextBinding).
	RequireContextAAD bool

	// RequireFIPS declares that this deployment REQUIRES the FIPS 140-3 module.
	// When true, Validate (and therefore NewBarrier) fails closed with
	// ErrFIPSUnavailable unless crypto/fips140.Enabled() reports the module
	// active. A GOFIPS140 value in the run-time environment does not count:
	// it is a build-time toolchain setting and does not put the module into
	// approved mode.
	//
	// It exists because FIPS enforcement is otherwise entirely ENVIRONMENT
	// derived: without this flag "FIPS was not requested" and "FIPS was
	// requested but this binary was not built with the module" are
	// indistinguishable, and the second fails OPEN — the barrier quietly wraps
	// its root key with Argon2id and accepts ChaCha20-Poly1305. Setting this
	// turns that silent downgrade into a refusal at construction.
	RequireFIPS bool

	// MinEpoch is a floor on the epoch a persisted SealedRootKey may name.
	// SetSealedRootKey rejects a blob whose Epoch is below it with
	// ErrSealedEpochRollback. Within one process it also rejects an Epoch below the highest epoch a root key has
	// verified (Initialize, an Unseal whose root key authenticated the blob's
	// StateMAC — even one that then fails, say on its load-generation claim —
	// a durable Rotate, or a reload the unsealed barrier's root key checked);
	// an epoch adopted unchecked, by a reload into a sealed barrier, an Unseal
	// that fails before the StateMAC check, or a no-encryption Unseal, does not
	// raise that bound.
	//
	// The sealed blob's metadata is authenticated (SealedRootKey.StateMAC) but
	// authentication cannot detect REPLAY: an attacker with write access to the
	// persisted state can restore an OLDER, genuinely-MACed copy of the same
	// blob. Loading it grants no write budget for the epoch it names. With the
	// default counter, Unseal rotates from that epoch to its successor (or, with
	// no StatePersister, refuses encryption), and the successor's DEK is a pure
	// function of the restored blob: the very key this barrier already used
	// before the rollback, now counted again from zero with an empty nonce
	// tracker — two independent random-nonce sequences under one key, exactly
	// what the invocation cap exists to prevent. With an injected
	// InvocationCounter the barrier instead trusts the counter's restored count,
	// so replay is bounded only if that counter cannot be rolled back with the
	// blob; with counting disabled there is no bound at all. Only state the
	// attacker cannot roll back in the same step can detect a replay, and the
	// barrier holds none: the embedder does.
	//
	// Set it to the barrier's current epoch, read from a record the attacker
	// cannot roll back in the same step (kept apart from the persisted state),
	// and raise that record durably and only ever upward; never lower it.
	// CurrentEpoch after Initialize of a fresh barrier is its first value, and
	// VerifiedEpochHook hands over every later one: the new epoch after each
	// finished rotation, the host's scheduled and threshold rotations included.
	// Raise the record from nothing else. An unsealed barrier refuses a blob its
	// root key does not verify (ErrLiveReloadKeyChange), so a rotation never
	// starts from an epoch nobody checked. To change the loaded state, quiesce
	// the shards the barrier serves, Seal it, then SetSealedRootKey and Unseal,
	// and resume them only once that Unseal succeeds; one that fails leaves the
	// barrier sealed.
	// Even so, that value is not a trusted floor: Rotate names the epoch after the
	// one this barrier loaded and derives its key from the loaded blob's root
	// key and salt, so after a replayed blob unseals, Rotate can name an epoch
	// whose key this node already used. Raising the record does not detect or
	// undo a replay at or above the floor. CurrentEpoch
	// after Unseal must not raise the record beyond what it already holds: a
	// replayed blob at or above MinEpoch authenticates and unseals, and the
	// epoch Unseal then reports, including the successor its restart rotation
	// installs, derives from that blob. Until the record is raised, the
	// previous sealed state still passes the floor. Known limit: the barrier
	// cannot tell an honest restart from a replay at or above the floor, so
	// after a restart the floor stays where the record holds it until the next
	// Rotate; and the StatePersister can be handed an epoch that Unseal has not
	// verified, so it must not raise the record from what it receives.
	// It is NOT the engine's global safe-purge floor / minimum live
	// epoch: that is the OLDEST epoch retained data still needs, the value for
	// PurgeEpochsBefore, and a floor that lags the current epoch accepts every
	// retired sealed state at or above it while older WAL segments stay live.
	// Zero disables the check, which is the historical behavior.
	//
	// SCOPE — this is a floor against REPLAY, and replay only. The other route
	// to a duplicated DEK — two live barriers loading the SAME current blob —
	// needs no rollback and therefore clears any floor this field can express;
	// that one is the load-generation fence's job (see the StatePersister
	// contract and SealedRootKey.LoadGeneration). The two are complementary and
	// neither substitutes for the other: the fence detects a competing claim,
	// this floor refuses an older state.
	MinEpoch uint64

	// VerifiedEpochHook, when set, is called once after every finished rotation
	// with the new epoch: the StatePersister has reported the new sealed state
	// durable and the new epoch is active. That covers every Rotate, also one
	// the host starts. It is the one source an embedder may raise its MinEpoch
	// record from.
	//
	// Initialize, Unseal, SetSealedRootKey and PurgeEpochsBefore never call it,
	// and neither does the rotation Unseal makes by itself after a restart: that
	// one starts from the epoch in the stored blob, and authentication does not
	// show that the blob is the newest one. A rotation that fails calls nothing.
	//
	// Every epoch it receives follows an epoch that Initialize set or whose
	// StateMAC the loaded root key checked.
	//
	// Returning nil MUST mean that the embedder's record of the epoch is
	// durable. An error does not undo the rotation, which stands: Rotate returns
	// the new epoch together with an error that wraps this one. Do not call
	// Rotate again for it; write the record for the returned epoch.
	//
	// The hook runs with the barrier's write lock HELD, so the epochs arrive in
	// order. It MUST NOT call any method of the same Barrier or it will
	// deadlock, and every read and write waits while it runs.
	VerifiedEpochHook func(epoch uint64) error
}

// BoolPtr returns a pointer to the given bool value, for setting *bool config
// fields where nil means "use the default". It mirrors config.BoolPtr and is
// duplicated here so that pkg/seal — the foundational encryptor, which imports
// nothing from the rest of the engine — stays dependency-free.
func BoolPtr(v bool) *bool { return &v }

// GetNonceTracking returns the effective NonceTracking value. A nil pointer
// means the field was never set and yields the safe default, TRUE.
func (c *BarrierConfig) GetNonceTracking() bool {
	if c.NonceTracking == nil {
		return true
	}
	return *c.NonceTracking
}

// DefaultBarrierConfig returns a BarrierConfig with sensible defaults:
// nonce tracking enabled, invocation limit at 2^32. Algorithm, KDF and MAC stay
// unset, so a new barrier uses AES-256-GCM, HKDF-SHA-256 and HMAC-SHA-256 and a
// loaded one the algorithms of its sealed root key.
func DefaultBarrierConfig(deploymentID uint64) BarrierConfig {
	return BarrierConfig{
		DeploymentID:  deploymentID,
		NonceTracking: BoolPtr(true),
	}
}

// Validate reports whether the configuration can be used to construct a
// Barrier; an unset algorithm is valid. It returns ErrUnsupportedAlgorithm for
// an unknown algorithm, an *UnsupportedParameterError, which matches it, for an
// unknown KDF or MAC, ErrAlgorithmNotFIPSApproved when FIPS mode is active and
// the configured cipher is not FIPS-approved, and ErrFIPSUnavailable when
// RequireFIPS is set but the FIPS 140-3 module is not active
// (crypto/fips140.Enabled() is false; GOFIPS140 in the environment does not
// satisfy RequireFIPS).
//
// NewBarrier applies exactly these rules and returns this error, so calling
// Validate first is an optimization, not a safety requirement. It is useful
// when a config is validated at admission time — an operator's bad algorithm
// can be rejected where it was entered, before anything tries to build a
// barrier from it. MustNewBarrier turns the same error into a panic and is
// only for compile-time-constant configs.
func (c *BarrierConfig) Validate() error {
	if c.Algorithm != 0 && !c.Algorithm.Valid() {
		return ErrUnsupportedAlgorithm
	}
	if err := checkParameterNames(c.KDF, c.MAC); err != nil {
		return err
	}
	// A deployment that DEMANDS FIPS must not start on a binary that cannot
	// provide it. Checked before the cipher rule below so the operator is told
	// the module is missing rather than that some algorithm is unapproved.
	// Gated on the module itself, not FIPSEnabled: GOFIPS140 in the run-time
	// environment does not put the module into approved mode.
	if c.RequireFIPS && !fips140.Enabled() {
		return ErrFIPSUnavailable
	}
	// FIPS 140 mode constrains the data-path cipher: the ChaCha20 family
	// is not FIPS-approved and must be rejected at configuration time
	// rather than silently encrypting a "FIPS" deployment's data with a
	// non-approved cipher.
	return checkFIPSApproved(c.Algorithm)
}

// checkFIPSApproved refuses an algorithm that is not FIPS-approved with
// ErrAlgorithmNotFIPSApproved while FIPS mode is active.
func checkFIPSApproved(alg SymmetricAlgorithm) error {
	if FIPSEnabled() && (alg == AlgChaCha20Poly1305 || alg == AlgXChaCha20Poly1305) {
		return ErrAlgorithmNotFIPSApproved
	}
	return nil
}
