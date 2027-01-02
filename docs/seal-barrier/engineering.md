# Seal and barrier: engineering contract

> **Status: NORMATIVE** · Scope: go-quicraft `pkg/seal` ·
> Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

Import path: `github.com/jeremyhahn/go-quicraft/pkg/seal`

## 1. Exported surface

### Construction and lifecycle

```go
func NewBarrier(config BarrierConfig) (*Barrier, error)
func MustNewBarrier(config BarrierConfig) *Barrier   // panics; constant configs only

// Aliases for readability at call sites: the same type, and FUNCTIONS that
// call the originals. Not `var NewEpochBarrier = NewBarrier`: an exported
// function variable in a crypto package is writable by every importer, so an
// init() in a transitive dependency could substitute the constructor for the
// barrier that holds the root key.
type EpochBarrier = Barrier
func NewEpochBarrier(config BarrierConfig) (*Barrier, error)
func MustNewEpochBarrier(config BarrierConfig) *Barrier

func (b *Barrier) Initialize(ctx context.Context, strategy SealingStrategy, creds Credentials) error
func (b *Barrier) SetSealedRootKey(sealed *SealedRootKey) error
func (b *Barrier) Unseal(ctx context.Context, strategy SealingStrategy, creds Credentials) error
func (b *Barrier) Seal() error
func (b *Barrier) Reset() error   // first-boot rollback only; see §2
```

### Data path

```go
func (b *Barrier) Encrypt(dst, plaintext []byte) ([]byte, error)
func (b *Barrier) EncryptWithContext(dst, plaintext, contextAAD []byte) ([]byte, error)
func (b *Barrier) EncryptWithEpoch(dst, plaintext []byte) ([]byte, uint64, error)
func (b *Barrier) EncryptWithEpochContext(dst, plaintext, contextAAD []byte) ([]byte, uint64, error)
func (b *Barrier) EncryptWithEpochPinned(dst, plaintext []byte) ([]byte, uint64, error)
func (b *Barrier) EncryptWithEpochPinnedContext(dst, plaintext, contextAAD []byte) ([]byte, uint64, error)

func (b *Barrier) Decrypt(dst, ciphertext []byte) ([]byte, error)
func (b *Barrier) DecryptWithContext(dst, ciphertext, contextAAD []byte) ([]byte, error)
func (b *Barrier) DecryptForEpoch(dst, ciphertext []byte, epoch uint64) ([]byte, error)
func (b *Barrier) DecryptForEpochContext(dst, ciphertext []byte, epoch uint64, contextAAD []byte) ([]byte, error)
```

### Epoch management

```go
func (b *Barrier) Rotate(ctx context.Context) (uint64, error)
func (b *Barrier) PurgeEpochsBefore(ctx context.Context, minEpoch uint64) (int, error)
func (b *Barrier) RegisterInFlightEpoch(epoch uint64)
func (b *Barrier) DeregisterInFlightEpoch(epoch uint64)
func (b *Barrier) CurrentEpoch() uint64
func (b *Barrier) ShouldRotateKey() bool
```

### Introspection

```go
func (b *Barrier) Config() BarrierConfig
func (b *Barrier) Algorithm() SymmetricAlgorithm
func (b *Barrier) IsInitialized() bool
func (b *Barrier) IsSealed() bool
func (b *Barrier) UnsealedC() <-chan struct{}
func (b *Barrier) IsSuperseded() bool
func (b *Barrier) IsHardwareMode() bool
func (b *Barrier) IsPlaintextMode() bool
func (b *Barrier) SupportsContextAAD() bool
func (b *Barrier) ContextBinding() ContextBinding
func (b *Barrier) ContextBindingResolved() bool
func (b *Barrier) LoadGeneration() uint64
func (b *Barrier) InvocationCounter() InvocationCounter
func (b *Barrier) NonceTracker() NonceTrackerProvider
func (b *Barrier) SealedRootKeyData() *SealedRootKey
func (b *Barrier) StampSealedStateMAC(ctx context.Context, sealed *SealedRootKey) error
func (b *Barrier) RootKey(ctx context.Context) ([]byte, error)
func (b *Barrier) RootKeyProtected(ctx context.Context) (enclave.ByteAccess, error)
```

`UnsealedC` returns a channel that is already closed when the barrier is
unsealed, and is otherwise closed by the next unseal. A waiter that wakes and
finds the barrier sealed again must call `UnsealedC` again.

The three methods that open the sealed root key take the caller's context and
pass it to go-enclave's `Sealed.Open`, which may reach a blocking
provider. `Rotate` and `PurgeEpochsBefore` take one too, as do the `Host`-facing
and snapshot-pool interfaces below; their background callers pass a context
cancelled when the host's key-rotation loop or the snapshot pool stops. The rotation
`Unseal` forces when an epoch's invocation budget cannot be recovered runs on
`context.WithoutCancel` of the unseal's context, because the barrier is already
unsealed when it starts and a rotation cut short would only leave encryption
refused.

### Interfaces this repository declares

```go
type SealingStrategy interface {
    ID() StrategyID
    Available() bool
    HardwareBacked() bool
    SealRootKey(ctx context.Context, rootKey []byte, creds Credentials) (*SealedRootKey, error)
    UnsealRootKey(ctx context.Context, sealed *SealedRootKey, creds Credentials) ([]byte, error)
    BarrierEncryptor(ctx context.Context, rootKey []byte) (SymmetricEncrypter, error)
    Close() error
}

type SymmetricEncrypter interface {
    Encrypt(plaintext []byte) ([]byte, error)
    Decrypt(ciphertext []byte) ([]byte, error)
}

type AADSymmetricEncrypter interface {          // OPTIONAL capability
    SymmetricEncrypter
    EncryptWithAAD(plaintext, aad []byte) ([]byte, error)
    DecryptWithAAD(ciphertext, aad []byte) ([]byte, error)
}

type AEADProvider interface {
    NewAEAD(alg SymmetricAlgorithm, key []byte) (cipher.AEAD, error)
}

type InvocationCounter interface{ /* SP 800-38D counting */ }
type NonceTrackerProvider interface{ /* nonce-reuse detection */ }

type StorageBackend interface {                 // shape only; the barrier never calls it
    Get(ctx context.Context, key string) ([]byte, error)
    Put(ctx context.Context, key string, data []byte) error
    Delete(ctx context.Context, key string) error
    List(ctx context.Context, prefix string) ([]string, error)
    Exists(ctx context.Context, key string) (bool, error)
    Scan(ctx context.Context, prefix string, fn func(key string, value []byte) error) error
    PutIfAbsent(ctx context.Context, key string, data []byte) (bool, error)
    CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error)
    Close() error
}

type StatePersister func(*SealedRootKey) error

type Credentials struct {
    Secret enclave.Sealed // nil means no credentials; the caller destroys it
}
// Wipes secret on every path past the empty check; empty is ErrInvalidPassphrase.
func NewCredentials(ctx context.Context, secret []byte) (Credentials, error)

type ProtectedSealingStrategy interface {      // OPTIONAL; both shipped strategies implement it
    SealingStrategy
    SealRootKeyProtected(ctx context.Context, rootKey enclave.ByteAccess, creds Credentials) (*SealedRootKey, error)
    UnsealRootKeyProtected(ctx context.Context, sealed *SealedRootKey, creds Credentials) (enclave.ByteAccess, error)
}

func NewInvocationCounter(enabled bool, limit int64, rotationThreshold float64) *InMemoryInvocationCounter
func NewNonceTracker(enabled bool) *InMemoryNonceTracker
func NewSoftwareAEADProvider() *SoftwareAEADProvider
```

The barrier itself calls only the `[]byte` pair, never the protected one.
`ProtectedShareSplitter`, `ProtectedShareAccumulator`, `ShamirConfig`,
`ShamirInitResult` and `QuorumProgress` are shapes for embedders; the barrier
never calls them.

### Strategies shipped here: exactly two

```go
type StrategyID string
const StrategyPassphrase StrategyID = "passphrase"
const StrategyNone       StrategyID = "none"

func NewNoneStrategy() *NoneStrategy

func NewSoftwareStrategy(ctx context.Context, passphrase []byte) (*SoftwareStrategy, error)
func NewSoftwareStrategyFIPS(ctx context.Context, passphrase []byte, iterations int) (*SoftwareStrategy, error)
func NewSoftwareStrategyWithParams(ctx context.Context, passphrase []byte, time, memory uint32, threads uint8) (*SoftwareStrategy, error)
func NewDeferredSoftwareStrategy() *SoftwareStrategy
func NewDeferredSoftwareStrategyWithParams(version KDFVersion, params KDFParams) (*SoftwareStrategy, error)
func NewDeferredSoftwareStrategyFromParameters(p PassphraseParameters) (*SoftwareStrategy, error)

func (s *SoftwareStrategy) KDFVersion() KDFVersion
func (s *SoftwareStrategy) KDFParams() KDFParams
func (s *SoftwareStrategy) DeferredPassphrase() bool

func (s *SealedRootKey) PassphraseParameters() (PassphraseParameters, error)
```

`PassphraseParameters` and `NewDeferredSoftwareStrategyFromParameters` exist as a
pair, so a consumer can keep the costs of a sealed root key across a passphrase
change rather than reset them. `KDFParams` and
`NewDeferredSoftwareStrategyWithParams` do the same from the strategy in hand,
which is the only source for a blob of the earlier form.

### Algorithms, KDF, FIPS

```go
type SymmetricAlgorithm byte
const AlgAES128GCM        SymmetricAlgorithm = 0x01
const AlgAES192GCM        SymmetricAlgorithm = 0x02
const AlgAES256GCM        SymmetricAlgorithm = 0x03
const AlgChaCha20Poly1305 SymmetricAlgorithm = 0x04
const AlgXChaCha20Poly1305 SymmetricAlgorithm = 0x05

func SelectOptimalAlgorithm(isHardwareBacked bool) SymmetricAlgorithm
func SymmetricAlgorithmByName(name string) (SymmetricAlgorithm, error)
func HasAESNI() bool
func FIPSEnabled() bool

type KDFVersion uint8
const KDFArgon2id      KDFVersion = 1
const KDFPbkdf2SHA256  KDFVersion = 2
func DefaultKDFVersion() KDFVersion
func DefaultKDFParams() KDFParams
func DefaultFIPSKDFParams() KDFParams
func DeriveKey(passphrase, salt []byte, version KDFVersion, params KDFParams) ([]byte, error)
func AllowWeakKDFParams() func()   // TEST HELPER; returns the restore func

type HKDFVersion uint8
const HKDFV2 HKDFVersion = 2   // no SealedRootKey.Parameters
const HKDFV3 HKDFVersion = 3   // with SealedRootKey.Parameters

type Parameters struct { Epochs []EpochParameters; StateMAC MACParameters }
type EpochParameters struct { From uint64; AEAD, KDF string }
type MACParameters struct { MAC, KDF string }

const DefaultInvocationLimit int64 = 1 << 32
const MaxKnownEpochs = 4096
func StampSealedStateMACWithRootKey(rootKey []byte, deploymentID uint64, sealed *SealedRootKey) error
func BoolPtr(v bool) *bool
```

### The `Host`-facing interface

`pkg.Barrier` in `pkg/host.go` is the narrower interface the `Host` accepts,
declared there to break an import cycle:

```go
type Barrier interface {
    IsSealed() bool
    Seal() error
    Encrypt(dst, plaintext []byte) ([]byte, error)
    Decrypt(dst, ciphertext []byte) ([]byte, error)
    DecryptWithContext(dst, ciphertext, contextAAD []byte) ([]byte, error)
    EncryptWithEpoch(dst, plaintext []byte) ([]byte, uint64, error)
    EncryptWithEpochContext(dst, plaintext, contextAAD []byte) ([]byte, uint64, error)
    DecryptForEpoch(dst, ciphertext []byte, epoch uint64) ([]byte, error)
    IsHardwareMode() bool
    SupportsContextAAD() bool
    Rotate(ctx context.Context) (uint64, error)
    PurgeEpochsBefore(ctx context.Context, minEpoch uint64) (int, error)
    RegisterInFlightEpoch(epoch uint64)
    DeregisterInFlightEpoch(epoch uint64)
    CurrentEpoch() uint64
    ShouldRotateKey() bool
    EncryptWithEpochPinnedContext(dst, plaintext, contextAAD []byte) ([]byte, uint64, error)
}
```

`EncryptWithEpochPinnedContext` is required. It seals a frame and registers its
epoch in-flight under one lock, and every at-rest snapshot frame is sealed
through it. A custom `Barrier` must implement it atomically: sealing and then
registering in two steps leaves a window in which `Rotate` plus
`PurgeEpochsBefore` can drop the DEK of a frame already sealed into the
artifact.

## 2. Invariants

### Lifecycle

```
Uninitialized ──Initialize()──▶ Unsealed ──Seal()──▶ Sealed
      ▲                             ▲                   │ │
      │                             └───── Unseal() ────┘ │
      └──────────────────── Reset() ──────────────────────┘
```

| Method | Precondition | Postcondition |
|---|---|---|
| `Initialize` | Uninitialized | root key + salt generated, epoch-1 DEK derived, `HKDFVersion`/`Algorithm`/`Parameters`/`LoadGeneration=1`/`StateMAC` stamped. **Does not call `StatePersister`.** A failed `Initialize` leaves the barrier uninitialized with no claimed load generation and no context binding, so it can be retried or a stored sealed key loaded. |
| `SetSealedRootKey` | any | blob validated and adopted; Sealed if it was Uninitialized |
| `Unseal` | Sealed | root key unwrapped, `StateMAC` verified **before deriving any DEK**, blob claimed (`LoadGeneration` one above both the blob's and the highest this barrier has held), DEKs re-derived for every known epoch, invocation budget re-established. With a `StatePersister`, a blob without `Parameters` is written with them in the same call as the claim. With a `StatePersister`, a generation that has no successor is refused (`ErrInvalidSealedKey`) and nothing is written |
| `Seal` | Unsealed | every key reference dropped; delegated encryptor cleared; `binding` reset to `ContextBindingUnresolved` |
| `Reset` | Sealed, not superseded, **an uncompleted first boot** (root key from this process's `Initialize`, no `SetSealedRootKey` since, epoch never advanced past 1), no epoch pinned in flight | Uninitialized: any remaining key enclave destroyed; in-memory sealed blob, salt, epoch, `KnownEpochs`, DEK/AEAD maps, load generation and backoff counters cleared; invocation counter reset and nonce tracker cleared. **Does not call `StatePersister`**; any persisted blob is the caller's to remove. `Initialize` may then run again and produces an unrelated root key and salt. |

**`Reset` is the rollback for a failed first boot.** An embedder whose
initialization cannot complete after `Initialize` returned (for example, a
Shamir share distribution that fails) seals and resets the same instance rather
than building a new one, because the WAL and host already hold it. Nothing encrypted
under the discarded key decrypts under the next one: epoch 1 is reused, but its
DEK derives from a different root key and salt, so the AEAD fails closed with
`ErrDecryptionFailed`.

**`Reset` refuses anything but a first boot** (`ErrResetNotFirstBoot`).
`SetSealedRootKey`'s in-process rollback floor is the highest epoch a root key
has verified in this process, and `Reset` discards it. On a barrier that had loaded a blob or reached epoch
N > 1, a `Reset` would let an older authentic blob load, and `Unseal`'s forced
rotation would re-derive an epoch whose DEK was already used, with the
invocation counter and nonce tracker freshly reset: nonce and DEK reuse. It also
refuses a superseded barrier (`ErrBarrierSuperseded`), so `Reset` plus
`Initialize` cannot shed supersession in-process.
A first boot never derived any epoch but 1, so the only blob naming its key
also names epoch 1, and the forced rotation on loading it derives epoch 2,
which never existed. The `firstBoot` field is set by `Initialize` and cleared
by `SetSealedRootKey`, by any committed rotation (`Rotate` or `Unseal`'s
forced one) and by `Reset` itself; an in-process `Seal`/`Unseal` cycle that
stays at epoch 1 keeps it.

**`Unseal` writes.** It persists the load-generation claim before the barrier
will encrypt, and it usually rotates. Neither happens in delegated or
no-encryption mode, which return earlier.

`Barrier.Seal()` is exported, but for a barrier wired into a host (host-wide or
per-shard) production code should go through `Host.Close()`, which drains the
pipeline before sealing so the engine does not take an `ErrBarrierSealed` storm.

### Persist-then-activate (`Rotate`)

Order is load-bearing:

1. Derive the new DEK and AEAD and seal the DEK. Nothing has changed on error.
2. Clone the sealed state, set `Epoch` and `KnownEpochs`, **re-stamp
   `StateMAC`** (both fields are covered; a blob MACed over the old values would
   correctly be rejected by the next `Unseal`), and persist.
3. Only on a nil return from the persister: commit in memory, infallibly, under
   the held write lock.
4. Reset the trackers, **last and fail-safe**.

A persister error aborts the rotation entirely: no DEK installed, no
`knownEpochs` mutation, no tracker reset, no change to `b.sealed`. The old epoch
stays fully active and `Rotate` returns `(0, *StatePersistError{Op: "rotate"})`.

**Why the trackers reset last.** They are shared in-place state with no rollback
API. Resetting before the commit could hand a still-active old key a freshly
zeroed invocation counter: a second 2^32 budget beyond its safety limit. After
the commit both failure modes are safe: a non-reset counter only makes the new
key rotate sooner, a non-cleared nonce set only yields conservative
false-positive rejections. A failure is logged at WARN and `Rotate` still
returns `(newEpoch, nil)`; returning an error alongside a committed epoch is
avoided so a caller cannot retry into a second rotation.

**Root-key borrows.** The root key is held between operations as a
`Sealed`. `Rotate` opens it once into a locked `ByteAccess`, whose
destruction is deferred, and reads that through go-enclave's scoped
`ByteAccess.WithBytes`. It borrows twice, each time for the one call that reads it: the epoch-cipher
derivation, then the `StateMAC` re-stamp. Neither borrow spans the sealing of
the new DEK, which may block on a provider, and no view of the key outlives its
borrow. Cleanup paths destroy a `Sealed` through one helper that logs a
failed `Destroy` at WARN rather than discarding it; go-enclave documents that
error as always nil today. The destruction is synchronous; the warning, like that
of a refused `ByteAccess` release, holds the error itself under `error`. In
`Initialize`, `Unseal`, `Seal`, `PurgeEpochsBefore` and `SetSealedRootKey` it is a
record of the call: it is written after the lock is released and keeps its place
among the other records. In `Rotate`, `Reset`, `RootKey` and the sealing
strategies it is logged on another goroutine, best effort.

Check order in `rotateLocked`: sealed → superseded → hardware → nil sealed data
→ no persister → epoch already `math.MaxUint64`, which has no successor
(`ErrEpochExhausted`, wrapped) → known-epoch set at `MaxKnownEpochs`
(`ErrKnownEpochsExhausted`). The epoch check comes first because no purge can
clear it. All of them come before the root key is opened, so a refused rotation
derives and persists nothing.

### Persist-then-drop (`PurgeEpochsBefore`)

- The current epoch is **never** purged.
- An epoch with a non-zero in-flight refcount is **never** purged.
- The reduced `KnownEpochs` is persisted (and the MAC re-stamped) **before any
  key is dropped**. A restart after an unpersisted purge would resurrect the
  epochs and re-derive the DEKs the purge retired.
- A purge that would drop nothing needs no persister and returns `(0, nil)`.
- A persister error aborts: every DEK stays usable, `(0,
  *StatePersistError{Op: "purge"})`.
- Crash safety follows from the order: dying after the persist leaves a blob
  that simply omits the epochs already decided retired.

### Invocation budget across restarts

`resolveInvocationBudget` picks one of these at `Unseal`:

| Condition | Action |
|---|---|
| counting disabled (`InvocationLimit == -1`) | nothing |
| `InvocationCounter` injected | nothing; the injected counter owns persistence and seeding |
| this process created the epoch (`Initialize`, or a `Rotate` since) | nothing; a seal/unseal cycle inside one process must not be disturbed |
| `StatePersister` set | **rotate to a fresh epoch**, inside `Unseal`, under the same write lock |
| otherwise, or that rotation failed | seed the counter to the **full** limit: every `Encrypt` fails `ErrInvocationLimitExceeded`, `Decrypt` unaffected |

The rotation happens inside `Unseal` rather than in an embedder's rotation loop
because a loop reacting a tick later leaves a window in which writes land on the
exhausted DEK, and an embedder without such a loop leaves it open forever.

**Side effect to plan for.** The forced rotation grows `KnownEpochs` by one per
restart, and `SetSealedRootKey` refuses a blob naming more than `MaxKnownEpochs`
(4096), a DoS guard against a forged blob. A rotation therefore stops at the
bound with `ErrKnownEpochsExhausted`, so the blob always stays loadable. An
embedder that never calls `PurgeEpochsBefore`, or one in a crash loop, ends up
with a node that loads and decrypts but refuses to encrypt until it purges and
rotates. The barrier logs at ERROR when the set is past half the bound, but only
after the rotation that `Unseal` forces to restore the invocation budget. An
ordinary `Rotate` does not log it, and neither does a barrier with an injected
`InvocationCounter` or with counting disabled, so a long-running process must
run `PurgeEpochsBefore` on its own schedule.

### `SetSealedRootKey` validation order

Non-nil blob → `Epoch > 0` → rollback floor (`max(MinEpoch, verified)`,
where `verified` is the highest epoch a root key has verified in this process) →
32-byte `Salt` → `len(KnownEpochs) <= MaxKnownEpochs` → no epoch `0` and none
above `Epoch` in `KnownEpochs` → `Epoch` present in `KnownEpochs` →
`HKDFVersion` `HKDFV3` or `HKDFV2` (`ErrUnsupportedHKDFVersion`; on an unsealed
barrier the error also matches `ErrLiveReloadKeyChange`) → `Parameters`
[the record an `HKDFV3` blob must have](#the-record-of-algorithms), and none in
an `HKDFV2` blob → agreement with the configured `Algorithm`
→ on an unsealed barrier only: the blob's `StateMAC` present and as long as the
MAC it names, then verified under the loaded root key (`ErrLiveReloadKeyChange`) → the
load-generation fence → `Epoch`, `Salt` and the algorithms of every epoch whose
cipher the barrier holds and the blob still names unchanged
(`ErrLiveReloadKeyChange`) →
a blob below the claimed `LoadGeneration` refused by a superseded barrier
(`*SupersededError`), otherwise re-stamped with the claim and written through the
`StatePersister`, when one is configured (`*StatePersistError{Op: "claim"}`).

Epoch `0` is rejected because accepting it is not inert: `Unseal` would derive
and install a full epoch-0 DEK, the forced rotation would persist it durably, no
purge floor could ever retire it, and `b.ciphers[0]` is exactly what a
zero-filled ciphertext header decodes to.

### Concurrency

| Operation | Lock | Frequency |
|---|---|---|
| `Encrypt` / `Decrypt` | `RLock` after an `atomic.Bool` pre-filter | hot path |
| `Rotate` | exclusive `Lock`, held across the persister call | rare |
| `PurgeEpochsBefore` | exclusive `Lock`, then `inFlightMu`; both held across the persister call | rare |
| `Initialize` / `SetSealedRootKey` / `StampSealedStateMAC` | exclusive `Lock` | lifecycle |
| `Seal` / `Unseal` / `Reset` | exclusive `Lock`; `Reset` then takes `inFlightMu`, in the `PurgeEpochsBefore` order | lifecycle |

The `atomic.Bool` avoids `RLock` contention when sealed; the crypto operation
always holds `RLock` so `Seal` cannot zero the cipher mid-operation, and the
re-check under the lock closes the TOCTOU.

**`StatePersister` runs with the write lock held and must not re-enter the same
barrier** (`Encrypt`, `Rotate`, `SealedRootKeyData`, `DeregisterInFlightEpoch`,
any of them), or it
deadlocks. If your storage layer is itself backed by this barrier, break the
cycle before you get here. The argument is a private deep copy the persister may
retain or mutate.

### Capability reporting

`SupportsContextAAD()` is `ContextBinding().Binds()`:

| `ContextBinding` | Meaning | `Binds()` |
|---|---|---|
| `ContextBindingUnresolved` | not unsealed; no encryptor installed | false |
| `ContextBindingBarrier` | software path | true |
| `ContextBindingDelegated` | delegated encryptor implementing `AADSymmetricEncrypter` that passed the probe | true |
| `ContextBindingUnsupported` | delegated encryptor with no AAD capability, or one that declares it and failed the probe | false |
| `ContextBindingPlaintext` | `StrategyNone` | false |

**Safe to ask at any time, unsafe to remember.** False means either "cannot
bind" or "cannot say yet", and those demand opposite handling. A consumer that
caches must gate on `ContextBinding().Resolved()` (or
`Barrier.ContextBindingResolved()`, for consumers that assert the barrier
structurally and cannot import the `ContextBinding` type) and refuse to record an
unresolved answer. The capability is valid only while the barrier
stays unsealed and can legitimately change across a seal/unseal cycle.
`IsHardwareMode()` is true for both `ContextBindingUnsupported` and
`ContextBindingPlaintext` and cannot
tell them apart; `IsPlaintextMode()` separates them.

### Algorithm is a property of the data

`Decrypt` selects the AEAD by **epoch**, never from the header's `algID` byte: a
frame whose byte differs from the AEAD of its epoch is refused with
`ErrDecryptionFailed`. The algorithm is also an HKDF domain separator. Nothing in
the WAL or a snapshot names it in a form a reader can act on. `Initialize`
records the choice in `SealedRootKey.Algorithm` and, by name and epoch, in
`SealedRootKey.Parameters`. Today every epoch of a barrier has the same
algorithms, because nothing changes them after `Initialize`.

**An unset `BarrierConfig.Algorithm` follows the data.** A new barrier uses
AES-256-GCM on every machine, and a loaded one the recorded algorithm. A set one
that differs from the record is refused by `SetSealedRootKey` with
`*AlgorithmMismatchError` naming both. A zero `SealedRootKey.Algorithm` means
"unrecorded": an `HKDFV2` blob loads under the configured algorithm, and is
refused with `ErrUnsupportedAlgorithm` when none is configured. An `HKDFV3` blob
is refused, because its record names an algorithm. `StampSealedStateMAC` writes
the barrier's algorithm into an `HKDFV2` blob that records none only when the
barrier's own sealed root key records one.

The marker of the strategy `none` never records an algorithm and is the one
exception: it loads with none configured. `SealedRootKey.Strategy` is not
authenticated at that point, so it gives the load and nothing more. `Unseal`
asks the strategy it is given, and a sealed root key whose field was changed to
`none` stays sealed.

`Config()` returns the configuration as given, so an unset `Algorithm` reads as
unset. `Algorithm()` returns the AEAD in force: that of the current epoch after
`Initialize` or a load, and before both the one a new barrier takes.

### The record of algorithms

`SealedRootKey.Parameters` names what an epoch's key is used with and how it is
derived, and how the blob itself is authenticated:

```json
"parameters": {
  "epochs": [{"from": 1, "aead": "AES-256-GCM", "kdf": "HKDF-SHA-256"}],
  "state_mac": {"mac": "HMAC-SHA-256", "kdf": "HKDF-SHA-256"}
}
```

An entry of `epochs` holds from its epoch up to the next entry, so a rotation
that keeps the algorithms adds none. A purge drops an entry no known epoch uses
any more. In memory each epoch is derived and opened with its own entry.

Names are matched exactly against closed lists in the build:

| Field | Names |
|---|---|
| `aead` | `SymmetricAlgorithm.String()` of an algorithm of the build |
| `kdf` | `HKDF-SHA-256` |
| `mac` | `HMAC-SHA-256` |

`SetSealedRootKey` checks the record before the strategy, the `AEADProvider` or
a derivation is called:

- a name outside the lists is an `*UnsupportedParameterError` with the kind and
  the name; it matches `ErrUnsupportedAlgorithm`
- an AEAD FIPS mode does not allow is `ErrAlgorithmNotFIPSApproved`
- `ErrInvalidSealedParameters` is the answer to a record with no entry, with
  entries not in ascending order, with a first entry above the lowest known
  epoch, with two equal neighbours, with an entry that covers no known epoch, or
  with a last entry that does not name the AEAD of `Algorithm`; when the build
  or the mode does not allow `Algorithm` itself, the error also matches the one
  for that
- `ErrInvalidSealedParameters` is also the answer to an `HKDFV3` blob without a
  record or with the strategy `none`, and to an `HKDFV2` blob with a record.
  `HKDFVersion` alone decides which form is read
- a configured algorithm is compared with a record that passed these checks, so
  an unknown name is reported by that name, whatever `Algorithm` holds

The record is plaintext, like every field beside `Ciphertext`, and is trusted
only once `Unseal` has verified the `StateMAC`, which covers it: a blob with a
changed name never verifies, and no epoch key is derived from it.

The marker of the strategy `none` has no record: it holds no key, and it keeps
`HKDFV2`.

### HKDF info layout

| Version | Length | Layout |
|---|---|---|
| `HKDFV2` = 2, `HKDFV3` = 3 | 38 | `prefix:20 ‖ deploymentID:8 ‖ epoch:8 ‖ algID:1 ‖ keyLen:1` |

`prefix` is the 20 ASCII bytes `quicraft/barrier/v1/`, a fixed string unrelated
to `HKDFVersion`. `deploymentID` and `epoch` are big-endian.

**Why the `[algID][keyLen]` suffix.** HKDF is a stream: without the suffix, the 16-byte AES-128 DEK for a
(deployment, epoch) pair is the first 16 bytes of that pair's 32-byte AES-256
DEK, and ChaCha20-Poly1305 and AES-256-GCM share a key outright, so the
unauthenticated `algID` header byte could select a key that is a prefix of
another. The suffix makes an algorithm change yield unrelated keys.

The two versions differ in the sealed root key, not in the derivation: `HKDFV3`
has the record of algorithms and `HKDFV2` has none. An epoch's key has the same
bytes under both, so data written before the record existed stays readable.

The write that claims the load generation turns `HKDFV2` into `HKDFV3`. Only an
unseal that gives the barrier a software epoch key makes that claim, and it
writes only with a `StatePersister`. A delegated unseal keeps the form it read.

One rule, `writesCurrentFormLocked`, decides the form for every writer: the
claim, a rotation, a purge and a live reload that carries the claim on. A blob in
`HKDFV3` stays in it. An `HKDFV2` blob takes the new form only with a
`StatePersister`, on a barrier that is not delegated, and when an `Algorithm` is
recorded. An `Algorithm` of 0 is not proven by an unseal: the root key opens
under any configured algorithm, and only a frame shows a wrong one. A record of
the configured algorithm would then refuse the right one, so the blob keeps its
form and its 0.

A live reload of the claimed load generation in `HKDFV2` carries the claim on, as
one of a lower generation does, so that the next write has the claimed form.

`Initialize` stamps `HKDFV3`, except in the marker of the strategy `none`. `SetSealedRootKey` rejects a value that is neither
with `ErrUnsupportedHKDFVersion`, 0 included: value 1 is never reallocated. The
remedy for a refused blob is to restore the genuine sealed state, or to unseal
it with the build that wrote it. Wipe and reseal only a format this build does
not read, and only with a verified backup.

### Brute-force backoff

After 5 consecutive failed `Unseal` attempts (`bruteForceThreshold`), a doubling
backoff gates the next: 1s, 2s, 4s, 8s, 16s, 32s, then 60s
(`bruteForceMaxDelay`). A failure reported by the strategy logs at WARN from the
5th and at ERROR from the 20th (`bruteForceErrorThreshold`); the first four are
not logged. A root key of the wrong size (`ErrInvalidRootKeySize`) counts as a
failure but is not logged. The counter resets on success. Each change goes into
the in-memory blob's `FailedAttempts` / `LastFailedUnixNano` and, when a
`StatePersister` is set, through it, so the backoff survives a restart. The
write is best effort: a persister error is logged at WARN and does not change
the result of the attempt. Without a persister the embedder persists
`SealedRootKeyData()` after a failed `Unseal` itself. `SetSealedRootKey`
restores the counters from whatever blob it is given; `StateMAC` does not cover
them, so the backoff does not bind someone who can edit the blob.

Backoff is measured against the wall clock, so a backward clock step could
otherwise lock a node out permanently; `Unseal` treats negative elapsed time as
satisfying the delay and re-anchors `lastFailedAt` to now. The new time is held
in memory and stored with the claim or with a counted failure. An `Unseal`
refused before the claim with no failure counted writes nothing.

Four things deliberately do not count as a failed attempt: a `StateMAC`
verification failure, a superseded barrier, in no-encryption mode the empty
root key that would otherwise trip the 32-byte size gate every restart, and a
cancelled or timed-out `Unseal`. An already-ended context is refused before the
strategy runs; a strategy error matching `ctx.Err()` is returned without
touching the counter or the persisted backoff, unless it also matches
`enclave.ErrSealedAuthentication` or `ErrDecryptionFailed`, which still count —
go-enclave joins an authentication verdict with a cancellation that arrives at
the same moment, and cancelling must not try a credential for free.

The primary defence is the KDF's cost, not the backoff.

## 3. Error semantics

### Sentinels

| Error | Meaning |
|---|---|
| `ErrBarrierSealed` | encrypt/decrypt while sealed |
| `ErrBarrierNotInit` | never initialized; also wrapped in `*UnsealError` when `SoftwareStrategy` is asked to unseal a nil `SealedRootKey` |
| `ErrBarrierAlreadyInit` | `Initialize` on an initialized barrier |
| `ErrBarrierUnsealed` | `Unseal` or `Reset` while unsealed; `Initialize` returns `ErrBarrierAlreadyInit` instead |
| `ErrDecryptionFailed` | **generic for** unknown epoch, authentication failure, wrong context, corruption and, when the barrier encrypts itself, a frame below the minimum length |
| `ErrInvalidRootKeySize` | root key is not 32 bytes |
| `ErrInvalidPassphrase` | empty passphrase to `SoftwareStrategy`, or empty secret to `NewCredentials` |
| `ErrCiphertextTooShort` | with `StrategyNone`, a frame shorter than its 8-byte epoch prefix; from the passphrase strategy, a sealed root key ciphertext below 60 bytes (wrapped in `UnsealError`) |
| `ErrUnsealBackoff` | brute-force backoff active |
| `ErrPurgeCurrentEpoch` | `PurgeEpochsBefore` with `minEpoch` above the current epoch; a floor equal to it is accepted and still keeps the current epoch |
| (no error) | an epoch with in-flight references is **skipped** by `PurgeEpochsBefore`, not refused; the caller deregisters and purges again later |
| `ErrEpochsInFlight` | `Reset` while any epoch holds an in-flight reference |
| `ErrResetNotFirstBoot` | `Reset` on a barrier that loaded a blob via `SetSealedRootKey` or whose epoch advanced past 1 |
| `ErrNoStatePersister` | `Rotate`, or a purging `PurgeEpochsBefore`, with no persister |
| `ErrKnownEpochsExhausted` | `Rotate` while the barrier already tracks `MaxKnownEpochs` epochs, below epoch `math.MaxUint64`; call `PurgeEpochsBefore` first |
| `ErrEpochExhausted` (wrapped) | `Rotate` at epoch `math.MaxUint64`, the largest one: there is no next epoch, and the barrier keeps the one it has |
| `ErrLiveReloadKeyChange` | `SetSealedRootKey` on an unsealed barrier with a blob its loaded root key does not verify, or one that changes `Epoch`, `Salt` or the algorithms of an epoch whose cipher the barrier holds and the blob still names; seal the barrier first |
| `ErrUnsupportedHKDFVersion` | blob names a form this build does not read: neither `HKDFV2` nor `HKDFV3` |
| `ErrInvalidSealedParameters` | the record of algorithms is missing, is in a blob whose version or strategy has none, or does not fit the blob's epochs or `Algorithm`; also from the two stamp functions, and from `StampSealedStateMAC` for a blob of either version that describes an epoch otherwise than the barrier, or names one for which the barrier has neither a record nor a cipher. For the passphrase strategy: the record in `Metadata` is malformed, or `PassphraseParameters` finds none |
| `*UnsupportedParameterError` | a record names an AEAD, KDF, MAC or hash the build does not have; `Kind` is `aead`, `kdf`, `mac` or `hash`. Matches `ErrUnsupportedAlgorithm` |
| `ErrInvocationLimitExceeded` | SP 800-38D budget reached for the epoch |
| `ErrNonceReuse` | tracker has already recorded this nonce for the epoch |
| `ErrPlaintextTooLarge` | frame exceeds the algorithm's maximum message size |
| `ErrBarrierSuperseded` | another loader claimed the blob; encrypt/rotate/purge, `Unseal` and `Reset` refuse permanently, and so does a live reload of a blob below the barrier's claim |
| `ErrSealedStateUnauthenticated` | blob has no `StateMAC`, one that is not as long as the MAC it names (32 bytes for HMAC-SHA-256), or one that does not verify |
| `ErrSealedEpochRollback` | blob `Epoch` below the effective floor |
| `ErrTooManyKnownEpochs` | `KnownEpochs` exceeds `MaxKnownEpochs` |
| `ErrKnownEpochAboveCurrent` | `KnownEpochs` names an epoch above `Epoch` |
| `ErrInvalidSealedEpoch` / `ErrInvalidSealedSalt` / `ErrInvalidSealedEpochs` | structural validation in `SetSealedRootKey` |
| `ErrNilSealedData` | operation needs sealed state and there is none |
| `ErrHardwareMode` | `Rotate`/`PurgeEpochsBefore` in delegated mode, or a non-empty context on an encryptor that has no AAD capability or failed the probe |
| `ErrNoBarrierEncryptor` | a strategy that must supply an encryptor returned nil |
| `ErrContextAADUnsupported` | `RequireContextAAD` set and the barrier cannot bind |
| `ErrAADProbeRoundTrip` / `ErrAADProbeNotBound` | logged, never returned: the behavioural AAD probe failed. The barrier reports `ContextBindingUnsupported`; the caller sees `ErrContextAADUnsupported` when `RequireContextAAD` is set, otherwise `ErrHardwareMode` on the first non-empty context |
| `ErrUnsupportedAlgorithm` / `ErrAlgorithmNotFIPSApproved` / `ErrFIPSUnavailable` | `BarrierConfig.Validate` failures |
| `ErrKDFNotFIPSApproved` / `ErrKDFUnsupportedVersion` / `ErrKDFWeakParams` / `ErrKDFExcessiveParams` / `ErrKDFInvalidSalt` / `ErrKDFInvalidPassphrase` | KDF selection and work-factor failures |
| `ErrNoRootKeyAvailable` | no-encryption mode has no root key: `RootKey`, `RootKeyProtected`, `StampSealedStateMAC`, `NoneStrategy.UnsealRootKeyProtected`; also `StampSealedStateMACWithRootKey` without a usable root key |
| `ErrInvalidKeySize` | key size does not match the algorithm |
| `ErrInvocationBudgetUnknown` | logged, never returned: the cause recorded when a restart cannot re-establish a provable budget |
| `ErrInvalidSealedKey` | `NoneStrategy` was handed a nil `SealedRootKey`, or `SoftwareStrategy.UnsealRootKeyProtected` one whose payload has the wrong length; `Unseal` with a `StatePersister` found the largest `LoadGeneration`, which has no successor to claim |
| `ErrStrategyMismatch` | a strategy was asked to unseal a blob whose `Strategy` names another |
| `ErrStrategyClosed` | the strategy's key material was released by `Close`; re-create it |
| `ErrEmptyCredentials` | a deferred-passphrase strategy received a zero `Credentials` |
| `ErrNoneStrategyEncryptedData` | `StrategyNone` asked to decrypt a frame with a non-zero epoch, i.e. data a real strategy wrote |
| `ErrShamirThresholdInvalid`, `ErrShamirNilStorage`, `ErrShamirSplitFailed`, `ErrShamirCombineFailed`, `ErrShamirSerializationFailed`, `ErrShamirStorageFailed`, `ErrShamirShareNotFound`, `ErrShamirNoSharesFound`, `ErrShamirVerificationFailed`, `ErrShamirQuorumIncomplete` | declared for the Shamir custody layer, which go-qrdb owns; nothing in this module returns them |

### Typed errors

| Type | Fields |
|---|---|
| `*KeyDerivationError` | `Epoch`, `Err` |
| `*StatePersistError` | `Op` (`"rotate"`/`"purge"`/`"claim"`), `Epoch`, `Err`; a value the barrier returns holds its text, built once, so goroutines may share it |
| `*SupersededError` | `Observed` (the generation of the blob just presented or, on a barrier superseded before the call, the highest one an earlier call presented), `Claimed`; unwraps to `ErrBarrierSuperseded` |
| `*AlgorithmMismatchError` | `Sealed`, `Configured` |
| `*AADBindingProbeError` | `Stage`, `Err`; logged, never returned by the barrier |
| `*TrackerError` | `Tracker`, `Op`, `Err`; for injected trackers. The barrier never returns one: a failed reset or clear is logged at WARN |
| `*CipherError` | `Err` |
| `*UnsealError`, `*Error` | `Strategy`, `Err` |

Every typed error except `*AlgorithmMismatchError` implements `Unwrap`; match
that one with `errors.As`. Match the rest with `errors.Is` / `errors.As`.

### Fail-closed paths

- **`Decrypt` never discriminates** between an unknown epoch, a failed
  authentication and corruption, to deny an error oracle. Only a sealed barrier
  has its own error (`ErrBarrierSealed`); a frame below the minimum length
  gives the same `ErrDecryptionFailed` as the rest. A delegated encryptor
  answers with its own errors; see `ErrCiphertextTooShort` and
  `ErrNoneStrategyEncryptedData` in section 3 for the `StrategyNone` case.
- **Nonce read failure** on a caller-nonce AEAD returns an error rather than
  falling back to a weaker entropy source.
- **`ErrPlaintextTooLarge` is checked before allocating or sealing**, because
  both GCM and ChaCha20-Poly1305 answer an over-long plaintext with a panic
  rather than an error.
- **Invocation limit** refuses to encrypt rather than exceeding the budget.
- **Nonce reuse** returns the error and the ciphertext never reaches the caller.
- **`RequireContextAAD`** refuses at `Initialize`/`Unseal`, not at first write.
- **`RequireFIPS`** refuses at `NewBarrier`.
- **A `StateMAC` that is missing or has the wrong length** refuses `Unseal` (`ErrSealedStateUnauthenticated`).
  The length is that of the MAC the blob names: 32 bytes for HMAC-SHA-256.
  A sealed barrier has no root key yet, so its `SetSealedRootKey` does not check
  the tag; an unsealed one checks it before it adopts anything and refuses a
  blob without a tag of that length, before it opens the root key, with
  `ErrLiveReloadKeyChange` (which also matches `ErrSealedStateUnauthenticated`).
  `StrategyNone` has no root key and no MAC.
- **A superseded barrier** refuses to encrypt permanently, cannot launder
  the state by re-sealing, and writes no claim on a live reload.
- **A load generation without a successor** refuses `Unseal`
  (`ErrInvalidSealedKey`) when a `StatePersister` is configured.
- **An unpersisted rotation or purge** aborts rather than committing.
- **`NewSnapshotAAD`** asks `SupportsContextAAD` first and fails the write
  closed rather than silently dropping the binding.

The one path that fails open without configuration: FIPS detection is
environmental, so `FIPSEnabled() == false` means either "not requested" or
"requested but this binary has no module", and the second quietly wraps the
root key with Argon2id and accepts ChaCha20-Poly1305. `RequireFIPS`
turns that into a refusal. Set it if you need FIPS.

## 4. Configuration

All on `BarrierConfig`. `DefaultBarrierConfig(deploymentID)` fills the defaults;
`Validate()` (called by `NewBarrier`) enforces them.

| Field | Type | Default | Notes |
|---|---|---|---|
| `Algorithm` | `SymmetricAlgorithm` | unset: AES-256-GCM for a new barrier, the recorded algorithm for a loaded one | See §2. |
| `DeploymentID` | `uint64` | none | bound into HKDF info; two clusters sharing a root key get independent DEKs |
| `NonceTracking` | `*bool` | nil ⇒ true | a `*bool` so the zero value means "unset", not "off"; with a plain `bool` every hand-built config would silently get no tracker. Read via `GetNonceTracking()`; disable with `BoolPtr(false)`. |
| `InvocationLimit` | `int64` | 0 ⇒ 2^32; `-1` disables | SP 800-38D for random 96-bit nonces |
| `RotationThreshold` | `float64` | 0 or out of range ⇒ 95.0 (`DefaultRotationThreshold`) | percentage of the limit at which `ShouldRotateKey()` turns true |
| `StatePersister` | `StatePersister` | nil | **required** for `Rotate` and for a purging `PurgeEpochsBefore`. Without it a post-restart `Unseal` still succeeds, but the load-generation fence is inert, and `Encrypt` with a software key is refused unless an `InvocationCounter` is injected or counting is disabled (`InvocationLimit: -1`) |
| `VerifiedEpochHook` | `func(epoch uint64) error` | nil | told the new epoch after every finished rotation, never after an `Unseal`; raises the `MinEpoch` record. Contract in §5 |
| `InvocationCounter` | `InvocationCounter` | nil ⇒ in-memory | an injected counter owns cross-restart persistence and seeding; seeding too low is exactly as unsound as not counting |
| `NonceTrackerProvider` | `NonceTrackerProvider` | nil ⇒ `InMemoryNonceTracker` | keys on the full nonce verbatim, with no truncation to a 12-byte prefix, so 24-byte XChaCha20 nonces sharing a prefix are never falsely rejected |
| `AEADProvider` | `AEADProvider` | nil ⇒ `SoftwareAEADProvider` | injected code runs on the plaintext root key during derivation, which is why `rotateLocked` defers destruction of the root-key buffer: a panic in third-party provider code that some caller recovers would otherwise strand an `mlock`'d buffer holding the root key in the clear for the life of the process |
| `RequireContextAAD` | `bool` | false | fail closed at setup if positional binding is unavailable, `StrategyNone` included |
| `RequireFIPS` | `bool` | false | fail closed at `NewBarrier` without the FIPS module |
| `MinEpoch` | `uint64` | 0 (disabled) | replay floor; set to the current epoch, read from a record the attacker cannot roll back, raised, never lowered: first value `CurrentEpoch` after `Initialize` of a fresh barrier, then only the epochs `VerifiedEpochHook` reports. Such an epoch derives from the loaded blob, so it does not detect or undo a replay at or above the floor; never raised by the epoch read after `Unseal`, which a replayed blob at or above the floor can set, nor from the `StatePersister`, which a counted failed unseal hands the stored blob's unverified epoch; not the minimum live epoch |

**Nonce-tracking memory.** The in-memory tracker admits at most
`DefaultMaxTrackedNonces` (4Mi, ~160 MB) per epoch and then saturates: memory
stays flat and repeats of the retained prefix are still rejected. Read the
coverage state from `Saturated()` and `Count()`, not from `IsEnabled()`, which
reports only the operator's switch. Raise the ceiling with
`InMemoryNonceTracker.SetMaxTrackedNonces` (via `NonceTrackerProvider`) when the
epoch is guaranteed to rotate well before memory matters. `NewBarrier` warns
when tracking is on with neither a `StatePersister` nor an `InvocationCounter`,
the combination that cannot rotate and so can never release the tracked set.

`Clear()` (called by `Rotate` and `Reset`) resets the tracker with one atomic pointer swap
of a whole epoch: nonce set, count and saturation flag together. Each
`CheckAndRecordNonce` loads the epoch once and works only against it, so a call
racing `Clear` lands wholly in the old epoch or wholly in the new one. Resetting
the fields separately let a racing call insert into the new set while counting
against the old (breaking `Count()` and the ceiling), or saturate the fresh
epoch from the old one's ceiling crossing. The tracker stays lock-free. While
tracking is disabled, `Clear()` lifts saturation but keeps the recorded nonces.

### KDF selection

| Build mode | KDF | Parameters |
|---|---|---|
| Standard | Argon2id | time=4, memory=128 MiB, threads=4, keyLen=32, saltLen=32 |
| FIPS (`GOFIPS140`) | PBKDF2-SHA256 | iterations=600000, keyLen=32, saltLen=32 |

The Argon2id defaults are above the enforced floor because the sealed root key is
a high-value offline target; the cost is one derivation per `Initialize` or
`Unseal`.

`DeriveKey` keeps the costs between a floor and a ceiling, and refuses others
before it derives anything:

| | Floor (`ErrKDFWeakParams`) | Ceiling (`ErrKDFExcessiveParams`) |
|---|---|---|
| Argon2id | `time >= 2`, `memory >= 32 MiB`, `threads >= 1` | `time <= 100`, `memory <= 4 GiB` |
| PBKDF2-SHA256 | `iterations >= 100000` | `iterations <= 100000000` |
| both | `KeyLen >= 16` | |

A salt shorter than 16 bytes is refused with `ErrKDFInvalidSalt`. The bounds
apply when sealing and when unsealing. The ceiling is there because unsealing
reads the costs from the blob before anything in it is authenticated: it bounds
the memory and the time an edited blob can ask for. Costs near the ceiling are
still allowed, so a host needs the memory the record names to unseal.

#### The record of the passphrase derivation

`SealedRootKey.Metadata` of the strategy `passphrase` is the KDF version byte
followed by one JSON object:

```text
0x01 {"aead":"AES-256-GCM","algorithm":"Argon2id","time":4,"memory_kib":131072,"threads":4,"key_length":32}
0x02 {"aead":"AES-256-GCM","algorithm":"PBKDF2","iterations":600000,"hash":"SHA-256","key_length":32}
```

- `aead` is the AEAD that wraps the root key. Its key size is `key_length`:
  `AES-128-GCM`, `AES-192-GCM` or `AES-256-GCM`.
- The salt is not in the record. It is the first 32 bytes of `Ciphertext`.
- The record has one encoding. Unknown, missing and repeated fields, a field of
  the other derivation, another order, white space, a number that does not fit
  its type and a version byte of the other derivation are refused with
  `ErrInvalidSealedParameters`; a name this build does not have with
  `*UnsupportedParameterError`. Both come before the derivation.
- The associated data of the wrap is the strategy's name followed by the whole
  `Metadata`, and the state MAC covers `Metadata` too. A record that was changed
  to other valid costs does not unseal (`ErrDecryptionFailed`).
- Unsealing derives with the recorded values, whatever the strategy's own are.
  In FIPS mode a record that names Argon2id is refused with
  `ErrKDFNotFIPSApproved`.

**The earlier form is the version byte alone**, written by builds up to
v1.0.0-rc.2. Its associated data is the strategy's name. It names no costs: when
the version is the strategy's, the strategy's costs are used; when they differ,
the defaults of the *stored* version are. Cutting the record off a blob does not
turn it into the earlier form, because the associated data is another one. An
unseal leaves the form as it is; the next `SealRootKey` writes the record.

A sealed root key whose metadata is shorter than the version byte, or whose version byte
names no known KDF, is refused with `ErrKDFUnsupportedVersion` (wrapped in
`UnsealError`) before any key derivation runs; there is no fallback to the
strategy's own KDF. A sealed root key whose `Strategy` field is empty is
refused with `ErrStrategyMismatch`, exactly like one naming another strategy:
every blob the strategy writes names it. For both, first check that the barrier
uses the strategy that sealed the blob, then restore the genuine sealed state.
Wipe and reseal only a format this build does not read, and only with a verified
backup.

### FIPS: runtime mode vs. build tag

`FIPSEnabled()` reads `crypto/fips140.Enabled()` with `GOFIPS140` as a fallback
(the literal `off` counts as disabled). `RequireFIPS` ignores the fallback: it
needs the module itself, so setting the `GOFIPS140` variable at run time does not
satisfy it. `FIPSEnabled()` constrains the KDF
(`DefaultKDFVersion` selects PBKDF2-SHA256, `DeriveKey` refuses Argon2id) and
the data-path cipher (`Validate`, and `SetSealedRootKey` for a recorded
algorithm, reject the ChaCha20 family with `ErrAlgorithmNotFIPSApproved`).

A FIPS build (`-tags fips`) is the stronger form: the non-approved algorithms
are not compiled in at all:

| Removed | File | Effect |
|---|---|---|
| ChaCha20-Poly1305, XChaCha20-Poly1305 (and the `x/crypto/chacha20poly1305` dependency) | `pkg/seal/algorithm_chacha.go` | absent from `algorithmRegistry`; `Valid()` false, sizes zero, `newAEADForAlgorithm` and `Validate` return `ErrUnsupportedAlgorithm` |
| Argon2id (and `x/crypto/argon2`) | `pkg/seal/kdf_argon2.go` | absent from `kdfDispatchers`; `DeriveKey(…, KDFArgon2id, …)` returns `ErrKDFUnsupportedVersion`; `DefaultKDFVersion` returns `KDFPbkdf2SHA256` whatever `GOFIPS140` says |

The wire identifiers `AlgChaCha20Poly1305`, `AlgXChaCha20Poly1305` and
`KDFArgon2id` remain defined in every build: they are values that appear in
data already on disk, so the constants keep their meaning and are never reused.
A FIPS build refuses the two ChaCha20 algorithms and prints them by number, for
example `unknown(0x04)`, because the name table is the registry.

**The exported API does not change with the tag either.**
`NewSoftwareStrategyWithParams` exists in every build and compiles at every call
site; in a FIPS build it simply cannot succeed, returning
`ErrKDFUnsupportedVersion`. go-quicraft is a Layer-1 dependency, and an exported
symbol that vanishes under a build tag breaks every consumer that merely
mentions it, including one whose call is already guarded by its own runtime
FIPS check. Removing the cipher is the compliance requirement; removing the
signature would be collateral damage.
`pkg/seal/strategy_params_api_fips_test.go` is an external test package for that
reason: it consumes `pkg/seal` the way a downstream module does, so the FIPS run
stops building if the symbol ever disappears.

**Capability lost in a FIPS build**: cannot unseal a root key wrapped
under Argon2id, cannot seal a new one under it, cannot read ChaCha20-family
data. A FIPS-*mode* process already refused all three; what changes is the error
and the fact that no configuration can undo it. Migrate by unsealing once with a
non-FIPS build and re-sealing with `NewSoftwareStrategyFIPS`, which stamps
`KDFPbkdf2SHA256` and unseals identically in either build.

**The FIPS boundary.** `pkg/internal/transport/revocation` does not pass
`GODEBUG=fips140=only`, and this tag does not change that: OCSP's `CertID` is
SHA-1 by protocol definition (RFC 6960 §4.1.1), it lives in
`golang.org/x/crypto/ocsp`, and it cannot be made approved from here. It can be
avoided: revocation `Mode: "crl"` never reaches it.

`pkg/internal/transport` itself does pass `fips140=only`: `quic-go`
builds packet-protection AEADs through Go's TLS 1.3 AES-GCM rather than
the general `cipher.NewGCM`.

So **`-tags fips` makes go-quicraft FIPS at rest and on the wire**, with one
configurable exemption on the OCSP path. Three make targets keep the claims
apart, and none speaks for the others:

| Target | Does | Proves |
|---|---|---|
| `make build-fips` | `go build` (± `-tags fips`) under `GOFIPS140=v1.26.0`, then `latest` | the tree compiles, nothing more: this module has no `main`, so no artifact is produced, and `GOFIPS140` alone never executes a cryptographic operation. |
| `make verify-fips` | `GODEBUG=fips140=only go test -tags fips`, once with `GOFIPS140=v1.26.0` and once with `latest`, over every package except `pkg/internal/transport/revocation/...` | everything inside the boundary, the QUIC transport included, runs under approved-only enforcement. The exclusion is a deny-list of that one tree, so a package added later is inside the gate by default. |
| `make verify-fips-exempt` | `GODEBUG=fips140=on go test -tags fips`, once with `GOFIPS140=v1.26.0` and once with `latest`, over exactly `pkg/internal/transport/revocation/...` | the excluded tree is still gated, at `on` rather than `only`: the exemption buys a weaker mode, not an unmeasured one. |

Built on the Go Cryptographic Module v1.26.0, NIST certificate 5581, run in its approved mode.
That sentence describes the FIPS configuration these targets build and test. This library
ships no FIPS artifact: the build settings of the application (`GOFIPS140`, `GODEBUG`)
decide which module is linked and in which mode it runs.
Sources: [NIST certificate 5581](https://csrc.nist.gov/projects/cryptographic-module-validation-program/certificate/5581)
and the [Go FIPS 140-3 page](https://go.dev/doc/security/fips140), which names it as the
certificate of module v1.26.0.

Do not read `build-fips` as a compliance gate or a shippable FIPS artifact.

All three run in CI, and `test/buildgates/fips_gate_test.go` fails if the mode
is weakened from `only`, if the exclusion list grows, if the excluded tree
stops being gated, if either module run of a target is dropped, if `verify-fips`
tests without a package list, or if the Makefile or a workflow names another
certified version. The exemption itself (which primitives, under which RFCs, and
what it means for FedRAMP/PCI/HIPAA) is recorded in
[`../quic-transport/architecture.md`](../quic-transport/architecture.md#fips-140-3-exemption-record).

## 5. Persistence

The barrier persists nothing itself. It hands `*SealedRootKey` to
`StatePersister` and waits.

```go
type SealedRootKey struct {
    Strategy    StrategyID          // NOT a string
    Version     int                 // sealed-blob format version
    Epoch       uint64
    Salt        []byte              // 32 bytes, not secret
    Ciphertext  []byte              // the wrapped root key
    Metadata    []byte              // strategy-specific; for StrategyPassphrase the KDF version byte and the record of the costs
    KnownEpochs []uint64            // ascending, for DEK re-derivation
    KDFVersion  int                 // informational, NOT MACed; unseal reads Metadata[0]
    HKDFVersion HKDFVersion         // HKDFV3, or HKDFV2 without Parameters
    Algorithm   SymmetricAlgorithm  // the AEAD of the current epoch
    Parameters  *Parameters         // the algorithms of every epoch and of StateMAC

    LoadGeneration uint64
    StateMAC       []byte           // over the covered fields, Parameters included

    FailedAttempts     int64        // backoff, persisted on change, NOT MACed
    LastFailedUnixNano int64        // NOT MACed
    // ... plus Nonce and the hardware fields, and CreatedAt, ShamirThreshold
    //     and ShamirTotal, which are NOT MACed; see
    //     type SealedRootKey in pkg/seal/strategy.go
}
```

**`StatePersister` contract**, in the order it matters:

1. **Returning nil must mean the blob is durable**: readable back verbatim
   after a crash. The barrier activates the new epoch on a nil return, so a
   premature nil re-opens the data-loss window the hook exists to close. In
   practice: temp file → fsync file → rename → fsync directory. Or a store whose
   write is already synchronous.
2. The argument is a private deep copy; retain or mutate it freely.
3. It runs with the write lock held and must not re-enter the barrier.
4. Returning an error aborts the operation with the previous epoch intact. The
   one exception is a backoff-counter write, which is best effort.
5. An error does not prove the blob was not written. The barrier assumes it was
   not and keeps the state it had, so a persister that stored the blob and then
   failed leaves storage one step ahead of the barrier. After a
   `*StatePersistError` with `Op` `"claim"`, repeat the call that returned it, on
   the same barrier:
   - From `Unseal`, the barrier is still sealed. Call `Unseal` again and do not
     load the blob again: the retry claims the same generation and writes it
     again.
   - From `SetSealedRootKey` on an unsealed barrier (a live reload), the barrier
     is still unsealed, with the state it had, and `Unseal` would return
     `ErrBarrierUnsealed`. Call `SetSealedRootKey` again with the blob you meant
     to load: the retry writes it again with the generation the barrier already
     holds.

   When the store kept the first write, both retries need a persister that
   accepts the same epoch and generation a second time. A compare-and-swap
   persister can refuse that repeated write. In that case, first confirm that no
   other process owns the blob, and `Seal` the old barrier if it is unsealed. Then
   load the current durable blob into a new `Barrier`, in a restarted process or
   in this one, and call `Unseal` on it: it claims the generation above the stored
   one. The persister of the new barrier must compare against the blob that was
   just loaded.

   After a failed claim in `Unseal`, what loading the stored blob into the same
   barrier with `SetSealedRootKey` does depends on the barrier. One that never
   claimed a generation adopts the blob, and its next `Unseal` claims the
   generation above the stored one. One that claimed a generation earlier in the
   process finds a generation above its claim and is superseded; if
   `ErrBarrierSuperseded` came back, restart the process, which loads the blob
   fresh. The fence itself is unchanged: a generation above the claim is still
   treated as another loader.

Called by: `Rotate` (always), `PurgeEpochsBefore` (only when something would
actually be purged), `Unseal` (to claim the blob, again if it rotates, and
whenever the backoff state changes: a counted failure or the reset on the next
success), and `SetSealedRootKey` on an unsealed barrier (to carry the claim into
a verified blob below it). Not called by `Initialize` or `Reset`: the embedder persists
`SealedRootKeyData()` itself at bootstrap, and removes it itself after a
`Reset`.

**`VerifiedEpochHook` contract.** `BarrierConfig.VerifiedEpochHook`
is a `func(epoch uint64) error`. It is the one source from which the embedder
raises its `MinEpoch` record after `Initialize`.

1. It is called once after every finished rotation, one the host starts
   included, with the new epoch: the new sealed state is durable and the new
   epoch is active. `Initialize`, `Unseal`, `SetSealedRootKey` and
   `PurgeEpochsBefore` never call it, and neither does the rotation `Unseal`
   makes at a restart. When the counter or nonce tracker panics after the epoch
   is committed, `Rotate` still makes the one call and the panic then continues
   unchanged; an error or panic of the hook is only logged in that case. The
   records of `Rotate` are logged on another goroutine, so a log handler that
   panics or uses the barrier cannot change how `Rotate` ends. They are best
   effort: a record that finds the queue full is dropped and counted in
   `HealthStatus.DiagnosticsDropped`. Section 7 names the field each record
   holds an error in. The text of the hook's error is built once, after the lock
   is released.
2. The epoch is verified: the rotation started from an epoch that `Initialize`
   set or whose `StateMAC` was checked. On an unsealed barrier
   `SetSealedRootKey` therefore checks the blob's `StateMAC` under the loaded
   root key before it adopts anything. A blob that does not verify under that
   key is refused with `ErrLiveReloadKeyChange` and changes nothing: a loaded
   key is replaced only by `Seal`, `SetSealedRootKey` and `Unseal`.
3. It runs with the write lock held, so the epochs arrive in order, and must not
   re-enter the barrier.
4. Returning nil must mean the record is durable. An error does not undo the
   rotation: `Rotate` returns the new epoch with the error, and the next
   rotation reports a higher epoch.

`StatePersister` keeps its job, the count of failed unseals included. Every
epoch the barrier puts into the state it hands over is a verified one; a write
that only counts a failed unseal carries the epoch of the stored blob unchanged.
That write keeps the barrier's claim: when the loaded blob is the claimed state
from before the claim, the claimed state is written with the new counters.

A rotation at epoch `math.MaxUint64` is refused with `ErrEpochExhausted`, and
`ErrInvalidSealedEpoch` names only the epoch of a loaded blob.

**`KnownEpochs` is what preserves epoch history.** Without it `Unseal` would
derive only the current epoch's DEK and prior-epoch data would be unreadable.
`Initialize` sets `[1]`; each `Rotate` rebuilds it ascending (so persisted blobs
are reproducible) before activating; each purging `PurgeEpochsBefore` reduces it
before dropping a key; `Unseal` re-derives a DEK and cipher for every entry.

**`StorageBackend`** is a context-aware KV shape satisfied by go-qrdb's
`storage.Storage` through duck typing, so neither package imports the other. The
barrier never calls it; it exists so an embedder that already has such a store
can adapt it to a `StatePersister` in a few lines. `PutIfAbsent` is the
primitive that turns the load-generation fence into something closer to a lock:
it reports `stored=true` only when this call created the key, and a non-nil
error means the outcome is unknown; do not assume either way. Atomicity is per
consistency domain.

`CompareAndDelete` is its release half, and the two are not independent: a
guarded create is only as strong as its release. Pairing `PutIfAbsent` with a
plain `Delete` lets two releasers both read holder `A`, the first delete, `B`
legitimately claim the now-absent key, and the second remove `B`'s value.
Re-reading before the delete does not close that window, because the window is
between the read and the delete; only a delete conditioned on the value the
caller last observed, evaluated where the store serializes writes, does.

Three obligations for implementers:

- An encrypting backend must guard on the ciphertext it read, not on a fresh
  encryption of `expected`. With `cipher.NewGCMWithRandomNonce` the same
  plaintext encrypts to different bytes, so a re-encrypted guard refuses every
  release and silently turns each into a no-op.
- A refused delete is a normal outcome, reported as `deleted=false`, not an
  error: erroring on a lost guard stalls consensus over a deterministic
  consequence of valid input. A failed guard read is the opposite and must
  refuse rather than decide.
- A nil `expected` is a value, not a wildcard: it matches only a stored empty
  value. An absent key always gives `deleted=false`.

### Consumer frame formats

| Artifact | On-disk shape |
|---|---|
| WAL encrypted chunk | `[CRC32:4 ‖ Length:2 ‖ Type:1 ‖ DurSeq:4 ‖ GenStart:4 ‖ Epoch:8 ‖ AlgID:1 ‖ Nonce:N ‖ Ciphertext ‖ Tag:16]` |
| Encrypted `snapshot.dat` | a sequence of `[ChunkLen:4 little-endian ‖ Epoch:8 ‖ AlgID:1 ‖ Nonce:N ‖ Ciphertext ‖ Tag:16]`, at most 64 KiB plaintext per frame |

CRC32-C protects against accidental corruption only; an adversary with disk
access recomputes it trivially. Tamper protection is the AEAD's. The CRC is
a cheap first-pass detector that keeps garbage out of the decryption path.

Snapshot encryption uses write-to-temp → fsync → rename → fsync the directory.
The last step matters because without it a crash can roll the directory entry
back to the deleted temp name even though the encrypted bytes were fsynced.
Decryption writes to a scratch file and never replaces `snapshot.dat`.
*Rejected: in-place decryption.* A crash after the rename would leave plaintext
on disk while LogDB still records `Epoch > 0`, so every restart would re-attempt
decryption on plaintext and fail permanently, losing a valid snapshot.

The `epoch` parameter of the decrypt helper is advisory: each frame is
decrypted with the epoch in its own header. `shardID`, `replicaID` and `index`
must be the identity the frames were sealed under, because they reproduce the
positional AAD; a mismatch fails authentication and there is no weaker retry.

## 6. Test strategy

Targets: `make test-seal` (`./pkg/seal/...`), `make bench-seal`, `make fuzz-seal`.

**Unit**: `pkg/seal/*_test.go`. Notable ones and what they pin:

| File | Pins |
|---|---|
| `barrier_test.go` | the lifecycle state machine, encrypt/decrypt, rotation |
| `barrier_reset_test.go` | `Reset`: first-boot only, superseded and in-flight refusals, an unrelated key afterwards |
| `barrier_context_aad_test.go` | positional binding: right context opens, wrong context fails |
| `barrier_hardware_aad_test.go`, `aad_binding_test.go` | context binding through a delegated encryptor; the epoch is in the AAD |
| `aad_probe_stages_test.go`, `barrier_hardening_test.go` | each stage of the `verifyAADBinding` probe |
| `load_generation_fence_test.go` | claim, supersession, permanence, refusal of a version-1 tag |
| `barrier_stamp_state_mac_test.go` | MAC coverage |
| `barrier_bounds_regression_test.go` | unbalanced in-flight releases, a zero known epoch, plaintext and ciphertext size limits |
| `nonce_bound_regression_test.go` | the tracker ceiling and saturation |
| `legacy_format_test.go` | checked-in ciphertext bytes from a caller-supplied-nonce writer decode under the current reader, proving `cipher.NewGCMWithRandomNonce` produces the same frame format |
| `strategy_params_api_fips_test.go` | an external package, so the FIPS run fails to build if an exported symbol disappears under the tag |
| `algorithm_table_fips_test.go` / `_nofips_test.go` | the registry contents in each build |
| `barrier_hardening_test.go` | hardening regression tests, including the probe on an encryptor that drops the AAD |

**Fuzz**: `pkg/seal/fuzz_test.go`: `FuzzBarrierEncryptDecryptRoundTrip`,
`FuzzBarrierDecryptGarbage`, `FuzzBarrierDecryptWrongEpoch`,
`FuzzBarrierEncryptVariableSizes`. The garbage and wrong-epoch targets exist to
keep `Decrypt` from ever growing a discriminating error.

**Fault-injection seams**: `AEADProvider`, `InvocationCounter`,
`NonceTrackerProvider` and `StatePersister` are all injectable, which is how a
persister failure, an exhausted budget, and a lying encryptor are tested without
touching the crypto.

**Test helper**: `AllowWeakKDFParams()` relaxes the work-factor floor and
returns the restore function. It exists so tests do not pay the full KDF cost per
derivation. It panics when called outside a test binary.

## 7. Observability

All events go through `log/slog`. There is no custom callback system;
embedders configure their handler at startup. The lifecycle events:

```go
slog.Info("barrier initialized", "epoch", epoch, "algorithm", alg)
slog.Info("barrier unsealed", "epoch", epoch, "algorithm", alg)
slog.Info("barrier sealed")
slog.Info("barrier reset to uninitialized")
slog.Warn("barrier unseal failed", "attempt", n)  // from the 5th failure; ERROR from the 20th
slog.Info("key rotated", "from_epoch", old, "to_epoch", new, "algorithm", alg)
slog.Info("old DEK purged", "epoch", epoch)
```

Delegated mode logs `barrier initialized (hardware mode)` and
`barrier unsealed (hardware mode)`. `StrategyNone` logs
`barrier initialized (hardware mode)` and
`barrier unsealed (no-encryption mode)`. Match on the prefix.

`Decrypt` failures are returned, not logged.

`Initialize`, `Unseal`, `Seal`, `PurgeEpochsBefore` and `SetSealedRootKey` write
their records after the write lock is released, in order, before they return.
`Rotate` and `Reset` write theirs on another goroutine, in order and best effort;
so do the five calls above when embedder code panics in them, and `RootKey` for
the warning about a refused release. In all of them the handler may use the
barrier, and its panic does not reach the caller.

A handler may call any method of the barrier, also one that writes records of its
own. The records of `Initialize`, `Unseal`, `Seal`, `PurgeEpochsBefore` and
`SetSealedRootKey` reach the handler before the nested call returns. A handler
that holds a lock of its own during `Handle` must therefore not call one of these
methods while it holds that lock.

An error passed in as a value reaches the handler unchanged, so `ReplaceAttr` can
recognise it by type, and no method of the error is called for a level that is
not enabled. For the records marked "one at a time" below, a barrier writes one
such record, or builds one text of a returned error, at a time, so two calls that
hold the same error do not run its `Error` or `LogValue` method at once. A call
that waits longer than a second for its turn, for example because the handler
called the barrier from inside such a record, writes the record with the type of
the error in place of the error. The barrier asks the handler `Enabled` once for
such a record and gives the record to that handler.

The turn ends when `Handle` returns. A handler that keeps such a record and
formats it later must format the error before `Handle` returns, or serialise the
later access to the error itself.

How a record of these calls holds an error:

| Field | Records |
|---|---|
| `error_type`, the type alone | key rotation aborted; epoch purge aborted; load-generation claim not persisted (`Unseal` and live reload); the rotation `Unseal` forced failed; invocation counter reset or nonce tracker clear failed (`Rotate` and `Reset`); the verified epoch hook failed |
| `error`, the error itself, one at a time | unseal backoff state was not persisted; delegated encryptor does not authenticate the AAD (an `*AADBindingProbeError`; a cause with a `slog.LogValuer` form shows that form, with the members of a group resolved at any depth, and stays reachable with `errors.As`; the text of the cause is made once for the record, when the first output formats the error, and every output gets that text; `(logged form not resolved further)` stands for a member that leads back to itself through a pointer, a channel or a group, or that more than 100 nested `LogValue` calls lead to; a pointer to a type without a size, and a value of any other type, has the limit of 100 calls only; after the first such member the barrier makes at most 1000 more `LogValue` calls for that record); in the methods of the barrier, locked memory release was refused or ran without a wipe, and sealed key release failed; the verified epoch hook failed while the panic of a tracker is passed on |
| `open_error`, the error itself, one at a time | sealed root key was claimed by another loader |
| `error`, the error itself | locked memory release was refused or ran without a wipe, in a software sealing strategy |
| `panic`, the value itself, one at a time | the verified epoch hook panicked while the panic of a tracker is passed on |
| `cause`, the text of `ErrInvocationBudgetUnknown` | AEAD invocation budget for the current epoch is unrecoverable after restart |

The caller gets most of the errors named by type, with their text. The errors of
a tracker, and of the rotation `Unseal` forced, are not returned.

Worth alerting on rather than merely collecting:

| Level | Event | Why |
|---|---|---|
| ERROR | sealed root key was claimed by another loader | two processes on one data directory; the barrier has stopped encrypting |
| ERROR | AEAD invocation budget unrecoverable, encryption refused | no `StatePersister`, or the rotation `Unseal` forced failed (the persister returned an error, or the known-epoch set is full; a separate ERROR line carries the type of the error, and `known_epochs` when the set is full); the node is read-only until the epoch rotates |
| ERROR | the known-epoch set is approaching the load-time bound | logged by the rotation `Unseal` forces, not by `Rotate`: `PurgeEpochsBefore` is not being called, or the node is crash-looping; at the bound rotation stops and the node refuses to encrypt after its next restart |
| ERROR | sealed root key load generation went BACKWARDS | the persisted state was rolled back; the barrier keeps running |
| WARN | unseal backoff state was not persisted | the brute-force backoff resets on restart |
| ERROR | delegated encryptor declares `AADSymmetricEncrypter` but does not authenticate the AAD | the probe caught a false capability claim |
| ERROR | key rotation aborted: sealed state not persisted | the previous epoch remains active |
| ERROR | epoch purge aborted: reduced sealed state not persisted | DEKs retained |
| WARN | barrier sealing is delegated to an external encryptor | once per setup, naming what is bypassed |
| WARN | barrier performs NO encryption | `StrategyNone` |
| WARN | no `StatePersister`, so the load-generation fence is inert | a second process loading the same blob cannot be detected |
| ERROR | unseal aborted; the load-generation claim was not persisted | the barrier stays sealed; the `StatePersister` failed |
| ERROR | sealed root key refused; its metadata MAC is missing or has the wrong length, or its metadata failed authentication | the persisted blob was altered or damaged; restore the genuine sealed state |
| ERROR | unseal refused; the load generation is the largest one and has no successor to claim | the barrier stays sealed and nothing was persisted; restore the genuine sealed state |
| ERROR | key rotated but the verified epoch hook failed, or panicked | the embedder's `MinEpoch` record is behind the barrier's epoch |
| ERROR | sealed root key rejected; its epoch is below the rollback floor | an older blob was loaded |
| ERROR | sealed root key rejected; `KnownEpochs` exceeds the derivation bound | the blob is damaged or forged |
| ERROR | nonce tracker ceiling reached | reuse detection covers only the nonces already tracked |
| ERROR | `RequireContextAAD` set and the barrier cannot bind | setup was refused |
| ERROR | unbalanced `DeregisterInFlightEpoch` | a caller released an epoch it did not hold; the call was ignored |
| WARN | passphrase shorter than 12 bytes | weak passphrase |

**No key material, no nonce and no plaintext appears in any log line.**

No metric covers the barrier: neither this package nor the host's
`MetricsCollector` (`SecurityMetrics` included) reports one. For the metrics
the host does report, see
[`../observability/engineering.md`](../observability/engineering.md).
