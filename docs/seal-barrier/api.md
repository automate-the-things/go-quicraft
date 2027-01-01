# Seal and barrier: API

> **Status: NORMATIVE** · Scope: go-quicraft `pkg/seal` ·
> Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

## Transport coverage

go-quicraft is a library, and the Go API is the only API.

| Transport | This feature |
|---|---|
| Embedded (Go call) | the whole surface below |
| Unix socket | n/a: this repository serves no socket |
| REST | n/a: no HTTP handler |
| gRPC | n/a: no gRPC service |
| QUIC | n/a. The QUIC listener carries Raft messages only; the barrier is at-rest, the transport is in-transit, and snapshots cross it as plaintext under mTLS. See [`../quic-transport/api.md`](../quic-transport/api.md). |
| MCP | n/a: no MCP tools |

These rows are not gaps. The barrier and strategy types are consumed by
implementing the interfaces and re-exporting the types one layer up, not by
calling a client. A barrier endpoint in this repository would be a defect.

## Go API

Import: `github.com/jeremyhahn/go-quicraft/pkg/seal`

### Construct a barrier

```go
func DefaultBarrierConfig(deploymentID uint64) BarrierConfig
func NewBarrier(config BarrierConfig) (*Barrier, error)
func MustNewBarrier(config BarrierConfig) *Barrier
func (c *BarrierConfig) Validate() error
func (c *BarrierConfig) GetNonceTracking() bool
```

| | |
|---|---|
| Request | a `BarrierConfig`; see [`engineering.md`](engineering.md) §4 for every field |
| Response | `*Barrier` in the Uninitialized state |
| Errors | `ErrUnsupportedAlgorithm`, `ErrAlgorithmNotFIPSApproved` or `ErrFIPSUnavailable`, the only failures `Validate` returns |
| Permission | none; in-process call |

`MustNewBarrier` panics instead of returning an error and is for
compile-time-constant configs only. `NewEpochBarrier` / `MustNewEpochBarrier`
are functions that call the same constructors (not `var` aliases, which every
importer could reassign), and `EpochBarrier` is a type alias of `Barrier`.

### First boot: create the root key

```go
func (b *Barrier) Initialize(ctx context.Context, strategy SealingStrategy, creds Credentials) error
func (b *Barrier) SealedRootKeyData() *SealedRootKey
```

| | |
|---|---|
| Request | a strategy and its credentials |
| Response | barrier is Unsealed at epoch 1 |
| Errors | `ErrBarrierAlreadyInit` (sealed or unsealed), `ErrContextAADUnsupported`, strategy errors (`*Error`), `*KeyDerivationError`, `*Error{Strategy:"initialize"}`, and errors from the strategy's `BarrierEncryptor` or the `AEADProvider` |
| Permission | none in this library; the credential is the authorization |

**`Initialize` does not call `StatePersister`.** Persist
`SealedRootKeyData()` yourself, once, at bootstrap.

### Roll back a failed first boot

```go
func (b *Barrier) Reset() error
```

| | |
|---|---|
| Request | none; the barrier must be Sealed |
| Response | barrier is Uninitialized and accepts `Initialize` again |
| Errors | `ErrBarrierNotInit`, `ErrBarrierUnsealed`, `ErrBarrierSuperseded`, `ErrResetNotFirstBoot`, `ErrEpochsInFlight` |
| Permission | none; in-process call on the concrete barrier |

For an embedder whose bootstrap fails after `Initialize` returned, and which
cannot swap the barrier instance because the WAL and host already hold it:
`Seal`, then `Reset`, then `Initialize` again. Every key enclave is destroyed
and the epoch, DEK maps, load generation and invocation accounting are cleared.
**`Reset` does not touch persisted state**: delete or replace any blob you
already saved. The next `Initialize` draws a new root key and salt, so data
sealed under the discarded key fails with `ErrDecryptionFailed`.

`Reset` rolls back only a first boot: a root key this process created with
`Initialize`, with no `SetSealedRootKey` applied since and no rotation
(`Rotate`, or the forced rotation inside `Unseal`) past epoch 1. Anything else
returns `ErrResetNotFirstBoot` and leaves the barrier untouched, because
discarding a later epoch would drop `SetSealedRootKey`'s rollback floor and let
an older blob re-derive an already-used DEK with fresh nonce and invocation
counters.

`Reset` is a method of `*Barrier` only. The host-facing `Barrier` interface and
the WAL's `WALBarrier` carry no lifecycle methods, and gain none.

### Restart: adopt and unseal persisted state

```go
func (b *Barrier) SetSealedRootKey(sealed *SealedRootKey) error
func (b *Barrier) Unseal(ctx context.Context, strategy SealingStrategy, creds Credentials) error
```

| | |
|---|---|
| Request | the persisted blob, then the strategy and credentials |
| Response | Unsealed, with a DEK re-derived for every known epoch |
| Errors (`SetSealedRootKey`) | `ErrNilSealedData`, `ErrInvalidSealedEpoch`, `ErrSealedEpochRollback`, `ErrInvalidSealedSalt`, `ErrTooManyKnownEpochs`, `ErrKnownEpochAboveCurrent`, `ErrInvalidSealedEpochs`, `ErrUnsupportedHKDFVersion`, `ErrInvalidSealedParameters` (the record of algorithms is missing from an `HKDFV3` blob, present in an `HKDFV2` one or beside the strategy `none`, or does not fit its epochs or `Algorithm`), `*UnsupportedParameterError` (the record names an algorithm this build does not have; matches `ErrUnsupportedAlgorithm`), `*AlgorithmMismatchError`, `ErrUnsupportedAlgorithm` and `ErrAlgorithmNotFIPSApproved` (no algorithm is configured, and the blob records none and is not the marker of the strategy `none`, or records one this build or FIPS mode does not allow), `ErrBarrierSuperseded`, `ErrLiveReloadKeyChange` (the barrier is unsealed, and its root key does not verify the blob or the blob changes the epoch, the salt or the algorithms of an epoch whose cipher the barrier holds and the blob still names; an HKDF version this build does not read also matches `ErrUnsupportedHKDFVersion`), `*StatePersistError{Op:"claim"}` (the barrier is unsealed, and the claim carried into a blob below it was not persisted), and a root-key open error. On an unsealed barrier `ErrBarrierSuperseded` also covers a blob below the claim of a barrier that is already superseded |
| Errors (`Unseal`) | `ErrBarrierNotInit`, `ErrBarrierUnsealed`, `ErrBarrierSuperseded`, `ErrUnsealBackoff`, `ErrSealedStateUnauthenticated`, `ErrContextAADUnsupported`, `*UnsealError`, `*KeyDerivationError`, `ErrInvalidSealedKey` (a `StatePersister` is configured and the largest `LoadGeneration` has no successor to claim), `*StatePersistError{Op:"claim"}`, `ErrInvalidRootKeySize`, `ErrNoBarrierEncryptor`, `*Error{Strategy:"unseal"}`, `ctx.Err()`, and errors from the strategy or the `AEADProvider` |
| Permission | the credential |

**`Unseal` writes**: it claims the blob (a `LoadGeneration` one above both the
blob's and the highest this barrier has held) before the barrier will encrypt,
and usually rotates. Both need a `StatePersister`. A counted failed attempt also
writes its backoff counters through the persister, and keeps the claim when the
loaded blob is the claimed state from before it. An `Unseal` refused before the
claim without a counted failure writes nothing. `SetSealedRootKey` writes only
on an unsealed barrier, and only for a verified blob below the barrier's claim:
it persists the blob with the claimed generation before it adopts it. A
superseded barrier refuses that blob and writes nothing.

### Encrypt at rest

```go
func (b *Barrier) Encrypt(dst, plaintext []byte) ([]byte, error)
func (b *Barrier) EncryptWithEpoch(dst, plaintext []byte) ([]byte, uint64, error)
func (b *Barrier) EncryptWithEpochPinned(dst, plaintext []byte) ([]byte, uint64, error)
func (b *Barrier) EncryptWithContext(dst, plaintext, contextAAD []byte) ([]byte, error)
func (b *Barrier) EncryptWithEpochContext(dst, plaintext, contextAAD []byte) ([]byte, uint64, error)
func (b *Barrier) EncryptWithEpochPinnedContext(dst, plaintext, contextAAD []byte) ([]byte, uint64, error)
```

| | |
|---|---|
| Request | `dst` (may be nil), `plaintext`, and for the `*Context` forms the positional context bytes |
| Response | `[Epoch:8 BE ‖ AlgID:1 ‖ Nonce:N ‖ Ciphertext ‖ Tag:16]`; the `*Epoch*` forms also return the epoch used |
| Errors | `ErrBarrierSealed`, `ErrBarrierSuperseded`, `ErrInvocationLimitExceeded`, `ErrNonceReuse`, `ErrPlaintextTooLarge`, `ErrHardwareMode` (non-empty context on a delegated encryptor with no AAD capability, or one that declares it and failed the probe), `*Error{Strategy:"encrypt"}` (the random source failed); a strategy with its own encryptor can also return that encryptor's errors |
| Permission | none |

The `Pinned` forms seal the frame and register its epoch in-flight under one
lock, closing the window in which a concurrent `Rotate` + `PurgeEpochsBefore`
could drop the DEK of a frame already written into an artifact.

A nil or empty `contextAAD` produces byte-identical, epoch-only AAD, so
`EncryptWithContext(dst, pt, nil)` and `Encrypt(dst, pt)` are interoperable.

### Decrypt at rest

```go
func (b *Barrier) Decrypt(dst, ciphertext []byte) ([]byte, error)
func (b *Barrier) DecryptWithContext(dst, ciphertext, contextAAD []byte) ([]byte, error)
func (b *Barrier) DecryptForEpoch(dst, ciphertext []byte, epoch uint64) ([]byte, error)
func (b *Barrier) DecryptForEpochContext(dst, ciphertext []byte, epoch uint64, contextAAD []byte) ([]byte, error)
```

| | |
|---|---|
| Request | ciphertext, and the exact context bytes used at encrypt time |
| Response | plaintext |
| Errors | `ErrBarrierSealed`, and `ErrDecryptionFailed` for everything else, a short frame included. A strategy with its own encryptor returns that encryptor's errors, except that `DecryptWithContext` and `DecryptForEpochContext` return `ErrHardwareMode` for a non-empty context, before they look at the frame, when the encryptor has no AAD capability (`StrategyNone` has none) or declares it and failed the probe. Without a context, `StrategyNone` returns `ErrCiphertextTooShort` for a short frame and `ErrNoneStrategyEncryptedData` for a frame an encrypting strategy wrote |
| Permission | none |

`ErrDecryptionFailed` is deliberately generic: unknown epoch, authentication
failure, corruption and wrong context all return it, so the error type cannot be
used as an oracle.

The context is not stored in the ciphertext; the caller reproduces it. **Never
retry without the context on failure**: that retry is the vulnerability the
binding exists to prevent.

### Rotate and purge epochs

```go
func (b *Barrier) Rotate(ctx context.Context) (uint64, error)
func (b *Barrier) RotateTo(ctx context.Context, name string) (uint64, error)
func (b *Barrier) PurgeEpochsBefore(ctx context.Context, minEpoch uint64) (int, error)
func (b *Barrier) CurrentEpoch() uint64
func (b *Barrier) ShouldRotateKey() bool
func (b *Barrier) RegisterInFlightEpoch(epoch uint64)
func (b *Barrier) DeregisterInFlightEpoch(epoch uint64)
```

| | |
|---|---|
| `Rotate` response | the new epoch, also when `VerifiedEpochHook` returned an error; 0 with every other error |
| `Rotate` errors | `ErrBarrierSealed`, `ErrBarrierSuperseded`, `ErrHardwareMode`, `ErrNilSealedData`, `ErrNoStatePersister`, `ErrEpochExhausted` (the epoch is already the largest a `uint64` holds; nothing is derived or persisted), `ErrKnownEpochsExhausted` (the barrier tracks `MaxKnownEpochs` epochs; purge first), then a root-key open error, `*KeyDerivationError` or the `AEADProvider`'s own error (building the new epoch's cipher), `*Error{Strategy:"rotate"}` (sealing the new DEK), the error of a state MAC computation that failed and `*StatePersistError{Op:"rotate"}`, in that order; last, once the rotation stands, the error of `VerifiedEpochHook`, wrapped. When a tracker panics after the commit, `Rotate` does not return: the hook is told the epoch and the panic continues |
| `RotateTo` input | `name`: the AEAD of the next epoch, as `SymmetricAlgorithm.String` returns it, e.g. `AES-128-GCM`. With the name of the current AEAD it is `Rotate` |
| `RotateTo` response | that of `Rotate` |
| `RotateTo` errors | first `ErrUnsupportedAlgorithm` (the build has no such AEAD) or `ErrAlgorithmNotFIPSApproved` (FIPS mode does not allow it), on a sealed barrier too; then those of `Rotate`, and right before its root-key open error `ErrInvalidSealedParameters` (the sealed root key records no algorithm and `name` is not the current AEAD; nothing is derived or persisted) |
| `PurgeEpochsBefore` response | the number of epochs dropped |
| `PurgeEpochsBefore` errors | `ErrBarrierSealed`, `ErrBarrierSuperseded`, `ErrHardwareMode`, `ErrPurgeCurrentEpoch` (`minEpoch` above the current epoch), then, only when something would be purged, `ErrNilSealedData`, `ErrNoStatePersister`, a root-key open error, the error of a state MAC computation that failed and `*StatePersistError{Op:"purge"}` |
| Permission | none |

All three persist before committing. After `RotateTo` every earlier epoch stays
readable under its own AEAD, `Algorithm()` returns the new one, and
`Config().Algorithm` returns it too if it was set. `quicraft.Barrier` and `Host`
have no `RotateTo`: call it on the `*seal.Barrier`. See
[Move to another AEAD](user.md#move-to-another-aead).

A sealed root key that records no algorithm, an `HKDFV2` one with an `Algorithm`
of 0, has no place for a second AEAD. `RotateTo` another one is refused until the
algorithm is recorded ([how](user.md#record-the-algorithm-first)). `Rotate`, every
automatic rotation and `RotateTo` with the current name go on.

`PurgeEpochsBefore` never drops the current
epoch or an epoch with a non-zero in-flight refcount, and returns `(0, nil)`
when there is nothing to purge.

`RegisterInFlightEpoch` / `DeregisterInFlightEpoch` are a refcount the snapshot
receive path holds across a transfer.

### Seal

```go
func (b *Barrier) Seal() error
```

Destroys (wipes) the sealed root key and every sealed DEK, drops the AEADs,
clears any delegated encryptor, and resets the context binding to
`ContextBindingUnresolved`. Each dropped `cipher.AEAD` still holds a copy of its
DEK in its key schedule until the GC reclaims it; Go offers no key-wipe API.
Returns `ErrBarrierSealed` when the barrier is not unsealed. For a barrier wired into a host,
host-wide or per-shard, prefer `Host.Close()`, which drains the pipeline before
sealing so the engine does not take an `ErrBarrierSealed` storm.

### Hand the barrier to a host

`quicraft.WithBarrier(b)` (host-wide), `quicraft.WithShardBarriers(fn)`
(per-shard, `fn func(shardID uint64) Barrier`) and `quicraft.WithoutEncryption()`
are `NewHost` options; `*seal.Barrier` satisfies the host's `Barrier`
interface. `WithShardBarriers` combines with either host-wide choice; a `nil`
from the resolver takes the host-wide route, or fails with
`ErrShardBarrierUnresolved` when none was declared. Routing and the LogDB checks
are in [`architecture.md`](architecture.md) and
[`../multi-group-host/api.md`](../multi-group-host/api.md).

### Introspect state and capability

```go
func (b *Barrier) IsInitialized() bool
func (b *Barrier) IsSealed() bool
func (b *Barrier) IsSuperseded() bool
func (b *Barrier) IsHardwareMode() bool
func (b *Barrier) IsPlaintextMode() bool
func (b *Barrier) SupportsContextAAD() bool
func (b *Barrier) ContextBinding() ContextBinding
func (b *Barrier) ContextBindingResolved() bool
func (b *Barrier) LoadGeneration() uint64
func (b *Barrier) Config() BarrierConfig         // as given; RotateTo updates an Algorithm that is set
func (b *Barrier) Algorithm() SymmetricAlgorithm // the software barrier's AEAD for the current epoch, in every mode
func (b *Barrier) InvocationCounter() InvocationCounter
func (b *Barrier) NonceTracker() NonceTrackerProvider
func (b *Barrier) UnsealedC() <-chan struct{}

func (c ContextBinding) Binds() bool
func (c ContextBinding) Resolved() bool // false only for ContextBindingUnresolved
```

`SupportsContextAAD()` is safe to ask at any time and unsafe to remember; see
[`engineering.md`](engineering.md) §2. `IsHardwareMode()` is
true whenever the strategy supplied its own encryptor (`ContextBindingDelegated`,
`ContextBindingUnsupported` and `ContextBindingPlaintext`); `IsPlaintextMode()`
picks out the last. `Algorithm()` names the cipher of new data only on an unsealed
barrier where `IsHardwareMode()` is false.

`UnsealedC()` returns a channel that is closed once the barrier is unsealed, and
is already closed if it is unsealed now. Each sealed period has its own channel:
a waiter that wakes and finds the barrier sealed again calls `UnsealedC` again.

### Root-key access (rare)

```go
func (b *Barrier) RootKey(ctx context.Context) ([]byte, error)
func (b *Barrier) RootKeyProtected(ctx context.Context) (enclave.ByteAccess, error)
func (b *Barrier) StampSealedStateMAC(ctx context.Context, sealed *SealedRootKey) error
func StampSealedStateMACWithRootKey(rootKey []byte, deploymentID uint64, sealed *SealedRootKey) error
```

`RootKeyProtected` is the form to prefer. It returns a frozen enclave that
`Destroy` wipes: a key to read and destroy, not a buffer to edit, so a write
through a slice retained past the borrow faults instead of silently rewriting
the caller's copy. Only the caller's copy is at stake, because each call
decrypts into a fresh enclave. **Do not zero the borrowed bytes yourself before
`Destroy`**: that is a write to a read-only region and faults; `Destroy` is the
release. `RootKey` returns an ordinary slice the caller must zero itself.
Both return `ErrBarrierSealed` on a sealed barrier and `ErrNoRootKeyAvailable`
in no-encryption mode.

`StampSealedStateMAC` returns `ErrNilSealedData` for a nil `sealed`,
`ErrBarrierSealed` on a sealed barrier and `ErrNoRootKeyAvailable` in
no-encryption mode. `StampSealedStateMACWithRootKey` returns
`ErrNilSealedData` for a nil `sealed` and `ErrNoRootKeyAvailable` for an empty
`rootKey`. Both also return the error of a MAC computation that failed.

Both check `sealed.Parameters` before they use the key. An unknown name is an
`*UnsupportedParameterError`, and `Parameters` in an `HKDFV2` blob is
`ErrInvalidSealedParameters`. Both judge the record of an `HKDFV3` blob as
`SetSealedRootKey` does, so a blob with the strategy `none`, or with an `Algorithm` its record does
not name last, is `ErrInvalidSealedParameters` too. For an `HKDFV3` blob without `Parameters`,
`StampSealedStateMAC` fills in the barrier's own, for the epochs in
`sealed.KnownEpochs`. `Parameters` that are set are compared by what they say for
each of those epochs and are stamped as given: an entry may start at an epoch the
blob does not name. Those that name another algorithm for one of the epochs, or
start at epoch 0 where the barrier's do not, are refused with
`ErrInvalidSealedParameters`.

An `HKDFV2` blob means its `Algorithm` for every epoch in `KnownEpochs`, and is
refused with the same error when the barrier has other algorithms for one of
them. `StampSealedStateMAC` writes the barrier's current algorithm into a blob
whose `Algorithm` is 0 when the barrier's own sealed root key records one. When
that records none either, the blob keeps the 0: nothing has proven that the
configured algorithm is the one the data was written with.

Both functions refuse a blob of either version that names an epoch 0 in
`KnownEpochs` with `ErrInvalidSealedParameters`.

The barrier's algorithms for an epoch are those of the cipher it keeps for it,
also when a live reload left the epoch out of its record. An epoch above the
current one has those of the record's last entry, as `Rotate` gives it. For any
other epoch the barrier has neither a record nor a cipher, and
`StampSealedStateMAC` refuses a blob that names one with
`ErrInvalidSealedParameters`.

`StampSealedStateMACWithRootKey` has no barrier to ask: it refuses an `HKDFV3`
blob without `Parameters` with `ErrInvalidSealedParameters`, and neither compares
an `HKDFV2` blob nor fills in its `Algorithm`. Neither function changes a blob it
refuses.

`RootKey`, `RootKeyProtected` and `StampSealedStateMAC` open the sealed root key,
and `ctx` bounds that open: go-enclave hands
it to the process sealer's provider, which may block. A context that has ended
fails the call with an error matching both `enclave.ErrOpenFailed` and
`ctx.Err()`.

### Interfaces you implement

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
```

Implementer obligations:

- Every method takes a `context.Context` where it may block on an external
  device, and `Credentials` by value.
- `Credentials.Secret` is an `enclave.Sealed` (built by
  `NewCredentials`, which wipes the caller's slice). The caller owns it; a
  strategy opens it, uses the plaintext and destroys the opened copy, and never
  destroys the credential itself. Each strategy interprets it differently: the
  software strategy as an Argon2id or PBKDF2 passphrase, TPM2 possibly as an
  authorization value, cloud KMS typically ignoring it in favour of ambient
  credentials.
- `UnsealRootKey` returns a slice the caller owns and must zero.
- A strategy may also implement `ProtectedSealingStrategy` to take and return
  the root key in locked memory; see
  [`../shamir-primitive/api.md`](../shamir-primitive/api.md#go-api-the-protected-sealing-pair).
- `Close` must be idempotent.
- **`BarrierEncryptor` returning `(nil, nil)` is correct and intended.** It
  means "I seal only the root key; the barrier derives epoch DEKs and does all
  bulk encryption itself." `SoftwareStrategy` returns it. `NoneStrategy` does
  not: it returns a non-nil pass-through encryptor, which adds an 8-byte zero
  epoch prefix and encrypts nothing, and a strategy with the ID
  `StrategyNone` that returns nil is refused by `Unseal` with
  `ErrNoBarrierEncryptor`. A non-nil return delegates the entire data path;
  see [`architecture.md`](architecture.md).
- `Available()` is a startup diagnostic, not an auto-selection mechanism. There
  is no default strategy and no preference order anywhere in `pkg/seal`;
  selection is always explicit at barrier or tenant setup.

```go
type SymmetricEncrypter interface {
    Encrypt(plaintext []byte) ([]byte, error)
    Decrypt(ciphertext []byte) ([]byte, error)
}

type AADSymmetricEncrypter interface {   // OPTIONAL: a promise, not a convenience
    SymmetricEncrypter
    EncryptWithAAD(plaintext, aad []byte) ([]byte, error)
    DecryptWithAAD(ciphertext, aad []byte) ([]byte, error)
}
```

**Implement `AADSymmetricEncrypter` only if the `aad` bytes are authenticated
end to end** such that `DecryptWithAAD` fails when a different `aad` is
supplied. An encryptor that cannot bind AAD must implement **only**
`SymmetricEncrypter`; the barrier then refuses a non-empty context with
`ErrHardwareMode` (loudly, at the write) and `RequireContextAAD` refuses the
deployment at setup. The declaration is verified behaviourally at `Initialize`
and `Unseal`.

**A snapshot frame sealed through a delegated encryptor may be at most 65,792
bytes long** (a full 64 KiB plaintext chunk plus 256), whatever the length of
the chunk it seals. The snapshot reader refuses a longer frame before reading
it, so a save whose frame exceeds the limit fails with an encrypt error, and
publishes and records nothing, instead of recording a snapshot that could never
be recovered. The limit is a fixed size, not a surplus per chunk: a snapshot
smaller than one chunk does not reveal an encryptor whose overhead exceeds 256
bytes, because its one short frame stays under the limit and it saves and
recovers; a snapshot of a full chunk or more fails.

```go
type AEADProvider interface {
    NewAEAD(alg SymmetricAlgorithm, key []byte) (cipher.AEAD, error)
}
type StatePersister func(*SealedRootKey) error
```

`StatePersister`'s four-point contract is in
[`engineering.md`](engineering.md) §5 and must be read before writing one.

### Strategies shipped here

```go
const StrategyPassphrase StrategyID = "passphrase"
const StrategyNone       StrategyID = "none"

func NewSoftwareStrategy(ctx context.Context, passphrase []byte) (*SoftwareStrategy, error)
func NewSoftwareStrategyFIPS(ctx context.Context, passphrase []byte, iterations int) (*SoftwareStrategy, error)
func NewSoftwareStrategyWithParams(ctx context.Context, passphrase []byte, time, memory uint32, threads uint8) (*SoftwareStrategy, error)
func NewDeferredSoftwareStrategy() *SoftwareStrategy
func NewDeferredSoftwareStrategyWithParams(version KDFVersion, params KDFParams) (*SoftwareStrategy, error)
func NewNoneStrategy() *NoneStrategy

func (s *SoftwareStrategy) KDFVersion() KDFVersion  // which algorithm
func (s *SoftwareStrategy) KDFParams() KDFParams    // which work factor
func (s *SoftwareStrategy) DeferredPassphrase() bool
```

- The three bound constructors take a `context.Context` because they seal a
  copy of the passphrase into a `Sealed`, which go-enclave may hand to a
  blocking provider. The deferred constructors hold no passphrase and take none.
- `NewSoftwareStrategy` auto-selects the KDF from `FIPSEnabled()`.
- `NewSoftwareStrategyWithParams` names Argon2id explicitly and is refused with
  `ErrKDFNotFIPSApproved` in FIPS mode; in a `-tags fips` build it exists and
  compiles but cannot succeed, answering `ErrKDFUnsupportedVersion`.
- `NewDeferredSoftwareStrategy` takes no passphrase at construction and reads it
  from `Credentials.Secret` at seal/unseal time, for flows where the strategy is
  built before an operator has supplied anything. It derives with the defaults.
- `NewDeferredSoftwareStrategyWithParams` is that constructor with an explicit
  work factor, and the only way to get both deferred binding and a tuned work
  factor.
- Sealed format (`SealedRootKey.Ciphertext`):
  `[KDFSalt:32 ‖ Nonce:12 ‖ EncryptedRootKey ‖ Tag:16]`.

**Preserving a work factor across a strategy replacement.** `KDFParams()` reads
the factor off the strategy in hand; `NewDeferredSoftwareStrategyWithParams`
carries it into the replacement. They are designed to compose in one line, with
no branch on the algorithm:

```go
replacement, err := seal.NewDeferredSoftwareStrategyWithParams(old.KDFVersion(), old.KDFParams())
```

This is not optional hardening. **A sealed blob records the KDF version byte and
never the params**, so a blob sealed at a non-default factor can only be unsealed
by a strategy carrying the same factor; the live strategy object is the only
place that number exists. A replacement built at the defaults silently moves a
hardened deployment toward the weaker setting, on the credential that wraps the
root key. Taking `(version, params)` together, rather than mirroring the bound
constructors' split signatures, stops a caller that is merely copying settings
from picking the wrong algorithm and failing on the FIPS leg only.

**`tpm2`, `pkcs11`, `awskms`, `gcpkms`, `azurekv` and `vault` are go-xkms's;
`shamir` is go-qrdb's.** This repository defines the `StrategyID` type and
exactly two values.

### Algorithms and helpers

```go
func SelectOptimalAlgorithm(isHardwareBacked bool) SymmetricAlgorithm // always AlgAES256GCM
func SymmetricAlgorithmByName(name string) (SymmetricAlgorithm, error) // exact name; ErrUnsupportedAlgorithm
func HasAESNI() bool
func FIPSEnabled() bool
func DeriveKey(passphrase, salt []byte, version KDFVersion, params KDFParams) ([]byte, error)
func DefaultKDFVersion() KDFVersion
func DefaultKDFParams() KDFParams
func DefaultFIPSKDFParams() KDFParams
func NewInvocationCounter(enabled bool, limit int64, rotationThreshold float64) *InMemoryInvocationCounter
func NewNonceTracker(enabled bool) *InMemoryNonceTracker
func NewSoftwareAEADProvider() *SoftwareAEADProvider
func BoolPtr(v bool) *bool
func AllowWeakKDFParams() func() // test-only: panics outside a test binary

func (a SymmetricAlgorithm) KeySize() int
func (a SymmetricAlgorithm) NonceSize() int
func (a SymmetricAlgorithm) MaxPlaintextSize() uint64
func (a SymmetricAlgorithm) Valid() bool

const DefaultInvocationLimit int64 = 1 << 32
const DefaultRotationThreshold float64 = 95.0
const DefaultMaxTrackedNonces int64 = 4 << 20
const NonceSize = 12
```

`*InMemoryInvocationCounter` implements `InvocationCounter`, and
`*InMemoryNonceTracker` implements `NonceTrackerProvider`:

```go
type InvocationCounter interface {
    Increment() error
    Count() int64
    Limit() int64
    Seed(count int64)
    ShouldRotate() bool
    GetRotationThreshold() float64
    GetUsagePercentage() float64
    Reset() error
    IsEnabled() bool
    Close() error
}

type NonceTrackerProvider interface {
    CheckAndRecordNonce(nonce []byte) error
    Contains(nonce []byte) bool
    Count() int
    Clear() error
    IsEnabled() bool
    SetEnabled(enabled bool)
    Close() error
}

func (nt *InMemoryNonceTracker) SetMaxTrackedNonces(max int64)
func (nt *InMemoryNonceTracker) MaxTrackedNonces() int64
func (nt *InMemoryNonceTracker) Saturated() bool
```

A saturated tracker admits no new nonces and still rejects a repeat of one it
holds. The sentinel and typed errors of the package are listed in
[`engineering.md`](engineering.md) §3, and the configuration fields in §4.

| Algorithm | ID | Key | Nonce | Default of a new barrier |
|---|---|---|---|---|
| `AlgAES128GCM` | 0x01 | 16 | 12 | no |
| `AlgAES192GCM` | 0x02 | 24 | 12 | no |
| `AlgAES256GCM` | 0x03 | 32 | 12 | yes, on every CPU |
| `AlgChaCha20Poly1305` | 0x04 | 32 | 12 | no (absent in a FIPS build) |
| `AlgXChaCha20Poly1305` | 0x05 | 32 | 24 | no (absent in a FIPS build) |

The default applies to a new barrier whose `BarrierConfig.Algorithm` is unset. A
barrier that loads a sealed root key with `Algorithm` unset adopts the recorded
algorithm instead. FIPS mode refuses a recorded ChaCha20-Poly1305 or
XChaCha20-Poly1305 with `ErrAlgorithmNotFIPSApproved`, and a FIPS build with
`ErrUnsupportedAlgorithm`.

## Versioning and deprecation

- **Ciphertext frame**: no version discriminator, and none is needed: the epoch
  and `algID` are in the header. Module-generated and caller-supplied nonces
  produce the same frame layout, which `legacy_format_test.go` checks against
  checked-in bytes.
- **`SealedRootKey.Version`**: the sealed-blob format version.
- **`HKDFVersion`**: `HKDFV3` is the current form and has `Parameters`.
  `HKDFV2`, the form of builds up to v1.0.0-rc.2, has none; it is read, and the
  first unseal with a `StatePersister` writes the blob as `HKDFV3` when the
  strategy gives the barrier a software epoch key and the blob records an
  `Algorithm`. A blob with an `Algorithm` of 0 keeps its form and its 0, also
  through a rotation and a purge, and refuses `RotateTo` another AEAD. A delegated barrier leaves the form as it is,
  and the marker of the strategy `none` is always `HKDFV2`. Once a barrier has
  written `HKDFV3`, a live reload of the same load generation in the earlier form
  does not take it back. Every other
  value is refused with `ErrUnsupportedHKDFVersion`, and so is `HKDFV3` by a
  build up to v1.0.0-rc.2.
- **`StateMAC` covered-field encoding**: version byte `3` for an `HKDFV3` blob and
  `2` for an `HKDFV2` one. Only the one `HKDFVersion` selects is computed. A tag
  over another field set, or no tag, is refused with
  `ErrSealedStateUnauthenticated`.
- **`KDFVersion`**: `KDFArgon2id` (1) and `KDFPbkdf2SHA256` (2). Both identifiers
  stay defined in every build because they appear in data already on disk.
- **Aliases**: `EpochBarrier`, `NewEpochBarrier` and `MustNewEpochBarrier` are
  supported, not legacy names.
- A signature change to `SealingStrategy`, `SymmetricEncrypter` or
  `AADSymmetricEncrypter` breaks go-xkms and go-qrdb implementations. Sequence
  such changes bottom-up.
