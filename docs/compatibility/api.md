# Compatibility and upgrades: API

> **Status: NORMATIVE** · Scope: go-quicraft, all persisted and wire formats ·
> Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

## Transport coverage

go-quicraft is a library, and the Go API is the only API. Compatibility is a
policy, not a capability: it adds no call of its own. This file lists what the
policy requires of an embedder's own types, and the errors each version check
returns.

| Transport | This feature |
|---|---|
| Embedded Go | the interface requirements and error values below |
| REST, gRPC, QUIC method, MCP, Unix socket | none: this library serves no request API. The QUIC transport carries Raft traffic only, versioned as in [engineering.md](engineering.md#version-discriminators). |

## Interface requirements for embedders

These are satisfied structurally, so a type check alone will not catch a type
that misses them.

### `waldb.FS` requires `Rename`

Any `waldb.FS` (test doubles, instrumented or fault-injecting filesystems)
provides `OpenFile`, `Open`, `MkdirAll`, `ReadDir`, `Stat`, `Remove` and
`Rename` (`pkg/logdb/waldb/fs.go`). `Rename` is required because the
`WALFORMAT` marker is published by writing a temporary file, fsyncing it and
renaming it into place; an in-place fallback would restore the torn state the
rename removes. Delegate to `os.Rename` or model its atomicity.

### Barriers given to `waldb` report `ContextBindingResolved() bool`

`waldb` asserts an unexported interface on the dynamic type of the barrier
passed to `waldb.WithBarrier`. A barrier missing the method compiles and fails
at `Open` with `waldb.ErrBarrierContextBindingUnreportable`.

The method reports whether `SupportsContextAAD()` is currently an answer: true
once the barrier is unsealed with its encryptor installed, false while it is
sealed or uninitialised. The WAL resolves the capability once and writes every
record against it, so it must tell "cannot bind" from "cannot say yet".
`*seal.Barrier` implements it.

### `seal.ContextBinding`'s zero value is `ContextBindingUnresolved`

| Constant | Value | Meaning |
|---|---|---|
| `ContextBindingUnresolved` | 0 | no answer yet: sealed or uninitialised. `Binds()` is false |
| `ContextBindingBarrier` | 1 | the barrier folds the caller's context into its own AEAD's AAD |
| `ContextBindingDelegated` | 2 | a delegated hardware or KMS encryptor owns the binding |
| `ContextBindingUnsupported` | 3 | the encryptor cannot bind context |
| `ContextBindingPlaintext` | 4 | not encrypting |

Compare against the named constants and never persist or transmit the numeric
value. A barrier can legitimately start sealed and be unsealed later, so any
consumer that caches the capability re-asks after `Unseal`.

### Custom `Barrier`s implement `EncryptWithEpochPinnedContext` and take a context

Sealing a snapshot frame and pinning its epoch must happen under one lock;
otherwise `Rotate` plus `PurgeEpochsBefore` could drop the DEK of a frame about
to be persisted. There is no fallback for a barrier without it.

`Rotate(ctx context.Context) (uint64, error)` and
`PurgeEpochsBefore(ctx context.Context, minEpoch uint64) (int, error)` on the
`quicraft.Barrier` interface take a leading context, which a key provider that
blocks honours.

### `seal.NewBarrier` returns `(*Barrier, error)`

An invalid configuration (unknown algorithm, non-approved cipher under FIPS
mode) is an error, never a panic, because such configurations come from files,
API requests and per-tenant settings.

| Constructor | Returns | Use when |
|---|---|---|
| `seal.NewBarrier(cfg)` | `(*Barrier, error)` | configuration assembled at run time |
| `seal.MustNewBarrier(cfg)` | `*Barrier`, panics | configuration from compile-time constants |
| `seal.NewEpochBarrier` / `seal.MustNewEpochBarrier` | aliases | the same functions under the epoch-barrier name |

## Testing against the next wire version

`quicraft.WithNextWireWindow()` starts a host on the wire window the next build
will run: current version `proto.WireVersion+1`, with this build's version as
previous, for both the batch and the frame header. Hosts on it interoperate
with hosts on this build until a shard of them commits the switch to the next
version; after that a host on this build's window refuses their traffic with a
`*WireVersionMismatchError` naming the sending peer and its version. An
embedder uses it to test a mixed-version cluster and that refusal in its own
test suite. No version constant changes.

The option is for test binaries only: in any other binary `NewHost` returns
`*NextWireWindowOutsideTestError` (`errors.Is` `ErrNextWireWindowOutsideTest`)
before it touches the disk.

## Errors the version checks return

Every one is fatal for the operation that returns it; the transport may still
dial a refused peer again. The remedy for each
format error is in [user.md](user.md#troubleshooting); for an error that
follows an upgrade across a wipe boundary, see the
[upgrade path](user.md#upgrade-path).

| Error | Package | Returned when |
|---|---|---|
| `ErrUnsupportedVersion` | `pkg/proto` | a `MessageBatch` or `SnapshotChunk` carries a `BinVer` outside the receiver's window, or a restored `Membership.WireVersion` is outside it, or an `UpdateWireVersion` change is outside it or below the shard's committed version; on the apply path the replica stops the shard |
| `*UnsupportedMembershipVersionError` | `pkg/proto` | a persisted `Membership` section's version byte is outside the decoder's accept set; matches `ErrUnsupportedVersion` |
| `ErrBufferTooSmall` | `pkg/proto` | a `ConfigChange` payload is cut short |
| `ErrUnsupportedMembershipVersion` | `pkg/logdb/waldb` | the membership section of a WAL snapshot record carries a version outside the accept set |
| `ErrWALFormatUnsupportedVersion` (`*WALFormatVersionError`) | `pkg/logdb/waldb` | the `WALFORMAT` marker records a version outside the accept set |
| `ErrWALFormatMalformed` | `pkg/logdb/waldb` | the marker cannot be parsed |
| `ErrWALFormatMissing` | `pkg/logdb/waldb` | segments exist with no marker |
| `ErrUnknownPayloadType` | `pkg/logdb/waldb` | a record's payload-type byte is retired or unknown, or the WAL is encrypted and was opened with no barrier |
| `ErrTruncatedSnapshotRecord` | `pkg/logdb/waldb` | a snapshot record is cut short or malformed: its header, file path or membership section (at least 82 bytes) does not fit the record, or bytes are left over |
| `ErrBarrierContextBindingUnreportable` | `pkg/logdb/waldb` | the barrier lacks `ContextBindingResolved()` |
| `ErrSnapshotCorrupt` | `pkg` | a `snapshot.meta` lacks `DataLen`/`DataHash`, an at-rest snapshot is truncated to nothing, or an artifact hash mismatches |
| `*SnapshotArtifactError` | `pkg` | an imported artifact has a format version, magic, compression or header this build cannot read, or its trailer is missing, truncated or mismatched |
| `ErrSealedStateUnauthenticated` | `pkg/seal` | a sealed root key has no state MAC, or one that does not verify |
| `*AlgorithmMismatchError` | `pkg/seal` | a sealed root key's `Algorithm` disagrees with the barrier configuration |
| `ErrKDFUnsupportedVersion` | `pkg/seal` | a passphrase-sealed root key carries no KDF version byte, or one naming no known KDF; or a `-tags fips` build reads a key sealed under Argon2id |
| `ErrStrategyMismatch` | `pkg/seal` | a sealed root key's `Strategy` is empty or names another strategy |
| `ErrUnsupportedHKDFVersion` | `pkg/seal` | a sealed root key's `HKDFVersion` is neither `HKDFV2` nor `HKDFV3` |
| `ErrInvalidSealedParameters` | `pkg/seal` | a sealed root key's record of algorithms is missing from an `HKDFV3` one, present in an `HKDFV2` one, or does not fit its epochs; or the record of the derivation in a passphrase-sealed root key's `Metadata` is malformed |
| `ErrKDFExcessiveParams` | `pkg/seal` | a passphrase-sealed root key names costs above the ceiling; `ErrKDFWeakParams` is the answer below the floor |
| `*UnsupportedParameterError` | `pkg/seal` | a sealed root key names an AEAD, a key derivation, a MAC or a hash this build does not have; matches `ErrUnsupportedAlgorithm` |
| `*WireVersionMismatchError` | `pkg` | logged, not returned to a caller: a peer's versions are outside this host's window; matches `proto.ErrUnsupportedVersion` |
| `*ImportWireVersionError` | `pkg` | an imported artifact's membership carries a wire version outside this host's window |
| `ErrMemberIdentityRequired` | `pkg` | a member is added without an identity on a host that has a transport, or a `WithIdentity` form is given an empty one |
| `ErrDuplicateMemberIdentity` | `pkg` | an add would bind an identity that another member of the shard holds. For the same fault `StartShard` returns `*InvalidMemberError` and `ImportSnapshot` returns `*ImportMembershipInvalidError` |
| `*InvalidMemberError` | `pkg` | a member argument is invalid; from `StartShard` this includes member identities that are incomplete, inconsistent or bound twice |
| `ErrNextWireWindowOutsideTest` (`*NextWireWindowOutsideTestError`) | `pkg` | `NewHost` is given `WithNextWireWindow` in a binary that is not a test binary |

## Versioning and deprecation

- The exported Go API carries no compatibility promise between minor versions
  before 1.1.0 ([architecture.md](architecture.md#stability-guarantee)). A
  removal, a signature change, or a run-time behaviour change a caller can
  observe is listed in the CHANGELOG under BREAKING.
- Before 1.1.0 there is no deprecation window: a deprecated alias lives at most
  until the next minor version. From v1.1.0 a name is deprecated at least two
  MINOR releases before the MAJOR that removes it
  ([architecture.md](architecture.md#from-v110)).
- Every format version constant follows the
  [format versioning rule](architecture.md#format-versioning).
  An embedder compares against `proto.WireVersion` and
  `proto.PreviousWireVersion`. Of the persisted formats only the sealed root
  key exports version constants: `seal.HKDFV2`, `seal.HKDFV3`,
  `seal.KDFArgon2id` and `seal.KDFPbkdf2SHA256`.
- `Membership.WireVersion` reports the shard's committed wire version (zero:
  never switched, read as the previous version). The host moves it on its
  own; there is no API to propose `UpdateWireVersion`, and nothing for an
  embedder to call during a rolling upgrade.
