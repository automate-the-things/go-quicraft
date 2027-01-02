# Seal and barrier: usage

> **Status: NORMATIVE** · Scope: go-quicraft `pkg/seal` · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

This page is for someone embedding go-quicraft and turning on at-rest
encryption. `NewHost` makes you choose: pass `WithBarrier` (and, for per-shard
keys, `WithShardBarriers`) to encrypt WAL records and snapshots, or
`WithoutEncryption` to declare that they are plaintext. With none of the three
it fails with `ErrAtRestEncryptionUnspecified`; with both `WithBarrier` and
`WithoutEncryption` it fails with `ErrAtRestEncryptionConflict`.

## Before you start

You are making two independent decisions, and they compose freely.

| Decision | Seam | If you do nothing |
|---|---|---|
| Where the sealed blob is stored | `BarrierConfig.StatePersister` | nothing is stored; you must persist `SealedRootKeyData()` yourself, and the barrier stops encrypting after its first restart |
| What protects the root key inside it | `SealingStrategy` | nothing is selected for you; there is no default strategy. Pick `passphrase` or `none` explicitly, or inject a hardware strategy |

You also need:

- Go 1.27.5 or later, and the module:
  `go get github.com/jeremyhahn/go-quicraft/pkg@v1.0.0-rc.2`.
- An `RLIMIT_MEMLOCK` large enough for the protected key buffers. Containers
  often ship with a small default.
  `ulimit -l` in the shell that starts the process shows the limit in KiB. Under
  systemd set `LimitMEMLOCK=` in the unit's `[Service]` section; with Docker pass
  `--ulimit memlock=BYTES:BYTES`. Restart the process afterwards: a running
  process keeps its old limit.

## Choose the algorithm

`DefaultBarrierConfig` leaves `Algorithm` unset. A new barrier then uses
AES-256-GCM on every machine, and `Initialize` records it in
`SealedRootKey.Algorithm`. A barrier that loads a sealed root key uses the
recorded algorithm, so a data directory stays readable on another host.

To encrypt new data with another algorithm, set it before `Initialize`:

```go
cfg := seal.DefaultBarrierConfig(deploymentID)
cfg.Algorithm = seal.AlgChaCha20Poly1305
```

`seal.SymmetricAlgorithmByName("ChaCha20-Poly1305")` finds the same value from a
name in a settings file.

The algorithm is part of the key derivation, so the setting cannot change it for
an existing data directory; [`RotateTo`](#move-to-another-aead) does, for what is
written from then on. `SetSealedRootKey` refuses a set `Algorithm` that differs
from the recorded one with `*AlgorithmMismatchError`, which names both. A sealed root key that
records no algorithm loads only with `Algorithm` set to the one its data was
written with; with none set it is refused with `ErrUnsupportedAlgorithm`. The
marker of the strategy `none` holds no key and loads either way.

The sealed root key also names the algorithms of every epoch and of the MAC over
it, in `SealedRootKey.Parameters`. The barrier writes that record itself, and a
name the build does not have is refused with `*UnsupportedParameterError` before
any key is used. If your code copies a sealed root key field by field, copy
`Parameters` too.

A directory written by v1.0.0-rc.2 opens as it is. Whether its sealed root key
takes the new form depends on the strategy and the `StatePersister`:

| Barrier | `HKDFVersion` after the first unseal |
|---|---|
| the strategy gives it a software epoch key, with a `StatePersister` | `HKDFV3`, written by that unseal |
| the same, but the sealed root key records no algorithm | `HKDFV2`, as stored |
| the same without a `StatePersister` | `HKDFV2`, as stored |
| delegated: a hardware strategy encrypts for it | `HKDFV2`, as stored |
| the plaintext marker of the strategy `none` | `HKDFV2`, always |

A sealed root key that records no algorithm keeps its form through rotations and
purges too. The unseal succeeds with a wrong `Algorithm`, and only reading data
shows the mistake. The sealed root key does not record the wrong value, so set
the right one and load it again. What the barrier encrypted in between opens only
under the wrong one. Such a sealed root key cannot name a second AEAD, so
[record the algorithm](#record-the-algorithm-first) before you move to another.

A build up to v1.0.0-rc.2 refuses `HKDFV3` with `ErrUnsupportedHKDFVersion`, so
keep a verified backup if you may have to go back.

`barrier.Algorithm()` returns the software barrier's algorithm for the current
epoch. `barrier.Config().Algorithm` is what you set, or the new one after a
`RotateTo`, and stays unset when you set nothing.

`Algorithm()` returns a value even when the barrier does not encrypt with it.
Before you report it as active, check the mode of the unsealed barrier:

| `IsHardwareMode()` | `IsPlaintextMode()` | What the barrier writes |
|---|---|---|
| false | false | ciphertext under `Algorithm()` |
| true | false | the output of a delegated encryptor, which chooses its own cipher; the barrier does not know which |
| true | true | plaintext (strategy `none`) |

Both are false while the barrier is sealed, whatever the strategy, so ask after
`Initialize` or `Unseal`.

## Minimal correct setup

The fsync sequence in the persister is the point of this example, not
decoration. Returning `nil` from a persister promises the barrier that a crash
on the next instruction still leaves the blob readable.

```go
package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"os"
	"path/filepath"

	"github.com/jeremyhahn/go-enclave"
	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/seal"
)

// blobPath is wherever your deployment keeps the sealed root key.
const blobPath = "<data-dir>/sealed-root-key.json"

func persistSealedState(s *seal.SealedRootKey) error {
	blob, err := json.Marshal(s)
	if err != nil {
		return err
	}
	dir := filepath.Dir(blobPath)
	tmp, err := os.CreateTemp(dir, ".sealed-root-key-*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(blob); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Chmod(0o600); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil { // the file's bytes
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), blobPath); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync() // the rename itself
}

func main() {
	ctx := context.Background()

	cfg := seal.DefaultBarrierConfig(deploymentID)
	cfg.StatePersister = persistSealedState
	cfg.RequireContextAAD = true
	// cfg.MinEpoch = protectedCurrentEpoch // see "Set MinEpoch" below
	// cfg.RequireFIPS = true             // if you need FIPS

	barrier, err := seal.NewBarrier(cfg)
	if err != nil {
		log.Fatal(err)
	}

	passphrase := readPassphrase() // []byte you can wipe; see below
	strategy, err := seal.NewSoftwareStrategy(ctx, passphrase)
	if err != nil {
		log.Fatal(err)
	}
	defer strategy.Close()
	enclave.Wipe(passphrase) // the strategy holds its own protected copy
	creds := seal.Credentials{} // ignored by a strategy bound at construction

	blob, err := os.ReadFile(blobPath)
	switch {
	case errors.Is(err, os.ErrNotExist):
		// First boot only if your independent epoch record (see "Set MinEpoch")
		// also says so. Initialize never reads MinEpoch: it creates a new root
		// key that cannot decrypt an existing log or snapshot, so a blob missing
		// on a node that has run before means recovering the sealed state that
		// matches its data, not initializing.
		if protectedCurrentEpoch != 0 {
			log.Fatal("sealed state missing on a node that has run: recover it")
		}
		// Initialize does NOT call StatePersister.
		if err := barrier.Initialize(ctx, strategy, creds); err != nil {
			log.Fatal(err)
		}
		if err := persistSealedState(barrier.SealedRootKeyData()); err != nil {
			log.Fatal(err)
		}
		// Record the first epoch durably before the host writes anything:
		// from here on, a missing blob is a lost one and not a first boot.
		if err := raise(barrier.CurrentEpoch()); err != nil {
			log.Fatal(err)
		}
	case err != nil:
		log.Fatal(err)
	default:
		if protectedCurrentEpoch == 0 {
			log.Fatal("sealed state without an epoch record")
		}
		sealed := new(seal.SealedRootKey)
		if err := json.Unmarshal(blob, sealed); err != nil {
			log.Fatal(err)
		}
		if err := barrier.SetSealedRootKey(sealed); err != nil {
			log.Fatal(err)
		}
		if err := barrier.Unseal(ctx, strategy, creds); err != nil {
			log.Fatal(err)
		}
	}

	if !barrier.SupportsContextAAD() {
		log.Fatal("barrier cannot authenticate positional context")
	}

	host, err := quicraft.NewHost(hostCfg, quicraft.WithBarrier(barrier)) // hostCfg: see multi-group-host/user.md
	if err != nil {
		log.Fatal(err)
	}
	defer host.Close() // seals the barrier; the strategy is closed by the defer above
	// ...
}
```

`deploymentID`, `readPassphrase`, `hostCfg`, `protectedCurrentEpoch` and `raise`
are yours to supply. `protectedCurrentEpoch` is the epoch your independent
record holds, zero before the first boot, and `raise` writes a higher epoch to
that record and returns only once the write is durable. If you keep no such
record, leave out the two checks and the `raise` call; the missing blob alone
then cannot tell a first boot from a lost one.

A first boot that stops between the blob and the record leaves a blob beside a
record of zero, and the next start refuses. The host had not started, so
nothing is encrypted under that key: when the node's data directories hold no
log and no snapshot, delete the blob and start again. When they do hold data,
the record is what was lost: keep the blob and restore the record.

The persist and restart path of this block is compiled and run as
`ExampleBarrier_SetSealedRootKey` in `pkg/seal/example_persist_test.go`: a
barrier is initialized and its `SealedRootKeyData` written as JSON, a value is
encrypted and the barrier sealed, then a new barrier reads the JSON back,
calls `SetSealedRootKey` and `Unseal` with a strategy from the same passphrase,
and decrypts the value. A strategy from a different passphrase makes `Unseal`
return an `*UnsealError` and leaves the barrier sealed.

To move the blob somewhere other than a file (a Raft-backed KV store, a database
row, a KMS entry), replace the body of `persistSealedState` and the
`os.ReadFile`. Nothing else changes.

**On the passphrase**: it is a `[]byte` rather than a `string` so you can wipe
it. The strategy copies it into protected memory and leaves your slice to you. Reading it from an environment variable defeats that, because the
value is already an immutable string in the process. Read it from a pipe, a
prompt, or an agent socket if the distinction matters to you. A strategy bound
at construction ignores `Credentials`; the deferred form reads
`Credentials.Secret` per call, which is an `enclave.Sealed` built with
`seal.NewCredentials(ctx, secret)`. That call moves the secret into protected memory
and wipes the slice it was given; you destroy the credential when you are done.

## Recover from a failed first boot

If something after `Initialize` fails (for example, distributing key shares)
and you cannot complete the bootstrap, roll the barrier back instead of building
a new one:

```go
if err := barrier.Seal(); err != nil {
	return err
}
if err := barrier.Reset(); err != nil {
	return err // ErrResetNotFirstBoot if this was not a fresh Initialize
}
// Delete any blob you already persisted, and set your epoch record back to
// zero if this boot raised it (nothing was written under the discarded key),
// then Initialize again.
```

`barrier.Reset` only works on a first boot: a key this process created with
`Initialize`, with no blob loaded since and no rotation. It never touches what
you persisted, and the next `Initialize` creates an unrelated root key, so
anything encrypted under the discarded one is unreadable.

## Wire the barrier into a Host

```go
// One barrier for every shard on this host (the usual case):
host, err := quicraft.NewHost(cfg, quicraft.WithBarrier(barrier))
if err != nil {
    return err
}
```

Or per-shard barriers, for a separate snapshot key per shard. The default write-ahead log
keeps one key, so the host-wide barrier goes alongside the resolver and encrypts
every shard's log records. `barriers` is your own `map[uint64]*seal.Barrier`:

```go
host, err := quicraft.NewHost(cfg,
    quicraft.WithBarrier(barrier),
    quicraft.WithShardBarriers(func(shardID uint64) quicraft.Barrier {
        if b, ok := barriers[shardID]; ok {
            return b
        }
        return nil // the host-wide route: the WithBarrier barrier
    }),
)
if err != nil {
    return err // ErrShardBarriersPlaintextWAL without WithBarrier on the default write-ahead log
}
```

Per-tenant log keys as well need a multiplexing LogDB that keeps a log per
barrier, supplied through `WithLogDB`; `WithBarrier` is then optional. Check
the error `NewHost` returns in every case: with `WithShardBarriers` alone over
the default write-ahead log it returns `ErrShardBarriersPlaintextWAL` and a nil
host before any shard starts. Both outcomes are pinned by
`TestNewHost_ShardBarriersWithoutHostBarrierRefused` and
`TestNewHost_ShardBarriersWithHostBarrierAccepted` in
`pkg/host_shard_barrier_test.go`.

`WithShardBarriers` is independent of the host-wide choice. A shard with its own
barrier has its snapshots written under it, encrypted only when that barrier's
strategy encrypts (a barrier built on `NoneStrategy` encrypts nothing). Its log records are under that
barrier only on a multiplexing LogDB supplied through `WithLogDB` that keeps a
log per barrier: the default write-ahead log writes every shard's log through the
`WithBarrier` barrier, and with no `WithBarrier` it is refused for per-shard
barriers. Combined with `WithoutEncryption`, a shard the resolver returns `nil`
for gets no barrier from the host: its snapshots are plaintext, and its log
records are kept as the supplied LogDB keeps them. That combination needs a
LogDB supplied through `WithLogDB`: over the default write-ahead log, `NewHost`
refuses per-shard barriers without `WithBarrier` with
`ErrShardBarriersPlaintextWAL`, `WithoutEncryption` or not. With neither host-wide option, a `nil`
fails `StartShard` with `ErrShardBarrierUnresolved`. A resolved barrier that is
sealed fails `StartShard` with `ErrBarrierSealed`.

With per-shard barriers, snapshot encrypt/decrypt, snapshot transport epoch
protection and DEK purge all dispatch per shard, and purging one tenant's
barrier can never remove epochs still live under another's. **You own per-shard
rotation**: the host-wide rotation loop only rotates the `WithBarrier` barrier.
All barriers must be initialized and unsealed before use.

Shut down through `Host.Close()`, which drains the pipeline, closes the LogDB and
then seals the `WithBarrier` barrier and every barrier the `WithShardBarriers`
resolver returned, once even when shards share it (sharing is pointer identity:
return the same `*seal.Barrier` for every shard of a tenant). Every strategy is yours
to close after `Close` returns. Calling `Barrier.Seal()` directly
on a running host gives the engine an `ErrBarrierSealed` storm.

## Serve requests while sealed

A shard whose barrier is sealed serves no reads and accepts no writes. Every
client call on it returns `ErrBarrierSealed` at once: proposals, sessions,
membership changes, `ReadIndex`, `SyncRead`, `StaleRead`, `StaleReadBuf`,
`FollowerRead`, `QueryLocalNode`, `RequestSnapshot` and `ExecuteOnLeader`.
Local reads are refused too. The state machine is still in memory, but sealing
withdraws access to the shard's data, and a replica that kept answering
`StaleRead` would leave every byte readable after a seal. Shards under other,
unsealed barriers keep serving.

So nothing your service needs in order to unseal may live behind the barrier
being unsealed:

- **Health and seal status.** Read `Host.IsSealed()` or `Host.HealthCheck()`
  (`Status == "sealed"`, `BarrierSealed`). Both report the `WithBarrier`
  barrier and read no shard. For a `WithShardBarriers` barrier, call
  `IsSealed()` on the `*seal.Barrier` you hold.
- **The unseal call.** Authorize it with the unseal material itself, such as the
  passphrase or share quorum your strategy checks, or with an identity the
  transport has already verified, such as the mTLS client certificate. Do not
  authorize it with a user lookup in a shard under the sealed barrier: that
  lookup returns `ErrBarrierSealed`, so no caller can ever unseal.
- **Every other request.** Test for `errors.Is(err, quicraft.ErrBarrierSealed)`
  and report the service as sealed (for example HTTP 503 or gRPC `Unavailable`
  with a sealed reason), so the caller unseals instead of retrying.
- **Data you must read while a tenant is sealed**, such as a system user store,
  belongs on a shard under its own `WithShardBarriers` barrier, sealed and
  unsealed independently of the tenant barriers.

After `Unseal` returns nil, the same calls work again with no restart, so
`ErrBarrierSealed` is safe to retry once the barrier is unsealed. A shard whose
log write was refused while sealed writes that update once and resumes, and its
`LeaseRead` lease is dropped, so its first linearizable read goes through
`ReadIndex`.

A sealed replica refuses a snapshot transfer that would write a new snapshot: it
stores nothing of it, and the leader sends the snapshot again later. It accepts
a transfer whose index is not above the snapshot it already recorded, because it
uses the recorded snapshot and writes no new one. Neither case needs any action
from you. A replica that had already received and
recorded an encrypted snapshot when its barrier was sealed, but had not yet
restored it, applies nothing above it until the unseal, then restores it by
itself. That wait uses up none of the five recovery attempts, which still limit
every other refusal, such as a full disk or a snapshot file lost or damaged,
also while the barrier is sealed.

A shard halted by any other write fault (`ErrShardFailed`) still needs
`StopShard` and then `StartShard`. That is not enough after the default
write-ahead log fails an fsync: it then refuses every write with
`ErrDBPoisoned` until the host is closed and a new one reopens the log.

To seal a running shard with none of its work in flight, call
`Host.PauseShard` before `Seal()` and `Host.ResumeShard` after `Unseal()`. A
paused shard refuses client calls with `ErrShardPaused` instead, and a paused
leader hands leadership to another voter first. See
[architecture.md](architecture.md#runtime-seal-pausing-a-shard-first).

## Set `MinEpoch`

`StateMAC` authenticates the sealed blob's metadata but cannot detect replay: an
attacker with write access can restore an older, genuinely-MACed copy. Loading
it grants no write budget for the epoch it names. With the default invocation
counter, `Unseal` rotates from that epoch to its successor (or, with no
`StatePersister`, refuses to encrypt), and the successor's key is derived from
the restored blob: it is the key the node already used before the rollback, now
counted again from zero with an empty nonce tracker. That is two independent
random-nonce sequences under one key. With an injected `InvocationCounter` the
barrier trusts the counter's restored count instead, so a replay is bounded
only if that counter cannot be rolled back together with the blob; with
counting disabled (`InvocationLimit = -1`) nothing bounds it.

`MinEpoch` is the floor that refuses a replayed blob. Set it to the barrier's
**current** epoch, read from a record an attacker cannot roll back in the same
step as the sealed blob: kept apart from it, for example in a TPM NV counter, a
KMS, or a separate monotonic store. Zero disables the check.

Do **not** set it to the engine's minimum live epoch (its global safe-purge
floor). That is the oldest epoch retained WAL segments and snapshots still
need, the value for `PurgeEpochsBefore`. It lags the current epoch for as long
as older segments stay live, and a floor that lags accepts every retired sealed
state at or above it.

Raise the protected record durably and only ever upward; never lower it for the
same barrier. A new barrier needs a new record
([Respond to a key compromise](#respond-to-a-key-compromise)).
`CurrentEpoch` after `Initialize` of a fresh barrier is its first value. After
that, raise it only from `BarrierConfig.VerifiedEpochHook`:

```go
cfg.VerifiedEpochHook = func(epoch uint64) error {
	return raise(epoch) // raises your protected record durably
}
```

The barrier calls the hook with the new epoch after every finished rotation, the
ones the host starts included, and never after an `Unseal`, so
`KeyRotationInterval` can stay on. Make the record durable before the hook
returns nil. The hook runs while the barrier is locked, so it must not call the
barrier. An error from it comes back from `Rotate` together with the new epoch:
the barrier has already rotated and persisted its new state, so nothing is
undone. Do not rotate again at once because of it; the record stays behind the
barrier until the next rotation reports a higher epoch. The hook's contract is
in [engineering.md](engineering.md#5-persistence).

A barrier that is unsealed takes no blob its loaded root key does not verify,
nor one that changes the epoch, the salt or the algorithms of an epoch it still
names: `SetSealedRootKey` returns
`ErrLiveReloadKeyChange` and changes nothing. To load another blob, quiesce the
shards the barrier serves, `Seal` it, then
`SetSealedRootKey` and `Unseal`, and resume the shards
only once that `Unseal` succeeds; one that fails leaves the barrier
sealed. A successful `Unseal` does not by itself mean the barrier can write:
with the default invocation counter, `Unseal` of a loaded blob rotates to a
fresh epoch, and when that rotation fails (no state persister, a persister
error, or a known-epoch set already at `MaxKnownEpochs`), it seeds the count at
its limit and still returns nil, so every encrypting write then fails with
`ErrInvocationLimitExceeded` and a resumed shard can fail after its retries.
Keep the shards paused until the barrier also has a write budget: check that
`barrier.InvocationCounter()` is disabled or its `Count()` is below its
`Limit()`; if it is not, fix the cause (for a full known-epoch set, call
`PurgeEpochsBefore`) and `Rotate` before you resume. `TestSealBeforeReloadVerifiesTheBlob` in
`pkg/seal/barrier_live_reload_floor_test.go` pins that order.
The host also rotates the `WithBarrier` barrier itself, at start when the
invocation budget is already spent, at the invocation threshold and on
`KeyRotationInterval`. Each such rotation reaches the hook. It also logs
`key rotation completed` at Info with the new
epoch in its `epoch` field, but a log line is a diagnostic, not a delivery: it
can be dropped, filtered or reordered on its way to you, so do not raise the
record from it. Do not substitute `CurrentEpoch`: after any later `Unseal`, a
restart included, it reports an epoch derived from the loaded blob, which must
not raise the record (see below).

Without the hook you can wrap the barrier you pass to `WithBarrier`; code
written before the hook existed does this, and it keeps working. The
host calls every rotation it starts through the `Barrier` interface, never
through the concrete `*seal.Barrier`, so a wrapper that embeds `*seal.Barrier`
and overrides only `Rotate` receives the epoch of each successful call, the
host's included:

```go
type recordingBarrier struct {
	*seal.Barrier
	record func(epoch uint64) error // raises your protected record durably
}

func (b *recordingBarrier) Rotate(ctx context.Context) (uint64, error) {
	epoch, err := b.Barrier.Rotate(ctx)
	if err != nil {
		return epoch, err
	}
	if err := b.record(epoch); err != nil {
		return epoch, err
	}
	return epoch, nil
}

wrapped := &recordingBarrier{Barrier: barrier, record: raise}
h, err := quicraft.NewHost(cfg, quicraft.WithBarrier(wrapped))
```

Build one wrapper per barrier and hand out that same pointer everywhere: a
`WithShardBarriers` resolver must return `wrapped`, not `barrier`, for a shard
under this key, and a LogDB you supply through `WithLogDB` must be opened with
`wrapped`. The host tells barriers apart by pointer, so it takes the wrapper
and the barrier inside it for two barriers, although they share their keys. A
purge through one then does not count the snapshots of the shards that use the
other, and can remove a key such a snapshot still needs. Nothing refuses that
setup.

Call `Rotate` on the wrapper, not on the inner barrier, for your own rotations
too, so every rotation passes the same `record`. If you call `RotateTo`, override
it in the same way: the embedded one does not reach your `Rotate`. An error from `record` comes
back as the rotation's error, like an error from the hook: the barrier has
already rotated, the host logs the error, does not log
`key rotation completed` and skips that rotation's retention purge, and the
record stays behind the barrier until a later `Rotate` records a higher epoch.
`TestHostRotation_WrapperRecordsEveryHostEpoch` and
`TestHostRotation_WrapperRecordFailureIsReported` in
`pkg/host_rotation_record_test.go` pin both.

Neither the hook nor a wrapper closes the window between the two writes. The
barrier's `StatePersister` writes the new sealed state before the record is
raised, so between that write and the durable record, and after a crash
or a failed record write in that gap, the record holds the previous epoch and the
floor still accepts the sealed state the rotation replaced. The rotation
`Unseal` performs at restart is not reported: see below.
The reported epoch is not a trusted floor: `Rotate` names the epoch after the one the
barrier loaded and derives its key from the loaded sealed blob's root key and
salt, so after a replayed blob unseals, `Rotate` can name an epoch whose key
the node already used. Raising the record does not detect or undo a replay at
or above the floor. `CurrentEpoch` after `Unseal` must not
raise the record beyond what it already holds: a replayed sealed blob at or
above `MinEpoch` authenticates and unseals, and the epoch `Unseal` then
reports, including the successor its restart rotation installs, derives from
that blob. Until the record is raised, the previous sealed
state still passes the floor. Known limit: the barrier
cannot tell an honest restart from a replay at or above the floor, so after a
restart the floor stays where the record holds it until the next `Rotate`; and
the `StatePersister` is handed the stored blob's unverified epoch when a failed
unseal is counted, so it
must not raise the record from what it receives.

It must be set on the config before `NewBarrier`, so a real deployment reads
the protected current epoch first and constructs the barrier afterwards.

## Rotate keys

```go
newEpoch, err := barrier.Rotate(ctx)
```

Or let the host do it on a schedule with `HostConfig.KeyRotationInterval` (24h
is a reasonable production value; 0 means no scheduled rotation).
Invocation-threshold rotation runs regardless whenever a barrier is configured.
With `MinEpoch` set, raise your record from `BarrierConfig.VerifiedEpochHook`,
which reports every finished rotation, the host's included. To load another
blob, seal the barrier first and resume only after `Unseal` succeeds (see [Set `MinEpoch`](#set-minepoch)).

Rotation does not re-encrypt existing data. Old segments and snapshots keep
their epoch's DEK until compaction deletes them.

`Rotate` requires a `StatePersister` and fails closed with
`ErrNoStatePersister` without one. A delegated barrier refuses `Rotate` with
`ErrHardwareMode`; as the `WithBarrier` barrier, the host still attempts its
rotations and logs each refusal at Error.

## Move to another AEAD

```go
newEpoch, err := barrier.RotateTo(ctx, "XChaCha20-Poly1305")
```

`RotateTo` is `Rotate` with the AEAD of the next epoch. From then on everything is
written under the new one, and later rotations keep it. Everything written before
stays readable under the old one. The names are those
`SymmetricAlgorithmByName` takes; an unknown one is refused with
`ErrUnsupportedAlgorithm` and opens no epoch. A host may run meanwhile. It has no
`RotateTo` of its own, so call it on the `*seal.Barrier` you gave it.

1. **Decide your stored setting first.** If your settings leave `Algorithm` unset,
   there is nothing to change: a restart follows the data. If they name the old
   AEAD, call `RotateTo` and then store the new name, or remove the name. A restart
   with the old name is refused with `*AlgorithmMismatchError`, which names both;
   correct the setting and start again, nothing is lost. The barrier that did the
   `RotateTo` already has the new value in `Config().Algorithm`.
2. **Call `RotateTo`.** After an error that comes with epoch 0 this barrier goes on
   under the old AEAD. If your `StatePersister` stored the state before it failed,
   a restart finds the new AEAD; with `Algorithm` unset it starts either way.
3. **Let the old data go.** Old frames leave the old AEAD only when they are
   written again: log compaction deletes old segments, the next snapshot replaces
   the last one, and with the host stopped `waldb.Reencrypt` and
   `quicraft.ReencryptSnapshotFile` write a copy.
4. **Purge, and only after step 3.** What is still under a purged epoch cannot be
   read again. [`PurgeEpochsBefore`](#purge-old-deks) with an epoch up to
   `newEpoch`, or the purge the host makes after a snapshot, drops the old epochs.
   Once none is left, `SealedRootKey.Parameters` no longer names the old AEAD.

Until the purge the old AEAD is still in use for reading, and the sealed root key
says so. This matters before a move to a FIPS build, which has no ChaCha20 and
refuses a sealed root key that names it: on the ordinary build, move to AES-GCM
with `RotateTo`, finish with the purge, and only then change the build.

### Record the algorithm first

`RotateTo` another AEAD returns `ErrInvalidSealedParameters` and opens no epoch
when the sealed root key records no algorithm: `HKDFVersion` is `HKDFV2` and
`Algorithm` is 0. That form means one AEAD for all epochs. `Rotate`, the automatic
rotations and `RotateTo` with the current name still work. Record the algorithm
on the unsealed barrier, and then call `RotateTo`:

1. Read data that was written before this barrier was configured, from every epoch
   you still need. Nothing else proves that `Algorithm` is set to the right
   value, and a wrong value that is recorded refuses the right setting afterwards.
2. Write the proven value into the barrier's own state and load it again:

   ```go
   sealed := barrier.SealedRootKeyData()
   sealed.Algorithm = barrier.Algorithm()
   if err := barrier.StampSealedStateMAC(ctx, sealed); err != nil {
       return err
   }
   if err := barrier.SetSealedRootKey(sealed); err != nil {
       return err // a rotation came in between: start this step again
   }
   ```

3. Call `RotateTo`. Your `StatePersister` gets the recorded algorithm with that
   rotation. If the process stops before it, the stored state is the old one:
   start again at step 1.

## Purge old DEKs

```go
minEpoch := min(minWALEpoch, minSnapshotEpoch, minInFlightEpoch)
n, err := barrier.PurgeEpochsBefore(ctx, minEpoch)
```

The three inputs are yours: the oldest epoch any retained WAL segment, any
retained snapshot and any transfer in progress still needs.

**Do this.** It is not housekeeping. Every restart with a `StatePersister` and
the default invocation counter costs you one epoch, and `KnownEpochs` grows by
one each time. At 4096 epochs `Rotate` is refused with `ErrKnownEpochsExhausted`; the
next restart then cannot rotate either, so the node still loads and decrypts but
every encrypting write fails with `ErrInvocationLimitExceeded` until you purge
and rotate. A node in a crash loop gets there quickly. The barrier logs at ERROR
when the set is past half the bound, but only after the rotation that `Unseal`
forces to restore the invocation budget. An ordinary `Rotate` does not log it,
and neither does a barrier with an injected `InvocationCounter` or with counting
disabled, so a long-running process must purge on its own schedule.

The host also purges, at two moments, and never an epoch that retained log
records or the latest recorded snapshot of a replica still need. The older
snapshots of a replica that is not running are not counted, so a purge can leave
them undecryptable:

- **After a snapshot is saved**, whatever `HostConfig.MaxRetainedEpochs` says:
  every epoch older than the oldest one retained data still needs. This covers
  the shard's own barrier, a `WithShardBarriers` one included. It removes
  nothing while that oldest epoch cannot be established, for example because a
  snapshot directory cannot be read.
- **After a rotation the host performs**, and when one is refused because the
  epoch set is full: only the `WithBarrier` barrier, and only when
  `MaxRetainedEpochs` is set, epochs further back than that number.

So `MaxRetainedEpochs` of 0 does not keep old keys until you purge them. Shards
that save no snapshot trigger no purge of the first kind; for their barrier,
call `PurgeEpochsBefore` yourself on a schedule.

Understand what a purge buys: the barrier can no longer decrypt the epoch. It is
not crypto-shredding. The purge wipes the barrier's sealed copy of each purged
DEK, but the dropped `cipher.AEAD` holds a copy of the DEK in its key schedule
that no Go API can wipe, and that copy lasts until the GC reclaims it. A core
dump taken before collection contains every live and recently purged DEK.

## Respond to a key compromise

Know what each remedy reaches first. Every epoch DEK is derived from the root
key, which `Initialize` generates once and nothing in the barrier ever changes
([Epochs](architecture.md#epochs-rotation-without-re-encryption)). So:

- **One epoch's DEK leaked** (a core dump, say), root key intact: `Rotate` so
  new writes use a fresh epoch, then `PurgeEpochsBefore` once compaction has
  retired every segment and snapshot under the leaked epoch. Data already
  written under it stays readable to whoever holds that DEK until it is gone.
- **The root key leaked**: `Rotate` does not help. The next epoch's DEK is
  derived from the same root key, so whoever holds it derives every DEK, past
  and future. The node needs a new barrier.

Root-key compromise, per affected node (barriers are per node, so the other
replicas are not exposed by this one's key):

1. Construct a second barrier with `NewBarrier` and `Initialize` it with your
   sealing strategy and fresh credentials. That draws a new root key and salt.
   Do not overwrite the old sealed blob yet.
2. With the node's host stopped and both barriers unsealed, copy the WAL into
   an empty directory with `waldb.ReencryptSized(srcDir, oldBarrier, dstDir,
   newBarrier, snapFn, opts...)`, passing the options the node normally opens
   its WAL with and a `snapFn` that returns the `(epoch, fileSize, err)` of
   `quicraft.ReencryptSnapshotFileSized` for each snapshot, so the migrated record
   carries the re-encrypted file's size ([log storage](../log-storage/user.md),
   [snapshots](../snapshots/user.md)). If the copy fails part way or is
   interrupted, delete the partial destination before you try again: a
   partial copy opens without an error, and a second run refuses a
   destination that is not empty. Delete it only if you know that it was
   absent or empty before the run that failed. A run refused because the
   destination was not empty (`dest-not-empty`) or locked (`ErrDirLocked`)
   wrote nothing there. After either, and after any other `open-dest` error,
   check what that directory holds before you delete anything.
3. Verify the destination, swap it into place, and persist the new barrier's
   sealed blob (`SealedRootKeyData`). If you keep a `MinEpoch` record, start a
   new one for the new barrier, set to the new barrier's `CurrentEpoch()`.
   Epochs of two barriers are not comparable: the new one starts at 1, so with
   the old barrier's record as `MinEpoch` the next restart refuses the new blob
   with `ErrSealedEpochRollback`. This is the one case in which the value goes
   down, and it goes with a new root key.
   Then destroy the old blob and every backup of it. Snapshot
   artifacts exported by `ExportSnapshot` are plaintext and are not covered
   by either key; treat them by your own backup policy.
4. Start the host with the new barrier.

Rather than re-encrypting, you can replace the node's replicas under new
replica IDs on empty storage with a freshly initialised barrier
([Replace a replica whose storage is lost](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost));
the old key then protects nothing the node still holds. Start a new `MinEpoch`
record for that barrier too.

Re-wrapping the sealed root key (a passphrase change, a rekey, a new share
split) protects the blob against future theft but does not change the root key,
so it is no remedy once the root key itself is out. Custody of the root key,
its rekey and any share ceremony belong to the embedder's sealing strategy, not
to this library ([the Layer-1 scope fence](../shamir-primitive/architecture.md#the-scope-fence-comes-first)).
An embedder that re-wraps must stamp the MAC last, with `StampSealedStateMAC`
or `StampSealedStateMACWithRootKey`
([sealed root key](../compatibility/engineering.md#sealed-root-key)).

## Build for FIPS

```sh
GOFIPS140=latest go build -tags fips ./...
```

Set `cfg.RequireFIPS = true` as well. Without it, "FIPS was not requested" and
"FIPS was requested but this binary has no module" are indistinguishable, and
the second fails open onto Argon2id and accepts ChaCha20-Poly1305.
`RequireFIPS` turns that silent downgrade into a refusal at `NewBarrier`.

Know the boundary: **`-tags fips` makes go-quicraft FIPS at rest and on the
wire**, with one exemption you can configure away. The QUIC transport passes
`GODEBUG=fips140=only`, because `quic-go` routes packet protection through Go's
approved TLS 1.3 AES-GCM. What still refuses `only` is OCSP: its
`CertID` is SHA-1 by protocol definition, inside `golang.org/x/crypto/ocsp`.
Revocation `Mode: "crl"` never computes it.

That exemption is recorded, not assumed: which primitive, under which RFC, and
what it means for FedRAMP/PCI/HIPAA are in
[`../quic-transport/architecture.md`](../quic-transport/architecture.md#fips-140-3-exemption-record).
The excluded tree still runs under `make verify-fips-exempt` at
`GODEBUG=fips140=on`, so it is gated at a weaker mode rather than left
unmeasured.

To migrate an existing deployment into FIPS, rewrap the root key with a non-FIPS
build. `Barrier.Seal()` does not rewrap anything.

1. With the host stopped and the barrier unsealed, take the root key with
   `RootKeyProtected`. Wrap it with `SealRootKeyProtected` of a strategy from
   `NewSoftwareStrategyFIPS`, then destroy it.
2. Copy the barrier's state from `SealedRootKeyData()` into the new blob:
   `Version`, `Epoch`, `KnownEpochs`, `Salt`, `HKDFVersion`, `Algorithm`,
   `Parameters` and `LoadGeneration`.
3. Call `StampSealedStateMAC` on the new blob last, and persist it.
4. Confirm that it unseals before you deploy the FIPS build.

Use the same iteration count at every later unseal: the blob does not record
it. A FIPS build cannot unseal a root key wrapped under Argon2id, and it cannot
read data written under ChaCha20-Poly1305 or XChaCha20-Poly1305: first
[move that data to AES-GCM](#move-to-another-aead), up to and including the purge.

## Run without encryption

`NewNoneStrategy()` gives you `StrategyNone`: a pass-through encrypter, which
adds an 8-byte zero epoch prefix so downstream readers stay well-formed but
encrypts nothing. Snapshot artifacts are then protected only by their recorded
length and xxhash64, and WAL records only by CRC32: both detect accidental
corruption, not tampering.

`RequireContextAAD` refuses a `StrategyNone` barrier outright rather than
treating it as "nothing to bind", because requiring authenticated positional
binding while selecting no encryption is a misconfiguration, not a satisfiable
request.

## Troubleshooting

**Every `Encrypt` returns `ErrInvocationLimitExceeded` right after a restart**:
`Unseal` could not rotate to a fresh epoch. You have no `StatePersister`, the
persister returned an error, or the known-epoch set is full
(`ErrKnownEpochsExhausted`, below). The invocations already spent under the loaded
epoch are unknowable, and the barrier will not encrypt against a budget nobody
can prove, so it seeds the counter to the full limit. `Decrypt` still works: the
node serves its data but cannot add to it. Without a persister, wire one, or fix it by
injecting an `InvocationCounter` that persists its own count. That counter then
owns the correctness of the count, and seeding it too low is exactly as unsound
as not counting at all.

**`ErrNoStatePersister` from `Rotate` or `RotateTo`**: the barrier has no `StatePersister`.
Wire one.

**`ErrInvalidSealedParameters` from `RotateTo`**: the sealed root key records no
algorithm, so it cannot name a second one. Nothing was derived or persisted.
[Record the algorithm first](#record-the-algorithm-first).

**`ErrKnownEpochsExhausted` from `Rotate`**: the barrier tracks 4096 epochs. Call
`PurgeEpochsBefore` with the oldest epoch your data still needs, then `Rotate`.

**`ErrEpochExhausted` from `Rotate`**: the epoch is already the largest
value it can hold, so there is no next one. Nothing was derived or persisted,
and the current key keeps decrypting. `Rotate` reports this before
`ErrKnownEpochsExhausted`, because a purge cannot help here. The key encrypts
only while its invocation budget lasts. With the default invocation counter,
that budget counts as spent after a restart, so writes are refused. With
counting disabled (`InvocationLimit` of -1), nothing is enforced and writes
continue. With your own `InvocationCounter`, the barrier trusts that counter's
state, so writes continue until that counter reaches its limit. In every case,
initialize a new barrier and re-encrypt the data under it. The new barrier
starts at epoch 1, below the `MinEpoch` of the old one, so it needs its own
protected epoch record for `MinEpoch` (see [Set `MinEpoch`](#set-minepoch)).
Switch to that record at the same time as the migrated data and the new sealed
blob.

**`ErrBarrierSuperseded`**: another process loaded the same sealed blob. This
barrier has stopped encrypting, permanently, and sealing and unsealing again
will not clear it. Find the second process and stop it. Then restart this
process, or build a new `Barrier`, and load the newest blob: a superseded
barrier never recovers, although it still decrypts until it is sealed. The
barrier learns of the other owner only when it is handed the newer blob, so the
absence of this error does not prove that there is one owner. Exactly one
process must own a sealed blob at a time; the fence detects the violation but is not a lock. A
`Host` already holds an exclusive lock on its `NodeHostDir` and `WALDir`
(`ErrDirLocked`), which covers a blob persisted inside them; a blob persisted
anywhere else needs its own exclusive lock or a compare-and-swap persister.

**`*StatePersistError` with `Op` `"claim"` from `Unseal`**: your
`StatePersister` returned an error while `Unseal` claimed the blob, and the
barrier stays sealed. The persister may still have stored the blob. Call
`Unseal` again on the same barrier once storage works; do not load the blob
again with `SetSealedRootKey` first. If this barrier was unsealed before in
the same process, the stored claim then looks like a second process and the
barrier answers `ErrBarrierSuperseded`; restart the process in that case.
The retry writes the same epoch and generation again. When the store kept the
first write, the retry works only with a persister that accepts a repeated
write. If yours is a compare-and-swap persister and it refuses the retry, the
store may hold your first write, or another process may have written the blob:

1. Confirm that no other process owns the blob. If one does, stop it first.
2. `Seal` the old barrier if it is unsealed, and stop using it.
3. Restart the process, or build a new `Barrier`, and load the current blob from
   the store with `SetSealedRootKey`. The persister must compare against that
   blob.
4. Call `Unseal` on the new barrier.

**`*StatePersistError` with `Op` `"claim"` from `SetSealedRootKey`**: you loaded
a blob into an unsealed barrier, and your `StatePersister` returned an error for
it. The barrier stays unsealed with the state it had, so do not call `Unseal`:
it returns `ErrBarrierUnsealed`. Once storage works, call `SetSealedRootKey`
again with the blob you meant to load. This retry also writes the same epoch and
generation again; if a compare-and-swap persister refuses it, follow the steps
above.

**`ErrLiveReloadKeyChange`**: you called `SetSealedRootKey` on an unsealed
barrier with a blob that its loaded root key does not verify, or with one that
changes the epoch, the salt or the algorithms of an epoch it still names, or has
an HKDF version this build does not read. Nothing changed. `Seal` the barrier,
load the blob, then `Unseal`. If the blob is not genuine, that `Unseal` fails
and the barrier stays sealed, so check where the blob came from first.

**`ErrSealedEpochRollback`**: the blob you loaded is older than `MinEpoch`, or
older than the newest state a root key has verified in this process. Either you restored a backup, or
someone rolled the file back. Do not lower `MinEpoch` to make it load. The one
exception is a barrier you have just replaced with a newly initialized one: its
record starts again
(see [Respond to a key compromise](#respond-to-a-key-compromise)).

**`ErrSealedStateUnauthenticated`**: the blob has no `StateMAC`, or its MAC does
not verify. Do not delete anything: the data is often recoverable. Check in this
order:

1. **The configuration.** A genuine blob gives this error when
   `BarrierConfig.DeploymentID` is not the one it was sealed under. Correct it
   and unseal again.
2. **The blob.** If it was edited, corrupted, or re-wrapped without a new MAC,
   restore the newest genuine copy of the sealed state.
3. **The format.** Wipe and reseal only if the
   [notes by release](../compatibility/user.md#upgrade-notes-by-release) say
   this build does not read a blob from the build that wrote it. First take a
   backup with that older build and verify it: without the old root key, the
   data in the directory cannot be read again.

**`ErrResetNotFirstBoot`**: you called `Reset` on a barrier that loaded a blob or
rotated past epoch 1. `Reset` is only a first-boot rollback; there is no way to
discard a key that has been used beyond that.

**`ErrDecryptionFailed` on data that used to read**: a positional context that
does not reproduce the one used at encrypt time, an epoch the barrier no longer
holds (purged), a corrupted frame, or data of another barrier. The error is
deliberately generic and will not tell you which; that is the anti-oracle
design. Check the context bytes first. An algorithm mismatch gives this error
only when `SealedRootKey.Algorithm` is zero; otherwise `SetSealedRootKey` has
already refused it. **Never** retry the decrypt without the context.

**`ErrTooManyKnownEpochs` and the node will not start**: the blob names more
than 4096 epochs. `Rotate` never writes such a blob, so it was edited, corrupted
or written by something else. Restore the genuine sealed state.

**`ErrContextAADUnsupported` at startup**: `RequireContextAAD` is set and the
barrier cannot bind. The setup was refused, so the barrier is not unsealed and
`ContextBinding()` reports only `ContextBindingUnresolved`. Read the ERROR line
`barrier setup refused; RequireContextAAD is set but the barrier cannot
authenticate caller context`. Its `binding` field is `unsupported` (a delegated
encryptor with no AAD capability, or one that declares it and failed the probe)
or `plaintext` (`StrategyNone`). Use an encryptor that authenticates the AAD or
a strategy that leaves encryption to the barrier; clear `RequireContextAAD` only
if you accept frames without positional binding.

**A log line saying a delegated encryptor declares `AADSymmetricEncrypter` but
does not authenticate the AAD**: the behavioural probe caught a false claim.
Fix the encryptor; do not work around the probe. It runs at `Initialize` and
`Unseal` only, never on the data path.

**`ErrUnsealBackoff`**: five or more consecutive failed unseals. Backoff doubles
from 1s to a 60s cap. Each counted failure is written through your
`StatePersister`, so the backoff survives a restart. If that write fails, the
barrier logs `unseal backoff state was not persisted` at WARN and the count
resets on restart. Without a persister, persist `SealedRootKeyData()` yourself
after the failure. A `StateMAC` failure, a
superseded barrier, the empty key of a no-encryption barrier and a cancelled or
timed-out `Unseal` deliberately do not count toward it.

**Unseal is slow**: that is the Argon2id KDF (4 passes over 128 MiB, 4 threads
by default), once at startup, and it is the primary defence against offline
attack on the sealed blob.

**`SupportsContextAAD()` returned false and my consumer disabled binding
forever**: do not cache that answer. False means either "cannot bind" or
"cannot say yet", and those demand opposite handling. Gate on
`ContextBinding().Resolved()` (or `ContextBindingResolved()`) and refuse to
record an unresolved one. The capability is valid only while the barrier stays
unsealed and can legitimately change across a seal/unseal cycle.

**A deadlock inside my `StatePersister`**: it runs with the barrier's write
lock held and must not call back into the same barrier. If your storage layer is
itself backed by this barrier, break the cycle before you get there.
