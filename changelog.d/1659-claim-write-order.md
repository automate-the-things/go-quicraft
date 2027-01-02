### Fixed

- `Barrier.Unseal` writes nothing when it is refused before the claim and no
  failed attempt is counted. A backoff clock re-anchored after a backward clock
  step is stored with the claim or with the next counted failure. (#1659)
- A counted unseal failure keeps the barrier's `LoadGeneration` claim in storage
  when the loaded blob is the claimed state from before that claim. (#1659)
- `Rotate` writes its log records on another goroutine: a finished rotation, one
  whose state was not persisted, a tracker that failed to reset, an error of
  `BarrierConfig.VerifiedEpochHook`, and a panic of that hook while the panic of
  a tracker is passed on. A log handler that panics or uses the barrier cannot
  change what `Rotate` returns, replace a panic it passes on, or block it. A hook
  that panics after a normal rotation gives no record: `Rotate` passes its panic
  on. These records are best effort: one that finds the queue for log records full
  is dropped and counted in `HealthStatus.DiagnosticsDropped`. (#1659)
- `Rotate` calls no `Error` method of a tracker, the `StatePersister` or the
  `VerifiedEpochHook` while it holds the barrier's lock, so such a method may read
  the barrier. Its records name such an error by type, under `error_type`. A hook
  that runs while the panic of a tracker is passed on is logged with its error
  itself, under `error`, or its panic value, under `panic`, so a `slog.LogValuer`
  keeps its redaction. (#1659)
- The text of a `VerifiedEpochHook` error and of a `StatePersistError` that the
  barrier returns is built once, before the call returns and after the lock is
  released, so several goroutines may read the returned error at the same time. A
  barrier builds one such text, or writes one log record that holds an error of
  the embedder's code, at a time. A call that waits longer than a second for its
  turn, for example because an `Error` method rotates the same barrier, gives the
  type of the error instead: in place of its text, or in the record, which is
  still written. An `Error` method that panics
  does not change how the call ends. A `StatePersistError` built elsewhere formats
  its cause at every call, as before. (#1659)
- `Barrier.Initialize`, `Unseal`, `Seal`, `PurgeEpochsBefore` and
  `SetSealedRootKey` write their log records after the lock is released, in
  order, before they return. A log handler may use the barrier, and its panic
  does not reach the caller. When the call itself panics, its records are written
  on another goroutine. (#1659)
- All records of `Barrier.Reset` are written on another goroutine, in order.
  (#1659)
- The records of a claim or a purge that was not persisted, of a failed restart
  rotation, and of a tracker that fails in `Reset` name the error by type, under
  `error_type`. The record of a restart rotation refused because the set of known
  epochs is full also holds their number, under `known_epochs`. (#1659)
- The records of a backoff state that was not persisted (`error`) and of a barrier
  superseded by another loader (`open_error`) hold the error itself, so a
  `ReplaceAttr` function can recognise it by type. The record of a delegated
  encryptor that fails the AAD probe (`error`) holds the `*AADBindingProbeError`;
  a cause with a `slog.LogValuer` form shows that form there, with the members of
  a group resolved too, up to 100 nested `LogValue` calls and up to 1,000 calls
  after the first member that is not resolved further. No method of these errors
  is called for a level that is not enabled. The log handler is asked `Enabled`
  once for each record that holds an error itself, and gets that record. (#1659)
- The warning about a refused release of a key holds the error itself, under
  `error`. In `Initialize`, `Unseal`, `Seal`, `PurgeEpochsBefore` and
  `SetSealedRootKey` it is a record of the call and keeps its place among the
  others. Every other operation writes it on another goroutine, with the limit
  that applies to the records of `Rotate`. The warnings of a barrier, also the one
  of `RootKey`, are written one at a time with its other records that hold an
  error. A log handler cannot block the release or replace a panic with its own.
  (#1659)
- A nil `*StatePersistError` that an injected key returns as its error is passed
  on to the caller unchanged. (#1659)
- **BREAKING, API** (#1659): a `StatePersistError` literal without field names no
  longer compiles. Name `Op`, `Epoch` and `Err`.
- Loading a blob without a failure time clears the time of an earlier failed
  `Unseal`, so the next claim does not store it. (#1659)
- The documentation of `SupersededError.Observed` states both of its meanings:
  the generation of the blob just presented, or the highest one seen on an
  earlier call. (#1659)
