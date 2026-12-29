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
  the barrier. Its records name an error by type, under `error_type`. Only the
  error or panic value of a hook that runs while the panic of a tracker is passed
  on is logged as itself, so a `slog.LogValuer` keeps its redaction. (#1659)
- The text of a `VerifiedEpochHook` error is built once, before `Rotate` returns
  it and after the lock is released, so several goroutines may read the returned
  error at the same time. An `Error` method that panics does not change how the
  rotation ends. (#1659)
- The record of a failed restart rotation in `Barrier.Unseal`, and those of a
  tracker that fails in `Barrier.Reset`, are written on another goroutine and name
  the error by type, under `error_type`. (#1659)
- The warning about a refused release of a key is written on another goroutine
  too, by every operation of the barrier, with the same limit. A log handler
  cannot block the release or replace a panic with its own. (#1659)
- Loading a blob without a failure time clears the time of an earlier failed
  `Unseal`, so the next claim does not store it. (#1659)
- The documentation of `SupersededError.Observed` states both of its meanings:
  the generation of the blob just presented, or the highest one seen on an
  earlier call. (#1659)
