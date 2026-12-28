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
  on. (#1659)
- Loading a blob without a failure time clears the time of an earlier failed
  `Unseal`, so the next claim does not store it. (#1659)
- The documentation of `SupersededError.Observed` states both of its meanings:
  the generation of the blob just presented, or the highest one seen on an
  earlier call. (#1659)
