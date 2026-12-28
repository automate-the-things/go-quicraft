### Fixed

- `Barrier.Unseal` writes nothing when it is refused before the claim and no
  failed attempt is counted. A backoff clock re-anchored after a backward clock
  step is stored with the claim or with the next counted failure. (#1659)
- A counted unseal failure keeps the barrier's `LoadGeneration` claim in storage
  when the loaded blob is the claimed state from before that claim. (#1659)
- Errors and panics of `BarrierConfig.VerifiedEpochHook` are logged on another
  goroutine. A log handler that panics or uses the barrier cannot change what
  `Rotate` returns, replace a panic it passes on, or block it. (#1659)
- The documentation of `SupersededError.Observed` states both of its meanings:
  the generation of the blob just presented, or the highest one seen on an
  earlier call. (#1659)
