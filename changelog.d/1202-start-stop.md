### Fixed

- host: a `StartShard` that fails in or after the state machine's `Open`, or
  whose recorded session policy disagrees with the configured one, now closes
  the user state machine once (#1202). A corrected retry starts normally.
- host: `Host.Close` now closes the stopper passed to a `DiskStateMachine.Open`
  or a start-up snapshot restore that is still running, so the start returns an
  error instead of running on past the close. `StopShard` still cannot cancel a
  running `Open`.
- engine: a commit worker that panics after the engine is told to stop now
  still persists and forwards the updates already queued, as the apply worker
  does.
- host: a membership add whose proposal fails after it has already committed
  no longer removes the new member's address from the registry.
