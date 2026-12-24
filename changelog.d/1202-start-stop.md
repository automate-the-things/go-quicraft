### Fixed

- host: a `StartShard` whose `DiskStateMachine.Open` fails, or whose configured
  session settings disagree with the shard's committed session policy, now
  closes the user state machine once (#1202). Before, the state machine was left open; a
  failure after `Open` had returned already closed it. A corrected retry starts
  normally.
- host: `Host.Close` now closes the stopper passed to a `DiskStateMachine.Open`
  or a start-up snapshot restore that is still running, so the start returns an
  error instead of running on past the close. `StopShard` still cannot cancel a
  running `Open`.
- engine: a commit worker that panics after the engine is told to stop now
  still persists and forwards the updates already queued, as the apply worker
  does.
- host: a membership add whose proposal fails after it has already committed
  no longer removes the new member's address from the registry, and one that
  fails because `StopShard` ran while it was being submitted no longer leaves
  the stopped shard's address behind.

Upgrade caution: `Close` on a state machine may now run after an `Open` that
failed, or without `Open` having run at all (a start refused before opening).
A `Close` that assumes `Open` succeeded must handle both.
