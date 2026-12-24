### Fixed

- host: a `StartShard` refused because the shard's committed session policy
  disagrees with this node's settings now returns `ErrSessionPolicyMismatch`
  without waiting for the logger (#1202). Before, a log handler that blocked on
  the refusal line, or on the warning that the refused state machine's `Close`
  failed, held the start, and one that panicked unwound it. The refusal is also
  returned at once for a joining replica that is refused when it learns the policy.
