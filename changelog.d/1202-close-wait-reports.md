### Fixed

- host: `Host.Close` now logs one WARN for each wait of more than 2 seconds for
  running data removals, shard stops or snapshot imports, naming what it waits
  for (#1202). An `ImportSnapshot` whose reader does not return from `Read`
  still holds `Close`: the wait has no time limit.
- host: when the retry of an `ImportSnapshot` whose snapshot is already recorded
  is cancelled, by its caller or by `Close`, the error now says that the import
  must be repeated with the same artifact. Before, `Close` made it a bare
  `ErrClosed`.
- host: an `ImportSnapshot` whose own context ended while `Close` ran now
  returns that error joined with `ErrClosed`, so `ErrCanceled` or `ErrTimeout`
  matches too. Both also match when the artifact's reader returns the context's
  own error.
- host: an `ImportSnapshot` that ends while it waits for another import of its
  shard now says that it must be repeated when its snapshot is already recorded.
  When the host cannot read whether it is, the error says that this is not
  known and that the import must be repeated, and it matches the read error too.
- host: a membership change bound to the index `ShardMembership` just returned
  is no longer refused with `StaleConfigChangeError` when the host's own copy of
  the index is not raised yet. An index that is older or too high is still
  refused.
