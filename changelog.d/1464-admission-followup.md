### Fixed

- Log memory admission recovers and refuses promptly in more cases (#1464):
  a one-byte `MaxInMemLogSize` now gets a snapshot trigger of 1 byte instead
  of none; a leader's full-log refusal leaves without waiting for a pending
  commit, and the follower applies it at once instead of after the
  ten-tick debounce; a follower above its limit keeps reporting while the
  shard is quiesced, so the leader keeps refusing until it compacts; an empty
  shard that admits one oversized entry refuses the next at once; a retry
  against the recorded snapshot with nothing to remove no longer reads the
  artifact, and a record with an empty `Filepath` is verified like any other
  before entries are removed; and the kept suffix read stops at its byte
  budget instead of reading the rest of the log.
