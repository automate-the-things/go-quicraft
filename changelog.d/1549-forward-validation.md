### Fixed

- raft: a membership change is exempt from the proposal payload limit only when
  the propose-time decoder consumes its whole command; one with trailing bytes
  that is over the limit is refused with `ErrEntryTooLarge` like an application
  entry, pending change or not.
- raft: a follower or candidate refuses a bound config change for its own
  entry, not the whole batch; the batch's other entries are forwarded to
  the leader in order, and with no leader known each entry is refused with
  its own error.
- engine: a proposal batch raft refuses whole is recorded with its error
  before the refusal is logged, so a worker that exits abnormally there
  refuses the batch with raft's error instead of `ErrDropped`.
