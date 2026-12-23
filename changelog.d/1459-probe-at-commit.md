### Fixed

- An append whose previous entry is the follower's committed entry, and
  whose term lookup there fails, is now decided by the lookup error (#1459).
  A missing entry (`logdb.ErrLogGapDetected`, `logdb.ErrUnavailable`), a
  compacted one, a closed store, a store's corruption error and any error
  the raft log does not know are refused: the error is returned to the
  caller, nothing is appended, the commit index does not move and no
  answer is sent. The append goes on from the committed entry only when the
  log reader reports the entry as held with its term unreadable, by
  returning or wrapping `raft.ErrTermUnreadable` and none of the errors
  above. Neither store of this repository returns that error today: their
  log reader reads the term from the entry's own record, so with them such
  an append is refused. The committed entry's term is looked up once per
  append. A term that is read and differs, or an unreadable term above the
  commit index, keeps the earlier handling.
