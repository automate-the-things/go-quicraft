### Fixed

- An unreadable term is not a conflict (#1502). A follower refuses an install
  snapshot, with no acknowledgement, when the term of its log entry at the
  snapshot's index cannot be read and its log goes on above that index
  (`ErrSnapshotLogUnreadable`), and when its log matches the snapshot in term
  while another snapshot is still waiting to be saved (`ErrSnapshotPending`);
  the leader sends it again later. An append whose entries land on a log index
  whose term cannot be read is dropped without an answer instead of being
  treated as past the end of the log, and so is an append whose previous entry's
  term, inside the log, cannot be read, instead of being rejected as a mismatch.
  The term at the snapshot's index is read once, so a read that fails after one
  that succeeded can no longer restore over a matching log.
