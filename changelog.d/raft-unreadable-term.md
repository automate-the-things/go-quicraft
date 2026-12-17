### Fixed

- An unreadable term is not a conflict (#1502). A follower refuses an
  install snapshot, with no acknowledgement, when the term of its log entry
  at the snapshot's index cannot be read (`ErrSnapshotLogUnreadable`), and
  when its log matches the snapshot in term while another snapshot is still
  waiting to be saved (`ErrSnapshotPending`); the leader sends it again
  later. An append whose entries land on a log index whose term cannot be
  read is dropped without an answer instead of being treated as past the end
  of the log.
