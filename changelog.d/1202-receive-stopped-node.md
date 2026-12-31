### Fixed

- host: a snapshot receive ends at once when its replica is stopped (#1202).
  It offered the snapshot to the stopped replica five times and could then
  retry the recovery request for about five seconds, although a stopped
  replica accepts neither, and it logged the refused delivery at ERROR as a
  busy system. It now returns `ErrShardNotReady` without that line.
