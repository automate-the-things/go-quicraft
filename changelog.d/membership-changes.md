### Fixed

- raft: a replica no longer campaigns, on an election timeout or on a
  leadership transfer (TimeoutNow), with a voting set older than the
  membership changes its own log proves committed (#1459). Before a campaign
  the stale-configuration watermark is raised to the commit index and to any
  config change a later config change in the log proves committed, so a
  replica whose committed entries are withheld during a snapshot recovery, or
  which restarted with a stale commit index, folds those changes first.
  Uncommitted log content still never blocks an election.
