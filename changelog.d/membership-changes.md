### Fixed

- raft: a replica no longer campaigns, on an election timeout or on a
  leadership transfer (TimeoutNow), with a voting set older than the
  membership changes its own log proves committed (#1459). Before a campaign
  the stale-configuration watermark is raised to the commit index and to any
  config change a later config change in the log proves committed, so a
  replica whose committed entries are withheld during a snapshot recovery, or
  which restarted with a stale commit index, folds those changes first.
  Uncommitted log content still never blocks an election.
- raft: a committed entry at or below the index the membership has already
  been folded through, the bootstrap entry included, no longer changes the
  membership again when it is applied; it still reaches the state machine
  unchanged. A pre-campaign proof scan stopped by a log read error now
  refuses the campaign for that timeout and retries on the next, instead of
  counting as no later config change found (Refs #1478).
- raft: a voting-set sync that fails during a pre-campaign replay now fails
  the shard through Peer.Commit and blocks campaigns meanwhile, and a full
  snapshot restore resets the fold marker so resent membership changes above
  the snapshot apply again (Refs #1502).
