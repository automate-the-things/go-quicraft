### Fixed

- raft: a replica no longer campaigns, on an election timeout or on a
  leadership transfer (TimeoutNow), with a voting set older than the
  membership changes its own log proves committed (#1459). Before a campaign
  the replica folds its committed config entries up to the commit index, then
  applies any config change that a later config change in its log proves
  committed to a campaign view, from which the voting set of that campaign is
  built. The view never changes the membership, the commit index or a
  snapshot, and it is dropped when the fold reaches it or the log under it is
  replaced. Uncommitted log content still never blocks an election.
- raft: the membership is a fold over a gapless prefix of the committed log
  and is never folded above the commit index. A config entry is folded once,
  the bootstrap entry included; a committed batch that follows an unread gap
  no longer marks the gap folded; a "compacted" or out-of-order read is a gap.
  A campaign waits until the fold reaches the commit index, and a proof scan
  stopped by a read error refuses the campaign for that timeout (Refs #1478).
- raft: a configuration fault (a config entry that does not decode, an
  unsupported wire version, a voting set above 64 members) fails the shard
  whichever path finds it, including the pre-campaign fold: GetUpdate and
  Commit return it, and no campaign runs while it is set (Refs #1502).
- engine: a snapshot save is refused with SnapshotMembershipBehindError, which
  the Host reports as ErrAborted and which clears by itself, while the
  membership fold is below the snapshot's index.
