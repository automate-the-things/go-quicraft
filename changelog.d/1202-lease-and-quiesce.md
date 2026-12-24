### Fixed

- A quiesced leader that refuses a forwarded proposal, for example because the
  host-wide log memory limit is reached, now leaves quiesce, as it does for a
  read. It stayed asleep while the follower that forwarded the proposal was
  awake, and that follower could later campaign against it (#1202).
- On a `LeaseRead` shard, a voter demoted to observer during its own
  post-restart vote hold-down keeps the vote window its last heartbeat
  acknowledgement promised in its hard state until that promise has run out.
  It lowered the record when the hold-down ended, so a restart inside the
  promise could grant a vote the leader's read lease still counted on (#1202).
