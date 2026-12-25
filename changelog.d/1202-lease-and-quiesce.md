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
- On a `LeaseRead` shard, a follower that restarts into a shorter election
  timeout now lowers the vote window recorded in its hard state to the new
  one while its live leader keeps renewing its promise. It kept the old window
  for as long as it acknowledged heartbeats, so every later restart waited for
  it again (#1202).
