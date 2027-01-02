### Fixed

- A leader no longer waits for an old report to expire when a full follower
  frees its log just as the shard goes quiet (#1464). A quiesced follower that
  reported a full log now keeps reporting until it holds less than 70 percent
  of the limit, and then reports twice more, also when it frees its log before
  its first quiesced report or in several steps. The first of those two reports
  releases the leader, unless it is lost. It is sent within one election timeout
  of the log falling below 70 percent, and the leader admits proposals on its
  next tick after it, but not before the eleventh tick (`RTTMillisecond` each)
  after it began to refuse, unless neither it nor any reporting follower holds
  log bytes. With an election timeout of less than ten ticks that minimum can be
  the longer wait.
  Before, the leader kept refusing until the old report expired, more than two
  election timeouts after it arrived.
