### Fixed

- A quiesced follower that frees its full log now tells the leader twice, one
  election timeout apart, instead of once (#1464). When a full send queue
  dropped the single report, the leader refused proposals until the last report
  of the full log expired. Two is all that can help: a third report would arrive
  after that expiry. A follower that fills up again in between starts over, and
  a quiesced shard is silent after the second report.
- The level below which a full shard takes proposals again is exactly 70 percent
  of `MaxInMemLogSize` (#1464). It was rounded down, so a shard with a limit of
  1,001 bytes went on refusing at 700 bytes, and for a limit near the largest
  `uint64` the calculation wrapped around to a level that was far too low.
