### Added

- waldb keeps an acknowledged mark in each WAL shard directory (`ACKED`, two
  checksummed slots) and an `ACKMARKS` file in the WAL root. `Open` holds
  every replica of a WAL shard whose log ends before its mark, or whose mark
  is missing once `ACKMARKS` exists, with `LogHoldCauseLostAcknowledged`, and
  every replica of a shard `Repair` cut with `LogHoldCauseRepair`. A crash at
  any point of a write, a compaction or a node removal never causes a hold, nor
  does a failed batch that was rolled back, and
  an interrupted recovery repeats the holds it had not written. The first `Open`
  or `Repair` of an rc.2 directory writes each missing mark at the end of that
  shard's last complete record, which by itself holds nothing. A shard directory that
  lost every segment but kept its mark is reported at Error level. With
  `WithNoSync(true)` the marks are not flushed. Going back to rc.2 and forward
  again is not supported once `ACKMARKS` exists. (#1463)
