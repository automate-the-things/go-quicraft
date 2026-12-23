### Added

- waldb keeps an acknowledged mark in each WAL shard directory (`ACKED`, two
  checksummed slots) and an `ACKMARKS` file in the WAL root. `Open` holds
  every replica of a WAL shard whose log ends before its mark, or whose mark
  is missing once `ACKMARKS` exists, with `LogHoldCauseLostAcknowledged`, and
  every replica of a shard `Repair` cut with `LogHoldCauseRepair`. A crash at
  any point of a write never causes a hold. The first `Open` of an rc.2
  directory writes the marks and holds nothing. Going back to rc.2 and forward
  again is not supported once `ACKMARKS` exists. (#1463)
