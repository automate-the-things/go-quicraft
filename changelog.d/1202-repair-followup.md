### Fixed

- waldb: a `Repair` that finds no segment above the cut now syncs the shard
  directory before it cuts (#1202). Removals an earlier `Repair` made but could
  not make durable can no longer come back above the cut segment after a crash.
  Recovery on open does the same before it cuts a torn tail. When that
  directory sync fails, `Open` returns a `*RecoveryError` that names the
  segment, `errors.As` finds the `*DirSyncError` in it, and the tail is not cut.
- waldb: a `Repair` whose `Sync` or `Close` of the cut segment fails reports
  the bytes it cut in `RepairResult.BytesDiscarded`, beside the error (#1202).
- waldb: a segment above the cut that could not be removed and was emptied
  instead is listed in `RepairResult.SegmentsDeleted` also when the `Sync` or
  `Close` after emptying it fails, beside the error (#1202).
