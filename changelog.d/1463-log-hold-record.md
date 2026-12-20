### Added

- The optional `logdb.LogHoldStore` (`SaveLogHold`, `GetLogHold`,
  `ClearLogHold`), implemented by waldb and memdb and not part of `LogDB`: a
  replica's log hold (`logdb.LogHold`: `Index`, `Term`, `Cause`) is a WAL
  record of its own, type `0x0f`, written durably and kept across compaction,
  `RemoveEntriesTo` and `Reencrypt`. The host counts a hold alone as a restart.
  Nothing sets a hold yet. An rc.2 build refuses a log that holds a `0x0f`
  record with `ErrUnknownPayloadType`. (#1463)
