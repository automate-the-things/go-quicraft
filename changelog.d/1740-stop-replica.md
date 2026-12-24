### Fixed

- `StopReplica` stops only the replica whose ID it checked (#1740). When that
  replica was stopped and another replica of the same shard started between
  the check and the stop, it used to stop the new replica; it now returns
  `ErrShardNotFound` and leaves the new replica running. The text of
  `waldb.ErrWALFormatMalformed` no longer says it covers a marker from an
  unknown version: such a marker returns `ErrWALFormatUnsupportedVersion`.
