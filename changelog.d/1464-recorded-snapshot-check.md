### Fixed

- Compaction against a recorded snapshot checks the snapshot's artifact
  whenever the record names one, for every replica role (#1464): a witness
  whose recorded artifact is damaged removed log entries without the check.
  Only a witness whose record names no artifact still skips it.
