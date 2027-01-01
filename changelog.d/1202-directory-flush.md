### Fixed

- A `waldb` store whose directory flush fails, also one that publishes the
  retired-replica registry or the compaction floors, now refuses every further
  write with `ErrDBPoisoned` as soon as that flush has failed (#1202).
