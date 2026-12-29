### Fixed

- engine: compaction no longer reads one more log entry once the entries it
  keeps fill the byte budget exactly (#1464).
