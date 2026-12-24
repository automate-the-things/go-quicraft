### Changed

- host: the snapshot artifact header fuzz target checks that an accepted header
  carries the magic, a supported version and the input's own index, term,
  on-disk index, compression and membership length, and seeds a bad magic and
  the next version; the fuzz budget gate reads the root package's budget, and
  the testing overview lists `fuzz-host` and `fuzz-rsm` (#1202).
