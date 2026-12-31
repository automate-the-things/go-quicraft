### Fixed

- engine: the clean-up of old snapshot directories no longer stops at the
  first directory it cannot remove (#1202). The other old directories are
  still removed, the removals are flushed to disk, and the logged error names
  every directory that could not be removed.
