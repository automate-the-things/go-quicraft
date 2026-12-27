### Fixed

- A failed benchmark operation now shows as `, N failed` in every generated
  performance table, including the tables of scenarios only one system
  measured (#1202).
- Creating a directory that already exists no longer refuses a start when its
  parent sits on a filesystem without directory sync: a sync of the parent
  that fails with `EINVAL` or `ENOTSUP` is tolerated, as a permission error
  from opening the parent is. A permission error from the parent's flush or
  close, every error of the directory itself and every other error of the
  parent is returned (#1202).
- A host or WAL directory creation repeated after one that failed or was
  killed part way now makes every created level durable: the levels are
  created top-down, each after the entry naming the level above it is
  durable, and the repeat syncs the parent of the deepest existing level
  first (#1202).

### Changed

- The log message of a panic or `runtime.Goexit` in a resilient run is
  `user code ended a resilient run; resuming it`, replacing `panic recovered
  in a resilient run; resuming it`; a log filter matching the old text must
  change (#1202).
