### Fixed

- `CachedDiskStateMachine` drops its cache before a snapshot recovery starts
  (#1202). A lookup that runs beside the recovery no longer returns a cached
  value that the snapshot has already replaced.
