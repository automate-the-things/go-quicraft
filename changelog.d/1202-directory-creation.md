### Fixed

- Creating a host or WAL directory syncs the deepest existing directory before
  the first missing level is created (#1202). A directory that cannot be opened
  or synced refuses the call, and its repeat, before anything new exists.
- An empty path is refused with an error matching `fs.ErrInvalid`.
- `EINVAL` and `ENOTSUP` from the parent of an existing directory are tolerated
  only when they come from the flush, not from the open or the close.
- A directory sync whose flush and close both fail reports both errors.

### Documentation

- `HostConfig.MaxRetainedEpochs`: zero disables the purge after a rotation, not
  the purge a snapshot save makes.
- The performance suite's page names the proposal and read loops as the ones
  that count failed operations toward the floor.
