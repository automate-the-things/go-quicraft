### Fixed

- host: `Host.RelocateReplica` refuses a new replica directory that is a
  symbolic link to the old directory itself, also without a recorded snapshot
  (#1706).
- host: `Host.RelocateReplica` refuses a new path whose symbolic links pass
  through the old directory and end outside it: removing the old directory
  would break the path (#1706).
- host: `Host.RelocateReplica` flushes the directories that hold the symbolic
  links of the new path, and those above their targets, before it writes the
  record; a directory that cannot be flushed refuses the move (#1706).
