### Fixed

- host: `Host.RelocateReplica` refuses with `ErrInvalidOperation` to change a
  recorded `DataDir` from the `snapshots` directory of the `NodeHostDir` to
  `""`, or the reverse. Both name the same snapshot tree, so removing the old
  directory after the call would have removed the replica's live data (#1706).
- host: `Host.RelocateReplica` compares directories on disk as well as by name,
  so a symbolic link, or another spelling on a filesystem that ignores case, no
  longer hides that the new directory is the `snapshots` directory of the
  `NodeHostDir` or lies inside the old directory. A new tree or snapshot that
  links into the old directory is refused too, as is a directory whose lookup
  fails (#1706).
- host: `Host.RelocateReplica` refuses to move a replica with the recorded
  `DataDir` `""` and no snapshot to a directory inside the `NodeHostDir`, or
  one containing it, and a replica whose snapshot lies elsewhere to a directory
  inside its recorded `DataDir`: removing the old directory would have removed
  the snapshots taken after the move (#1706).
