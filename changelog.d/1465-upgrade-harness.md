### Added

- test: `make test-upgrade` builds a node program against the previous release
  candidate (`UPGRADE_FROM`) and against this tree, and restarts a three-replica
  cluster from the old build onto the new one over the same directories under
  constant writes, with and without encryption, checking every acknowledged
  write, linearizable reads and snapshots in both directions.
