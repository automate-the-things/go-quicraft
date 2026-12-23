### Added

- test: `make test-upgrade` builds a node program against the previous release
  candidate (`UPGRADE_FROM`) and against this tree, and restarts a three-replica
  cluster from the old build onto the new one over the same directories under
  constant writes, with and without encryption, checking every acknowledged
  write, linearizable reads and snapshots in both directions. Each replica
  first restarts on the new build with no transport and must serve a write it
  applied before it stopped, while its peers' terms stay put and it lacks a
  write they committed meanwhile. CI runs it in the toolchain-suites job when a
  change touches the Raft core, the WAL, the transport, the wire types, the
  version switch or the harness.
