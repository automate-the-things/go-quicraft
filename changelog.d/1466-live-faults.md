### Added

- test: linearizability under live network faults. Six seeded cases in
  `test/integration/linearizability` (tags `integration quicraft_netfault`)
  check client histories while `test/netfault` cuts partitions between live
  replicas and loses, delays, duplicates and reorders their messages,
  combined with membership churn, snapshot recovery and leadership transfer.
  Each case logs its seed (`QUICRAFT_FAULT_SEED` replays the fault schedule,
  not the timing; every choice is drawn whatever the live cluster looks
  like), asserts its faults happened, and fails on an unknown checker
  verdict. Clients run until the last fault has healed and a post-fault
  window has passed, each side of a cut gets its own client, and a replica
  that recovered from a snapshot is read back through itself.
  `make ci-fault-linearizability` runs them verbosely, so a passing run keeps
  its seeds; they are not in the pull-request gate. A normal build contains
  no injector code.
- test: `netfault.Injected` tells drops by a cut (`Cut`) from link loss
  (`Lost`), and counts messages observed overtaking an earlier message of
  their link (`Reordered`, reported by the transport through
  `netfault.Delivered`).
