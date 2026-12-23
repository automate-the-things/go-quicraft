### Added

- test: linearizability under live network faults. Six seeded cases in
  `test/integration/linearizability` (tags `integration quicraft_netfault`)
  check client histories while `test/netfault` cuts partitions between live
  replicas and loses, delays, duplicates and reorders their messages,
  combined with membership churn, snapshot recovery and leadership transfer.
  Each case logs its seed (`QUICRAFT_FAULT_SEED` replays the fault schedule,
  not the timing), asserts its faults happened, and fails on an unknown
  checker verdict. `make ci-fault-linearizability` runs them; they are not in
  the pull-request gate. A normal build contains no injector code.
