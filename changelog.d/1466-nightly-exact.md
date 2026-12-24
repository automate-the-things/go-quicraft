### Changed

- ci: the consensus nightly counts a fuzz target complete only when the
  test process's own `fuzz: elapsed:` count reaches its `FUZZ_TIME`, so
  the build no longer counts as fuzzing (Go rounds that count to the nearest
  second; a target that printed exactly `FUZZ_TIME` counts as complete).
  A failing fixed seed of the pull-request simulated-cluster run reaches the
  failure issue as `<test>/seed=<n>` with the command that reruns that
  subtest, and a fault-linearizability run that crashes or times out
  reports the seed of the case it was running also after an earlier case
  failed. The length gate reads the last of a command's repeated
  assignments, as GNU make does, and runs the fixed-seed, fault and seeds
  step scripts against stubbed tools.
