### Added

- ci: the consensus nightly mutation-fuzzes `pkg/internal/raft`, `session` and
  `engine` for a fixed time per target (`make fuzz-raft fuzz-session
  fuzz-engine FUZZ_TIME=…`); a failing input is printed and uploaded (#1629).
- ci: each fresh simulated-cluster seed is printed before it runs and bounded
  by `-test.timeout` and `timeout`; a hung seed counts as failed and the loop
  goes on. The failing seeds of the simulated cluster and of linearizability
  under live faults are commented, with their replay commands, on the
  nightly's failure issue (#1629).
- test: `make ci-netfault` also runs the fault-evidence tests that start no
  cluster (`^TestFaults_(Recovery|CountingJoiner)`), so a pull request runs
  them, and fails if the pattern matches no test (#1629).

### Fixed

- test: the rate-limit rejoin test of the snapshot receiver waits until the
  reception is recorded, not only signalled, before it rejoins (#1629).
