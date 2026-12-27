### Fixed

- test/performance: benchmark results now record failed operations (#1202).
  Each harness counts an operation it skips after a failure, the count is
  stored with the scenario and shown in the generated table, and every Go
  harness applies one shared failure floor. Reading or generating from a suite
  with a zero-operation or missing scenario is refused, naming each one. The
  etcd commit latency throughput no longer counts its 100 warm-up proposals,
  the Dragonboat leader wait honours its timeout, and OpenRaft records the
  5 ms heartbeat it runs with.
