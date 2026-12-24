### Fixed

- Consensus nightly (#1466): a simulated-cluster fixed seed that is still
  running when its run times out reaches the failure issue with the command
  that reruns it, as a failed fixed seed does; the run is verbose, so the
  output of a test that never ends is still printed. The gate on the night's
  run lengths reads the command's arguments as the shell splits them, so a
  trailing comment is no argument, and refuses, naming the line, a
  `CLUSTERPROOF_TIMEOUT` or `FUZZ_TIME` assigned in any form but
  `name=value` (`:=`, `::=`, `:::=`, `?=`, `+=`, `!=`), whose value it
  cannot know. A failing clusterproof run prints a rerun command with the
  run's own `CLUSTERPROOF_TIMEOUT`, so a long run is not stopped early when
  repeated.
