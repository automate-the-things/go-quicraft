### Changed

- ci: the consensus nightly fuzzes the consensus packages for 60 minutes
  (`FUZZ_TIME` 360s on each of their ten targets) and runs a new
  `clusterproof` job: `make test-clusterproof` for 50 cycles on a seed
  derived from the run, its harness log uploaded on failure and its seed
  commented on the failure issue with the command that reruns it.
  `make test-clusterproof` takes its go test timeout from
  `CLUSTERPROOF_TIMEOUT` (default 600s, as before).
  `TestConsensusNightly_Lengths` in `test/buildgates` pins both lengths,
  counting the fuzz targets on disk, and each job's time limit over them.
