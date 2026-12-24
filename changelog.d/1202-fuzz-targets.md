### Changed

- test: new fuzz targets in `./pkg/logdb/waldb` call the production decoders
  of the replayed WAL record payloads, the COMPACTED and RETIRED files, the
  WAL format marker and the snapshot record's membership maps, and check what
  each accepts and refuses. `FuzzReplayRecord` and `FuzzReplayMapBounds` also
  bound how much a decode allocates for the bytes it reads.
- build: `make ci-fuzz-mutation` gives `FuzzReadWALFormat`, which writes a
  file per input, the lower execution budget of the other file-writing
  targets.
