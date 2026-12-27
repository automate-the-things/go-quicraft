### Added

- test: a `quicraft_netfault` transport test pins that a cut installed while a
  snapshot stream is paused stops the stream at its next chunk, so the cut
  replica never receives it and it never counts as delivered (#1609).
- test: on both snapshot send paths, a stream is numbered and checked against
  the cut only once its `OpenStreamSync`, blocked on the peer's stream credit,
  returns; and a cut before the final chunk stops the stream, while one whose
  final chunk was written before the cut may be received during it.
  The final chunk is checked, written and recorded finished in one step
  against cut changes (`netfault.SnapshotChunkWrite`), so a cut asked for
  mid-write waits for the write, and no completed stream counts as in progress.
  A stream is judged by its reception (`netfault.SnapshotReceived`), reported
  before the handler runs, so a handler that returns after the rejoin cannot
  hide a reception during the cut. `netfault.SnapshotLeaks`, bounded by
  `IsolateMark` and `RejoinMark`, tells the two apart over the whole window up
  to the rejoin, and the linearizability isolation case fails on a stream in
  progress at the cut that reaches the node during it (#1602).
