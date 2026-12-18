### Added

- test: a `quicraft_netfault` transport test pins that a cut installed while a
  snapshot stream is paused stops the stream at its next chunk, so the cut
  replica never receives it and it never counts as delivered (#1609).
