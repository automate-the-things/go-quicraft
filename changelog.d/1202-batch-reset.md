### Fixed

- `MessageBatch.Reset` clears `MaxBinVer` too (#1202). A batch taken back
  from a pool no longer carries the previous sender's highest wire version.
