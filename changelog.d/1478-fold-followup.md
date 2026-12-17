### Fixed

- A retry of the membership fold on a heartbeat or a requested tick no longer
  folds a committed batch that is still on its way through the commit path
  (#1478). While such a batch is in flight, the retry folds no further than the
  index already delivered to the commit path, and the batch folds its own
  configuration changes when it is committed.
