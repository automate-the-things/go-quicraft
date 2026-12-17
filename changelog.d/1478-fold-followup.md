### Fixed

- A retry of the membership fold on a heartbeat or a requested tick folds no
  further than the last committed index already handed to the commit path
  (#1478). A heartbeat that arrived while a committed batch was still on its
  way through the commit path could fold that batch's configuration changes
  before the batch was committed locally. The batch now folds them itself.
