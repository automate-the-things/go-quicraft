### Fixed

- test/proposer: the loops that ask for the leader before each attempt now try
  again when a leader refuses with `ErrTransferInProgress`, within the time the
  caller gave. An old leader can report itself as leader for a few milliseconds
  after a leadership transfer, and a test that asked it in that window failed
  (#1904).
