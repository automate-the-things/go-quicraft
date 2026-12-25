### Fixed

- `ShardReadReady` now refuses a replica whose configured witness role
  disagrees with the membership with `ErrInvalidOperation`, as the linearizable
  reads already do (#1202).
- The WAL store's `RemoveEntriesTo` with an index of 0 on a node it holds
  nothing for no longer makes that node show up in `ListNodeInfo` (#1202);
  it writes nothing: no log record and no segment pin.

### Changed

- `HasNodeInfo` is documented as asking for the node's bootstrap record: a
  replica that joined and holds only entries and a stored state reads false
  until its first `StartShard` writes the record (#1202).
