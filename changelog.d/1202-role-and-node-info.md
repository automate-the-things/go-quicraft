### Fixed

- `ShardReadReady` now refuses a replica whose membership role does not
  match its configuration with `ErrInvalidOperation`, as the linearizable
  reads already do (#1202).
- The WAL store's `RemoveEntriesTo` with an index of 0 on a node it holds
  nothing for writes nothing, so that node no longer shows up in
  `ListNodeInfo` (#1202).

### Changed

- `HasNodeInfo` is documented as asking for the node's bootstrap record: a
  replica that joined and holds only entries and a stored state reads false
  until its first `StartShard` writes the record (#1202).
