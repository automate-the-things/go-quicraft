### Changed

- Both log stores refuse a hard state that goes back (#1463): `SaveState` returns a `*logdb.HardStateRegressionError` (wrapping `logdb.ErrHardStateRegression`) and writes nothing of the batch when an update's state has a lower term than the one it replaces, or in the same term changes a vote that is set. `logdb.State.CheckSuccessor` states the rule. Replay does not check it: a log whose history goes back opens as before.
- memdb `SaveState` checks and applies a batch under one hold of each node's lock, so two saves that each vote in the same term can not both be stored (#1463).

### Fixed

- A waldb writer that passed the write gate and then waited for a shard lock or the retired-replica registry lock now checks the poison flag again under the lock, and refuses with `ErrDBPoisoned` if a writer before it poisoned the DB (#1463).
- memdb `SaveState` publishes the node of a replica that does not exist yet only after the batch is validated, so a refused first save no longer deletes what another writer stored for that replica meanwhile (#1463).
