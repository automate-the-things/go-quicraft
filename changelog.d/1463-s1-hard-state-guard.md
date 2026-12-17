### Changed

- A log store refuses a hard state that goes back (#1463): `SaveState` writes nothing of the batch when an update's state has a lower term than the one it replaces, or in the same term changes a vote that is set, and returns an error naming the refused shard and replica. The engine fails that shard alone and saves the rest of the batch; the refusal is not retried. On replay, waldb keeps the highest term with the vote stored in that term and the highest commit, whatever the order of the records, through compaction and restart.
- memdb `SaveState` checks and applies a batch under one hold of each node's lock, so two saves that each vote in the same term can not both be stored (#1463).

### Fixed

- A waldb writer that passed the write gate and then waited for a shard lock or the retired-replica registry lock now checks the poison flag again under the lock, and refuses with `ErrDBPoisoned` if a writer before it poisoned the DB (#1463).
- A waldb retirement whose directory fsync fails after the rename poisons the DB before it releases the retired-replica registry lock, so a retirement queued on that lock is refused instead of rewriting the registry without the first one (#1463).
- memdb `SaveState` publishes the node of a replica that does not exist yet only after the batch is validated, so a refused first save no longer deletes what another writer stored for that replica meanwhile (#1463).
