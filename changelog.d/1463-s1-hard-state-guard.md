### Changed

- A log store refuses a hard state that goes back (#1463): `SaveState` writes nothing of the batch when an update's state has a lower term or a lower commit than the one it replaces, or in the same term changes a vote that is set, and returns an error naming the refused shard and replica. The engine fails that shard alone, with its own refusal as the cause even when the store joins several shards' errors into one, and saves the rest of the batch; the refusal is not retried and is never taken for a sealed barrier.
- On replay, waldb keeps the highest term with the first vote cast in it, the highest commit and the last record's vote window, whatever the order of the records (#1463). When that state is not the node's last state record, the open writes it as one record and syncs it before the DB is returned, so the last record is the state again and compaction keeps it with one pin, through compaction and restart. A vote window that ran out stays out.
- memdb `SaveState` checks and applies a batch under one hold of each node's lock, so two saves that each vote in the same term can not both be stored (#1463).

### Fixed

- A waldb writer that passed the write gate and then waited for a shard lock or the retired-replica registry lock now checks the poison flag again under the lock, and refuses with `ErrDBPoisoned` if a writer before it poisoned the DB (#1463).
- A waldb retirement whose directory fsync fails after the rename poisons the DB before it releases the retired-replica registry lock, so a retirement queued on that lock is refused instead of rewriting the registry without the first one (#1463).
- memdb `SaveState` publishes the node of a replica that does not exist yet only after the batch is validated, so a refused first save no longer deletes what another writer stored for that replica meanwhile (#1463).
