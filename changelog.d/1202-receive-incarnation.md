### Fixed

- A repeated install of a snapshot already recorded is delivered to the node
  the receive was admitted on (#1202). It went by shard ID before, so a
  `StopShard`/`StartShard` during the receive could hand it to the new
  incarnation, which never recorded that snapshot.
- A snapshot receive creates its staging directory under the node's write
  lease (#1202). A receive on a shard stopped and removed during it no longer
  re-creates the replica's snapshot directory. The lease is not held while the
  snapshot data is written, so `StopShard` does not wait for the write. A
  failed receive removes the staging directory it did not publish even when
  the shard has stopped since; before, it stayed until the next `StartShard`.
- A receive still writing for a stopped incarnation no longer makes the
  receiver drop the same snapshot sent to the incarnation started after it
  (#1202).
