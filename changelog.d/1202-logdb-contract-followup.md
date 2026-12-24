### Fixed

- Log store contract follow-up (#1202): `Host.HasNodeInfo` answers from the
  bootstrap record, and no longer reports a replica as bootstrapped when the
  store holds only its compaction floor, a snapshot or a hard state. Recovery
  ignores snapshot metadata a store returns together with
  `logdb.ErrNoSnapshot`, so the gap repair cannot remove entries on its index.
  memdb's `RemoveEntriesTo` at index 0 changes nothing: it no longer makes
  `ListNodeInfo` list a node the store has not seen, and still refuses a
  retired node with `logdb.ErrReplicaRetired`.
