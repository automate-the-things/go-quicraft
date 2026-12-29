### Fixed

- contrib/dragonboat: a session registration (`ProposeSession`) whose shard
  stops before the registration reaches it is reported as `RequestTerminated`,
  like one the stop finds in flight. It was reported as `RequestAborted`, or
  as `RequestDropped` when the stop came after the registration had found the
  shard (#1904).
- contrib/dragonboat: `ProposeSession` looks its shard up once before it
  starts the operation. A stop between its two lookups made the call return
  `ErrShardNotFound` for a shard it had found (#1904).
- contrib/dragonboat: `Session.ValidForSessionOp` refuses a session whose
  `ShardID` field was changed after the session was made, so `ProposeSession`
  returns `ErrInvalidSession` for it. The registration went to the shard the
  session was made for, not to the one the field names (#1904).
