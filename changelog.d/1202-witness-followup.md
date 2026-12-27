### Fixed

- Role-mismatched replicas (#1202): a full replica that the shard's membership
  lists as a witness refuses `StaleRead`, `QueryLocalNode` and `StaleReadBuf`
  from the moment the shard is published by `StartShard`, not only once the
  engine has loaded it, and `ShardMembership` never shows the replica listed
  as a witness before the refusal applies.
- Local reads (#1202): `FollowerRead`, `StaleRead`, `StaleReadBuf` and
  `QueryLocalNode` drop an answer whose lookup ran while the membership named
  the replica a witness and return `ErrInvalidOperation`; `StaleReadBuf`
  releases the buffer it drops.
- Linearizable reads also refuse a replica with a role mismatch (#1202), with
  `ErrInvalidOperation`.
- Session calls and writes (#1202): `NewSession`, `NewSessionWithOwner`,
  `RegisterSession`, `CloseSession`, `Propose` and `ProposeWithSession` on a
  replica with a role mismatch return `ErrInvalidOperation` at once instead of
  timing out while the leader applies the entry. A `RegisterSession` or
  `CloseSession` refused on a witness or a mismatched replica leaves the
  caller's session as it was.
