### Fixed

- Witnesses and role-mismatched replicas (#1202): `StaleRead`,
  `QueryLocalNode` and `StaleReadBuf` on a witness return
  `ErrInvalidOperation` instead of reading its empty state machine. A replica
  whose configured witness role disagrees with the replicated membership (a
  full replica added as a witness, or the reverse) refuses `FollowerRead`,
  `StaleRead`, `QueryLocalNode` and `StaleReadBuf` with `ErrInvalidOperation`
  until the two agree, also after a restart and also when the mismatch is
  learned while a `FollowerRead` waits. An observer promoted to voter keeps
  serving.
- Session calls on a witness (#1202): `NewSession`, `NewSessionWithOwner`,
  `RegisterSession` and `CloseSession` return `ErrInvalidOperation` at once
  instead of timing out while the leader applies the entry.
- Reserved client ID (#1202): `NewSession` no longer draws
  `sm.ResultSessionExpired` as a client ID, and `RegisterSession` refuses it
  with a `*SessionError` wrapping `ErrInvalidSession`; a session with that ID
  read as expired although it was registered.
- Session snapshots (#1202): a snapshot whose session table caches a result
  with more than 64 MiB of `Data` fails at save time instead of writing a
  snapshot the reader refuses on recovery. Snapshots of the shard succeed
  again once the client acknowledges that result or its session ends.
- `StaleReadBuf` (#1202): a state machine lookup that panics or calls
  `runtime.Goexit` no longer leaves the shard's read guard held.
