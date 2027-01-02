### Fixed

- `Host.CloseSession` and `Host.RegisterSession` leave the caller's session as
  it was on every refusal that comes before the entry is accepted, such as a
  draining host, a paused or failed shard, a sealed barrier, a full proposal
  queue or no known leader (#1202). Before, the call returned the error but had
  already changed the session's series ID, and the next proposal on that
  session failed with `ErrInvalidSession`.
- A disk monitor callback that calls `panic(nil)` in a program run with
  `GODEBUG=panicnil=1` panics to the caller of the sample (#1202). Before, the
  panic was swallowed and the sampling call returned.
