### Fixed

- `Host.CloseSession` and `Host.RegisterSession` called with a context that has
  already ended leave the caller's session as it was (#1202). Before, the call
  returned `ErrCanceled` or `ErrTimeout` but had already changed the session's
  series ID, and the next proposal on that session failed with
  `ErrInvalidSession`.
