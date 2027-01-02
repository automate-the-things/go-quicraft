### Fixed

- `Host.CloseSession` and `Host.RegisterSession` called with a context that has
  already ended leave the caller's session as it was (#1202). Before, the call
  returned `ErrCanceled` or `ErrTimeout` but had already changed the session's
  series ID, and the next proposal on that session failed with
  `ErrInvalidSession`.
- The callbacks queued behind a disk monitor callback that ends its goroutine
  with `runtime.Goexit` run at once (#1202). Before, they waited for the next
  sample, so a full callback that freed space, sampled again and exited left the
  recovery unreported when no later sample came.
