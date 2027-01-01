### Documentation

- `docs/multi-group-host/api.md` now says that a proposal or read still queued
  when `Close` hands leadership off ends with `ErrTransferInProgress`, not
  `ErrClosed` (#2433).
