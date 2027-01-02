### Documentation

- `docs/multi-group-host/api.md` now says that a proposal or read that reaches
  Raft while `Close` hands leadership off ends with `ErrTransferInProgress`, not
  `ErrClosed`. After that error the proposal may be sent again to the new
  leader; after any other error, check `MaybeApplied` first (#2433).
