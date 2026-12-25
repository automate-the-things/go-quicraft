### Fixed

- host: `Host.Close` now waits for a `StopShard` or `StopReplica` that was
  already running when it began, and joins the stopped state machine's `Close`
  error into its own result (the stop's caller still gets it too) (#1202).
  Before, `Close` could close the LogDB and release `NodeHostDir` while that
  state machine was still closing.
- host: `Host.Close` now cancels an `ImportSnapshot` that is still running and
  waits for it before it releases `NodeHostDir`; the import rolls back and
  returns `ErrClosed`. A reader blocked in `Read` holds `Close` until `Read`
  returns.
- host: when `Host.Close` has waited 2 seconds for snapshot sends still running,
  it logs one WARN. The wait has no timeout: each send ends when it completes
  or a chunk deadline passes, so a large send that keeps making progress holds
  `Close` for the whole transfer.
- host: an `ImportSnapshot` that `Close` interrupted with an error other than
  its cancellation returns that error joined with `ErrClosed`; an import whose
  snapshot is already recorded is not rolled back and must be repeated with the
  same artifact.
