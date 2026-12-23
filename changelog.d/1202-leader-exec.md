### Changed

- `ExecuteOnLeader` with a `ctx` that has no deadline is now bounded to five
  minutes over the whole call, waits and retries included, as proposals and
  reads are (#1202). It used to wait without limit. When the bound ends the
  call returns `ErrTimeout`, or a `*LeaderUnavailableError` matching
  `ErrTimeout` while no leader is settled. A deadline of the caller's own is
  kept, however long.

### Fixed

- `ExecuteOnLeader`: a leader paused while its handler runs withholds the
  answer, reply or handler failure, as a deposed leader does, and the request
  is retried on the next leader (#1202).
- `ExecuteOnLeader`: a handler that ends its goroutine with `runtime.Goexit` is
  reported as a `*LeaderHandlerError` to a local or a remote caller, which
  used to wait for an answer that never came (#1202).
- `PauseShard` and `Close` hand leadership over when the replica's Raft leads
  while the host's leadership view, which a listener callback still running
  can hold back, does not yet say so (#1202).
