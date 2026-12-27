### Changed

- `ExecuteOnLeader` with a `ctx` that has no deadline is now bounded to five
  minutes over the whole call, waits and retries included, as proposals and
  reads are (#1202). It used to wait without limit. When the bound ends the
  call returns `ErrTimeout`, or a `*LeaderUnavailableError` matching
  `ErrTimeout` while no leader is settled. A deadline of the caller's own is
  kept, however long. The bound is released as soon as the call has returned
  and its last in-process execution has ended.

### Fixed

- `ExecuteOnLeader`: a leader paused while its handler runs withholds the
  answer, reply or handler failure, as a deposed leader does (#1202). A caller
  on another replica gets the next leader's answer. A caller on the paused
  replica itself gets the next leader's answer when this replica learned of
  that leader before the pause took hold; otherwise it waits until
  `ResumeShard` or the end of its `ctx`.
- `ExecuteOnLeader`: a handler that ends its goroutine with `runtime.Goexit` is
  reported as a `*LeaderHandlerError` to a local or a remote caller, which
  used to wait for an answer that never came (#1202). So is a handler error
  whose `Error` method panics, such as a typed nil error, which used to take
  the process down.
- `ExecuteOnLeader`: a leader whose Raft leads the request's term while its
  host's leadership view still trails, at an earlier term or at that term
  naming no leader yet, waits for the view instead of refusing as not
  leading, and a remote caller whose handler returned its context's error
  because the leader's host closed retries on the next leader instead of
  getting a `*LeaderHandlerError` (#1202). A handler that returns another
  error, such as the `ErrClosed` a host call gives once `Close` has begun,
  is still reported to a local or a remote caller as a `*LeaderHandlerError`
  while that replica leads the request's term; once `Close` has handed
  leadership over, the caller retries on the next leader. A local caller still
  waiting when `Close` ends the handler contexts can get `ErrStopped` instead.
- `PauseShard` and `Close` hand leadership over when the replica's Raft leads
  while the host's leadership view, which a listener callback still running
  can hold back, does not yet say so (#1202).
