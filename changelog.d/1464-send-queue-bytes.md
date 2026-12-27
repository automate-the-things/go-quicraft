### Added

- Send queues bounded by bytes (#1464): new `HostConfig.MaxSendQueueSize`
  limits the bytes of Raft messages queued for one peer. A message that would
  pass it is dropped, counted with reason `queue_full` in the dropped messages
  metric, and Raft resends it. A queue holding nothing always takes one
  message, however large, and heartbeats are not counted. 0 selects the
  default, which is currently no limit; `config.NoLimit` means no limit.
