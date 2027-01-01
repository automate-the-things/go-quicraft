### Fixed

- host: a repeated snapshot that did not reach the shard is reported as a
  failed receive (#1202). A replica that already holds the snapshot gives the
  recorded one to raft again; when raft's queue refused every attempt, the
  receive only logged a warning and the sender counted the transfer as
  delivered. The receive now fails with `deliver_install` and `ErrSystemBusy`,
  as it does for a first delivery, and the sender learns that the transfer did
  not reach the shard. The recovery of a replica behind the snapshot is still
  requested, and when that fails too the error names both causes.
