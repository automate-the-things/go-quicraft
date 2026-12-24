### Fixed

- Raft (#1202): a leader sends no log entry of a term that is not yet on
  stable storage. A replica that is the only voter, with observers, now
  saves its new term and vote before any `Replicate` of that
  term leaves, so that a crash cannot let it send a different entry at the
  same index and term (Log Matching); a shard with two or more voters
  pipelines as before.
- Raft (#1202): while a sole voter's new term is being saved, heartbeat
  replies queue at most one probe per observer instead of one per reply.
- Engine (#1202): a failed shard refuses messages from its peers and releases
  what its inbox and read queue held, instead of queueing messages nothing
  will process.
