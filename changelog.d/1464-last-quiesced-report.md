### Fixed

- A leader admits proposals again within one election timeout when a full
  follower frees its log to below 70 percent of the limit just as the shard
  goes quiet (#1464): a follower whose last report before the shard quiesced
  named a full log now reports its room even when it compacts before its first
  quiesced report. Before, the leader kept refusing until the old report
  expired, two election timeouts later.
