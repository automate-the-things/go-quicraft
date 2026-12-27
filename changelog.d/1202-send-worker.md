### Fixed

- The QUIC transport's send worker writes waiting heartbeats after each data
  frame of a batch (#1202), so a heartbeat waits for at most the data frame
  being written instead of the whole batch. Heartbeats written on the short
  path are now counted in the sent-message and send-latency metrics. The
  worker clears its batches after each write, so sent entries are no longer
  kept in memory, and a sent snapshot's stream is now fully released. The
  user guide states the link speed a full frame needs within the 2 s send
  deadline.
