### Added

- A limit on the snapshots a host sends (#2420): new
  `TransportConfig.MaxSnapshotSendRate` is what one host sends in snapshots, in
  bytes per second, over all its transfers together. They share the rate evenly
  and at most eight run at once, fewer where a large membership makes the chunk
  frames larger; a further one waits for its turn. With a rate set, a frame is
  what the rate passes in one second, between 64 KiB and 2 MiB, and larger where
  at least half of it would not be data or a receiver would refuse the number of
  chunks. Heartbeats, votes and log entries are not delayed. 0, the
  default, is no limit; a rate below 64 KB/s is refused. Upgrade every host that
  receives snapshots before you give a host that sends to it a rate.
- `SnapshotSendRateTooLowError`: a snapshot is not sent when the rate cannot pass
  one of its frames in 15 seconds: at the least rate a frame of more than 960 KiB.
  The error names the rate that is needed. It is logged, and counted in
  `IncMessagesDropped` with the new reason `snapshot_send_rate` (#2420).

### Changed

- A host that receives a snapshot allows it 30 seconds for each chunk the sender
  declares, also when that is longer than an hour, which was the most before. A
  transfer must move at least 4 KB/s on average over the last minute, once its
  first minute is over, where 1 KB/s over its whole time was enough (#2420).
- A snapshot in small chunks takes no more of `MaxSnapshotReceiveMemory` than
  one in large chunks. A receiver keeps the membership once for each snapshot and
  the path and record of a file once for each file, and counts these and the data.
  The fixed record of each chunk counts against an allowance on top, one
  sixty-fourth of the data of its own transfer, and against the setting beyond
  that. Each transfer a host receives at once has a fixed reserve of 4.79 MiB
  besides (#2420).
- A snapshot whose chunks do not all have the same membership is refused as
  `malformed` (#2420).

### Fixed

- A snapshot with a very large membership goes out in frames the format allows:
  its chunks carry less data. One that cannot be sent so is refused before its
  stream is opened (#2420).
- A slow disk no longer holds back the shards of an engine worker that sends a
  snapshot: the transfer opens the snapshot's file itself (#2420).
