### Added

- A limit on the snapshots a host sends (#2420): new
  `TransportConfig.MaxSnapshotSendRate` is what one host sends in snapshots, in
  bytes per second, over all its transfers together. They share the rate evenly
  and at most eight run at once, fewer where a large membership makes the chunk
  frames larger; a further one waits for its turn. With a rate set, a frame is
  what the rate passes in one second, between 64 KiB and 2 MiB, and at least half
  of it is data. Heartbeats, votes and log entries are not delayed. 0, the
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
  one in large chunks: the file path, the file record and the membership are
  decoded and count once for each file, and every chunk keeps only its data in
  memory. The record of each chunk and one buffer for each transfer count against
  an allowance on top of the setting: one sixty-fourth of it, and 512 KiB for
  each transfer a host receives at once. A membership that needs a larger buffer
  takes the rest from the setting during the transfer (#2420).
