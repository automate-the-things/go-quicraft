### Added

- A limit on the snapshots a host sends (#2420): new
  `TransportConfig.MaxSnapshotSendRate` is what one host sends in snapshots, in
  bytes per second, over all its transfers together. They share the rate evenly
  and at most eight run at once; a further one waits for its turn. With a rate
  set, a chunk carries what the rate passes in one second, between 64 KiB and
  2 MiB. Heartbeats, votes and log entries are not delayed. 0, the default, is
  no limit; a rate below 64 KB/s is refused. Upgrade every host that receives
  snapshots before you give a host that sends to it a rate.

### Changed

- A host that receives a snapshot allows it 16 seconds for each chunk the sender
  declares, also when that is longer than an hour, which was the most before. A
  transfer must move at least 4 KB/s on average over the last minute, once its
  first minute is over, where 1 KB/s over its whole time was enough (#2420).
- A snapshot in small chunks takes no more of `MaxSnapshotReceiveMemory` than
  one in large chunks: the file path and the membership count once for each
  file, and the record of each chunk counts against an allowance of its own, one
  sixty-fourth of the setting on top of it (#2420).
