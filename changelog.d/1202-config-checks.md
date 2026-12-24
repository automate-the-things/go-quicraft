### Changed

- `TransportConfig.Validate` refuses a `MaxSnapshotReceiveMemory` above 0 but
  below the memory one largest snapshot chunk needs
  (`proto.MaxSnapshotChunkDataLen`, 8 MiB, plus 64 KiB) (#1202). Such a budget
  cannot hold one chunk of the largest legal size; a host with a smaller value
  must raise it even if its snapshots were small enough so far. 0 still selects
  the default.
- `HostConfig.Validate` refuses a `NumWorkers` above 4096 (#1202).

### Fixed

- Both "receive memory budget exhausted" snapshot rejections name
  `MaxSnapshotReceiveMemory`; the per-peer one also names the share a peer may
  use (#1202).
- A dialer that refuses the peer proof while the acceptor's verification hook
  is still running is reported on the acceptor as refused by the peer, not as
  timed out (#1202).
- The transport reads a pooled connection and its identity in one locked read
  when it reuses or retries a stream, so a connection replaced in between is
  not judged by the other's identity (#1202).

### Documentation

- A snapshot transfer is held in memory, and one peer gets ceil(n/2) of the n
  receive slots and the same share of `MaxSnapshotReceiveMemory` (512 MiB at
  the defaults); a larger snapshot is refused on every attempt (#1202).
- `SnapshotsDisabled` turns off only the entry-count trigger: `SnapshotLogBytes`
  and `MaxTotalInMemLogSize` still trigger snapshots. Manual-only snapshots need
  `SnapshotsDisabled` plus `SnapshotLogBytes = NoLimit` (#1202).
- `OnConnectionFailed` fires for every dial that fails after the address was
  resolved, except for a target without a host such as `":5000"`, which is
  refused after it resolves without the event (#1202).
- CRL files are read and verified again at every `CheckInterval`; the content
  hash only decides whether `CRL reloaded` is logged (#1202).
- `WithMemoryLogDB()` keeps only the Raft log and vote in memory; snapshots, the
  host identity, the lock file and an on-disk state machine's own files are
  still written (#1202).
