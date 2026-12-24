### Fixed

- `waldb.Repair` syncs the shard directory before it cuts the segment, also
  when no higher segment is left to remove (#1202). A snapshot export syncs
  its directory after the previous pair is removed.
