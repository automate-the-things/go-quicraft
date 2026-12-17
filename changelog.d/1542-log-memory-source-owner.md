### Fixed

- A host clears only the log-memory gauge source it installed (#1542): hosts
  sharing one metrics collector no longer clear each other's
  `quicraft_logdb_memory_bytes` source on `Close`, and a host whose LogDB
  reports no log memory never clears the source of another host. Hosts
  share a collector whatever sampling wrappers sit around it, including a
  collector value that cannot be compared. A setter that panics or calls
  `runtime.Goexit` leaves the gauge with the host that owned it, and no
  setter is called with a host lock held, so a setter may close another host.
