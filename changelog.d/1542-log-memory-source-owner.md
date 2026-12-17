### Fixed

- The first host to install its log-memory source on a metrics collector
  owns the `quicraft_logdb_memory_bytes` gauge until it closes (#1542): a
  later host on the same collector installs nothing and logs that once, and
  closing the owner clears the gauge. An install that panics or calls
  `runtime.Goexit` does not make the host the owner. A closed or failed
  host's callback reads 0. Use one collector per host when the gauge matters.
