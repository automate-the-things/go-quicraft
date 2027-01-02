### Fixed

- A disk monitor callback that ends its goroutine with `runtime.Goexit` no
  longer silences the monitor (#1202). The warning, full and recovery callbacks
  that come after it run again. Before, they were queued and never called, so a
  full disk or its recovery went unreported until a restart.
