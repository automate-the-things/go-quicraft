### Fixed

- The QUIC transport's send worker lets go of a batch's messages also when the
  send ends in a panic or a `runtime.Goexit`, which a metrics callback can
  cause (#1202). Their entries and snapshot metadata no longer stay in memory
  until a later batch overwrites them.
