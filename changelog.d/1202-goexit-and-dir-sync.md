### Fixed

- A callback run through the resilient runner (listener callbacks,
  revocation notifications) that ends its goroutine with `runtime.Goexit` is
  now reported with one contained diagnostic naming `ErrGoexit`, as a panic
  is (#1202).
- Creating a directory that already exists now also syncs its parent, so a
  start repeated after one that failed before the parent's sync makes the
  entry that names the directory durable. A parent that cannot be opened for
  lack of permission is tolerated (#1202).
