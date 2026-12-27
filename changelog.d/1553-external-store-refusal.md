### Fixed

- host: an `ImportSnapshot` whose snapshot record fails with
  `waldb.ErrDBPoisoned` on a log store other than the built-in `waldb` keeps
  the snapshot directory and its key-epoch pins, whatever the shape of the
  error (#1553). The bare sentinel still means that nothing was written, and
  removes the directory, when the built-in store returns it. A store that
  recorded the snapshot and then returned the bare sentinel lost the files its
  record names. A store that wraps `waldb` counts as another store.
