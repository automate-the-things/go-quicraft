### Fixed

- tests: a failed check in the transport, engine, host and logdb tests now releases what it holds and reports its own message instead of blocking until the package timeout, and the StopShard read test waits for the read to park instead of sleeping (#1202).
