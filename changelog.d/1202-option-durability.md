### Changed

- `docs/durable-by-default/README.md` lists `WithMemoryLogDB()` and
  `WithLogDB(l)`, the two host options that replace the WAL and with it the
  default durability guarantee (#1202). A new test fails when an exported
  `HostOption` is not classified as weakening or neutral to durability, or
  when a weakening option has no row in that table.
