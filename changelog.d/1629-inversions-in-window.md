### Fixed

- A live fault case whose links reorder messages is judged on reordering over
  its whole fault window (#1629): the fault workload's stop reads the
  inversion counts after the window's wait and before it heals the faults,
  instead of each case reading them before that wait, so a reordering late in
  the window counts. A case without link faults is not judged on reordering.
