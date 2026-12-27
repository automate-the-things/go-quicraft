### Fixed

- Snapshots after an aborted apply (#1494): when a state machine's `Update`
  panicked or called `runtime.Goexit` after part of a batch was applied, a
  later snapshot could pair the newer applied index with an older term. Such
  a snapshot is now refused until a snapshot recovery or a restart
  replaces the state.
