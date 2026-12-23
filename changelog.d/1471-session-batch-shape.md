### Fixed

- Client sessions (#1471): client-session entries get the same results in any
  batch shape. A replica now gives each session entry the same duplicate
  answer, refusal, recorded result and session activity index whether it
  applies the committed log one entry at a time or in batches, so every
  replica ends with the same session table and snapshot. Users of client
  sessions (`NewSession`, `SyncProposeWithSession`) are affected; a client
  that sends many proposals in a row is no longer refused once its batch
  passes the response-cache limit. Entries of different clients are still
  applied to the state machine in one `Update` call; consecutive entries of
  one client are applied in separate calls.
