### Added

- A deterministic simulated cluster of real raft peers (#1466) runs seeded fault schedules (message loss, duplication and reordering, crashes, torn writes, withheld applies, membership changes, leadership transfers, network cuts) and checks election safety, log matching, durable commits and state machine safety after every step; a failing seed replays exactly.
