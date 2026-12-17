### Changed

- The WAL hard-state record gains a log hold (#1463): `LogHoldIndex`, `LogHoldTerm` and `LogHoldCause`, written under payload type `0x0f` (72 bytes). Directories written by rc.2 (`0x0d`) still open, their state read as not held.
