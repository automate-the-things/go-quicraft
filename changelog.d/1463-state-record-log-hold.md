### Changed

- The WAL hard-state record gains a log-hold field (#1463): it is written under payload type `0x0f` (56 bytes), and directories written by rc.2 (`0x0d`) still open, their state read with no hold.
