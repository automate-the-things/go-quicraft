### Fixed

- The per-package coverage check refuses a minimum that is not one number,
  such as `.` or `1.2.3` (#1202); it used to compare it as text, so a typing
  error in `COVER_MIN` could weaken the floor.
