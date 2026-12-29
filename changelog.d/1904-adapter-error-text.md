### Fixed

- contrib/dragonboat: the text of `statemachine.AdapterUpdateError` leaves the
  index out when it is 0. A concurrent or on-disk state machine reports one
  error for a whole batch, so its error printed "update failed at index: 0",
  which named no entry (#1904).
