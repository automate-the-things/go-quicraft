### Fixed

- A `waldb` store whose directory flush fails now refuses every further write
  with `ErrDBPoisoned` as soon as that flush has failed (#1202).
