### Fixed

- A pending linearizable read ends with `ErrInvalidOperation` as soon as a
  membership change gives its replica a witness role it was not configured
  with (#1202), also when a leadership change, a refused forwarded read, a
  halt, a stop or a host close is handled first. Only a read already confirmed and covered by the applied index
  ended that way; the others waited for their deadline and returned
  `ErrTimeout`, or never returned without one. `OnLeaderReady` is no longer
  announced on such a replica.
