### Fixed

- A send whose write fails closes only the connection it failed on (#1202).
  When a write on an old connection failed after a new connection to the same
  address was already in use, the transport closed the new, healthy one too,
  and every stream on it. The periodic connection sweep now also evicts only
  the streams of each dead connection it removes.
- The transport's accept loop waits 100 ms after a failed accept while the
  transport is running (#1202), as it does after a recovered panic, instead of
  retrying at once on a listener that fails on every call.

### Documentation

- `OnConnectionFailed` fires for every dial that is started and fails, not for
  an address that is invalid or does not resolve, and, for an established
  connection, only when the periodic connection sweep finds it closed: a loss
  that a send notices first is followed by a re-dial without this event.
