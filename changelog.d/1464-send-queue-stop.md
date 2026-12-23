### Fixed

- A send queue whose worker ended on `Stop` takes no message and counts no
  bytes (#1464): a message offered while the transport stopped is refused
  instead of staying counted in a queue no worker drains.
