### Fixed

- contrib/dragonboat: a session registration (`ProposeSession`) whose shard
  stops before the registration reaches it is reported as `RequestTerminated`,
  like one the stop finds in flight. It was reported as `RequestAborted`
  (#1904).
