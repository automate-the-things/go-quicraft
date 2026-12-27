### Fixed

- host: overlapping `Host.CloseMemberConnections` calls for one member no
  longer both count the same inbound connection; the counts they return add up
  to the number of connections closed (#1734).
