### Fixed
- transport: a passed peer-verification exchange, of either version, ends its
  stream in both directions. The acceptor did not read the dialer's end of the
  stream, so the stream could hold a place in the dialer's stream limit for as
  long as the connection lived. Bytes after the last frame of an exchange are
  now refused (#1944).
