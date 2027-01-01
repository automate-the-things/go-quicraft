### Fixed
- transport: a passed peer-verification exchange, of either version, ends its
  stream in both directions. The acceptor did not read the dialer's end of the
  stream, so the stream could hold a place in the dialer's stream limit for as
  long as the connection lived. Bytes after the last frame of an exchange are
  now refused (#1944).
- transport: a malformed frame in a peer-verification exchange is always
  reported as the refusal it is. A peer that closed the connection right after
  such a frame could be reported as a lost connection or as timed out (#1944).
