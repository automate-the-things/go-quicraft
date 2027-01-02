### Fixed
- transport: the acceptor of a peer-verification exchange, of either version,
  no longer reports the dialer's refusal as its own when the dialer closes the
  connection just after the end of its stream. It counted a refused peer and
  called `OnPeerVerificationFailed` for a dialer it had accepted (#1944).
- transport: a peer-verification frame that the end of the stream cuts short is
  refused as malformed also when the connection closes before that end is read,
  if the end is known to be inside the frame. It was reported as a lost
  connection (#1944).
