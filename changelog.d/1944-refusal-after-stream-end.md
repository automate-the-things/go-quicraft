### Fixed
- transport: the acceptor of a peer-verification exchange, of either version,
  no longer reports the dialer's refusal as its own when the dialer closes the
  connection just after the end of its stream. It counted a refused peer and
  called `OnPeerVerificationFailed` for a dialer it had accepted (#1944).
