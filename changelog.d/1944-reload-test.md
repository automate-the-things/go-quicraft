### Fixed

- docs: the transport guide says what the acceptor checks before it calls a
  `PeerAuthenticator` (the framing of the first frame only) and when its hook
  gets the dialer's request, and the API page says when the deadline of each
  end of a peer-verification exchange starts (#1944).
