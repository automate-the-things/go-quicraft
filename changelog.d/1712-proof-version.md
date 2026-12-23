### Fixed

- Peer verification (#1712): the peer-proof frame carries the wire window's
  previous frame version, so the exchange passes between two adjacent builds
  during a wire version change. A connection that ends during the exchange
  (the peer closed it, the network was lost, or this host is stopping) is
  still not admitted, but is no longer reported as a refused peer: it fires no
  `OnPeerVerificationFailed` and is not logged or counted as a protocol
  violation. A close by the peer that refuses this host is still reported.
