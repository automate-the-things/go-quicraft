### Changed

- transport: no TLS session is resumed between members (#1734). Members issue
  no session tickets and keep no client session cache, so every connection, a
  reconnect included, is a full handshake that verifies the peer's chain
  against the current trust pool and, when `RevocationConfig` is set, checks
  its leaf for revocation. A
  reconnect costs one certificate flight and one handshake signature per side;
  TLS 1.3 resumption without early data saved no round trip. A member of the
  previous build still connects: it is offered no ticket, and the tickets it
  issues are not kept. Two members still on the previous build go on resuming
  sessions with each other until one of them is upgraded; no operator step is
  needed. With no resumed session there is no early data, so
  `TransportConfig.Enable0RTT` has no effect; it is still accepted. The row `member-connection-close`
  is shipped.
