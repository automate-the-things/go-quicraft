### Changed

- transport: no TLS session is resumed between members (#1734). Members issue
  no session tickets and keep no client session cache, so every connection, a
  reconnect included, is a full handshake that verifies the peer's chain
  against the current trust pool and checks its leaf for revocation. A
  reconnect costs one certificate flight and one handshake signature per side;
  TLS 1.3 resumption without early data saved no round trip. A member of the
  previous build still connects: it is offered no ticket, and the tickets it
  issues are not kept. With no resumed session there is no early data, so
  `TransportConfig.Enable0RTT` has no effect. The row `member-connection-close`
  is shipped.
