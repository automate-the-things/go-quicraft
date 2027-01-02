### Fixed
- transport: the dialer of a peer-verification exchange, of either version,
  ends its side of the stream right after its last frame. It did so only after
  its last `Verify`, so the acceptor waited for that call under its own time
  limit and could refuse a dialer that was still within its own (#1944).
- transport: a peer-verification frame that the end of the stream cuts short is
  refused as malformed, also when the connection ends right after it. It could
  be reported as a lost connection (#1944).
