### Changed

- deps: `github.com/quic-go/quic-go` is v0.67.0 and `github.com/jeremyhahn/go-enclave`
  is v0.13.19-alpha in every module that requires them (#1202). quic-go's
  packet-protection AEAD dispatch and its `go 1.26.0` directive are unchanged,
  so the FIPS 140-3 path is the same; go-enclave needs no code change here,
  and its license is now Apache-2.0 (it was MIT).
  There is no API, wire or disk format change in this library. A new transport
  test pins that a write on a stream the peer reset, after the peer also closed
  the connection, reads as a frame rejection, and that the next send dials a
  new connection on the data and heartbeat paths.
