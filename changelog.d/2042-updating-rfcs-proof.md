### Documentation

- The index of the pinned references states for RFC 9846, RFC 9549 and two
  errata only what a test or the source of quic-go shows: fresh key shares on
  both sides, a session ticket that reaches a dialing host, a ClientHello
  without `supported_versions` over QUIC, and the certificate check for host
  names outside ASCII. A host name with such letters is configured as its
  A-label (`xn--…`); another form matches no certificate. The index also says
  which groups the test of reused key shares covers, and which packet limits of
  RFC 9001 quic-go does not enforce (#2042).
