### Added

- transport: `TransportConfig.AdmissionCheck` is asked for every new inbound
  connection before its TLS handshake starts. An error refuses the connection
  with `CONNECTION_REFUSED` and no handshake; a refused member dials again at
  its next send. Without a check nothing changes (#2087).
