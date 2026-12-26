### Removed

- **BREAKING, API** (#1734): `config.TransportConfig.Enable0RTT` is removed.
  Delete the field from your configuration; it had no effect, because no TLS
  session is resumed between members. Early data (0-RTT) is not available: no
  setting enables it, and a node neither sends nor accepts it.
