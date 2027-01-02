### Removed

- **BREAKING, API** (#1734): `config.TransportConfig.Enable0RTT` is removed.
  Delete the field from your configuration; it had no effect, because no TLS
  session is resumed between members. Early data (0-RTT) is not available: no
  setting enables it, and a node neither sends nor accepts it. The metric
  `quicraft_transport_snapshots_rejected_total` no longer has
  `reason="policy"`, which counted snapshots refused as early data.
