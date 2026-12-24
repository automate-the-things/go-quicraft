### Changed

- The release wire gate checks the accepted wire types (#1465).
  `pkg/proto/testdata/wire_types.golden` records the message, entry and
  config-change types the encoder and decoder accept, and
  `scripts/check-wire-version.sh` fails a release whose set changed since the
  last release, a removed type included, unless `proto.WireVersion` went up: a
  node on the old build refuses every batch that carries a type it does not
  know, so a new type is sent only after the wire switch. The gate now also
  requires a higher, not merely a different, layout version. A test takes
  replicas back to the previous wire window before the switch and requires the
  shard to stay on the previous version with every acknowledged write kept.
