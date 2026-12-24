### Changed

- The release wire gate checks the accepted wire types (#1465).
  `pkg/proto/testdata/wire_types.golden` records the message, entry and
  config-change types the encoder and decoder accept, probed from 0 to 1023
  and each of those with one higher bit set, each value with the name
  of its constant, and `scripts/check-wire-version.sh` fails a release whose
  set or names changed since the last release, a removed type and two types
  that swapped values included (against v1.0.0-rc.1 and rc.2, which predate the
  file, the names those releases accept), unless `proto.WireVersion` went up: a node on
  the old build refuses every batch that carries a message or entry type it
  does not know, and stores a config change of a type it does not know and
  fails the shard when it applies it, so a new type is sent only after the
  wire switch. A raised `proto.WireVersion` passes only with
  `PreviousWireVersion` set to the value it replaced, and a
  `proto.WireVersion` that is no longer an integer literal fails. The gate now also
  requires a higher, not merely a different, layout version. A test takes
  replicas back to the previous wire window before the switch and requires the
  shard to stay on the previous version with every acknowledged write kept.
