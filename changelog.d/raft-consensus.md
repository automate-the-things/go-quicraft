### Fixed

- The leader validates forwarded proposals as the host validates local ones
  (#1468): an entry whose type carries a bit outside the proposable type mask
  is refused with the reserved-entry-type error, and an entry above the
  shard's effective payload limit (min of `MaxProposalPayloadSize` and
  `MaxEntrySize`) is refused before append.
