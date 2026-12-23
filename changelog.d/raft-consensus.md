### Fixed

- The leader validates forwarded proposals as the host validates local ones
  (#1468): an entry whose type carries a bit outside the proposable type mask
  is refused with the reserved-entry-type error, and an entry above the
  shard's effective payload limit (min of `MaxProposalPayloadSize` and
  `MaxEntrySize`) is refused before append.
- The leader refuses an invalid proposed entry alone (#1468): the other
  entries of its batch are appended and apply, and a local proposer of the
  refused entry gets the refusal at once. A follower-forwarded proposal the
  leader refuses is not reported back; its caller sees its deadline expire.
