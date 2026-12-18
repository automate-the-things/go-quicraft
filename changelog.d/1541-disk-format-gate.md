### Fixed

- The disk format release gate compares evaluated discriminator values, not
  their source text (#1541): a comment edit or another spelling of the same
  number is no version bump, and a value moved behind an unchanged alias is
  one. `scripts/check-disk-format.sh --values` prints each value.
- The disk format release gate keeps the older layouts the last release read
  (#1541): every kept fixture at the tag stays kept, unchanged and decoded by
  a passing test, so a release cannot drop the decoder of records the last
  release's directories can still hold.
- The upgrade guide's wipe-and-restore route (#1541) takes the backup's
  minimum index from a quorum-confirmed `ReadIndex` barrier after writers
  drain, bootstraps each wiped replica before `ImportSnapshot`, and states
  the carry-over cutoff by the version that wrote the directories.
