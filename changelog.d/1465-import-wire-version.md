### Added

- `ImportSnapshot` refuses an artifact whose membership commits a wire version
  outside the host's wire window with the new `*ImportWireVersionError`, which
  matches `proto.ErrUnsupportedVersion`, before it writes anything (#1465).
  Before, the import was accepted and the next `StartShard` failed. Import the
  artifact with a build that reads that version.

### Fixed

- `ImportSnapshot` refuses an artifact with a membership map above
  `proto.MaxMembershipEntries` with `*ImportMembershipInvalidError` before it
  writes the snapshot's term (#1465).
