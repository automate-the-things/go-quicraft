### Added

- `ImportSnapshot` refuses an artifact whose membership commits a wire version
  outside the host's wire window with the new `*ImportWireVersionError`, which
  matches `proto.ErrUnsupportedVersion`, before it writes anything (#1465).
  Before, the import was accepted and the next `StartShard` failed. Import the
  artifact with a build that reads that version.

### Fixed

- `ImportSnapshot` refuses an artifact with a membership map above
  `proto.MaxMembershipEntries` before it writes the snapshot's term: with
  `*SnapshotArtifactError`, which matches `proto.ErrTooManyMembershipEntries`,
  when the artifact's own map is too large, and with
  `*ImportMembershipInvalidError` when the resulting membership is (#1465).
