### Fixed

- host: `ImportSnapshot` refuses, before it writes anything, a snapshot whose
  term is within 2^20 of `proto.MaxTerm`, that is a term at or above
  `proto.MaxTerm - 2^20` (#1553). A replica that imports a snapshot keeps room
  to campaign many times before it reaches the bound raft refuses. The retry
  of a recorded import is refused the same way.
- docs: a replica that holds an import made with an earlier build, started or
  not, and whose stored term is below the term of the snapshot its log store
  records now, is started at that snapshot's term with its vote cleared, and
  the start logs one warning naming the old and new term (#1553). A replica
  that has since recorded a newer snapshot at a lower term is not raised.
- docs: a wipe-and-restore upgrade keeps every verified backup on storage that
  no node of the cluster mounts (another machine, or a disk taken off the
  node), and compares its SHA-256 digest with the one taken at verification
  before anything is emptied. A boundary marked as a wipe, 0.13.0-alpha
  included, is crossed by the whole-cluster cold upgrade, never by replacing
  nodes one at a time; this is also the remedy for a stale WAL layout
  (`ErrUnknownPayloadType`, `ErrUnsupportedMembershipVersion`,
  `ErrUnsupportedSnapshotCompression`) after such an upgrade. A shard founded
  without member identities is imported with `WithImportMemberIdentities`,
  mapping each replica ID to its node's `Host.NodeIdentity()` (#1553).
