### Fixed

- host: `ImportSnapshot` with a new member list (`WithImportMembership`)
  refuses, before it writes anything, a list naming more than the importing
  replica and a replica whose log goes past the snapshot (#1556). Restarting
  several replicas from one list, or a replica holding entries past the
  snapshot, could lose committed entries or let two configurations both elect.
  The refusal is `*ImportMembershipUnsafeError` (`ErrImportMembershipUnsafe`),
  which names the remedy: import under a new replica ID on a host holding no
  data for the shard, and keep every surviving replica's data until the
  restored data has been checked. The quorum-loss runbook now restores the shard on one host, as
  the only member under a new replica ID, checks the data, and adds the other
  replicas back with new IDs one at a time.
- host: `ImportSnapshot` resolves its options once, so the member list the
  one-replica rule checks is the list the import records (#1556). An import
  with a new member list logs a warning that exactly one host restores the
  shard: before a retry on another host, stop the first and remove its data
  for the shard (`SyncRemoveData`); the other survivors then join as new
  replicas. The runbook states this rule before its procedure, and its last
  step names the identity of every member in each joining replica's
  `Config.MemberIdentities` and its new replica ID in `Config.ReplicaID`; a
  test runs that example's code.
- host: a replica caught up by InstallSnapshot alone, with no entry past the
  snapshot, answers linearizable reads (#1556). Recovering a snapshot now moves
  the host's applied index to the snapshot's and completes the reads it
  satisfies; before, `SyncGetShardMembership` and `SyncRead` on such a replica
  waited to their deadline until the next entry applied.
