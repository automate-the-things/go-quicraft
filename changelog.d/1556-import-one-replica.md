### Changed

- host: `ImportSnapshot` with a new member list (`WithImportMembership`)
  restarts a shard from one replica (#1556). Before it writes anything it
  refuses a member list that names more than the importing replica, and a
  replica whose log reaches past the snapshot, with
  `*ImportRestartFromOneReplicaError` (`ErrImportRestartFromOneReplica`). The
  remedy: remove the replica's data and import under a new replica ID as the
  only member, then add the other replicas back with new IDs one at a time.
  The quorum-loss runbook is rewritten to match.
