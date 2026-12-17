### Fixed

- host: `ImportSnapshot` with a new member list (`WithImportMembership`)
  refuses, before it writes anything, a list naming more than the importing
  replica and a replica whose log goes past the snapshot (#1556). Restarting
  several replicas from one list, or a replica holding entries past the
  snapshot, could lose committed entries or let two configurations both elect.
  The refusal is `*ImportMembershipUnsafeError` (`ErrImportMembershipUnsafe`),
  which names the remedy: remove the replica's data and import under a new
  replica ID. The quorum-loss runbook now restores the shard on one host, as
  the only member under a new replica ID, checks the data, and adds the other
  replicas back with new IDs one at a time.
