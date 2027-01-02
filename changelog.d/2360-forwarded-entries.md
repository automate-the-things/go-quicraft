### Added

- host: `WithMemberAdmission` sets a check, `MemberAdmission.Entry`, that is
  asked for each entry another member forwards, after the sender's node identity
  is verified. It sees the sender's replica ID, role and verified certificate,
  what the entry does and its command. An error or a panic refuses that entry
  alone; the drop is counted as `refused_entry`. Without a check nothing changes
  (#2360).
- host: `ReplicaRoleUnknown` is the role of a sender that the replica's applied
  configuration does not name with the node identity of its certificate.
  `ReplicaProgress.Role` never has it (#2360).
