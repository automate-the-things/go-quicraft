### Added

- host: `MemberAdmission.Leader`, a second check of `WithMemberAdmission`, is
  asked for each message that only a candidate or a leader sends, for any
  message whose term is above the replica's, and for a snapshot before anything
  of it is stored. It is asked after the sender's node identity is verified and
  sees the sender's replica ID, role and verified certificate. An error, a panic
  or a `runtime.Goexit` in the check drops the message: it raises no term, gets
  no vote, and its sender is not followed. The drop is counted as
  `refused_leader`. The check runs on the receive path and must answer from
  memory; one that refuses every electable member leaves the shard without a
  leader. Without a check nothing changes (#2360).
