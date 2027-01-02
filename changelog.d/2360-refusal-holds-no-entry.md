### Fixed

- The log line about a dropped message or a refused forwarded entry no longer
  holds up what was accepted (#2360). The receive path wrote it directly to the
  process's log handler, so a handler that blocked or panicked, or a check that
  panicked with a value whose text blocks, kept the accepted entries of the same
  message from Raft. The line now goes through the contained diagnostics
  worker. The drop counters count every refusal as before. The role a
  `MemberAdmission` check is told is now read without copying the membership.
