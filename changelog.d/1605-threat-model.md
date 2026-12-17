### Documentation

- The threat model now says that Raft safety holds against crashed members,
  not against a compromised voter, and what such a voter can do (#1605).
- The threat model now says that a host built `WithoutEncryption` stores the
  log and snapshots in plaintext, and that `Host.ExportSnapshot` always
  writes plaintext snapshot data (#1605).
- The threat model names the Shamir functions the `shamir` package exports
  (#1605).
