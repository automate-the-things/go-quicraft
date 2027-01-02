### Added
- transport: the types and the frame of a second peer-verification version, in
  which each end asks the other for an authenticator. Only a connection of a
  host with a `PeerAuthenticator` uses it, and the first version is unchanged.
  The release gate compares the new frame with the last release (#1944).
