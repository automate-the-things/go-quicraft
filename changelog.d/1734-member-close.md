### Added

- host: `Host.CloseMemberConnections(identity)` closes every connection this
  host holds with one member, in both directions, and leaves the others alone
  (#1734). The member stays a member and its next connection runs the peer
  proof again, so an application that first makes its `PeerVerifier` refuse
  the identity shuts the member out without a membership change.
  `NodeIdentityFromCertificate(leaf)` names a peer from its certificate in the
  form `Host.NodeIdentity()` reports, and `ErrInvalidNodeIdentity` refuses a
  string that is not such an identity. A proof exchange the call ends is not
  counted or reported as a refusal on the host that made the call.
