### Added

- host: `WithPeerAuthenticator(PeerAuthenticator)` sets a hook for a second
  version of peer verification, in which each side sends a request and answers
  the request of the other, as the exported authenticators of RFC 9261 need
  (#1944). `Begin` gets the connection's role and TLS state
  (`PeerConnection`) and returns a `PeerAuthentication` with `Request`,
  `Authenticate` and `Verify`. A request is at most `MaxPeerRequestSize` and
  an authenticator at most `MaxPeerAuthenticatorSize` bytes, and go-quicraft
  reads neither. A host takes this hook or `WithPeerVerifier`: `NewHost`
  refuses both (`ErrPeerHookConflict`), a nil hook
  (`ErrNilPeerAuthenticator`) and a hook with a disabled transport
  (`ErrPeerAuthenticatorWithoutTransport`). Refusals are reported as for
  `WithPeerVerifier`. A host with one hook, a host with the other and a host
  with none refuse each other, so a rolling restart cannot convert a running
  cluster (see `docs/quic-transport/user.md`). `WithPeerVerifier`, its frame
  and its labels are unchanged, and `WireVersion` does not move.
