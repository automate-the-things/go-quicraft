### Fixed

- Peer verification (#1712): one transport has at most 256 hook calls
  outstanding, so hooks that ignore their context can no longer pile up
  goroutines; a call that gets no slot before the exchange's deadline refuses
  the peer. A hook that succeeds after the deadline refuses the peer
  (`PeerVerificationTimedOut`). A panicking metrics collector or log handler no
  longer stops a refusal from reaching `OnPeerRefused` and
  `OnPeerVerificationFailed`, in either direction. The outbound
  `OnPeerVerificationFailed` event now carries the promised
  `*PeerVerificationError` rather than the dial's error. `NewHost` refuses a
  typed-nil `PeerVerifier` with `ErrNilPeerVerifier`.
