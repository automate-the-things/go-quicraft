### Fixed

- Peer verification (#1712): a hook that succeeds after the exchange's
  deadline is refused even before the deadline's timer has cancelled the
  context, and a hook slot taken after the exchange ended is given back
  without calling the hook. A metrics collector or `OnPeerRefused` callback
  that calls `runtime.Goexit` on an outbound refusal no longer skips the
  dial's connection events or the refusal's cooldown.
