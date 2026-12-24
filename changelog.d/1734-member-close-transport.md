### Added

- transport: the internal transport can close every live connection of one
  member that stays a member, in both directions, matched by the node identity
  each connection presented (#1734). Pooled, draining and inbound connections
  are closed, and so is a dial or an accept still in its peer proof exchange,
  each once with the new close code `0xB` (`QUICErrMemberClosed`) and an empty
  reason. The member's send queue, incarnation record and remembered dial
  refusals are kept, and the next connection runs the peer proof again. The
  host API that exposes it follows in a later change.
