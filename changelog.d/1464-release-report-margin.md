### Fixed

- The second report with which a quiesced follower tells the leader that its
  full log has room again is now a real second chance (#1464). While the
  follower's write pipeline was full, both reports could wait and leave in one
  batch, to be lost together. The second one now follows only after the first
  has left. It also follows after half an election timeout instead of a whole
  one, so it reaches a leader whose clock runs a little ahead before the old
  report expires there. When both reports are lost, the leader takes proposals
  again once the old report expires, as before.
