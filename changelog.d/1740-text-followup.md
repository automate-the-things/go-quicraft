### Fixed

- docs: the consensus, transport, snapshot and testing pages are corrected where
  they differed from the code: why a quiesced leader keeps its quorum check,
  what wakes a quiesced follower, which messages leave before the log write,
  what closing a removed peer covers, when a connection failure is reported,
  which dropped frames are counted and which saves `IncSnapshot` counts. No
  behaviour changes. (#1740)
