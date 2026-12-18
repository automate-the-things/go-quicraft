### Fixed

- engine: a replica adds the entries it stored to the range `Host.LogRange`
  reports before it sends any acknowledgment of them, so a `LogRange` read
  taken after a replica acknowledged an entry reports a `LastIndex` that
  covers it. Before, the range was extended only after the acknowledgment
  left, and a delayed commit worker could leave `LastIndex` below an
  acknowledged, stored entry; the quorum-loss runbook reads each survivor's
  `LastIndex` as the end of its stored log. A replica whose log reader
  refuses the stored entries now fails without sending the acknowledgment.
  Refs #1689
