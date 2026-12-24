### Added

- Integration tests check on running hosts that a host at its log memory limit refuses new proposals, passes the limit only by proposals already admitted, accepts writes again once a snapshot frees the log (follower down, failing saves, restart above the limit), and still takes replicated entries when full (#1464).
