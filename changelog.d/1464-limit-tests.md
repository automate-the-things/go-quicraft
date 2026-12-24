### Added

- Integration tests prove on running hosts that a host with a log memory limit stays under it under sustained large proposals, with a follower down, with snapshot saves failing and after a restart above the limit, accepts writes again once the cause ends, and still replicates to a full follower (#1464).
