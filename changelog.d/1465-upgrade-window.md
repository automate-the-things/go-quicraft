### Fixed

- test: the rolling-upgrade tests repeat their observation window, up to five times, when an election moves leadership away from the upgraded replicas mid-window, instead of failing; a window counts only when one upgraded replica led it from start to end in one term, and every window, held or not, still checks that no replica committed a new WireVersion.
