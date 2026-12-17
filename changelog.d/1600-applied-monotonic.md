### Fixed

- A shard's applied index on the host never decreases (#1600). An apply at
  an index below the current applied index, such as the one that follows a
  snapshot recovery, leaves the applied index unchanged instead of lowering
  it, and confirmed reads are completed against the higher index.
