### Fixed

- A follower answers an append whose previous entry is its committed entry
  even when that entry's term cannot be read (#1459). A committed entry
  matches the leader's, so the append goes on from it. Before, a follower
  whose log ended at its commit index with an unreadable term there
  acknowledged a snapshot below that index and then dropped every probe at
  it, so the leader sent the snapshot again every retry interval. A term
  that is read and differs, or an unreadable term above the commit index,
  keeps the earlier handling.
