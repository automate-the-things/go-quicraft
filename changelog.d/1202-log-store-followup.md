### Fixed

- WAL re-encryption (#1202) copies a node known only by its compaction floor,
  which `ListNodeInfo` does not return, so the copy keeps the floor that
  refuses a start on the compacted log. A destination filled after the early
  emptiness check is refused under the destination's lock (`Op`
  `"dest-not-empty"`); a lock file left by an earlier open does not make the
  destination non-empty.
- The WAL refuses an entry at index 0 (#1202) on a node with no recorded
  compaction floor, as the in-memory store does; a log starts at index 1.
- An overwrite from below the first stored entry releases the entries it
  truncates (#1202), on write and on replay, so `LogMemory` no longer counts
  entries the log no longer has.
- A WAL repair that fails part way (#1202) lists in
  `RepairResult.SegmentsDeleted` every segment it removed or emptied so far.
- The `StartShard` error for a log compacted past its recorded snapshot
  (#1202) says to restore from an exported snapshot at or above the index
  the log is compacted to, and otherwise to replace the replica: a lower
  snapshot is imported without an error, but the next start is refused
  again.
