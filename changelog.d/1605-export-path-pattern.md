### Fixed

- Snapshot export (#1605): an `ExportPath` that contains `*`, `?`, `[` or `\`
  is no longer read as a pattern when an export removes what a crashed export
  left behind. Before, it could miss those leftovers or remove matching entries
  of a sibling directory.
