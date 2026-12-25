### Fixed

- logdb/waldb: `Reencrypt` and `ReencryptSized` now check that the destination
  is absent or empty before they create or change anything there, and refuse
  any other destination with a `*ReencryptError` whose `Op` is
  `"dest-not-empty"`, wrapping `fs.ErrExist`. A destination another opener
  holds is refused as before (#1202).
- logdb/waldb: a `Repair` that fails after it has started deleting segments
  now returns the segments already removed in `RepairResult.SegmentsDeleted`
  beside the error, instead of an empty result (#1202).
