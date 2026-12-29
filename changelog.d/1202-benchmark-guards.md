### Fixed

- test/performance: a benchmark suite that names another system is refused
  (#1202). perfcompare refuses a run whose suite does not name the system it
  ran, before saving it over another system's file, and reading a profile
  refuses a result file whose suite does not name its file. The harness scan
  now also requires every site that counts a failed operation to record it,
  with one RecordError call for each counter, so a dropped RecordError call
  fails the harness's unit test; a counter it cannot pair with a RecordError,
  such as one in a condition, fails it too.
