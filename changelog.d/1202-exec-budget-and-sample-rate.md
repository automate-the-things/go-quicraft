### Fixed

- `ExecuteOnLeader` no longer forwards a request once its `ctx` has ended or
  its deadline has passed (#1202). The request used to be sent without a time
  budget, and the leader could run it for up to five minutes. The caller gets
  `ErrTimeout` or `ErrCanceled`, as before.
- A `SampledMetricsCollector` built as a literal without a `SampleRate` samples
  at the documented default of 1 in 100 instead of panicking on the first
  latency it observes (#1202).
