### Fixed

- Log memory limits (#1464): a shard limiter that released below 70 percent
  and then emptied limits the next oversized entry at once, instead of
  after the ten-tick debounce of that release.
