### Fixed

- A snapshot that waits for the unseal is still checked while a log write of the
  same shard is held at the sealed barrier (#2020). The held write suspended the
  checks, so a snapshot file lost or damaged in that time was reported only
  after the unseal. It is now rejected and reported while the barrier is sealed.
