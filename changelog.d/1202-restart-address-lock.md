### Fixed

- Host (#1202): a membership change that removes a replica can no longer be
  followed by the registration of its old address when a config change on a
  stopped shard is rolled back after the shard was started again.
- State machine (#1202): a logger that blocks or panics no longer holds or
  fails the apply path on its session and entry-gap messages.
