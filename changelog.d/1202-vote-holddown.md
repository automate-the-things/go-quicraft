### Fixed

- On a `LeaseRead` shard, an observer's post-restart vote hold-down now ends
  one election span after it starts (or when a window recorded before the
  restart ends, if later), instead of never. A replica promoted in a
  configuration it had not yet received no longer withholds its vote forever,
  which could leave the shard without a leader (#1202).
