### Fixed

- The pending membership-change marker follows a replaced log tail (#1472):
  when a newer leader overwrites a replica's uncommitted entries, a config
  change among the dropped entries no longer makes that replica, once leader,
  refuse every membership change with `ErrPendingConfigChange` until its log
  grows past the dropped index. A config change still in the log below the
  overwrite point keeps the gate shut until it is applied.
