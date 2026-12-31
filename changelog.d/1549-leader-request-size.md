### Fixed

- `ExecuteOnLeader` returns `*EntryTooLargeError` when a forwarded request
  exceeds the payload limit of the leader (#1549). Before, only the limit of
  the calling replica was checked. A 1.0.0-rc.2 caller does not know the new
  answer: it waits for a later term or the end of its context.
