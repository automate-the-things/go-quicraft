### Fixed

- The record of a delegated encryptor that fails the AAD probe holds the same
  text of the cause in every output of the log handler: the cause's
  `slog.LogValuer` form, or its `Error` text when it has no such form, is asked
  for once, when the first output formats the error, and not at all when the
  handler discards it. Plain groups in that form are written in full at any
  depth. `(logged form not resolved further)` stands for a member that leads back
  to itself through a pointer, a channel or a group, or that more than 100 nested
  `LogValue` calls lead to; a value that is only equal to an earlier one is shown
  with its own form. After the first such member at most 1,000 more `LogValue`
  calls are made for the record, and the text also stands for each member left
  after them that has a `LogValue` method. (#1659)
