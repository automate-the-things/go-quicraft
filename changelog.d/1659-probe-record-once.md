### Fixed

- The record of a delegated encryptor that fails the AAD probe holds the same
  text of the cause in every output of the log handler: the cause's
  `slog.LogValuer` form is asked for once, when the first output formats the
  error, and not at all when the handler discards it. Groups in that form are
  written in full at any depth. `(logged form not resolved further)` stands for a
  member that leads back to itself through a pointer, a channel or a group, or
  that more than 100 nested `LogValue` calls lead to; a value that is only equal
  to an earlier one is shown with its own form. (#1659)
