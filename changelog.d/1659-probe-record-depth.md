### Fixed

- The record of a delegated encryptor that fails the AAD probe shows
  `(logged form not resolved further)` in place of a member of the cause's
  `slog.LogValuer` form that leads back to itself, or that more than 100 nested
  `LogValue` calls lead to. After the first such member at most 1000 more
  `LogValue` calls are made for that record, and the same text stands for what is
  left. Every other member is shown as before, at any depth of nested groups. The
  form was resolved without a depth limit. (#1659)
