### Fixed

- Release (#1720): the release workflow refuses a hand-made candidate or final
  tag unless its release commit has one parent, changes only `VERSION` and
  `contrib/dragonboat/go.mod`, and CI passed on that parent with a push run on
  `main`. A hand-made alpha is not checked.
