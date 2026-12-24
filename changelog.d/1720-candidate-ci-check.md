### Fixed

- Release (#1720): the release workflow refuses a hand-made candidate or final
  tag unless CI passed with a push run on `main` for the tagged commit or, for
  a release commit pushed with its tag (one parent, changing only `VERSION`
  and `contrib/dragonboat/go.mod`), for that parent. A hand-made alpha is not
  checked.
