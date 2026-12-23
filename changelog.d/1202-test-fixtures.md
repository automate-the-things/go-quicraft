### Changed

- Tests (#1202): the git test fixtures drop an inherited
  `GIT_CONFIG_PARAMETERS`, which a caller's `git -c` exports and which could
  switch background maintenance back on, and the Row job's script test runs
  git with the same settings and checks that git reads them. The threat model
  check of the Shamir function names now reads lower-case and
  `shamir.`-qualified names and the whole list item. Tests that turn on
  `seal.AllowWeakKDFParams` turn it off again when they end.
