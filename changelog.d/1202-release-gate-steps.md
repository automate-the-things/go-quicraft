### Changed

- test: the release-gate check of the process-crash suites accepts a suite
  step only when the suite's command runs at the top level of the step's
  script (not commented out, printed, in a heredoc, after `false &&` or
  under an `if`), and only under bash as the step, job or workflow
  `defaults.run.shell` sets it.
