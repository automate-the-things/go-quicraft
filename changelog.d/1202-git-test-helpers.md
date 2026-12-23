### Fixed

- Test git repositories (#1202): every test helper that creates a git
  repository in `test/buildgates`, `test/releasability`, `test/upgrade` and
  `scripts/depscheck` runs git with `gc.auto=0`, `gc.autoDetach=false`,
  `maintenance.auto=false` and `receive.autogc=false` in the environment, so
  no detached `git maintenance run --auto` writes into `.git/objects` while
  `t.TempDir` removes it ("directory not empty"). The settings also reach git
  run by a script under test.
- `TestRunnerTemplateScripts` runs its template test scripts in parallel.
