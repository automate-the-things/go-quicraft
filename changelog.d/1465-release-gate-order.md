### Fixed

- `make release` and `make release-candidate` check the version's form, the
  branch, a clean tree and the local `main` against the release remote's
  `main` before any release gate runs (#1465). The wire and disk format gates
  then run their scripts from a temporary worktree of that checked commit, not
  from the checkout, so a script edited in the tree, or committed locally and
  never landed, is never run by a release. `make release-alpha` is unchanged.
