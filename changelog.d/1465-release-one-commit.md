### Fixed

- `make release` and `make release-candidate` publish on top of the one `main`
  commit their first check recorded (#1465). If `main` moves, locally or on the
  release remote, while the gates run, or the record is missing, the release
  stops before `VERSION` is written, and the upgrade test runs only on that
  recorded commit. A `git status` that fails now stops a release instead of
  reading as a clean tree, and a version with a line break, or any text around
  the version, is refused by every release target.
