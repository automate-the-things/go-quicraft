### Changed

- Build gates (#1202): a test fails when a Go module is added to or removed
  from the tree without its gomod entry in `.github/dependabot.yml`, and
  another when `DEPS_CHECK_MODULES` in the Makefile does not name exactly the
  modules in the tree.
