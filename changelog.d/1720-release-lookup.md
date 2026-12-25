### Fixed

- The automatic alpha release no longer takes a draft release for a
  published one (#1720). The push workflow reads the release's draft state:
  only a published release counts as done, and a lookup that fails, or a draft
  state it cannot read, stops the run. The release gate tests now match the
  signing secret's name in any letter case, as GitHub Actions expressions do.
