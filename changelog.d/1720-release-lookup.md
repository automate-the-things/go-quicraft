### Fixed

- The automatic alpha release no longer takes a draft release for a
  published one (#1720). The push workflow reads the release's draft state:
  only a published release ends the rerun without a dispatch, a draft is
  dispatched again, and a lookup that fails, or a draft state it cannot
  read, dispatches nothing. The release gate tests now move a nested module
  tag between two image push attempts, and match the signing secret's name
  in any letter case, as GitHub Actions expressions do.
