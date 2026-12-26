### Changed

- release: a version tag of an automatic alpha is made only after its release
  gates pass (Refs #1961). A green CI run for a push to `main` now leads to the
  gates, the build, the signing, a complete draft release, the tags, the image tags and the
  public release, in that order. A failed gate leaves no tag, and the next
  green commit gets the same number. One release runs at a time: commits that
  arrive while it runs share the next version. A run that dies after the tags
  are pushed is finished by the next one.
- release: the job `sign` of `release-on-push.yml` signs the SBOMs of an alpha
  (Refs #1961). Only that job reaches the signing key and the `release`
  environment. It has no checkout and no token permission, checks the build's
  assets by digest, and runs only `ssh-keygen`. The publish job verifies every
  signature before it makes the draft.
- release: the gates are in one file, `release-gates.yml`, which
  `release-on-push.yml` calls for an alpha and `release.yml` for a candidate or
  final tag (Refs #1961).
- release: `make release-alpha` refuses and names `release-on-push.yml`, and
  `release.yml` refuses an `-alpha` tag pushed by hand (Refs #1961).
