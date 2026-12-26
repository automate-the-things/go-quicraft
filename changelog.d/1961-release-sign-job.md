### Changed

- release: the job `sign` of `release.yml` signs the SBOMs of a candidate or
  final release (Refs #1961). Only that job reaches the signing key and the
  `release` environment. It has no checkout and no token permission, checks the
  built assets by digest, signs nothing when the SBOMs are not exactly the
  expected ones, and runs only `ssh-keygen`. The job `release-build`
  builds and scans the archives and images and pushes the images as
  `sha-<commit>`. The job `release` verifies every signature before it gives an
  image its version tag, by digest, or makes the GitHub release.
- release: `SHA256SUMS` of a candidate or final release covers every other
  asset, as it does for an alpha, and not only the two archives (Refs #1961).
- release: a source export without a tracked `.release-allowed-signers` needs
  `RELEASE_ALLOWED_SIGNERS` as a repository or organization variable for
  candidate and final releases too, not as a variable of the `release`
  environment (Refs #1961).
