### Fixed

- Release (#1720): a tagged commit whose latest completed `main` push CI run
  failed is refused, even when its parent passed; while a run is in progress,
  or when the lookup fails, the parent decides. The parent stands in only for a
  release commit that sets `VERSION` to the tag's version and changes only the
  go-quicraft require line of `contrib/dragonboat/go.mod`, to that version,
  and only when the parent is on `main`. A retry of a release whose draft
  exists publishes it.
- Release (#1720): one `make release`, `release-candidate` or `release-alpha`
  runs at a time in a clone. A second one, or a lock left by a release that
  is no longer running, is refused with the lock named and how to remove a
  stale one. The upgrade gate runs `test/upgrade/previous-candidate.sh` as the
  checked commit holds it, not as the checkout holds it.
