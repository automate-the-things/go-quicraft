### Added

- `make release` and `make release-candidate` run `scripts/check-disk-format.sh`
  after the wire version gate, against the same baseline tag, to check the
  persisted disk layouts under the format versioning rule (#1465).
