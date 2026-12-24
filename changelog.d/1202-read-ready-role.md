### Fixed

- `Host.ShardReadReady` returns `ErrInvalidOperation` on a replica whose
  configured witness role disagrees with the membership, as reads on it do,
  instead of reporting it ready (#1202).
