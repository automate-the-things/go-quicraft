### Changed

- host: fuzz targets for the host identity file and the snapshot artifact's
  header and trailer (`make fuzz-host`), in the release gate's and `fuzz.yml`'s
  fuzz matrices (#1202). The WAL replay target bounds what each new node key in
  an entry batch allocates and seeds the committed log hold fixture, and the WAL
  format marker target checks the exact outcome the marker's bytes call for.
