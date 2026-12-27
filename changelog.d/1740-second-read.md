### Fixed

- docs: the documentation and Go comments are corrected where they differed
  from the code: claims about listeners and `Close`, snapshot triggers, the
  decompression limit, stored formats, defaults and returned errors. No
  behaviour changes. The published etcd comparison now records that the
  etcd suite's 3-node and 5-node runs use mutual TLS. (#1740)
