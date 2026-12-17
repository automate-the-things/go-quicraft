### Added

- test: the `quicraft_netfault` injector adds seeded per-link loss, delay,
  duplication and reordering (`SetSeed`, `SetLinkFaults`, `Decide`,
  `Injected`), applied by the transport's `Send` in tagged builds only.
