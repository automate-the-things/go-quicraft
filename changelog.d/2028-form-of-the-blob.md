### Fixed

- seal: a sealed root key in the form of v1.0.0-rc.2 that records no algorithm
  keeps its form and stays without one through an unseal, a rotation, a purge and
  a live reload (#2028). An unseal with a wrong `BarrierConfig.Algorithm` no longer
  records that value, so the right one still loads the key and opens the data.
- seal: `StampSealedStateMAC` writes the barrier's algorithm into an `HKDFV2` blob
  that records none only when the barrier's own sealed root key records one
  (#2028).
- seal: a live reload of the same load generation in the earlier form no longer
  takes the sealed root key back from `HKDFV3` to `HKDFV2` (#2028).
- seal: a live reload on a barrier whose hardware strategy encrypts for it no
  longer writes an `HKDFV2` sealed root key as `HKDFV3` (#2028).
- seal: `StampSealedStateMAC` and `StampSealedStateMACWithRootKey` refuse a sealed
  root key that names an epoch 0 in `KnownEpochs` with
  `ErrInvalidSealedParameters` (#2028).
- seal: `StampSealedStateMAC` accepts `Parameters` that say the right thing for
  every epoch in `KnownEpochs` when an entry starts at an epoch the sealed root key
  does not name, and stamps them as given (#2028).
