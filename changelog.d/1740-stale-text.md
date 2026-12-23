### Fixed

- Generated performance pages link a profile's written analysis only when
  the profile has one (#1740), so regenerating them no longer brings back a
  dead link. Doc comments now match the code: an import encrypts as it
  streams when the replica has a barrier, so its staging directory holds
  plaintext only on a shard with no barrier; `Initialize` returns
  `ErrBarrierAlreadyInit` in every initialized state and `ErrBarrierUnsealed`
  belongs to `Unseal` and `Reset`; `HKDFVersion` accepts one value; the
  `StateMAC` comment names the fields it covers and those it does not; and
  go-enclave's `Destroy` reports detected corruption as an error rather than
  a panic.
