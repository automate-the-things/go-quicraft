### Fixed

- Generated performance pages link a profile's written analysis only when
  the profile has one (#1740), so regenerating them no longer brings back a
  dead link, and a failed lookup of the analysis fails the run instead of
  reading as a missing one. Doc comments now match the code: an import
  encrypts as it streams when the replica has an encrypting barrier, so its
  staging directory holds plaintext only on a shard with no barrier or with a
  barrier using `seal.NewNoneStrategy`; `PipelineDiag.CommitPending` names
  the sealed-write hold that freezes the shard and memory mode's inline
  commit; the `StateMAC` comment names the `LoadGeneration` write an unseal
  persists and the fields it covers and those it does not; `Initialize`
  returns `ErrBarrierAlreadyInit` in every initialized state and
  `ErrBarrierUnsealed` belongs to `Unseal` and `Reset`; `HKDFVersion`
  accepts one value; and
  go-enclave's `Destroy` reports detected corruption as an error rather than
  a panic.
