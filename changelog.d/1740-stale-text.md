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
- The quorum-loss recovery text (#1556): the `WithImportMembership` and
  `ImportSnapshot` doc comments and the API reference give the steps the import
  accepts (export while the shard is loaded, start the new replica once before
  the import), and say to keep every survivor's data until the restored data
  has been checked. The `*ImportMembershipUnsafeError` message no longer says
  to remove the refused replica's data. The runbook says what to do when an
  import is interrupted.
- The listener documentation says that a dispatched callback must not call
  `Host.Close`, which waits for the goroutine the callback runs on, nor wait
  for a later notification, as `Host.ExecuteOnLeader` does while no leader is
  known (#1740).
