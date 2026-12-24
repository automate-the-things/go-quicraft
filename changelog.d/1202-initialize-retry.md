### Fixed

- seal: a `Barrier` whose `Initialize` failed is again as good as a new one.
  `Initialize` recorded load generation 1 and the strategy's context binding
  before steps that can still fail, so a later `SetSealedRootKey` of a stored
  key at generation 2 or higher took it for another loader's claim and marked
  the barrier superseded for the life of the process. These fields are now
  set only once `Initialize` succeeds, so a failed one can be retried or a
  stored sealed key loaded and unsealed (#1202).
