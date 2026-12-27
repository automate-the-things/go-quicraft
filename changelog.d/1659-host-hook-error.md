### Fixed

- The host no longer treats a finished key rotation as refused when
  `seal.BarrierConfig.VerifiedEpochHook` returned an error (#1659). It logs at
  ERROR that the key was rotated, with the new epoch and the hook's error, and
  purges retained epochs as after any rotation. Before, it logged that rotation
  is disabled and skipped the purge, and a hook error that matched
  `seal.ErrKnownEpochsExhausted` made it rotate a second time.
