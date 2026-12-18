# PR #1669 at 78b51699: where pkg/seal records an epoch

Refs #1659. Branch `row/1659-aq1659`, head `78b51699`. Every `file:line` below is
at that commit. All files are in `pkg/seal/`. "Hook" means
`BarrierConfig.VerifiedEpochHook`. It is delivered only by
`reportVerifiedEpochLocked` (barrier.go:2476-2482), which sets
`verifiedEpochReported = b.epoch` (:2481) and calls `hook(b.epoch)` (:2482),
only when `b.epoch > verifiedEpochReported` (:2478). "Floor" means the rollback
floor: the embedder's `MinEpoch` record and the in-process floor in
`SetSealedRootKey` (barrier.go:3358-3369). "Persister" means
`BarrierConfig.StatePersister`. "Supersession log" means `supersedeLocked`
(barrier.go:3156-3169).

## Summary

(Filled in once all four sections are written.)

## 1. Unseal

`Unseal` (barrier.go:884) holds `b.mu` for writing (:885) for the whole call,
including `unsealWithRootKey` (:1079), `claimLoadGenerationLocked` (:1274) and
`resolveInvocationBudget` (:1316). Before the call, `b.epoch` and `b.sealed`
come from `SetSealedRootKey` (row L3).

| # | Epoch and value | Recorded by (file:line, lock) | After which check | Goes to | Test that fails if the check is removed |
|---|---|---|---|---|---|
| U1 | `b.sealed.Epoch` as loaded (never checked), with backoff counters | `persistBackoffState` (barrier.go:3497, persist :3522), called from `Unseal` at :911 (clock skew), :959 (credential failure), :1032 (wrong root-key size); `b.mu` write | none: the credential has failed, or no root key has checked the blob yet | persister | no check to remove. `TestBarrier_VerifiedEpochHook_UnverifiedEpochNeverReported` (barrier_verified_epoch_test.go:73) pins that this write happens and the hook stays empty; the doc comment at barrier_config.go:273-279 says this write must not move the floor |
| U2 | `b.epoch = b.sealed.Epoch` (StrategyNone) | `Unseal` barrier.go:1014; then `persistBackoffState` :1020; `b.mu` write | none: no root key in no-encryption mode | in-memory `b.epoch` (`CurrentEpoch`, and the in-process floor at :3359-3360), persister through :1020. Not the hook | `TestBarrier_VerifiedEpochHook_NoneStrategyReportsNothing` (barrier_verified_epoch_test.go:285) fails if this path reports to the hook |
| U3 | `b.loadGeneration = b.sealed.LoadGeneration` (no persister) | `claimLoadGenerationLocked` barrier.go:1287; `b.mu` write | MAC `verifySealedStateMAC` :1088 (-> `verifyStateMACOf` :3033, compare :3047) | in-memory generation compared later by the supersession check (:3125) | `TestFenceInertWithoutStatePersister` (load_generation_fence_test.go:423) |
| U4 | `candidate.LoadGeneration = b.sealed.LoadGeneration + 1`; the blob still carries `Epoch = b.sealed.Epoch` | `claimLoadGenerationLocked` barrier.go:1291-1311 (restamp :1298, persist :1301, `b.sealed`/`b.loadGeneration` :1310-1311); `b.mu` write | MAC :1088 | persister (the claim carries the loaded epoch) | `TestLoadGenerationIsAuthenticated` (load_generation_fence_test.go:388) for the MAC; `TestFenceClaimFailureAbortsUnseal` (load_generation_fence_test.go:448) for an aborted claim. Neither installs the hook |
| U5 | `b.epoch` (loaded epoch), hardware/delegated path | `unsealWithRootKey` barrier.go:1127 -> :2476; `b.mu` write. Also `persistBackoffState` :1125 | MAC :1088. No load-generation claim on this path: it returns at :1130, before the claim at :1139 | hook (and so the embedder floor); persister through :1125 | `TestBarrier_VerifiedEpochHook_DelegatedUnsealReportsLoadedEpoch` (barrier_verified_epoch_test.go:241) |
| U6 | `b.epoch` after the claim and after any forced rotation (U7): the loaded epoch, or the rotated one | `unsealWithRootKey` barrier.go:1232 -> :2476; `b.mu` write | MAC :1088, claim :1139 | hook -> embedder floor | `TestBarrier_VerifiedEpochHook_UnverifiedEpochNeverReported` (barrier_verified_epoch_test.go:73) and `TestSealedStateMAC_RejectsEpochRewrite` (barrier_hardening_test.go:72) for the MAC. For the claim: no test. No test asserts an empty hook sequence when the claim fails |
| U7 | `newEpoch = b.epoch + 1` from the forced restart rotation | `resolveInvocationBudget` barrier.go:1340 -> `rotateLocked` (rows R1-R3: persist :2417, `b.epoch` :2427, hook :2466); `b.mu` write | MAC :1088, claim :1139; the rotated blob is restamped :2412 and persisted :2417 before `b.epoch` moves | persister, then hook | `TestBarrier_VerifiedEpochHook_ReportsUnsealAndDurableRotation` (barrier_verified_epoch_test.go:113, wants `[2]` after Unseal at :131) |
| U8 | the loaded `b.epoch` when the forced rotation fails (Unseal still succeeds; encryption is refused: `Seed(limit)` :1385) | `rotateLocked` returns before :2427/:2466; `unsealWithRootKey` :1232 reports the loaded epoch; `b.mu` write | MAC :1088, claim :1139 | hook | no test. `TestBarrier_RestartBudgetRotationPersistFails` (barrier_restart_budget_test.go:121) covers the behaviour but installs no hook |
| U9 | `b.sealed.Epoch` after success (backoff reset) | `persistBackoffState` from `unsealWithRootKey` :1221; `b.mu` write | MAC :1088, claim :1139 | persister | `TestBarrier_BackoffPersistedThroughStatePersister` (barrier_test.go:2409) |

Outside the four paths: `Initialize` (barrier.go:581, `b.mu` write :582) sets
`sealed.Epoch = 1` (:654), `sealed.LoadGeneration` and `b.loadGeneration` to 1
(:660-661) and `b.epoch = 1` (:731, :769). It neither persists nor reports.
Epoch 1 reaches the hook only on a later Unseal (barrier_verified_epoch_test.go:723).
