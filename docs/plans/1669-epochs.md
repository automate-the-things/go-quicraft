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

| Path | Rows | Check is "none" | "no test" |
|---|---|---|---|
| Unseal | 9 (U1-U9) | 2: U1, U2 | 1: U8. Partly U6 (claim failure) |
| Live reload | 6 (L1-L5, with L2 split in two) | 3: L2b; and L3, L4 on a sealed barrier. L1 is the floor check itself | 2: L2b, L4. Partly L3 (sealed case) |
| Rotation | 4 (R1-R4) | 0 | 0 |
| Restore and Reset | 4 (S1-S4) | 1: S3. S2 is the floor check itself | Partly S1 (blob from another barrier) and S3 (no hook test) |
| **Total** | **23** | **6** | **3 fully, 4 partly** |

All three #1688 findings hold at 78b51699 (see Findings). Finding 3 is a test
gap, not a code defect. One more in-memory floor issue (row L3) is noted after
the Findings table.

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
\1

## 2. Live reload (`SetSealedRootKey`)

`SetSealedRootKey` (barrier.go:3339) holds `b.mu` for writing (:3340). It
calls `checkLiveReloadLocked` (:3120) at :3444, which calls
`verifyLiveReloadLocked` (:3075). That function checks the MAC under the
barrier's OWN root key (:3098) only when the barrier is unsealed and not in
plaintext mode. On a sealed, uninitialized or plaintext barrier it returns
`(true, nil)` without a check (:3076-3077). Live reload never calls
`reportVerifiedEpochLocked`.

| # | Epoch and value | Recorded by (file:line, lock) | After which check | Goes to | Test that fails if the check is removed |
|---|---|---|---|---|---|
| L1 | in-process floor = `MinEpoch`, raised to `b.epoch` when the barrier is not uninitialized (:3358-3361); a blob below it is refused | `SetSealedRootKey` barrier.go:3358-3369; `b.mu` write | none before it: this IS the floor check, and it runs before the MAC (:3444). The `b.epoch` it compares against may be unverified (row L3) | rollback floor (refusal, `ErrSealedEpochRollback`) | `TestSealedEpochRollback_ReplayFloor` (barrier_hardening_test.go:218, asserts at :243 and :256) |
| L2a | `superseded = true`, and the log carries `observed_generation = sealed.LoadGeneration`, `claimed_generation = b.loadGeneration`, `epoch = b.epoch`, `authenticated = (openErr == nil)`. Unsealed barrier | `checkLiveReloadLocked` :3125-3126 -> `supersedeLocked` :3157 (store), :3158-3168 (log, `authenticated` at :3164); `b.mu` write | MAC `verifyStateMACOf` :3098. A MAC failure returns at :3122-3123 before the supersession. An open failure of the root key (`checked == false`) still supersedes, and logs `authenticated=false` | supersession log; it also refuses writes (`superseded`) | `TestBarrier_SetSealedRootKey_UnsealedForgedGenerationDoesNotSupersede` (barrier_verified_epoch_test.go:435); `TestBarrier_SetSealedRootKey_LiveReloadOpenFailureSupersedes` (:549); `TestBarrier_SetSealedRootKey_LiveReloadRefusedBorrowSupersedes` (:623); `TestLoadGenerationFenceSupersedesEarlierLoader` (load_generation_fence_test.go:112) |
| L2b | same record on a SEALED barrier (or one in plaintext mode) that still has `b.loadGeneration > 0`: `seal()` (:1404-1452) does not clear `loadGeneration` | same lines (:3125-3126, :3164); `b.mu` write | none: `verifyLiveReloadLocked` returns `(true, nil)` at :3076-3077, so `openErr == nil` and the log says `authenticated=true` | supersession log (wrong `authenticated` value); writes are refused | no test. No test reloads a higher generation after `Seal` |
| L3 | `b.epoch = sealed.Epoch` (:3453), with `b.sealed` (:3451) and `b.knownEpochs` (:3474-3477) | `SetSealedRootKey`; `b.mu` write | unsealed barrier: MAC :3098 through :3444. Sealed or uninitialized barrier: none, because the check is deferred to Unseal (:1088) | in-memory `b.epoch`. It becomes the in-process floor for the NEXT `SetSealedRootKey` (:3359-3360) once state is not uninitialized (:3487-3488). Not the hook, and not persisted | unsealed: `TestBarrier_SetSealedRootKey_UnsealedRefusesUnauthenticatedReload` (barrier_verified_epoch_test.go:387). Sealed: no test |
| L4 | `b.loadGeneration = sealed.LoadGeneration` (:3463): equal or LOWER than the claim, because higher returned at :3125-3131 | `SetSealedRootKey`; `b.mu` write | same as L3. A lower generation is only logged (:3140-3149) | in-memory generation used by the next supersession check (:3125) | no test of the lowered value |
| L5 | (none reported) the reloaded `sealed.Epoch` | no `reportVerifiedEpochLocked` call in `SetSealedRootKey` | n/a | not the hook: the epoch reaches the hook only through a later Unseal (U5/U6) or Rotate (R3) | `TestBarrier_VerifiedEpochHook_DeliveredUnderWriteLock` (barrier_verified_epoch_test.go:329) lists the whole sequence and would see an extra report |

## 3. Rotation

`Rotate` (barrier.go:2305) holds `b.mu` for writing (:2306) and calls
`rotateLocked` (:2314). The forced restart rotation (U7) enters `rotateLocked`
from `resolveInvocationBudget` :1340 under the same lock. Preconditions:
unsealed (:2315), not superseded (:2323), not hardware (:2327), a persister
(:2334-2336), and room in the known-epoch set (:2341).

| # | Epoch and value | Recorded by (file:line, lock) | After which check | Goes to | Test that fails if the check is removed |
|---|---|---|---|---|---|
| R1 | `candidate.Epoch = b.epoch + 1` (:2346, :2406), `candidate.KnownEpochs` (:2407) | `rotateLocked` restamp :2411-2412, persist :2417; `b.mu` write | root key held in the enclave (:2411); `b.epoch` was MAC-checked at Unseal (:1088) or at live reload (:3098); not superseded (:2323) | persister | `TestRotate_WithoutPersisterFailsClosed` (barrier_regression_test.go:340); `TestRotate_DataSurvivesRestartFromPersistedBlob` (:369); `TestLoadGenerationFenceSupersedesEarlierLoader` (load_generation_fence_test.go:112) for the supersession refusal |
| R2 | `b.epoch = newEpoch` (:2427), `b.knownEpochs[newEpoch]` (:2434), `b.sealed = candidate` (:2438) | `rotateLocked`; `b.mu` write | the persister succeeded (:2417-2422) | in-memory `b.epoch`; in-process floor (:3360) | `TestBarrier_VerifiedEpochHook_ReportsUnsealAndDurableRotation` (barrier_verified_epoch_test.go:113; a failing persister leaves `[2]` at :135-141) |
| R3 | `newEpoch` handed to the hook | `rotateLocked` :2466 -> :2476-2482; `b.mu` write | persist :2417 and `b.epoch` set :2427 | hook -> embedder floor | `TestBarrier_VerifiedEpochHook_ReportsUnsealAndDurableRotation` (barrier_verified_epoch_test.go:113, :148 and :151-155); `TestBarrier_VerifiedEpochHook_DeliveredUnderWriteLock` (:329) for the lock |
| R4 | `candidate.Epoch` unchanged (`b.epoch`), `KnownEpochs` reduced (:2560) | `PurgeEpochsBefore` (barrier.go:2507, `b.mu` write :2508): restamp :2564, persist :2567, `b.sealed` :2581 | unsealed (:2511), not superseded (:2516), MAC restamped from the enclave root key (:2564) | persister; not the hook (no epoch change) | `TestPurgeEpochsBefore_WithoutPersisterFailsClosed` (barrier_regression_test.go:410); `TestPurgeEpochsBefore_PersisterFailureRetainsDEKs` (:456) |

## 4. Restore (snapshot or backup, and Reset)

pkg/seal has no restore function. A restore from a snapshot or backup is
`SetSealedRootKey(blob)` on a fresh or sealed barrier, followed by `Unseal`.
So it runs rows L1, L3 and L4 with no MAC check, then rows U4-U9. `Reset`
(barrier.go:1508, `b.mu` write :1509) returns a first-boot barrier to empty.

| # | Epoch and value | Recorded by (file:line, lock) | After which check | Goes to | Test that fails if the check is removed |
|---|---|---|---|---|---|
| S1 | the restored blob's `Epoch`, once Unseal succeeds | `unsealWithRootKey` :1232 (or :1127 on the delegated path) -> :2476; `b.mu` write | MAC :1088, keyed by the root key the strategy recovered FROM THE BLOB ITSELF (:918, :1065) and by `DeploymentID` (:3043). It checks that the blob is internally consistent. It does not check that the blob belongs to this barrier's root key | hook -> embedder floor | `TestSealedStateMAC_CoversEveryField` (barrier_hardening_test.go:127) refuses another DeploymentID (:174). For a blob from another barrier with the same DeploymentID and passphrase: no test |
| S2 | restored `Epoch` below the floor: refused | `SetSealedRootKey` :3358-3369; `b.mu` write | none before it (it is the floor check; row L1) | rollback floor | `TestSealedEpochRollback_ReplayFloor` (barrier_hardening_test.go:218); `TestBarrier_RefusedResetKeepsRollbackFloor` (barrier_reset_test.go:306) |
| S3 | whatever `Epoch` a caller-supplied blob names, stamped as authentic | `StampSealedStateMAC` (barrier.go:3231, `b.mu` write :3236) under the barrier's root key; `StampSealedStateMACWithRootKey` (barrier.go:3263, no lock) under a caller-supplied root key | unsealed only (:3239); none on the blob's `Epoch` | the blob the caller persists. A later Unseal of it reports that epoch (S1) | `TestStampSealedStateMACRequiresAnUnsealedBarrier` (barrier_stamp_state_mac_test.go:83); `TestStampSealedStateMACWithRootKeyBindsTheDeployment` (:137). No hook test |
| S4 | `b.epoch = 0` (:1550), `b.sealed = nil` (:1551), `b.loadGeneration = 0` (:1553), `verifiedEpochReported = 0` (:1554) | `Reset` barrier.go:1508-1560; `b.mu` write | not uninitialized/unsealed (:1513-1516), not superseded (:1517), first boot only (:1519), no epoch in flight (:1528-1531) | the hook's dedup state is cleared, so epoch 1 is delivered again; the embedder's floor record is not touched | `TestBarrier_VerifiedEpochHook_ResetReenablesEpochOne` (barrier_verified_epoch_test.go:709); `TestBarrier_ResetRefusedWhenSuperseded` (barrier_reset_test.go:387); `TestBarrier_RefusedResetKeepsRollbackFloor` (barrier_reset_test.go:306) |

## Findings (issue #1688)

| Finding | Rows | Holds at 78b51699? |
|---|---|---|
| 1. A valid blob from another barrier can raise this barrier's rollback floor (barrier_config.go:270) | S1, U5, U6, U7 | **Yes.** The Unseal MAC (barrier.go:1088 -> :3043) is keyed by the root key unwrapped from the incoming blob (:918, :1065) and by `DeploymentID`, and nothing else. A blob from a barrier with the same `DeploymentID` and passphrase passes, and its epoch reaches the hook at :1232. The doc at barrier_config.go:267-271 calls the hook "the one source an embedder may raise its MinEpoch floor record from", with no root-key binding prerequisite. No test (S1). |
| 2. The supersession log marks unchecked claims as authenticated (barrier.go:3164) | L2b (L2a is the correct case) | **Yes.** `verifyLiveReloadLocked` returns `(true, nil)` on a sealed or plaintext barrier (barrier.go:3076-3077). `seal()` keeps `b.loadGeneration` (barrier.go:1404-1452). A higher generation therefore reaches `supersedeLocked` (:3125-3126) with `openErr == nil`, and :3164 logs `authenticated=true` although no key was consulted. No test reloads a higher generation after `Seal`. |
| 3. The hook tests miss Unseal failures after a successful MAC (barrier_verified_epoch_test.go:113) | U6 (claim fails), U8 (forced rotation fails) | **Yes, as a test gap.** By reading, the code behaves as the finding asks: a failed claim returns at barrier.go:1139-1140, before the hook at :1232. A failed forced rotation returns from `rotateLocked` before :2427/:2466, seeds the budget (:1385, read-only), and :1232 reports the loaded epoch. But `TestFenceClaimFailureAbortsUnseal` (load_generation_fence_test.go:448) and `TestBarrier_RestartBudgetRotationPersistFails` (barrier_restart_budget_test.go:121) install no `VerifiedEpochHook`, and no test in barrier_verified_epoch_test.go covers either case. |

Found while building the table, not in #1688: row L3. On a sealed or
uninitialized barrier, `SetSealedRootKey` sets `b.epoch` from a blob no key
has checked (:3453). It also moves the state to sealed (:3487-3488). A later
`SetSealedRootKey` then uses that unchecked epoch as its floor (:3359-3360).
So loading one forged high-epoch blob (refused at Unseal) makes the barrier
refuse the correct blob with `ErrSealedEpochRollback` until the process
restarts. The effect stays in memory: nothing is persisted and the hook is not
called. This comes from reading the code; it has not been run.
