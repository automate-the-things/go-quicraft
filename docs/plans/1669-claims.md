# PR #1669 claim table (head 78b51699, branch row/1659-aq1659)

Every claim PR #1669 adds, checked against the code at 78b51699. Scope: the
doc comments, docs and changelog in `git diff $(git merge-base dev/main
78b51699) 78b51699`, and what each new or changed test says it proves.
Line numbers are at 78b51699.

Abbreviations: `b.go` = pkg/seal/barrier.go, `cfg.go` =
pkg/seal/barrier_config.go, `vt` = pkg/seal/barrier_verified_epoch_test.go,
`st` = pkg/seal/barrier_stamp_state_mac_test.go, `CL` =
changelog.d/1659-verified-epoch-hook.md, `user.md` / `eng.md` =
docs/seal-barrier/user.md / engineering.md.

## Summary

| Verdict | Rows |
|---|---|
| TRUE | 2, 3, 5, 6, 7, 10, 11, 13, 14, 16, 17, 18, 19, 20, 21, 22, 23, 24, 29, 30, 32, 33, 34, 36, 37, 38, 39, 40, 41, 42, 43, 44, 46, 47, 49, 50, 51, 52, 53 (39) |
| PARTIAL | 1, 4, 8, 9, 12, 25, 26, 27, 28, 31, 35, 48 (12) |
| FALSE | 45 (1) |
| UNTESTED | 15 (1) |

Rows to **fix**: 1, 4, 8, 9, 12 (say which verified epochs are reported, and
"per Barrier, until Reset"); 25 (list the refused borrow); 26, 48 (the bound
holds only for an Open that honors its context); 27 (`checked` is set when the
callback starts, not at a MAC verdict); 28, 35 (a sealed or no-encryption
barrier reaches the fence with no MAC check); 31 (`authenticated` log field is
true on a sealed barrier that checked nothing); 45 (one write-lock case does
not catch the loss of its own path).

Rows to **delete**: none.

The one code gap these rows find: row 28. A forged higher `LoadGeneration`
handed to a **sealed** barrier, or to one in no-encryption mode, still
supersedes it for good with no StateMAC check. Unseal and Reset then refuse
it. This is the old fence's behavior, which the PR keeps (`b.go:3076-3077`,
`b.go:3125-3126`). The PR's comments say the MAC check always runs before the
fence. That holds only for an unsealed barrier.

## Open findings mapped to rows

Neither the issue text nor the latest review could be read from the lane: the
forge refused the lane's unauthenticated CLI. The findings below are rebuilt
from the commits that close them. The reviewer should put each point of the
latest review on a row here. Rows 25-28, 31, 35, 45 and 48 are the likely
places.

| Finding | Point (from the closing commit) | Rows |
|---|---|---|
| #1679 | forged higher generation superseded before the MAC check (3981ddea) | 28, 33, 35, 47 |
| #1679 | live-reload root-key open unbounded under the write lock (38002d13) | 26, 32, 48 |
| #1679 | hook tests did not assert the write lock (4091bc81) | 5, 15, 45 |
| #1679 / #1659 | open failure with a higher generation must still supersede (00706716) | 29, 36, 49 |
| #1684 | refused root-key borrow treated as a conclusive check (ec9d51df) | 25, 27, 50, 51, 52 |
| #1684 | Reset must re-enable epoch-one delivery (78b51699) | 17, 53 |
| #1675 (closed, earlier round) | unauthenticated live reload; Unseal report not pinned | 33, 34, 42 |

## Claims

### Changelog and docs

| id | claim | source | verdict | evidence | action |
|---|---|---|---|---|---|
| 1 | "reports each epoch a root key has verified" | CL:3-4 | PARTIAL | Holds for the three callers `b.go:1127`, `b.go:1232` and `b.go:2466`. Some epochs a root key has verified are never reported: (a) Initialize's epoch 1, because Initialize (`b.go:581`) has no report call, which `vt:717-722` pins; (b) the loaded epoch when Unseal rotates off it, because `rotateLocked` (`b.go:1340`) reports E+1 and `b.go:1232` is then a no-op; (c) an authenticated live reload, which sets `b.go:3453` with no report. This is safe for a floor, since a missed report only keeps it lower | fix: "reports the active epoch after a successful Unseal and each durable Rotate" |
| 2 | "the active epoch after a successful Unseal whose StateMAC the root key authenticated" | CL:4-5 | TRUE | MAC checked at `b.go:1088` before `b.go:1127` and `b.go:1232`. Tests that fail if it breaks: `vt:185` (UnsealReportsLoadedEpoch), `vt:241` (Delegated), `vt:73` (UnverifiedEpochNeverReported) | keep |
| 3 | "the new epoch after a Rotate the StatePersister made durable" | CL:5-6 | TRUE | With no persister, Rotate is refused (`b.go:2335-2336`). Persist at `b.go:2417` comes before the commit at `b.go:2427` and the report at `b.go:2466`. Fails: `vt:135-141` (refused persist reports nothing), `vt:148-155` | keep |
| 4 | "called once per epoch, in increasing order" | CL:6-7 | PARTIAL | `b.go:2478` holds this within one Barrier. It restarts after Reset (`b.go:1554`) and in every new process, because `verifiedEpochReported` starts at 0 (`b.go:314`). `cfg.go:282-284` says this; the changelog does not. Fails: `vt:164-168`, `vt:185` | fix: add "per Barrier, until Reset" |
| 5 | "with the barrier's write lock held" | CL:7 | TRUE | Unseal locks at `b.go:885`. Rotate locks at `b.go:2306`; the in-Unseal rotation runs under Unseal's lock. Fails: `vt:329` (DeliveredUnderWriteLock, TryRLock at `vt:315`) | keep |
| 6 | "a failed Unseal still writes its backoff counters through the persister with the blob's Epoch as loaded" | CL:8-11 | TRUE | `persistBackoffState` (`b.go:3497`) writes `b.sealed` as loaded. Fails: `vt:96-98` (persister sees the forged epoch 1000) | keep |
| 7 | "A no-encryption unseal reports nothing." | CL:12 | TRUE | The plaintext path never reaches the three callers. Fails: `vt:285` (NoneStrategyReportsNothing) | keep |
| 8 | "told each root-key-verified epoch ... once each and in order, under the write lock" | eng.md:581 | PARTIAL | The lock part is TRUE (row 5). "each" is PARTIAL (row 1). "once each" holds per Barrier until Reset (row 4) | fix: same wording as rows 1 and 4 |
| 9 | "VerifiedEpochHook, which is told each epoch a root key has verified" | user.md:304-306 | PARTIAL | As row 1 | fix: as row 1 |
| 10 | "Never raise it from a blob your StatePersister receives: a failed Unseal writes ... Epoch as loaded" | user.md:307-309 | TRUE | As row 6; fails `vt:96-98` | keep |

### pkg/seal/barrier_config.go

| id | claim | source | verdict | evidence | action |
|---|---|---|---|---|---|
| 11 | "The Epoch it is handed is not always one a root key has verified" | cfg.go:26-29 | TRUE | As row 6; fails `vt:96-98` | keep |
| 12 | "told each epoch a root key has verified ... the one source an embedder may raise its MinEpoch floor record from" | cfg.go:267-270 | PARTIAL | "each" as row 1. "One source" is advice; MinEpoch gates only the blob epoch (`b.go:3358-3369`), so a floor that stays lower is safe | fix: as row 1 |
| 13 | "an attacker who edited the blob's Epoch upward would otherwise lift the floor" | cfg.go:272-278 | TRUE | The forged epoch reaches the persister and not the hook. Fails: `vt:96-106` | keep |
| 14 | "A no-encryption (StrategyNone) unseal has no root key and reports nothing" | cfg.go:278-279 | TRUE | As row 7; fails `vt:285` | keep |
| 15 | "The hook runs with the write lock HELD, after the epoch is active" | cfg.go:281-282 | UNTESTED | The lock is held and tested (row 5). "After the epoch is active": `b.go:1232` follows the state switch at `b.go:1217`, and `b.go:2466` follows the commit at `b.go:2427`. On the Unseal paths, moving the report above the state switch (`b.go:1121`, `b.go:1217`) fails no test, because no test reads barrier state from inside the hook | keep (or assert `b.state` inside `lockProbe.hook`) |
| 16 | "MUST NOT call back into the same Barrier" | cfg.go:282 | TRUE | A contract. `b.mu` is a non-reentrant RWMutex held at `b.go:885` and `b.go:2306`, so a call back deadlocks. It cannot be tested as a pass | keep |
| 17 | "at most once per epoch, in increasing epoch order, until Reset" | cfg.go:282-284 | TRUE | `b.go:2478-2481`; Reset clears it at `b.go:1554`. Fails: `vt:164-168`, `vt:185` (Seal/Unseal cycles), `vt:709` (Reset) | keep |

### pkg/seal/barrier.go

| id | claim | source | verdict | evidence | action |
|---|---|---|---|---|---|
| 18 | "verifiedEpochReported ... 0 before the first. Guarded by mu." | b.go:312-314 | TRUE | Written only at `b.go:2481` (under the callers' lock) and `b.go:1554` (under Reset's lock at `b.go:1509`) | keep |
| 19 | "verifySealedStateMAC authenticated the loaded epoch under rootKey" | b.go:1126 | TRUE | `b.go:1088` uses the same `rootKey` before the delegated branch. Fails: `vt:241` (an edited Epoch is refused and nothing is reported) | keep |
| 20 | "current epoch — the loaded one, or the one resolveInvocationBudget rotated to — is verified" | b.go:1229-1231 | TRUE | The loaded epoch is checked at `b.go:1088`. The rotated-to epoch is restamped under the root key at `b.go:2411-2412` and was already reported at `b.go:2466`. Fails: `vt:185`, `vt:113` | keep |
| 21 | "The persister reported the new state durable and the root key stamped its StateMAC" | b.go:2464-2465 | TRUE | `b.go:2411-2422` come before `b.go:2466`. Fails: `vt:135-141` | keep |
| 22 | "once per epoch and only upward. Callers reach it only after a root key has verified b.epoch" | b.go:2472-2475 | TRUE | `b.go:2478`. There are exactly three callers (`b.go:1127`, `b.go:1232`, `b.go:2466`), each after a MAC check or restamp. Fails: `vt:73`, `vt:164-168` | keep |
| 23 | "verifyStateMACOf checks s's metadata tag ... The caller must hold b.mu." | b.go:3030-3032 | TRUE | Callers are `b.go:3027` (Unseal, which holds the lock) and `b.go:3098` (under SetSealedRootKey's lock at `b.go:3340`). The refusal path is shared, so it fails `vt:100-102` and `vt:454-456` | keep |
| 24 | "returns nil when the barrier is not unsealed ... or is in no-encryption mode" | b.go:3066-3069 | TRUE | `b.go:3076-3077`. It returns `checked=true` there although nothing was checked; this is harmless today, because the caller reads `checked` only when there is an error (`b.go:3122`). Sealed case fails `st:73-75`; the no-encryption live reload has no test | keep |
| 25 | "checked is false when ... no root key is held, or its open failed or timed out" | b.go:3071-3074 | PARTIAL | Open timeout: `b.go:3087-3090`, fails `vt:549`. The refused borrow (`b.go:3096-3099`) is also unchecked but is missing from this list (the inline comment at `b.go:3092-3095` covers it). No-root-key (`b.go:3079-3080`) and non-timeout Open errors have no test | fix: add "or the borrow of the opened key was refused" |
| 26 | "Bound it; on expiry the open fails with an error matching context.DeadlineExceeded" | b.go:3082-3085 | PARTIAL | `b.go:3085` passes a 30 s deadline (`b.go:3173`) to `b.rootKey.Open`. The bound holds only for an Open that honors ctx: the test fake does (`vt:490`), and a provider that ignores ctx still blocks `b.mu` with no limit. Even when honored, the write lock is held for up to 30 s | fix: "bounded for an Open that honors its context; holds b.mu up to liveReloadOpenTimeout" |
| 27 | "the check is conclusive only once fn has run and reached a MAC verdict (#1684)" | b.go:3092-3095 | PARTIAL | `checked = true` is set when fn starts (`b.go:3097`), not at a verdict. An error from computing the tag (`sealedStateMAC`, `b.go:3043`) counts as conclusive and returns before the fence. That error comes from the blob, so the behavior is sound, but the comment says more than the code does. Refused borrow: fails `vt:623`, `vt:673` | fix: "conclusive once fn has run" |
| 28 | "a blob the root key does not authenticate returns its error with the barrier unchanged and never reaches the fence" | b.go:3107-3109 | PARTIAL | TRUE for an unsealed encrypted barrier whose key opens (`b.go:3121-3123`); fails `vt:435`. FALSE for a sealed or no-encryption barrier: `b.go:3076-3077` returns `(true, nil)` without a check, and the fence at `b.go:3125-3126` supersedes. `b.loadGeneration` is non-zero after any Unseal claim (`b.go:1311`) and after a SetSealedRootKey of a blob with a generation (`b.go:3463`). After that, Unseal (`b.go:806`) and Reset (`b.go:1517`) refuse the barrier. No test covers the sealed case. This is the old fence's behavior, kept by the PR | fix: scope to "an unsealed encrypted barrier" and name the sealed-barrier fence as out of scope |
| 29 | "the blob cannot cause that failure ... supersedes ... error matches both ErrBarrierSuperseded and the open error; without a higher generation nothing changes" | b.go:3111-3119 | TRUE | `b.go:3121-3135`. Fails: `vt:549` (timeout with a higher generation supersedes and wraps both errors), `vt:499` (timeout with the same generation leaves the barrier unchanged), `vt:623`, `vt:673`. The tradeoff it accepts: anyone who can write the blob and also stall the key provider can force a supersede | keep |
| 30 | "A generation BELOW this barrier's claim is a rollback ... Report it and carry on" | b.go:3136-3149 | TRUE | Text moved unchanged from SetSealedRootKey. It is now reached only after the MAC check passes on an unsealed barrier. Covered by the earlier rollback tests | keep |
| 31 | "openErr is non-nil when the root key could not be opened to authenticate the blob first" | b.go:3153-3155 | PARTIAL | True as written. But the log field `"authenticated", openErr == nil` (`b.go:3164`) reports `true` on a sealed or no-encryption barrier that checked nothing (row 28). No test reads it | fix: log `authenticated` only when the MAC check actually ran |
| 32 | "liveReloadOpenTimeout bounds the root-key open ... A variable so tests can shorten it" | b.go:3171-3173 | TRUE | Used at `b.go:3085`; shortened at `vt:514` and `vt:569`. See row 26 for the limit | keep |
| 33 | "On an UNSEALED barrier ... a blob that fails returns ErrSealedStateUnauthenticated with the barrier unchanged" | b.go:3322-3325 | TRUE | `b.go:3444-3446` runs before any adoption at `b.go:3450`. Fails: `vt:387`, `vt:454-465`, `st:65-67`, `st:152-154` | keep |
| 34 | "Rotate would otherwise build on, persist and report through VerifiedEpochHook an epoch no root key ever checked" | b.go:3325-3327 | TRUE | Rotate builds `newEpoch` from the adopted `b.epoch` (`b.go:2346`, `b.go:3453`). Fails: `vt:387` | keep |
| 35 | "A sealed barrier has no root key in hand; its next Unseal performs the check" | b.go:3327-3328 | PARTIAL | Unseal checks the MAC at `b.go:1088`. The load-generation fence runs before that, at reload time, with no check (row 28) | fix: "...performs the MAC check; the generation fence still applies now" |
| 36 | "When the unsealed barrier cannot open its own root key the reload is refused, and a higher LoadGeneration still supersedes" | b.go:3328-3330 | TRUE | `b.go:3121-3133`. Fails: `vt:549`, `vt:623` | keep |
| 37 | "Authenticate it under the active root key first, exactly as Unseal does ... then apply the load-generation fence" | b.go:3437-3443 | TRUE | The same `verifyStateMACOf` (`b.go:3033`) runs for Unseal and for a live reload, in that order (`b.go:3121-3125`). Fails: `vt:435` | keep |

### Tests

| id | claim | source | verdict | evidence | action |
|---|---|---|---|---|---|
| 38 | "An unsealed barrier authenticates a live reload under its root key." | st:65 | TRUE | `b.go:3444`; the test asserts `ErrSealedStateUnauthenticated` | keep |
| 39 | "A sealed barrier has no root key to check with; Unseal catches it." | st:69 | TRUE | `b.go:3076-3077`, then `b.go:1088` | keep |
| 40 | UnverifiedEpochNeverReported: an edited Epoch reaches the persister and never the hook | vt:68-72 | TRUE | Reporting before `b.go:1088` would fail `vt:103-106` | keep |
| 41 | ReportsUnsealAndDurableRotation: Unseal's epoch and each durable rotation reported once, in order; nothing for a refused rotation | vt:109-112 | TRUE | The Unseal epoch here (2) comes from the in-Unseal rotation. Unseal's own report is pinned by row 42, not here | keep |
| 42 | UnsealReportsLoadedEpoch: the first authenticated Unseal reports the loaded epoch; Seal/Unseal cycles report nothing | vt:171-184 | TRUE | With counting off (`vt:174`), only `b.go:1232` can report 1, so removing it fails | keep |
| 43 | DelegatedUnsealReportsLoadedEpoch: the hardware path reports the loaded epoch once; an edited Epoch reports nothing | vt:237-240 | TRUE | Removing `b.go:1127` fails it; `b.go:1088` refuses the edit | keep |
| 44 | NoneStrategyReportsNothing across Initialize and Unseal | vt:282-284 | TRUE | As row 7 | keep |
| 45 | "a case fails if its path stops delivering or another path delivers in its place" | vt:324-327 | FALSE | Case "software unseal rotation" (`vt:347`) wants `[2]`. If the report in `rotateLocked` (`b.go:2466`) is removed, Unseal's own report (`b.go:1232`) delivers 2 in its place and the case still passes. Only case "rotate" (`vt:348`) catches that removal. The lock assertion (`vt:376-378`) is TRUE for all four cases | fix: say the unseal-rotation case is met by either report (or have it also check that `rotateLocked` reported) |
| 46 | UnsealedRefusesUnauthenticatedReload: refused, epoch kept, cannot rotate to it; an authentic reload is adopted | vt:383-386 | TRUE | `b.go:3444`; would fail if the check were removed | keep |
| 47 | UnsealedForgedGenerationDoesNotSupersede: MAC check before the fence; a forged higher generation leaves the barrier usable | vt:430-434 | TRUE | Swapping `b.go:3122` and `b.go:3125` fails `vt:454-459`. It proves the unsealed case only (row 28) | keep |
| 48 | LiveReloadOpenIsBounded: "a provider that never answers fails the reload with the deadline error" | vt:495-498 | PARTIAL | The fake (`vt:490`) waits on `ctx.Done()`, so it answers when the context ends. It does not show a bound for a provider that ignores ctx (row 26). Same generation only; for the higher-generation case see row 49 | fix: "a provider that answers only when its context ends" |
| 49 | LiveReloadOpenFailureSupersedes: open failure plus a higher generation supersedes; Encrypt and Rotate are refused; the error names both | vt:543-548 | TRUE | `b.go:3125-3129`. Only a timeout is exercised; the `ErrNoRootKeyAvailable` branch (`b.go:3080`) has no test (row 25) | keep |
| 50 | wipedBorrowSealed: Open succeeds but WithBytes refuses with ErrEnclaveDestroyed before the callback | vt:599-601 | TRUE | `vt:606`; rows 51 and 52 assert the error | keep |
| 51 | LiveReloadRefusedBorrowSupersedes: a refused borrow with a higher generation supersedes, and the error carries both (#1684) | vt:617-622 | TRUE | Setting `checked` before WithBytes, or returning at `b.go:3122` on any error, fails it | keep |
| 52 | LiveReloadRefusedBorrowWithoutClaimChangesNothing: returns the borrow error, barrier keeps writing (#1684) | vt:670-672 | TRUE | `b.go:3133-3135` | keep |
| 53 | ResetReenablesEpochOne: two boots each report epoch 1 on the first Unseal; Initialize reports nothing (#1684) | vt:703-708 | TRUE | Removing `b.go:1554` leaves `verifiedEpochReported=1`; `b.go:2478` then suppresses boot 2 and `vt:735-737` fails | keep |
