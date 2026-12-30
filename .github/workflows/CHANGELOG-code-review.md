# code-review.yml changelog

The version history of `code-review.yml`, newest first. It ships with the
workflow and sits beside it: in the handbook at
`software/templates/github-actions/CHANGELOG-code-review.md`, in a repository at
`.github/workflows/CHANGELOG-code-review.md`. The template suites under
`testdata/` read it there, so a repository that runs them copies it with the
workflow. The workflow's own header keeps only the current version and what a
reader needs to act. The text of each entry is as it was in the header.

```text
# v5.25.1 (lint repair 2026-12-30): `CR_WAITING` IS EXPORTED. cr_gate_trap reads it from a sourced file,
# which shellcheck cannot see, so v5.25.0 brought two SC2034 findings and a
# repository whose lint runs actionlint with shellcheck failed on it (first seen
# in go-qrdb, `make lint-workflows`). The gate behaves as in v5.25.0.
#
# v5.25.0 (2026-12-29): A HEAD THAT ONLY WAITS FOR ITS
# REVIEW DOES NOT END A HOSTED JOB RED. The gate job (`gate`, on a hosted runner)
# ends 0 with the notice "WAITING FOR A REVIEW, this is not an approval" when
# nobody has decided on the head: no review yet, a twin run reviews it, or this
# run's Codex review job was cancelled. The merge stays blocked by the branch
# rule, which needs an approving review of the last push; this check is no
# approval and must not be read as one. A repository whose rule does not require
# an approving review must not take this version.
# Still red: changes requested, an approval by a reviewer who is not listed or by
# the author, a sensitive path without its approval, needs-owner, the
# rejected patch pushed again, a failed review job of this run, a failed or cancelled scope
# job, an earlier approval beside a cancelled or live review, a guard skip that is
# a refusal, and every read error. The codex job, the queue job and Gitea are
# unchanged. Under REVIEW_GATE=status a waiting head keeps the status pending.
# The gate needs norunner, so the re-run after a Claude approval reads the head
# again; the hand-off to a newer twin is skipped while the gate waits.
# A label that starts no round starts a run with the gate alone. Its gate waits,
# and is green, also when the review job of another run of this head failed.
# code-review-claude.yml v1.3.12, which this version needs, therefore re-runs the
# hosted gate of a green run too when Claude approves the head.
# Moved here for the size limit: `unreviewed` says why the head has no verdict of
# the reviewer, from the live PR ($pr, read last by holds) and the reviews $1, in
# this order: a claim (task:in-progress), a missing request label, a standing
# same-patch rejection, this run's guard skip, else no review reported.
# Tests: code-review-v5250-tests.py.
#
# v5.24.2 (2026-12-29): CLAUDE REVIEWS WITH OPUS 5.6. The default
# model, the floor for a deep change (CLAUDE_DEEP_MODEL) and the fallback route
# are claude-opus-5-6. No rule of the review changes. The review host must allow
# the model before a repository takes this version. A model that REVIEW_ROUTES
# names still wins over the default.
# code-review-claude.yml v1.3.11: the same default.
# Tests: the model names in code-review-claude-v134-tests.py and in
# code-review-v5170, v5170p1, v5190 and v5200-tests.py.
#
# v5.24.1 (2026-12-27): ONLY A P0
# REQUESTS CHANGES BY DEFAULT. With REVIEW_BLOCKING unset the set is `P0`, not
# `P0 P1`: a round with no P0 posts APPROVED, lists its P1 findings in full and
# carries the line <!-- codex-review:tracked p1=<n> -->. A set that names P1 is
# still honored; a malformed one is still `P0 P1` (fail closed). A verdict
# posted before the change stands until its head moves or it is dismissed.
# code-review-claude.yml v1.3.10: the same default, and Claude is told to write
# its findings in the form above and the same tracked line in an approval.
# Tests: code-review-v5206-tests.py, code-review-v5220-tests.py (K11 to K13),
# code-review-v5240-tests.py.
#
# v5.24.0 (2026-12-26):
# A SCOPED ROUND KEEPS ITS BASE. The verdict's marker carries base=<sha> and
# base_ref=<branch>. A second round is scoped only when the earlier verdict
# was against the same base branch and its base commit is an ancestor of
# today's; a marker without them, a retargeted pull request or a rewritten
# base is a full round, with a notice that says which. A P0 blocks wherever it
# is, in a scoped round too: only P1 to P3 outside the fix
# diff are follow-up. Both routes block on the same set, vars.REVIEW_BLOCKING.
# A SLOW NETWORK. The API reads ask for a compressed answer (a 2.5 MB tree
# listing is 0.46 MB) and may take 300 s each, but not run below 1000 B/s for
# 45 s; the jobs `scope` and `gate` have 25 minutes for 10, and the two steps
# that list the change's files 15 for 3. The review job has 87 minutes for 75, so
# the longer steps take nothing from the review's own 66.
# code-review-claude.yml v1.3.9: the same base rule and blocking set, and a
# scoped round's diff holds only the paths the pull request itself changes, so
# a binary that a merge of the base brought in no longer stops Claude.
# Tests: code-review-v5240-tests.py, code-review-v5220-tests.py.
# v5.23.1 (rollout defect, 2026-12-26): the post step reads its count of codex
# passes in two lines, no longer as `A && B || C`. The shellcheck of
# another repository's Lint job reports that form as SC2015 and failed
# (0.11.0 does not report it). No behavior change: a count that is missing or
# not a number still fails the step (code-review-v5211-tests.py). A repository
# on v5.23.0 whose lint passes need not copy this alone.
# v5.23.0 (2026-12-26): CODEX_REVIEW=off. While the
# Codex login is dead, each head still made a `codex` job that no runner
# took. With the repository or organization variable CODEX_REVIEW at exactly
# `off`, the probe job says codex_runner=absent at once, with no read of the
# API: the route is claude, no `codex` job is made, on a docs-only head
# either, and `Code Review (codex)` is the gate, as on every head with no
# codex runner (v5.19.0). The gate's rules are unchanged: it passes only on
# an allowlisted approval of the head or a change that needs no review.
# Unset, or any other value: as v5.22.0. Not covered: a probe job that fails
# itself leaves the route unset and still makes a codex job (it fails
# closed). Jobs queued before the variable is set stay queued.
# Tests: code-review-v5230-tests.py.
# v5.22.0 (owner ruling 2105): A SECOND ROUND IS SCOPED. Round one is the
# full review and lists every finding; one fix answers the list. When the
# reviewer's latest verdict on another head of the pull request lists a
# finding of P0 to P2 and left no file unread (REVIEW_SCOPE_JQ, the workflow
# env; Claude verdicts of the same account count), and that head is an
# ancestor of this one, the round is scoped: codex gets those findings,
# numbered and verbatim, and the fix diff (that head to this one, the code
# files of the change). It answers each finding in the summary ("EARLIER
# <n>: FIXED", "NOT FIXED - <why>" or "REGRESSED - <why>"), files one not
# fixed as "[earlier <n>] ...", and reviews the fix diff only. The workflow,
# not the model, applies the scope: an earlier finding is open unless it is
# answered FIXED with nothing filed under its number, and keeps its earlier
# priority or the worse one codex gives it; a finding in a file of the fix
# diff, or in no file, counts; every other finding is listed under
# "## Follow-up (not blocking)" and no verdict reads it. REQUEST_CHANGES
# only for an open earlier finding or a fix-diff finding in the blocking
# set; else APPROVED. The marker carries scoped=<the earlier head> after
# round= (and resume=), and the review lists each earlier finding's state.
# An earlier head that is not in the checkout or not an ancestor (a rebase,
# a forced push) is a full round, said in a notice (review-round
# scope=full). A first round, and a round after a verdict with no finding
# of P0 to P2, is the full review as before. One round per head, the round
# limit, the sensitive-path rule and the handoff to Claude are unchanged.
# code-review-claude.yml v1.3.7 does the same on the Claude route.
# Tests: code-review-v5220-tests.py.
# v5.21.2 (Tenant order): A FAILED CONTINUATION PASS KEEPS THE PASSES BEFORE
# IT. A continuation pass whose lock wait times out, which runs past its
# limit, exits non-zero, writes no final message or one over 1 MiB, or whose
# message is not findings, ends the loop (codex_pass's soft mode): the
# merged findings of the passes before it go to the verdict, the log names
# the pass and the reason, and the files it was given stay unread. A
# blocking finding is posted; with none, the round posts no verdict and
# fails ("still unread after codex pass <n> (codex pass <n+1> failed:
# <reason>)"), never an approval. The first pass fails the job as before,
# and the security check on uid 1000's files dies on every pass. The first
# continuation runs whatever the first pass read, as in v5.12.15; from the
# third pass on, the last pass must have read at least one of its files.
# findings_ok accepts one JSON document only (jq -s, length 1), so an answer
# holding a second value, a value before the object, or garbage after it is
# a failed pass and never reaches the merge. cr_split lists the v5.21.1 and
# v5.21.2 suites as template suites.
# Tests: code-review-v5212-tests.py.
# v5.21.1 (Tenant order): CONTINUATION PASSES REPEAT. Changed files codex
# leaves unread after a pass get another pass, on those files only, while
# three things hold: files of the change are still unread, the job has time
# for a pass (what is left after the lock reserve, at most the first pass's
# limit, none under 600 s), and the last pass read at least one of the files
# it was given (the unread set is strictly smaller). Each pass is a
# codex_pass with the same prompt, model and effort, and appends its seconds
# and tokens as before. The findings of every pass are merged and
# de-duplicated; a path codex invents, or one it was not given, never counts
# as unread. Stopped with files still unread and none of the blocking set,
# the round posts no verdict and fails, naming the files and the last pass
# ("still unread after codex pass <n>"). A continuation pass leaves 60 s
# (lock_margin) beyond its limit and the reserve, so lock_wait has time to
# take the review lock even when the pass takes the rest of the job.
# Tests: code-review-v5211-tests.py.
# v5.21.0 (Tenant order, owner ruling 2029): THE REVIEW GUARDS.
# Code only: NON_CODE_PATHS, one extended regex (CI configuration, build and
# image files, build and CI scripts, dependency manifests and lockfiles,
# CI test data, documents, root data files), extended per repository by
# ci-template-data.json review_not_code_paths, is never sent to Codex or
# Claude. A source suffix, a data file under a source tree, a symlink and a
# submodule pointer are code; a generated file (*.pb.go, dist/, *.map) is
# code unless the base ci-template-data.json generated_verified names its
# pattern with a regeneration check green at the head. A dependency change
# beyond a version change of an existing entry (a new module, replace,
# toolchain, a changed go.sum hash, a foreign pseudo-version, a package.json
# tag, range or URL) is held for the Tenant App. A rename counts both names,
# so code renamed to not-code stays code. A mixed head whose not-code part
# holds a held, sensitive, REVIEWED_PATHS or CONFIG_ONLY_EXCLUDE file needs
# the model's and the Tenant App's approvals of the head (CR_HELD). A head
# with no code file gets no round: once its CI Gate is green the workflow
# approves it as the review App and sets the status (a head InfoSec's guard
# holds waits for the Tenant's approval). A mixed head is reviewed on its
# code: the diff and file list carry pathspec exclusions, and the tier reads
# the code files alone. CODEX_DEEP_MODEL at high only for a code file on
# DEEP_REVIEW_PATHS. Guard 1: one round per head (a dismissed verdict at
# the sha counts), on a green CI Gate settled REVIEW_STABLE_SECONDS, never on
# a superseded, draft or held head; on GitHub no label and no row branch is
# required, and code-review-on-ci.yml starts the round of a head that went
# green. Guard 2: this repository's REVIEW_CODEX_DAILY_TOKENS (unset is
# zero) against today's tokens in its own round artifacts, serialised by
# the review lock; over, unset or unread is Claude's round, with a notice.
# Guard 4: the pinned default CODEX_DEFAULT_MODEL; a model off CODEX_MODELS
# is Claude's round. Guard 5: after a usage-limit refusal no Codex call
# that day. Guard 6: the commit status `Code Review`; under REVIEW_GATE=status
# a designed exit ends in success with a notice. Guard 7: the daily summary
# line. InfoSec's Y-6 names statuses and write-all.
# code-review-claude.yml v1.3.6: a round the route gives Claude needs no
# marker; the marker's checks apply to the fallback after Codex failed, and
# B5 counts open PRs from the branch only.
# Tests: code-review-v5210-tests.py.
# v5.20.8 (Tenant order): EACH CODEX-UNAVAILABLE MARKER IS A NEW COMMENT.
# The error step finds this head's codex-review:error comment and edits it.
# A round whose Codex is unavailable now posts a new comment instead, so
# its codex-review:unavailable marker is never an edited one, which
# code-review-claude.yml (v1.3.0) refuses. Before this, a second Codex
# failure on a head that already had an error comment edited it, and the
# Claude fallback refused every later round on that head. An ordinary
# error still edits the head's newest error comment.
# Tests: code-review-v5208-tests.py.
# v5.20.7 (Tenant order): CI GATE IS ITS NEWEST CHECK RUN ON THE HEAD.
# ci_gate_state (the lib, the norunner job, code-review-claude.yml's wait
# and code-review-on-ci.yml) reads only the newest `CI Gate` check run of
# GitHub Actions on the head (the highest id). A re-run adds a check run
# and leaves the older one: an older skipped, cancelled or failed run
# beside a newer green one is green, and a newer red or unfinished run
# beside an older green one is not. No run is `none`, as before.
# Tests: code-review-v5207-tests.py.
#
# v5.20.6 (owner ruling 1993): THE BLOCKING SET IS A REPOSITORY VARIABLE.
# REVIEW_BLOCKING (vars) names the priorities whose findings make the Codex
# verdict REQUEST_CHANGES, space-separated; unset, it is `P0 P1`, as before.
# Any token outside P0..P3, or a set without P0, is refused and `P0 P1` is in
# force (fail closed). The verdict's last line states the set in force; with
# `P0` it is "P0 requests changes; P1 is tracked as an issue and gates the
# row; P2 and P3 are advisory". An APPROVED verdict that carries P1 findings
# lists them in full and adds one line <!-- codex-review:tracked p1=<n> -->
# for the pump to file them. Tests: code-review-v5206-tests.py.
#
# v5.20.5 (Tenant order): THE CODEX JOB RUNS ONLY ON A ROUND OR CARRY EVENT.
# On GitHub the review job (the codex runner) runs only on ready_for_review,
# synchronize (the same-patch carry), `labeled` code-review and `unlabeled`
# needs-owner. Every other event runs the hosted scope job and gate alone,
# the gate as `Code Review (codex)`, with the same rules and result. Who may
# approve, the round limit and the verdict rules are unchanged. Tests:
# code-review-v5200-tests.py (E).
#
# v5.20.4 (Tenant order): ON THE CLAUDE ROUTE, A MOVED HEAD IS RE-REVIEWED. The
# norunner step drops $REVIEWER's change request filed on an older head before
# cr_head_approval reads the reviews, so a push after that reviewer's change
# request takes a new round on the current head, as on the Codex path.
# $REVIEWER's change request on the current head, and any other approver's
# change request on any head, still refuse a round until that login approves
# or the review is dismissed. The gates and the queue job are unchanged.
# Tests: code-review-v5200-tests.py (N). The v5.20.3 entry is in the
# changelog.
#
# v5.20.3 (ruling 1900, no silent pull request failure): THE CODEX STATUS
# COMMENT LEAVES THE JOB THAT CHECKS OUT THE HEAD. The codex job's
# review-status:codex comment moves to a new API-only job, review-status
# (Codex review status): no checkout, pull-requests: write alone, the review
# job's skip, guard outcome and result as its inputs, run on any result of
# the review job, so a skip=, or a failed or cancelled review before Codex
# ran, is said on the PR. The review job loses issues: write (GitHub refused
# it the comment anyway: HTTP 403) and holds no scope that can comment.
# Tests: code-review-v5200-tests.py (P, X). The v5.20.2 entry is in the
# changelog.
#
# v5.20.2 (ruling 1900, no silent pull request failure; trusted-imx95
# #748, run 48452252574): A PULL REQUEST COMMENT NEEDS pull-requests: write.
# GitHub answers a job token holding issues: write and pull-requests: read
# with HTTP 403 on POST /issues/<pull request>/comments, so norunner could
# not post its marker (exit 3), no Claude review ever started, and every
# review-status comment of the route and of norunner was lost unseen.
# norunner and the runner job hold pull-requests: write in place of
# issues: write; both only call the API and neither checks out the head
# (the first checkout of PR code is the codex job's, whose token is
# unchanged). cr_notice says on the job summary, and as a warning, when the
# comment cannot be written, with the HTTP status. A failed marker post
# fails with the status, GitHub's message and what the token lacks. A
# review:claude label on an event that starts no round says "reviewer set
# to Claude; add code-review or mark ready to start a round". Tests:
# code-review-v5200-tests.py (P). The v5.20.1 entry is in the changelog.
#
# v5.20.1 (security re-review of #253, N1-N5; ruling 1900): THE
# REVIEW CONTROL, HARDENED BEFORE ROLLOUT. N1: CLAUDE_DEEP_MODEL is a literal,
# as CODEX_DEEP_MODEL is; no variable or label lowers the deep floor. N2, N3:
# CR_FALLBACK_SH's cr_fallback is the one reader of Claude's fallback marker
# (the route, norunner, code-review-claude.yml): an edited marker, or one not
# bound by run=<id> to a default-branch code-review-claude.yml run for the
# PR and head that ran when it was posted, is ignored and said in the status
# comment. N5: norunner's marker names its run (run=<id>), the run that
# carried the round, for code-review-claude.yml's fallback re-run. The
# codex job's guard skip= paths say on the PR what happened and what
# unblocks it (review-status:codex; skip_cause is CR_SKIP_SH, one definition
# for both gates and the status step). The codex job gains issues: write for
# that step alone, before any PR code is checked out. Tests:
# code-review-v5200-tests.py (V, X). The v5.20.0 entry is in the changelog.
#
# v5.20.0 (owner order 12-09, rulings 1898 and 1900): LABELS AND VARIABLES
# CHOOSE THE REVIEW, NO FILE CHANGE. The runner job's route step
# (REVIEW_ROUTE_JQ) reads `review:`, `model:`, `effort:`, `account:` and
# `agent:` labels set by a REVIEW_LABELERS account (login, id and type) or
# the PR's own factory App, within REVIEW_ROUTES (REVIEW_ROUTES_REPO only
# narrows it); REVIEW_DEFAULT picks the reviewer with no label. On the
# Claude route the hosted gate carries `Code Review (codex)` (the gate's
# rules, B2), norunner starts code-review-claude.yml for a head the scope
# job says needs a review, and CLAUDE_FLOOR_JQ keeps a deep, complex or
# sensitive change at high effort on CLAUDE_DEEP_MODEL (B1). Claude
# unavailable falls back to Codex once per head, and back the other way;
# both out is said. The GPU and opencode routes run only when REVIEW_ROUTES
# allows them (REVIEW_GPU is gone). Every refusal leaves one status comment
# (CR_NOTICE_SH). #232: no label outranks a security path. README.md,
# "Review routing"; CHANGELOG-code-review.md. Tests: code-review-v5200-tests.py.
#
# B2 also closes a v5.19.0 gap: whenever Codex had no runner, norunner
# carried `Code Review (codex)` without the gate's SPEC-row rule, scope
# exemptions or attempt checks (a failed or queued re-review after an
# approval). From v5.20.0 the hosted gate carries it on the Claude route,
# with all of them.
#
# v5.19.0 (2026-12-09, Tenant Agent 02:09Z 12-09, owner rulings 1876 item
# 492 and 1878): NO CODEX RUNNER, NO ENDLESS QUEUE. A hosted probe job
# (`runner`, actions: read) reads the codex runner absent when a `codex` job
# of this workflow has waited 600 s with no runner and none started or
# ended on one in those 600 s (bounded reads; a failed read or a bound
# reached reads present, the old behaviour). Absent, the codex job skips as
# `Codex review` and the hosted `norunner` job carries `Code Review (codex)`:
# the gate's base and needs-owner re-checks, then the head approval below.
# With no approval, on a round
# event, the review requested and CI Gate green, it cancels a twin waiting
# for the runner, posts the unavailable marker once per head, dispatches
# code-review-claude.yml (v1.2.0 reads this job's marker) and fails; the
# Claude approval re-runs it. merge_group, fork heads and Gitea are
# unchanged. Tests: testdata/code-review-v5190-tests.py.
# THE HEAD APPROVAL (Tenant review B1-B4): HEAD_APPROVAL_JQ's
# cr_head_approval decides for every reader (both gates' and the queue's
# approval_of, norunner, and cr_gpu in the guard's reuse). B1: a sensitive
# change passes only beside the Tenant's approval of THAT head (the bot
# whose user.id is TENANT_APPROVER_ID; never by login). B2: sensitive is
# SENSITIVE_PATHS, a segment's words in SENSITIVE_WORDS, a segment holding
# a SENSITIVE_PARTS stem, the default branch's .github/sensitive-paths, or
# a file list not read in full. B4: a GPU-marked approval approves nothing.
# B3 is in code-review-claude.yml. Exemptions unchanged. Tests:
# code-review-v5190-tests.py (B1-B4) with
# testdata/code-review-v5190-paths.txt.
#
# v5.18.0 (2026-12-06, owner order): REVIEW ONLY WHAT IS READY. A new review
# round starts on two events alone: the PR is marked ready for review
# (`ready_for_review`), or the `code-review` label is added. A push, an open
# or reopen, any other label and every label removal start no round: the run
# ends skip=not-ready and the required check reads the standing verdict (a
# carried same-patch approval still stands). A row PR stays a draft while its
# lanes push; marked ready, its head is reviewed once CI Gate is green
# (v5.17.0 B3). code-review-on-ci.yml v1.1.0 re-runs the run that waited for
# CI Gate, whatever ran after it. Tests: testdata/code-review-v5180-tests.py.
#
# v5.17.0 (2026-12-05, owner ruling 1856 21:10Z; it withdraws ruling
# 1851's GPU-first routing): CODEX REVIEWS, CLAUDE IS ITS FALLBACK, THE GPU
# HOST IS OUT OF THE CI REVIEW LANES. (1) Codex reviews every requested head
# on every tier; no tier is decided by the GPU and no GPU verdict is ever
# filed. REVIEW_GPU (as v5.16.2: off unless the variable is `on` or `true`)
# stays off: off, the review-opencode job never runs; on, it only posts an
# advisory COMMENT that nothing adopts. No chunk bound is added, and the
# chunked GPU review of the withdrawn routing is never extended. (2) Codex
# unavailable (phase 1): the codex job ends red, its error comment carries
# the marker codex-review:unavailable, and its error step dispatches
# code-review-claude.yml (workflow_dispatch, inputs pr and head; a re-run
# raises no pull_request_target event, a GITHUB_TOKEN dispatch does start a
# run). Claude reviews the head once, on Infra's review executor; its
# approval is reused when that workflow re-runs this run's failed jobs, so
# `Code Review (codex)` passes; its change request keeps the check red; no
# verdict, or Claude unavailable too, leaves one claude-review:error
# comment and the check red. No GPU verdict stands in: a v5.15 GPU
# (opencode-marked) approval is no longer reused, and the v5.15
# fallback-approved path is gone (B4). (3) Frontier calls are spent once per
# head on a green gate (B3): the guard reads the GitHub Actions app's CI
# Gate once, never polled; not green, it ends red with [ci-gate] and
# code-review-on-ci.yml re-runs the run when CI completes green. Rounds and
# the synchronize cancel stand. (4) REVIEW_TIER picks Codex's model and
# effort: its built-in always-sensitive list (CI, CODEOWNERS, signers,
# release, signing, build files, lockfiles), renames by both names, a
# binary file and a repository with no DEEP_REVIEW_PATHS entry run
# CODEX_DEEP_MODEL at high (B1); go-luks2, go-enclave, trusted-firmware and
# xkey-android have entries. (5) B4: GPU_COMMENT_JQ, the parser of the GPU
# job's comment, reads a dismissed GPU-marked review as spent (a parser fix
# only; the job is behind REVIEW_GPU). (6) Each Codex review writes a
# `review-usage` line (reviewer, model, tokens, seconds, PR, head) to the
# job summary and to an artifact review-usage-<reviewer>-<run>-<attempt>.
# v5.14.0, v5.12.17 and v5.12.16 moved to README.md. Tests:
# testdata/code-review-v5170-tests.py, testdata/code-review-v5170p1-tests.py.
# v5.16.2 (2026-12-05, Tenant Agent order 20:52Z, owner order: the GPU host
# is down): ONE SWITCH, REVIEW_GPU, TURNS THE LOCAL MODEL OFF. The
# review-opencode job (pre-review and fallback) runs only when the
# repository or organisation variable REVIEW_GPU is `on` (or `true`); unset
# or anything else is off, so no job is queued on the `qwen` label while the
# host is down, and setting it back to `on` restores v5.16.1 with no new
# template. Off, a head Codex cannot review gets no approval: the codex job
# stays red with the annotation that the head needs a Claude or Tenant
# review. Nothing else changes. Tests: testdata/code-review-v5162-tests.py.
#
# v5.16.1 (2026-12-05, Tenant Agent order 13:34Z): THE FALLBACK FITS THE
# MODEL SERVER'S CONTEXT. Every fallback review refused that day was refused
# for size: the limits were written for a 64k-token context, and each of the
# server's 8 slots now has 262144 tokens. FALLBACK_MAX_DIFF_BYTES is 196608
# and FALLBACK_MAX_FILES_BYTES 16384; the refusal names the slot's context,
# not 64k. A change over the limits still fails closed. The model-server
# check is tried SERVE_TRIES (3) times, SERVE_WAIT (20) s apart, so a server
# restart does not fail a running job. Changelog entries v1 to v5.12.18 that
# no suite reads moved to README.md, keeping the file under GitHub's
# workflow size limit (testdata/workflow-size-tests.py, ceiling 480,000
# bytes). A copy takes the version line, the two limits, SERVE_TRIES and
# SERVE_WAIT, fallback_fits' two messages and the server check. Tests:
# testdata/code-review-v5161-tests.py.
#
# v5.16.0 (2026-12-05, Tenant Agent order 06:58Z; owner ruling 590,
# software/conventions/sdlc.md): ONE ALLOWLISTED APPROVAL OF THE HEAD IS
# ENOUGH. Codex is out of usage until 12-10, and the gates accepted only
# $REVIEWER (vars.CODEX_REVIEWER), so a head the owner or the Tenant Agent
# approved stayed red. Ruling 590: one allowlisted APPROVED on the head,
# with no allowlisted REQUEST_CHANGES, plus a green CI Gate. Both gates
# (the hosted gate job and the codex job's gate step) and the queue job
# now read the verdict through approval_of, verbatim in all three, with
# the semantics of the job runner's shared shell library
# (head_review): the allowlist is REVIEW_APPROVERS (the job env:
# vars.REVIEW_APPROVERS, else the owner, the Codex review App, the Tenant
# Agent's App and the Software department's App; nothing on Gitea, where
# only $REVIEWER counts as before) plus $REVIEWER. Each allowlisted
# login's latest decisive review across all heads (APPROVED,
# REQUEST_CHANGES or DISMISSED, in GitHub's shape or with a dismissed flag)
# stands; any standing REQUEST_CHANGES fails, on whichever head it was
# given (handbook round 11), and a dismissal never revives an earlier
# approval; else an APPROVED of the head by a login other than the PR's
# author passes. Only approvals are held to the head. A lane App (a login outside the
# list), an approval of an older head and an author's own approval never
# count. When the deciding approval is $REVIEWER's, every Codex check
# stays (the queue job's non-empty body, a review of the head live or
# failed since, the carried-approval lineage). An approval by another
# allowlisted login still fails on a review of the head queued or running
# (live, and the gate's twin check), but a Codex review that failed or was
# cancelled does not void it: that is the Codex-unavailable case the
# ruling covers. attempts now reads every run and reports live before
# failed, so a failed run never hides a live one. The config-only class,
# the no-review paths and the needs-owner hold are unchanged. Tests:
# testdata/code-review-v5160-tests.py.
# v5.15.2 (2026-12-04, Tenant Agent order 19:25Z): EVERY LABEL REMOVAL
# KEEPS THE REQUIRED CHECK (go-xkms PR #2518, Codex round 4 P1; review
# round 2 found the template missing it on go-luks2 #548). v5.14.7 took
# `unlabeled` but skipped every job on a removal other than `needs-owner`,
# so the newest check suite on the head had no `Code Review (codex)`, a
# required check, and the head could not merge. Now on GitHub, for a head
# in this repository, every non-draft removal runs the codex job under
# the required name; a removal other than `needs-owner` runs its gate
# steps only (the guard step's `if:` takes the removal clause, so no
# review round and no codex pass) in the `code-review-gate-codex-<pr>-<sha>`
# group, as an unrelated `labeled` event does, and never replaces a
# pending review. The scope job and the hosted gate (a fork head on
# GitHub, every head on Gitea) run on every removal as on an unrelated
# `labeled` event, so their suite carries the required check too. Only the
# removal of `needs-owner` starts a review round; on Gitea the clause
# sits in the codex job's `if:` beside the `labeled` clause, so a Gitea
# removal still starts no review. Tests: testdata/code-review-v5152-tests.py,
# code-review-v5130-tests.py G1, code-review-v5147-tests.py U4 and
# code-review-v51210-tests.py P2/P3.
# v5.15.1 (2026-12-04, Tenant Agent order 12:40Z, ci-template v1.81; was
# v5.14.9 on PR #209, merged onto v5.15.0): the
# workflow's cancel-in-progress is an expression, false on merge_group, so a
# queue run is never cancelled even if a second run joins its run-id group,
# and true only on `synchronize`: a new head cancels the older head's review
# (group code-review-pr-<n>), while `opened`, `reopened` and
# `ready_for_review`, which keep the head, wait for a review of that head
# in progress instead of cancelling it. The run-name names the PR number,
# which pr-closed.yml v1 matches so that closing one PR cancels only its own
# reviews. testdata/ci-v181-tests.py part K holds the cases.
# v5.15.0 (owner order 12-04, through the Tenant Agent): THE LOCAL MODEL
# REVIEWS WHEN CODEX IS UNAVAILABLE, AND PRE-REVIEWS WHEN IT IS NOT.
# (a) review-opencode runs on GitHub too: the server_url fence is gone. Its
#     api() sends GitHub's headers and pages with per_page, its token is
#     the codex job's (the review-codex App installation token at
#     TOKEN_FILE, Bearer, read again before posting), its identity is
#     proved by the codex job's PENDING-review probe, and FORGE, FORGE_API
#     and REPO_API are the workflow's. The read-only permission read stays
#     Gitea's (an App token shows none). The job's `if:` names the fork
#     guard itself: a fork head never reaches the self-hosted `qwen` runner.
# (b) Routing: it runs as an advisory COMMENT pre-review on every PR the
#     codex job reviewed (job output codex_ran) or routed agent:opencode.
#     The codex job's new output codex_unavailable is 'true' only on root
#     evidence: the login not mounted or holding no access token, or a
#     root `codex exec` (the refresh call, or a probe after a failed first
#     pass with no findings) naming a usage limit, HTTP 401 or a signed-out
#     login. codex's own log, which the head can steer, is never read for
#     it. On GitHub, with the codex job red on that evidence alone, the
#     local model's verdict stands in for Codex's; any other codex failure
#     and every Codex REQUEST_CHANGES run no fallback. The codex job's error
#     comment and ::error name the fallback.
# (c) The fallback verdict is a real review, APPROVE or REQUEST_CHANGES, as
#     $REVIEWER with the codex job's token path, carrying the codex verdict
#     marker (head=, round=; no patch=, so it never carries) and an
#     opencode-review marker. APPROVE only on a clean run with a single
#     `VERDICT: APPROVE` last line; a missing or unparseable verdict, a
#     timeout, a resumed run's approval or Ollama down fails the job with
#     an ::error and posts nothing. A decisive $REVIEWER review already on
#     the head is never overridden. `Code Review (codex)`, the codex job,
#     ended red before the fallback ran: when re-run, Codex reviews the head
#     (d) and, while Codex is still unavailable, the job turns green on the
#     fallback approval (skip=reviewed). This version does not re-run it.
# (d) CODEX REVIEWS EVERY PR, the heads the local model approved included
#     (owner ruling, 12-04). The codex guard does not reuse an approval
#     that is only the fallback's (its body opens with the codex verdict
#     marker and then the opencode-review verdict marker): Codex reviews
#     the head, and its verdict replaces the fallback's (a Codex
#     REQUEST_CHANGES turns the gate red). If Codex is still unavailable
#     (codex_unavailable, in the guard or the review step), the fallback
#     approval stands and the job ends skip=reviewed, green, so the PR can
#     merge in the meantime. NOT YET BUILT: a PR merged on the fallback
#     approval before Codex came back gets no Codex review, because no
#     event after the merge runs this workflow (pull_request_target has no
#     `closed` type here); its findings cannot become issues until a
#     post-merge path exists (a `closed`/merged trigger or a sweep that
#     reviews the merged head and files an issue, with a token that may
#     open issues). That path is an owner decision, filed separately.
# (e) Security review of #210 (MERGE AFTER FIXES): the fallback refuses a
#     change larger than the local model's 64k-token context reads whole
#     (FALLBACK_MAX_DIFF_BYTES 80 KiB, FALLBACK_MAX_FILES_BYTES 8 KiB) or
#     one with a binary file (lib.sh fallback_fits); every opencode log
#     tail and error text it prints is redacted of the model endpoint
#     (lib.sh redact) or withheld; the post re-reads the live PR
#     immediately before the verdict as the codex posting step does
#     (lib.sh post_hold: retarget, `needs-owner`, task:in-progress); an
#     APPROVE whose body names a P0 or P1 is refused; unavailable_text
#     reads 401 only as `HTTP 401`, `status 401`, `401 Unauthorized` and
#     the like; review-opencode has a concurrency group per PR and head
#     (code-review-opencode-<pr>-<sha>, never cancel-in-progress).
# OLLAMA_URL (Infra, 12-04): the runner environment's OLLAMA_URL when set
# (the address that works from the job's network on the GPU host), else
# the repo variable OLLAMA_URL; neither set, the job fails closed. It is
# never printed. Tests: testdata/code-review-v5150-tests.py.
#
# v5.14.8 (owner order and decisions of 12-02): v5.14.6 ON TOP OF v5.14.7.
# v5.14.7 shipped first, so v5.14.6's change (the Codex default
# gpt-6.2-sol and the review tier by rule, its entry below) lands under
# this version: a repository on v5.14.7 takes v5.14.8 to get it. Adopt
# with a codex-review image carrying the new catalog and codex 0.172.0 or
# later. Tests: testdata/code-review-v5146-tests.py (V3).
#
# v5.13.0 (2026-11-30, Tenant Agent order 21:20Z: 115 runs queued on
# ubuntu-latest, Review scope 62, gate 48, Cancel superseded 20): A REVIEW
# NEEDS NO HOSTED SLOT. On GitHub, for a head in this repository, the codex
# job (on the codex runner) carries the supersede job's step, the scope
# job's two steps (the code read and InfoSec's guard) and the gate's two
# steps (the verdict and the handoff), their run bodies byte-for-byte the
# hosted jobs'. They are API-only (curl, jq, python3 -I, all in the
# codex-review image), run in a root-only directory removed at the job's
# end, and take the job's token (actions: write, as the gate had). That
# job is then named `Code Review (codex)` and runs on every non-draft
# event, so the required context never goes missing: v5.9.4's request
# conditions move from its `if:` to the guard step's, and an event that
# requests no review (an unrelated label, a hold, a closed PR) is a few API
# calls and the gate step. A failed code step, guard or review fails the
# job (as the hosted gate's SCOPE_RESULT and REVIEW_RESULT checks did); a
# `labeled` event that requests no review has its own group,
# `code-review-gate-codex-<pr>-<sha>`, so it never replaces a pending
# review. The twin read counts a codex job that may still review; the
# handoff re-runs a codex job only when its gate step failed. On GitHub the
# review's budget (JOB_BUDGET) leaves 540 s for the gate steps and counts
# from the job's start. NOT FOLDED: a fork head (it never takes the codex
# runner) keeps the hosted supersede, scope and gate jobs, with the same
# required name; Gitea keeps v5.12.18's jobs (bigdisk). A draft's skipped
# gate is `Code Review (not requested)`, as before. No runner hook
# changes. PROTECTED, CI_FILE and GATE_JOB (CUSTOMIZE) are now in two
# copies of the scope step, the scope job's and the codex job's, and must
# stay equal. Its tests: testdata/code-review-v5130-tests.py.
#
# v5.12.18 (2026-11-29, Tenant Agent order 16:21Z (4): 48 superseded runs
# queued on 11-29, old heads and duplicates): A WORKFLOW CONCURRENCY GROUP
# FOR THE EVENTS THAT CHANGE OR REOPEN A HEAD. On GitHub, a `synchronize`,
# `opened`, `reopened` or `ready_for_review` run is in one group per PR,
# `code-review-pr-<n>`, with cancel-in-progress: a newer such run cancels
# the PR's older one, queued or in progress, whatever its job. A `labeled`
# run is in a group of its own (`code-review-run-<run_id>`), so v5.9.4's
# hazard stays shut: no label (ci:full, dept:*) joins the PR's group, none
# replaces or cancels a pending review, and v5.12.6's same-head twin (the
# push's run plus the coordinator's re-added `code-review`) keeps both
# runs. A Gitea run is in a group of its own too (Gitea cancels an older
# head's runs on a push). The supersede job (v5.12.8) stays: it reaches a
# `labeled` run on an older head, which the group does not. Where a cancel
# is unsafe and why it is not taken: a `labeled` run (v5.9.4, v5.10.10).
# There is no push trigger, so no main run is ever in the group. The
# review job's and the gate's groups are unchanged. Its tests:
# testdata/code-review-v51218-tests.py.
#
# v5.12.15: an incomplete review is not a finding: codex lists unread files in `unread`, one more pass reads them, and no verdict rests on them.
# v5.12.14: only code is reviewed, only on a SPEC row PR; a trusted no-code PR is approved without Codex.
# v5.12.13: drafts are not reviewed. The Codex and opencode guards and posts
# read the live PR's draft flag, since a queued or re-run job's payload is
# stale (testdata/code-review-v51213-tests.py).
# v5.12.12 also (Codex's P1 on go-trusted-platform #2227 at c6c70f34): A
# CANCELLED REVIEW IS NO REVIEW. The gate rejected an earlier approval only
# when this run's review job failed; a cancelled re-review kept
# REVIEW_RESULT=cancelled, the handoff re-ran its red gate, and that gate
# reused the earlier approval, so auto-merge landed the head without the
# requested review. The gate now fails closed on a cancelled review job as
# on a failed one. testdata/code-review-v51212-tests.py part C.
# v5.12.12 also (Tenant Agent on trusted-firmware #821): the Review scope
# job, API-only, takes the Dells' bigdisk pool on github.com for a
# same-repository head (a fork's head keeps ubuntu-latest), so a review no
# longer waits behind the hosted queue. A repository adopts it with ci.yml
# v1.53 or later, whose `Runner labels (ruling 633)` step accepts that line.
# v5.12.12 (2026-11-21, Tenant Agent rulings 1083 (5) and 1084 (1); Codex on
# go-trusted-platform #2227, go-quicbaas #2662 and go-xkms #2323): TWO FIXES.
# (1) THE GATE FAILS CLOSED WHILE A TWIN REVIEWS, APPROVAL OR NOT. The gate
# line `[ "$verdict" = APPROVED ] || [ -z "$twin" ] || fail` let an approved
# head pass while a requested re-review (an effort:, model: or agent: label)
# was queued or in progress, so auto-merge could land the head before that
# review reported. Now a twin's `Codex review` queued or in progress fails
# the gate whatever the verdict; the twin's gate posts the head's check, and
# its handoff (v5.12.7) re-runs this gate after a pass. After a requested
# change the re-run reads REQUEST_CHANGES and fails.
# (2) THE CANCEL READS EVERY PAGE. Cancel superseded runs listed each
# status's runs with one request (per_page=100). The list is the workflow's,
# every PR's runs, so under hosted load an older-head run of this PR past the
# first 100 was never cancelled. It now reads page after page until a page
# holds fewer than 100 runs, at most 10 pages. (3) A PUSHED FIX IS A NEW
# ROUND BY RIGHT (ruling 1087 (3), owner order): the round limit stops only
# a PR whose head has not moved since codex's latest verdict. A head that
# differs from it is reviewed as the next round, past the limit, with no
# owner-resume; needs-coordinator still goes on at the limit. 79 PRs sat at
# the limit waiting on owner-resume. testdata/code-review-v51212-tests.py
# part R holds the cases. Nothing else changes.
#
# v5.12.11 (2026-11-21, Tenant Agent ruling 1079; Codex's two P1s on
# go-trusted-platform #2227): FIVE FIXES.
# (1) THE GUARD RUNS WHEREVER THE GATE RUNS. v5.12.10 ran the gate on every
# non-draft event but left scope (InfoSec's guard) under the shared
# condition, so on an unrelated label (dept:*, ci:full, task:in-progress, a
# hold) scope was skipped, the gate read an empty SCOPE_SKIP, and a
# CI-config-only change the guard had cleared lost its exemption: the
# newest suite went red and no review could repair it, since the review
# skips on skip=true. scope's `if:` is now the draft clause and the open
# state: it runs on every non-draft event of an open PR, and the gate reads
# this event's guard result. review and review-opencode keep the shared
# condition, and review still skips on skip=true, so an unrelated label
# still starts no review. A scope job that failed or was cancelled still
# fails the gate closed (v5.12.2), and a skip other than `true` still
# exempts no CI config. Cost: one short API-only scope job per unrelated
# `labeled` event on a non-draft PR.
# (2) THE HANDOFF WAITS FOR A NEWER RUN TO END. v5.12.7's handoff read each
# newer run's status once, from the runs list, before reading its jobs: a
# newer run still in progress (its gate red, or still running) was only a
# warning and its gate was never re-run, so the newest required check
# could stay red. The handoff now polls each newer run (GET the run, then
# its jobs, every HANDOFF_POLL_S seconds) until the run is completed, then
# re-runs a red gate as before (the gate job only, never a review). A
# newer run whose own `Codex review` is queued or in progress is left to
# its own gate, and so is a newer run whose gate has not started (gate
# queued or waiting, or a queued run with no jobs yet): that gate reads
# the approval itself, so a full hosted pool never turns this gate red or
# holds its runner. Only a red gate in a run not yet completed is waited
# for, and a gate still running is read again until it ends. The poll has
# one bound for the step, HANDOFF_WAIT_S (300 s inside the gate's 600 s):
# when it expires on a red gate the step FAILS with an ::error:: naming
# the run, never a warning; on a gate still running it is a warning. An
# API error stays a warning.
# (3) A HOLD READ LIVE FAILS CLOSED. The gate's hold read (v5.12.1, after
# the twin read) takes the labels from the live PR and now fails when the
# PR answers no label list, instead of reading a missing list as no hold:
# `needs-owner` or `needs-coordinator` on the PR refuses even a standing
# approval of the head. The live hold is also read BEFORE the exemption
# exit, so a hold refuses an exempt change too: a guard-cleared CI-only
# PR (or a docs-only one) labelled needs-owner fails, where v5.12.1 to
# v5.12.10 passed it.
# (4) get_all FAILS ON A FAILED PAGE. Its callers run it inside `|| fail`,
# where errexit is off, so a failed page request ended the listing as if
# it were complete and a partial list (no reviews, say) passed on. A
# failed page, or a page count that is not a number, now fails the call.
# (5) A RETARGETED PR NEVER PASSES. The gate reads the live PR's base
# before the no-review list and again with the hold labels: a base other
# than this event's $BASE_REF fails, so a PR retargeted while the run
# waited never passes on the old base's exempt diff or approval.
# Tests: testdata/code-review-v51211-tests.py. Nothing else changes.
#
# v5.12.10 (2026-11-21, Codex's P1 on trusted-firmware #653): EVERY
# NON-DRAFT SUITE CARRIES THE REQUIRED CONTEXT. v5.12.9 skipped the gate
# on a `labeled` event whose label requests no review (dept:*, ci:full,
# task:in-progress), under the name `Code Review (not requested)`. GitHub
# reads a required context from the newest check suite of the workflow on
# the head (v5.12.7), so such a run, newer than the run that reviews,
# left `Code Review (codex)` missing from the newest suite; the reviewing
# run's handoff re-runs only a gate named `Code Review (codex)` that ended
# failure or cancelled, never a skipped one, and the approved head could
# not merge. The gate's `if:` and name are now the draft clause alone:
# on every non-draft event the gate runs as `Code Review (codex)`. scope,
# review and review-opencode keep v5.12.9's shared condition, so an
# unrelated label still starts no review. With scope and review skipped
# the gate reads the standing verdict, as before v5.12.9: an APPROVED head
# passes (v5.12.12: unless a twin reviews it); a twin's review in flight fails it at once, and that twin's
# handoff re-runs it after its pass (it is a red `Code Review (codex)`);
# a hold fails it. The guard's CI-config exemption needs this event's
# scope job (ruling 443), so a docs-and-CI-config change needs an
# approval in an unrelated label's run: fail closed. Cost: one short
# hosted gate job per unrelated `labeled` event on a non-draft PR; a draft
# still takes no runner. Nothing else changes.
#
# v5.12.9 (2026-11-21, Tenant Agent CI-queue order, 07:2xZ): A RUN THAT
# REQUESTS NO REVIEW TAKES NO RUNNER. go-trusted-platform had 148 runs
# queued, 144 of them Code Review, for 54 PR heads: each new PR started
# seven runs at one head within a second, one per pull_request_target
# event (opened, then six `labeled`: code-review, dept:software and
# task:ready, each twice), and every run took two hosted runners, the
# scope job and the always() gate, even when its label requested nothing.
# 64 of its 94 open PRs were drafts. GitHub cannot filter label names at
# the trigger, so every job that takes a runner (scope, review,
# review-opencode, gate) has one shared condition in its `if:`: not a
# draft, and not a `labeled` event unless the label is code-review,
# task:ready, agent:*, model:* or effort:* (the review job's own list,
# verbatim; the review keeps its other conditions). `supersede` keeps
# synchronize and reopened, and skips a draft too. A draft loses nothing:
# `ready_for_review` (v5.10.12) starts its run at promotion.
# The gate alone also runs on a `labeled` needs-owner or needs-coordinator
# event on a non-draft head, so a hold added to an approved head re-runs
# the gate, which fails on the hold: a held PR never auto-merges.
# THE SKIPPED GATE IS NOT THE REQUIRED CHECK. A job its `if:` skips
# reports success, and `Code Review (codex)` is the required context
# (v5.11.0), so the gate's name is an expression: `Code Review (codex)`
# exactly when the gate runs (the same condition), and `Code Review (not
# requested)` when it is skipped. A skipped run never posts the required
# name. (v5.12.10: the gate now runs on every non-draft event, so only
# a draft's gate is skipped; the shared condition stands for scope,
# review and review-opencode.) The by-name lookups still hold: the twin
# read and the review's twin wait look for `Codex review` queued or in progress, which a skipped
# run never has; the handoff re-runs only a newer gate named `Code Review
# (codex)` that ended failure or cancelled, which a skipped gate never is;
# `supersede` reads `Codex review` and `Code Review (opencode)` by name,
# unchanged. Nothing else changes.
#
# v5.12.7 (2026-11-21, Codex's P1 on go-xkms #2327): THE TWIN HANDOFF
# REACHES THE NEWEST SUITE. v5.12.6's gate fails at once when a twin
# reviews the head and says the twin's gate, created after its review,
# posts the newest check. But GitHub reads a required context from the
# newest check suite of the workflow on the head, not the newest
# check-run (go-quicraft #683, v5.9.7: a newer cancelled run with no gate
# check left the context "expected" over older green ones). A newer run
# whose review is skipped (a label that requests none, added while the
# older run reviews) failed at once, and the older twin's later pass could
# not clear it. The gate now has a second step, on GitHub after a pass:
# every newer run of the PR on the head (higher check_suite_id) whose gate
# ended failure or cancelled has that gate job re-run, in its own (newest)
# suite, where it reads the verdict again. The gate's `actions:` is write,
# for that re-run only. API errors there are warnings and leave the head
# red. Nothing else changes; still no wait.
#
# v5.12.6 (2026-11-20, Tenant Agent ruling 1046; Fleet Ops): THE GATE DOES
# NOT WAIT FOR A TWIN. The gate's twin wait held a hosted runner while
# another run's `Codex review` queued for the one codex runner, up to
# 4500 s: six hosted slots at 22:06Z on 11-20. The gate now reads the twins
# once; an APPROVED head passes as before (v5.12.12: not while a twin
# reviews it), and otherwise, while a twin's
# review of the head is queued or in progress, it fails at once (exit 3)
# naming that run, whose own gate (it needs its review) posts the head's
# newest `Code Review (codex)` check. API errors still fail closed. The
# gate's timeout is 10 minutes (ruling 580). The twins: on go-qrdb #1645
# (f4d36189) and go-quicbaas #2636 (d9e472e3) each head had two runs 1-2 s
# apart, the push's `synchronize` (which starts the review) and a `labeled
# code-review` from the coordinator's bot removing and re-adding the label
# about 10 s after the push. No workflow concurrency group (v5.9.4).
#
#
# v5.14.7 (owner-approved, ruling 443): A CONFIG-ONLY CHANGE NEEDS NO
# CODEX ROUND, AND REMOVING `needs-owner` RESTARTS THE REVIEW.
# (1) THE CONFIG-ONLY CLASS. A pull request is config-only when, read
# from the live API with the job token: the forge is GitHub; its head is
# in this repository; every changed path, old and new, matches
# CONFIG_ONLY_PATHS and none matches CONFIG_ONLY_EXCLUDE (letter case
# ignored) unless it is a CONFIG_ONLY_KEEP workflow; every other changed
# workflow file is modified, not added, removed or renamed, and no added
# or removed line of its patch (comment lines aside; an edited line is
# both) matches CONFIG_ONLY_DENY (the InfoSec guard's Y-5 and Y-6: a
# trigger or an `on:` filter key, a schedule, pull_request_target,
# workflow_run, workflow_call, issue_comment, repository_dispatch, a YAML
# anchor or alias, secrets, permissions, a write scope, id-token,
# environment:), nor is a scalar list item under a block key that matches
# it or under no key line in its hunk; a workflow file without a patch is
# not config-only; it carries
# CONFIG_LABEL (`ci`); and the latest `labeled` event in its timeline that
# added that label was made by a CONFIG_APPROVERS login. Then the code step
# outputs config=true and the guard does not run, so no Codex review
# starts (the codex job still runs its API-only gate steps). Both gates
# and the merge queue job pass such a PR (config_only, verbatim in the
# three) only when, on the live head: an allow-listed approver who is not
# the PR's author has an APPROVED review whose commit is the head, no
# allow-listed approver's and no $REVIEWER's latest decisive review of the
# head requests changes, and `needs-owner` is absent (the gate's holds).
# The gate passes saying "config-only change, approved by <login>". To
# pass one: read the diff, approve the head, then add `ci` (or take it
# off and add it again), which starts a run whose gate reads the approval;
# re-running the failed `Code Review (codex)` job also reads it. Anything
# unread, a fork head, an excluded path or a missing condition is the
# normal Codex path. What it protects: who can opt a PR in and approve it,
# and the excluded paths. What it does not: anything the approver does
# not read in the diff; a script or test under an included path runs in
# CI like any other code. CUSTOMIZE: CONFIG_ONLY_PATHS (add the
# repository's workflow testdata directory and its workflow pin tests by
# path), CONFIG_ONLY_EXCLUDE, CONFIG_ONLY_KEEP, CONFIG_APPROVERS.
# (3) NO-CODE NEVER COVERS A WORKFLOW OR RELEASE FILE. A path matching
# REVIEWED_PATHS (any workflow file, composite actions, workflow scripts,
# the signer registry, CODEOWNERS, release configuration) or
# CONFIG_ONLY_EXCLUDE, letter case ignored, makes the change code in the
# code step and both gates, though NON_CODE_PATHS covers it: a trusted
# author's PR of such files is no longer approved without a review. It
# needs a Codex approval on a row PR or the config-only approval (1). A
# change InfoSec's guard clears (skip=true) still starts no Codex round;
# it passes on the config-only approval.
# (2) `needs-owner` REMOVED RESTARTS THE REVIEW. pull_request_target
# takes `unlabeled`; only the removal of `needs-owner` starts a review
# round (any other removal keeps `Code Review (codex)` as a gate, PR
# #2518, v5.15.2), and it takes the path of a fresh request on the
# live head: the guard reviews it when code-review and task:ready are on,
# or reuses a standing approval of the head (skip=reviewed), and the gate
# reads the verdict. Any other removal starts no review round (v5.14.7
# started no job; v5.15.2 runs the required gate, header above); its run,
# like a `labeled` run, is alone in its run-id group. Tests:
# testdata/code-review-v5147-tests.py.
#
# v5.14.6 (2026-12-02, owner order and decisions of 12-02): GPT-6.2 AND
# THE REVIEW TIER BY RULE (model-usage.md §4, Review tiers). (1) The
# unlabelled default is gpt-6.2-sol at medium (was gpt-6.1-sol), from
# route-labels over the catalog. (2) The guard picks a tier after the
# route, with REVIEW_TIER (jq in the workflow env) over DEEP_REVIEW_PATHS
# (security-review.md §1, one `<repository> <path>` per line), both
# written for any review engine to read: a `model:` or `effort:` label of
# codex's decides (agent:opencode's own model: label is not codex's),
# except model:CODEX_DEEP_MODEL with no effort: label, which is deep; with
# neither, the guard reads every changed file of the PR from the API, and a
# list not read in full fails closed to deep; a changed or previous path on
# the list is deep; REVIEW_LARGE_FILES (300) files or more is complex; else
# default. Deep runs CODEX_DEEP_MODEL (gpt-6.2-astra) at high, complex the
# routed model at high. The tier and its rule are guard outputs, printed in
# the job log and stated in the posted review. The review step's large-head
# rule reads REVIEW_LARGE_FILES. The codex-review image must carry the new
# catalog and a codex CLI that lists gpt-6.2-sol and gpt-6.2-astra (0.172.0
# or later; 0.160.1 does not). Tests: testdata/code-review-v5146-tests.py.
#
# v5.14.5 (2026-12-02, owner decisions of 12-01 and 12-02): FIVE ROUNDS,
# NO `needs-coordinator`, AND THE GATE NAMES THE TRUE CAUSE. (1) The round
# limit is 5 (was 2): codex reviews rounds 1 to 5 on any head, and once five
# rounds are done an unchanged head with no standing approval ends
# skip=round-limit, its verdict standing; a moved head is still a new round
# by right (v5.12.12). The owner resume (owner-resume, or a person taking
# needs-owner off after the latest verdict) is read at that limit. (2) No
# code reads, applies or takes off `needs-coordinator`: the label no longer
# raises the limit (COORDINATOR_TURNS is gone from the env and CUSTOMIZE),
# no longer blocks the owner resume, and the posting step no longer takes it
# off; `needs-owner` is the only hold. (3) A gate (both copies, verbatim)
# that finds no verdict on the head names why, in order: the PR carries
# task:in-progress (the review is skipped while claimed: take it off, then
# re-apply task:ready); code-review or task:ready is missing (it names
# which); a standing $REVIEWER rejection on another head has this head's
# review key (skip=same-patch, computed from the compare diff as the guard
# does: push a fix); this run's guard skip= reason (GUARD_SKIP, the review
# job's new `skip` output for the hosted gate); else no review of the head
# has reported (re-run it, or re-apply task:ready). A failed review job's
# message names its guard's skip= reason. A branch that is not a row, fix
# or revert branch keeps its message (not a SPEC row PR). Tests:
# testdata/code-review-v5145-tests.py (and the modzip, v5.10.10, v5.12.1,
# v5.12.2, v5.12.12 and v5.14.4 cases that pinned the old limit, the label
# and the old message).
#
# v5.14.4 (2026-12-01, owner decisions of 12-01): REVIEWS ARE NEVER PARKED,
# AND A DEPENDABOT DEPENDENCY UPDATE NEEDS NO ROUND. (1) The workflow sets
# no label: the round limit (skip=round-limit) and `needs-owner`
# (skip=needs-owner) no longer hand the PR to `needs-coordinator`, and the
# hand-on step is gone. The limit only keeps codex off an unchanged head,
# whose verdict stands; a moved head is a new round by right (v5.12.12).
# `needs-owner` is the only hold (both gates, the queue job, the re-arm
# step); `needs-coordinator` and `do-not-finish` hold nothing. (2) A PR
# whose live author is DEPENDENCY_BOT (login and id), head in this
# repository, every commit (pulls/<n>/commits, all pages, as many as the PR
# counts) authored by DEPENDENCY_BOT (login, id) and committed and signed by
# GitHub (DEPENDENCY_COMMITTER web-flow, verified, reason valid), and every
# changed file (the API's list) in DEPENDENCY_PATHS or a workflow whose
# changed lines only move `uses:` refs, a 40-hex pin staying one
# (DEPENDENCY_UPDATE), is a no-review change: the code step outputs
# deps=true, the guard (after the needs-owner hold) ends it like a trusted
# no-code PR, the post step approves saying why, and both gates pass it
# saying so. Anything else is a normal review; CI Gate stays
# required. Tests: testdata/code-review-v5144-tests.py (and the modzip,
# v5.10.10, v5.12.1, v5.12.11, v5.12.16, v5.14.0 and v5.14.1 cases that
# pinned the old holds and the hand-on).
#
# v5.14.3 (2026-12-01, Tenant Agent order 13:43Z;
# Codex round 2 on go-trusted-platform 2585): A REQUESTED REVIEW CANCELLED
# BEFORE ITS GUARD STARTED IS A FAILED ATTEMPT. CODEX_ATTEMPT_JQ read a
# completed folded job `Code Review (codex)` with no guard step as no
# attempt, so a requested re-review whose job was cancelled while still
# queued (no step ran) was invisible: the gates passed, and the guard
# reused or carried, the earlier approval for the new request. Such a job
# that ended cancelled, failure or timed_out is now failed (fail closed: a
# job cancelled before any step cannot say whether a review was asked, so
# a gate-only run cancelled while queued voids an approval as well; re-run
# it, or request a review). Its `at` is the job's started_at, else its
# created_at, else null (always after): the job is created for the request,
# so it voids an approval posted before it and never one posted after it.
# Unchanged: a skipped guard is no attempt; a job that ended skipped or
# neutral with no steps is none; the gate-step rules. Its tests:
# testdata/code-review-v5143-tests.py (and v5142's J11, which pinned the old
# reading).
#
# v5.14.2 (2026-12-01, Tenant Agent order, ruling 443;
# Codex's P1s on go-luks2 #529): THE ATTEMPT READERS KNOW THE FOLDED JOB,
# AND THE QUEUE READS THEM. (P1-a) Since v5.13.0 a same-repository review
# on GitHub runs in the folded job `Code Review (codex)` on the codex
# runner, but the gates' twin read named the folded job by hand, the
# handoff read only `Codex review`, and no reader looked at another run's
# finished review: after an approval, a requested re-review that failed or
# was cancelled without a verdict was invisible to a later gate-only run,
# which passed on the earlier approval, and to the guard, which reused it
# (skip=reviewed) or carried it to a same-patch head. CODEX_ATTEMPT_JQ (the
# workflow env) is now the one reader of a run's jobs: it knows both job
# names, and in the folded job it reads the review steps (guard to gate
# step) apart from the gate steps. Both gates read every run of the PR on
# the head through it: a review queued or running is a twin (as v5.12.6);
# one that failed or was cancelled at or after the standing verdict voids
# an approval (as v5.12.1 and v5.12.12 did for the run's own review). The
# handoff reads it for a newer run that reviews. The guard checks the
# approval it would reuse or carry (reusable) and reviews the head again,
# as a new round, when a later review voided it. An approval carried from
# another head (carried=<sha>) passes a gate only while its source's
# approval stands, with the same attempt checks (its LINEAGE). (P1-b) The
# merge queue's `queue` job read only the reviews endpoint; it now runs
# both gates' attempt and lineage readers, verbatim, on the queued PR's
# head (permission actions: read added). It stays on ubuntu-latest; the
# self-hosted guard is unchanged. Recovery from a voided approval: re-run
# the failed run (its jobs read as the latest attempt), or request a new
# review. Each run's own review is still read through REVIEW_RESULT.
# Supersede's busy check (folded job in progress) is unchanged: a gate-
# only job left running costs nothing. The template's expression
# evaluator (testdata/code-review-v51213-tests.py) evaluates failure() too.
# Its tests: testdata/code-review-v5142-tests.py.
#
# v5.14.1 (2026-12-01, owner order: "Require merge queue" on every main
# ruleset): THE RE-ARM STEP WORKS WITH AND WITHOUT A MERGE QUEUE. `Re-arm
# auto-merge on the approved head` still arms squash auto-merge first
# (under a queue GitHub then adds the PR to the queue once its required
# checks pass). On GitHub's clean-status refusal it reads whether the base
# branch has a merge queue, GraphQL repository.mergeQueue(branch:) non-null:
# with one it calls enqueuePullRequest pinned to the approved head (a
# queue refuses the direct merge); with none it squash-merges as before.
# An unreadable or failed answer at any call is the step's warning, as
# every other refusal is; it is never read as "no queue". No trigger, job,
# name or permission changes. Its tests: testdata/code-review-v5141-tests.py.
#
# v5.14.0 (2026-12-01, owner direction 12-01, with ci-template v1.64): THE
# MERGE QUEUE. The workflow takes `merge_group` (checks_requested), so the
# ruleset rule "Require merge queue" can be switched on (by the ruleset
# owner). No review runs on a queue ref: the review is of the PR head and
# is done before the PR enters the queue. The new `queue` job alone runs on
# merge_group and carries the required context `Code Review (codex)` on the
# queue ref; on every other event it skips under the name `Code Review
# (merge queue only)`. It reads the queued PR's number from the queue ref
# (gh-readonly-queue/<base>/pr-<n>-<sha>) and the LIVE PR through the API,
# and passes only when the PR is open, not a draft, on the queue's base,
# holds neither needs-owner nor needs-coordinator, and $REVIEWER's latest
# decisive, non-dismissed review of the PR's head is APPROVED with a body.
# Anything it cannot read fails closed. Every other job skips on
# merge_group: supersede, scope and review by their `if:` (the event has no
# pull_request), review-opencode by its needs, and the gate by a merge_group
# clause in its `if:` and name, so a skipped gate is `Code Review (not
# requested)` there, never the required name. The workflow concurrency group
# puts each merge_group run in its own run-id group, so no queue entry
# cancels another. Only `Code Review (codex)` is a required context of this
# workflow (v5.3, v5.11.0); `Codex review`, `Review scope (InfoSec guard)`
# and `Code Review (opencode)` post skipped on a queue ref. Tests:
# testdata/code-review-v5140-tests.py.
#
# v5.12.17 (2026-11-29, owner ruling via the Tenant Agent 14:38Z, "we should
# allow code reviews for fix branches"; xkey-android #422 sat blocked): a
# head in this repository on `fix/<slug>`, or on a main-fix branch
# (`revert/<sha12>`, sdlc.md §2 (4)), is in review scope like a row branch
# (FIX_BRANCH): the scope job's `row` output is true and the gate takes it
# past the row check to the Codex verdict. A fork head on such a branch is
# not (the head repository is read from the live PR). Nothing else in the
# scope changes; the ci.yml Row check is not touched here. Its tests:
# testdata/code-review-v51217-tests.py.
# v5.12.16 (2026-11-27, Tenant Agent order 14:05Z, trusted-firmware #1113): the
# step `Re-arm auto-merge on the approved head` never arms, and never
# squash-merges on a clean status, a PR whose live labels carry a hold the
# factory's LANE_ARM_PR=0 respects: `do-not-finish`, `needs-owner` or
# `needs-coordinator`. It prints the labels and ends green, leaving the PR
# unarmed; an arm already on the PR is left to the coordinator. Its tests:
# testdata/code-review-v51216-tests.py.
# v5.12.8 (2026-11-21, hosted load; the Tenant Agent's review):
# A NEW HEAD CANCELS THE OLDER HEADS' RUNS. Every push left the older
# heads' runs queued for hosted runners (scope and gate) though no check on
# a superseded head gates the merge: go-trusted-platform had 24 Code Review
# jobs queued on the full hosted pool. A new job, `supersede`, on GitHub
# for a `synchronize` or `reopened` event only, reads the PR's live head
# and, only when it is this event's head, cancels every queued or running
# run of this workflow for the same PR whose head is another commit: both
# the run's head_sha and the head its display_title names (the run-name)
# must differ. A run on this head, a twin from a `labeled` event included,
# is never touched, so v5.12.7's handoff and the APPROVED-at-head gate stand;
# a run whose review job is in progress is left to the review's own stale
# check. Only a run with a lower id than this one is cancelled: a head
# pushed after the live-head read starts a newer run, and an older head's
# job must never cancel it (review of #86). Not a concurrency group:
# one per PR would cancel same-head twins (v5.9.4, v5.12.3), and one per
# PR and head cannot reach another head.
# Its token is `actions: write` and `pull-requests: read`, apart from the
# guard's; no checkout. API errors are warnings, exit 0. Gitea already
# cancels an older head's runs on a push. Nothing else changes.
#
# v5.12.5 (2026-11-20, Tenant Agent ruling 1012): THE REVIEW LOCK WAITS IN
# THE JOB'S BUDGET. Three Codex reviews failed on 11-20 with "timed out after
# 600 s waiting for /root/.codex/.review.lock" because five runner pools on
# the GPU host shared one lock file (Infrastructure gave each pool its own
# lock at 08:24Z). The review lock and the login-refresh lock no longer wait
# a fixed 600 s and 300 s: each waits for what is left of the job's 75
# minutes (JOB_BUDGET, counted from the guard's start in $WORK/job-start),
# less the time the job still needs after the lock is taken. The review
# keeps codex's limit, its 30 s kill grace and 440 s for posting and cleanup;
# the refresh keeps 130 s for the refresh call, 360 s for the module fetch,
# 2730 s for the largest review and the same 440 s. A wait that has no time
# left fails at once with that reason. Nothing else changes.
#
# v5.12.4 (2026-11-20, Tenant Agent ruling 999): the two self-hosted review
# jobs name their reason's category for ci.yml v1.46's runner check: the
# opencode review runs on the GPU host (`hardware:`), and the Codex review
# on the one runner that holds the reviewer token (`credential:`, pending
# the Tenant Agent's answer on ruling 999). Every other job already runs on
# ubuntu-latest on github.com. Nothing else changes.
#
# v5.12.3 (2026-11-17, Tenant Agent; Codex's P1 on go-xkms #2251): THE SCOPE
# JOB IS NOT CANCELLED. v5.12.2 gave it a per-head group with
# cancel-in-progress, so an unrelated label (dept:*, ci:full) added while a
# review-requesting run's scope job ran cancelled it, that run's review was
# skipped, and the newer run's review failed its label allowlist: the head
# had no review left. The scope job has no group again; it is one short
# hosted job per event. The review job's group (no cancelling) and the
# gate's (cancelling, and its twin wait reads the review in flight) stay.
#
# v5.12.2 (2026-11-17, Tenant Agent; go-trusted-platform ran 4 to 7 runs per
# PR head, #2010 to #2015, and Codex's P1s on the v5.12.1 rollout PRs
# go-xkms #2251, go-quicbaas #2515 and trusted-firmware #578):
#   (1) ONE REVIEW, ONE GATE PER HEAD. Every `labeled` event starts a run,
#       and the factory adds code-review, task:ready and dept:* (twice each)
#       in the same second. The review job's GitHub group carried the run id
#       (v5.9.7), so each run queued its own review on the one codex runner,
#       and each run's gate held a hosted runner in the twin wait for up to
#       75 minutes. The required context has been the gate since v5.11.0,
#       so v5.9.7's reason is gone: the review job's group is the PR and its
#       head on both forges (one review runs, one waits, a newer waiting run
#       replaces an older one), and the scope job and the gate cancel an
#       older run of their own on the same head (cancel-in-progress). The
#       newest gate posts the head's `Code Review (codex)` check.
#   (2) A SUCCESSFUL ROUND ENDS THE COORDINATOR HOLD. v5.12.1's gate holds on
#       `needs-coordinator`, but a coordinator round that Codex approves left
#       the label on, so the approved head could never pass. The posting step
#       takes `needs-coordinator` off when it files an APPROVED verdict.
#   (3) A SCOPE JOB THAT DID NOT FINISH IS NOT A PASS. When the scope job
#       failed or was cancelled, the review job did not run, and the gate
#       reused an older approval of the head. The gate now fails then.
#
# v5.12.1 (2026-11-17, Tenant Agent rulings 799, 804 and 805; Codex's P1s
# on go-qrdb #1616, go-trusted-platform #1986 and trusted-firmware #572):
#   (1) THE INFOSEC GUARD IS THE TEMPLATE'S. Owner ruling 443's review skip
#       (InfoSec's guard, Y-1 to Y-8 and Y-10), which every repository
#       copied into its review jobs, is the `scope` job here, moved
#       byte-for-byte; only its wiring is new. It runs once per event; the
#       review job needs it and does not run when it passed (skip=true). The
#       gate exempts a change of docs only (DOCS_PATHS) as before, and a
#       change of docs and CI config (NO_REVIEW_PATHS: .github/, .gitea/)
#       only when the scope job passed, so a protected workflow, an added
#       write permission or any other change the guard refuses needs a Codex
#       approval. A repository customizes the guard's PROTECTED, CI_FILE and
#       GATE_JOB in the scope job only, and deletes its own copies of the
#       step and the `steps.scope.outputs.skip` tests.
#   (2) NO APPROVAL IS REUSED ON A FAILED REVIEW OR A HOLD. Before it reads
#       the verdict, the gate fails when this run's review job failed (a
#       requested round that ended red, an owner or round-limit stop), and
#       when the live PR carries `needs-owner` or `needs-coordinator`.
#   (3) A FRESH `owner-resume` RESTARTS THE COUNT WITH `needs-coordinator`
#       ON. The v5.11.2 stop message said the Tenant Agent restarts the count
#       with owner-resume, but the guard resumed only with
#       `needs-coordinator` off (ruling 799). A fresh label now resumes with
#       it on, and the posting step takes `needs-coordinator` off with
#       `owner-resume` when it files the resumed round's verdict, so hold (2)
#       does not keep the approved head. The resume on a person removing
#       `needs-owner` (GitHub) still needs `needs-coordinator` off.
#   Not changed: the twin lookup's head_sha filter. On GitHub a
#   pull_request_target run's head_sha is the PR head (see v5.10.10 below);
#   Codex's P1 on trusted-firmware #572 read it as the base commit.
#   A copy takes the version line, the scope job, the review job's `needs`
#   and `if:` line, the gate's needs, env and exemption and hold blocks, the
#   guard's resume block and the posting step's two relabel lines.
#
# v5.12.0 (2026-11-16, ruling 742 (3), the owner: "one approval only,
# GitHub merges, agents never merge"): RE-ARM AFTER THE APPROVAL. The
# factory arms squash auto-merge on every non-draft PR at its opening and
# when a draft is marked ready; on GitHub this workflow arms it again once
# the confirm step has found a codex APPROVED standing on the head, pinned
# to that head (expectedHeadOid), so an arm GitHub dropped or refused
# earlier is restored by the approval itself. A PR GitHub reads in clean
# status (every requirement met, so it refuses to arm) is squash-merged
# here instead, pinned to the approved head; GitHub enforces the ruleset on
# that call too. The step never fails the job: a refused or failed arm is a
# warning, and the factory's project check retries it. The reviewer App
# needs pull-requests and contents write for it. Gitea is unchanged
# (automerge.yml). A copy takes the version line and the new step.
#
# v5.11.3 (2026-11-16, owner ruling 732: "why do we have PRs coming to
# me?! get them reviewed by codex and get them merged"): THE OWNER IS OUT
# OF THE PR LOOP. A PR that exhausts its codex rounds keeps
# `needs-coordinator` and the coordinator escalates it to the Tenant Agent,
# which may restart the count with `owner-resume`; nobody sets `needs-owner`
# on a PR. A `needs-owner` label found on a PR (a copy older than v5.11.2, or
# a hand) still gets no round and no reused approval, but it is no longer a
# wait for the owner: the run ends red, skip=needs-owner, stop=
# needs-coordinator, and the hand-on step takes `needs-owner` off and puts
# `needs-coordinator` on. The reviewer taking it off is not a person, so it
# never restarts the count. The round-limit message names the escalation.
# A copy takes the version line, owner_hold, the hand-on step's
# `needs-coordinator` case and the round-limit message (marked v5.11.3).
#
# v5.11.2 (2026-11-15, Tenant Agent ruling 673; 16 PRs labelled
# `needs-owner` at round 5 never reached the owner queue): THE LAST ROUND
# STAYS WITH THE COORDINATOR. Under the owner's 11-01 ruling what is left
# after the coordinator's rounds goes to the coordinator and then the Tenant
# Agent, never straight to the owner. A rejection at round 2 +
# COORDINATOR_TURNS (round 5 by default), and a head past that limit, now
# keep `needs-coordinator` on the PR; the workflow never sets `needs-owner`.
# The coordinator takes the PR to the Tenant Agent, which adds the owner
# queue item and sets `needs-owner` when the owner is to decide. The owner
# hold (skip=needs-owner) and the owner resume are unchanged: the count
# starts over on a fresh `owner-resume` label with `needs-coordinator` off,
# on a person's removal of `needs-owner` (GitHub), or when `code-review` is
# added again. A copy takes the version line, the two stop lines (marked
# v5.11.2), the hand-on step's dropped `needs-owner)` case and the guard's
# "the count stands" message.
#
# v5.11.1 (2026-11-13, Tenant Agent m2669, ruling 589; go-qrdb #1572 and
# go-xkms #2183 merged with no review): THE NO-REVIEW LIST IS DOCS AND CI
# CONFIG ONLY. NO_REVIEW_PATHS is docs/, any *.md, .github/ (and .gitea/, the
# same CI config on Gitea) and changelog.d/; v5.11.0's .claude/, CODEOWNERS,
# .gitignore, .gitattributes, .editorconfig, LICENSE and NOTICE now need a
# Codex approval like code. testdata/code-review-v5111-tests.py tests the
# list, the verdict and that nothing but an exempt change or an APPROVED
# verdict on the head ends the gate green. Copies change the review-gate
# line to v5.11.1.
#
# v5.11.0 (2026-11-13, ruling 589; go-qrdb #1572 merged with no
# review): THE REQUIRED CHECK IS A GATE THAT CANNOT BE SKIPPED. The ruleset
# requires `Code Review (codex)`, and that was the review job, whose `if:`
# skips a PR without `code-review` and `task:ready`; a skipped job reports
# success, so auto-merge merged an unreviewed code change. The review job is
# now named `Codex review` (the twin wait reads that name), and a new `gate`
# job carries `Code Review (codex)`. It needs the review job, runs always,
# and passes only when every changed file (base commit to head) is on the
# owner's no-review list (NO_REVIEW_PATHS: docs and CI config) or
# $REVIEWER's latest standing verdict on the head is APPROVED. No label, no
# approval, a REQUEST_CHANGES, a fork head or an unreadable API fails it. A
# gate whose own run did not review waits for the same PR's in-flight
# `Codex review` jobs on the head, so the newest check reads their verdict.
# A repository whose copy is older keeps its version line and adds the
# `review-gate: v5.11.1` line under it with the same two edits.#
# v5.10.11 (2026-11-10, Software Department; go-qrdb #1368): `api_all` JOINS
# ITS PAGES THROUGH STDIN. v5.10.10 passed the pages read so far to `jq` as
# an `--argjson` argument, and one argument is at most 128 KiB on Linux: on
# a pull request with a long review history the review job died with
# "Argument list too long" before it read a verdict. Both copies of
# `api_all` now print the two arrays to `jq -cs` (printf is a shell builtin,
# so nothing passes through argv), and the first copy fails closed on a
# failed join as the second already did. No other change.
#
# v5.10.10 (2026-11-10, Tenant Agent m2369, ruling 422; Codex's two P1s on
# v5.10.9 at go-luks2 #436 and go-qrdb #1436): (a) TWINS ARE RUNS OF THE
# SAME PULL REQUEST. Two PRs from one branch into different bases share the
# head sha, and since v5.9.7 each run has a group of its own, so the twin
# wait counted the other PR's run as a twin: the later run waited for it,
# read its own PR's verdicts and died "ended with no verdict". The workflow
# now has a run-name that names the PR, its base and its head; the guard
# reads its own run's (`display_title`, which must be that run-name) and
# waits only for runs on the head with the same one. The runs' own
# `pull_requests` list is not read: it is not reliable for
# pull_request_target on a shared head. (b) A LEFTOVER OWNER-RESUME IS NOT
# EVIDENCE. A restarted round whose verdict was filed but whose label did
# not come off (a failed delete, a cancelled job) left `owner-resume` on,
# and a later cycle at the owner limit restarted the count on it without a
# new word from the owner. The label is evidence only when its latest
# addition in the issue timeline is after the latest verdict and is not the
# addition a verdict already recorded: the verdict marker of a round started
# on the label carries resume=<that addition's timeline id>. A label that is
# not fresh, or whose addition the timeline does not date, is a leftover:
# on every run that reaches the round count the guard takes it off, says
# so, and counts as if it were absent. A fresh label stays until the
# posting step files the restarted round's verdict (v5.10.9).
# testdata/code-review-v51010-tests.py tests both.
#
# v5.10.9 (2026-11-10, Tenant Agent m2355 (1), ruling 418; Codex's three P1s
# on v5.10.8 at go-luks2 #436, xkey-android #119 and go-qrdb #1436): (a) THE
# BASE IS ONE COMMIT. The review key's diff compared the base BRANCH with
# $EVENT_SHA when the guard ran, and the review diffed the checkout's
# origin/<base> fetched later, so a base that moved in between gave the
# approval key and codex two different changes. Both, and the deps step's
# base go.mod reads, now use $BASE_SHA, the event's base commit; a checkout
# without that commit ends red. (b) THE TWIN WAIT DOES NOT DEPEND ON RUN-ID
# ORDER. v5.10.7 waited only for a LOWER run id, so a lower-id twin whose job
# started after a higher-id twin's saw no older run and reviewed too. Now
# the twins are ordered by when their codex jobs started, then by run id: a
# run waits for any other run on its head whose codex job is in progress and
# comes first in that order, and reads the runs again after a settle pause
# before it reviews, so a twin the API showed late is still seen. (c) THE
# OWNER-RESUME LABEL STAYS until the restarted round's verdict is posted.
# v5.10.8 took it off in the guard, so a later failure (the checkout, the
# login, codex, the post) lost the only evidence of the resume and the next
# run went back to `needs-owner`. The guard now only reads it, and the
# posting step takes it off after the round-1 verdict is filed.
#
# v5.10.8 (2026-11-09, Tenant Agent m2349 (2), ruling 416; Codex's five P1s
# on v5.10.7 at go-luks2 #436, go-qrdb #1436, xkey-android #119 and
# go-quicraft #717): (a) THE OWNER HOLD comes before EVERY approval reuse.
# v5.10.7 read `needs-owner` before the carry only, so the already-approved
# and twin-wait early returns reused an approval past it, the confirm step
# passed it, and the posting step (xkey-android #119) approved past one added
# while codex ran. owner_hold (lib.sh) ends the run red, skip=needs-owner,
# before the carry, before the already-approved return and before the
# twin-wait return (a live read there, after the wait); the posting step
# reads it from its live PR read before a fresh approval, and the confirm
# step reads the labels live again immediately before it passes. (b) THE
# OWNER RESUMES ONLY ON EVIDENCE: a relabel can lose `needs-owner`, so its
# absence alone no longer starts the count over. The count starts over on an
# `owner-resume` label, which the guard takes off as it uses it, or, on
# GitHub, when the issue timeline records `needs-owner` taken off after the
# latest verdict by a person: not a bot, not the reviewer and not an agent
# principal. Otherwise the count stands and the PR goes back to
# `needs-owner`. (c) THE HAND-ON IS PINNED to the run's head (go-quicraft
# #717): a stale run could put its stop label on a newer head. The hand-on
# step reads the live head first and sets nothing when it is not $EVENT_SHA.
#
# v5.10.7 (2026-11-09, Tenant Agent m2340 (1), ruling 413; Codex's P1s on
# v5.10.6 at the re-pin PRs): (a) THE BASE IS PINNED to the event's
# $BASE_REF. The key reads the event's base while the live guards read only
# the state and the head, so a PR retargeted while a run waited could carry
# an approval to a diff codex never saw, and the review step diffed the live
# base. The guard's live read, the carried post, the deps and review steps,
# the post and the confirm each refuse a PR whose live base is not
# $BASE_REF; the guard and confirm end red (skip=retargeted), since a
# retarget starts no run. (b) `needs-owner` is read before the SAME PATCH
# carry, so a head equal to an approved patch is not approved past it.
# (c) THE OWNER RESUMES: a count at the last round with `needs-owner` and
# `needs-coordinator` gone (the owner took it off) starts over at round 1,
# as re-adding `code-review` does; before, the count stayed past the limit
# and the label came straight back.
#
# v5.10.6 (2026-11-09, Tenant Agent m2331 (2), ruling 410; Codex's P1 on
# v5.10.5 at go-xkms #2026): (a) THE REVIEW KEY is read from a diff pinned to
# the reviewed commit. pr_diff asked the forge for the PR's diff, which
# follows the live head, while a carried approval is posted with
# commit_id=$EVENT_SHA: a run for an unreviewed head A that passed the head
# check, then waited for its twin while the author pushed an approved head B
# (and A again), read B's key and posted the approval on A. pr_diff now asks
# GitHub's compare of the event's base branch with $EVENT_SHA (merge base to
# $EVENT_SHA, three dots), which no later push changes; on Gitea, which has no
# range diff in its API, it returns 1 and the head is the key, as with no
# diff (Gitea is read-only, Tenant Agent m2075). The guard reads the live
# pull request again immediately before it posts a carried approval and posts
# nothing (skip=stale) when the PR is no longer open or its head is not
# $EVENT_SHA. (b) The review job runs only for a head in this repository
# (`head.repo.full_name == github.repository`): a fork's head never takes a
# codex runner. Each repository's own second review workflow (qwen-review.yml)
# takes the same condition in its re-pin PR, not in this template.
# testdata/code-review-modzip-tests.py part D checks the pinned diff and the
# moved head.
#
# v5.10.5 (2026-11-09, Codex's P1 on v5.10.4 at go-xkms #2026): the TWIN
# WAIT fails closed. Each GitHub lookup it makes is assigned first and its
# failure stops the job, as does a body jq cannot read (jq -e exit other
# than 0 or 1). v5.10.4 read an older run's jobs inside an `if`
# condition, where `set -e` does not apply, so a failed lookup read as "no
# codex job in progress" and let a same-head twin review beside its older
# twin.
# v5.10.4 (2026-11-09, Codex's P1 on v5.10.3 at go-xkms #2026; Tenant Agent
# m2301 (2), ruling 402): the review key's ctx= is the sha1 of each hunk's whole `@@` line with
# its file's path, the line numbers included. v5.10.2 hashed the function
# context alone, so an edit moved within one function (between repeated
# blocks with the same diff lines), or in a file with no function context,
# kept both halves of the key and carried an approval to code Codex had not
# read. A verdict now carries only to the same patch at the same lines: a
# head that merged main in without moving the PR's lines carries, and one
# whose lines moved is reviewed again. A v5.10.3 ctx= can never match, so
# each open PR is reviewed once more. The twin wait is unchanged: a
# pull_request_target run carries the PR head as head_sha.
# testdata/code-review-modzip-tests.py part D checks the moved edits.
#
# v5.10.3 (2026-11-09, Tenant Agent m2295 (2), ruling 400): the module fetch
# on go-trusted-platform #1580, which replaced three go.sum h1: lines at the
# same version (go-luks2 v0.2.0-alpha in go.sum, go-quicraft v0.13.1-alpha in
# go.sum and sdk/go/go.sum). (a) THE CHANGED go.sum LINES: each module line a
# change adds to or replaces in a go.sum beside one of its go.mod files is
# selected from the PR diff, whether or not a require changed; a /go.mod line
# and a line the same file also removes word for word are not. A first-party
# module joins the first-party loop, a public one the public loop. (b) Both
# loops take only proxy.golang.org zips, checked against the go.sum h1: line
# and sum.golang.org's line before the zip is requested, and modzip.py checks
# the zip against them; never a forge archive or codeload. A module version
# the proxy or sum.golang.org does not have is listed as not fetched, never
# replaced by another source or version. (c) Each loop keys a module by its
# go.sum h1: as well as module@version, so a second go.sum with another hash
# for the same version is checked too, not skipped. getsum() moves into the
# functions. testdata/code-review-modzip-tests.py part D runs the parser and
# the selection on #1580's diff (testdata/gtp-1580-gosum.diff); parts B and E
# check the sum.golang.org step of each loop, and part F that the fetch step
# names no forge archive.
#
# v5.10.2 (2026-11-09, Tenant Agent m2286 (3), ruling 398): Codex's P1 on
# go-xkms #2026. The patch-id leaves out the whole `@@` line, so the same
# edit moved to another function kept the key and carried an approval to a
# change Codex had not read. The guard now keys a review by two values: the
# patch-id, and `ctx`, the sha1 of each file's `@@` function-context lines in
# order (the text after the second `@@`, with the file's path; never the
# line numbers). A verdict carries only when both match, so a head that only
# merged main in still carries and a moved edit runs Codex. A marker without
# ctx= (v5.10.1 or before) carries nothing, so each open PR is reviewed once
# more. testdata/code-review-modzip-tests.py part D checks the moved edit.
#
# v5.10.1 (2026-11-09, Infrastructure's review of go-xkms #2026 under Company
# Agent m2274, ruling 394): two v5.10.0 defects Codex found. (a) The review key
# is `git patch-id --verbatim`: `--stable` ignores whitespace, so an approval
# carried to a head whose only change was whitespace, which alters YAML, Python
# or a Makefile. A marker keyed by a `--stable` id no longer matches, so each
# open PR is reviewed once more. (b) The TWIN WAIT runs before the GitHub
# identity probe: GitHub keeps one PENDING review per author, so twins probing
# at once failed one of them as "not filed as a PENDING review" (a false red,
# never a bypass). (c) The DEPS env comment describes v5.10.0's module zips,
# not v4.2's per-repository tag archives.
#
# v5.10.0 (2026-11-09, Tenant Agent m2268 (1), ruling 392): the first-party
# modules come from proxy.golang.org as module zips, never as forge tag
# archives. The tag tarball of a tag that moved after it was published is not
# the module the build uses, so Codex read trees that disagreed with go.sum and
# filed findings against correct hashes (go-trusted-platform #1580). Each
# first-party module's go.sum h1: line must equal sum.golang.org's, and the zip
# must match it, before modzip.py unpacks it under $DEPS. A private module is
# not on the proxy and is listed as not fetched; v4.2's private-repository
# rule and its repository API read are gone. testdata/code-review-modzip-tests.py
# part E tests the loop.
#
# v5.9.8 (2026-11-08, Tenant Agent m2179 (1), m2185): the patch-id review key and the Codex two-round
# stop with the coordinator step (sdlc.md §2b). The guard keys a review by
# `git patch-id --stable` of the PR's diff from the forge (merge base to
# head; no diff, as over GitHub's size limit, keys by head as before), and
# the verdict marker records it with the round:
#   <!-- codex-review:verdict head=<sha> patch=<patch-id> round=<n> -->
# - Same patch, another head (only main merged in, ruling 107): no codex run.
#   This reviewer's latest standing approval of that patch is posted again
#   on the head, marked carried=<old sha>, and the run ends skip=same-patch
#   and confirms it; a standing rejection of it fails the run as on its own
#   head. A label just added to change the route still reviews again.
# - Two rounds, then the coordinator (owner amendment, m2185): the round
#   count is the latest marker's round= (a marker from v5.9.6 or before: one
#   round per patch, or per head). When round 2 requests changes, the run
#   labels the PR `needs-coordinator`: the lane ends and the project
#   coordinator evaluates the findings. While the label is on, codex reviews
#   COORDINATOR_TURNS more rounds (CUSTOMIZE, default 3), one per head the
#   coordinator pushes. When the last of them requests changes, the PR
#   keeps `needs-coordinator` (v5.11.2, ruling 673: the coordinator takes
#   it to the Tenant Agent, never straight to the owner). A head past the
#   limit is not reviewed: the run ends skip=round-limit, red, posts
#   nothing and sets `needs-coordinator`. A PR
#   labelled `needs-owner` is not reviewed (skip=needs-owner, red; v5.10.8:
#   no approval is reused past it); since v5.11.3 (owner ruling 732) the
#   hand-on step swaps it for `needs-coordinator`, and the Tenant Agent
#   restarts the count with `owner-resume`. Removing and re-adding `code-review`
#   starts the count over (round 1); re-running the run that added it
#   replays its event and also starts over. `review:round-3` (unreleased)
#   is gone. The labelling step re-reads the labels (Gitea can answer 200
#   without applying one); Gitea takes the repository's label ids, so both
#   labels must exist there. The opencode job is unchanged.
#   `testdata/code-review-modzip-tests.py` part D tests the key, the
#   marker, the stop and the labels.
# v5.9.7 (2026-11-08, Tenant Agent m2149 item 4): on GitHub the job's
# concurrency group carries the run id, so no same-head twin is dropped.
# (v5.10.10: a twin is a run of the same PR, by run-name, on the head; a
# run of another PR from the same branch is not one.)
# The opened and labeled events of one head can create three runs in one
# second; under one group GitHub cancelled the third before it had a job, its
# check suite was the newest and held no `Code Review (codex)` check-run, and
# a ruleset requiring that context refused the merge (go-quicraft #683). Every
# twin now runs. Before the verdict checks the guard waits while an older
# run's codex job on the same head is in progress, then re-reads the verdict
# at once, before any route or label case: it ends skip=reviewed on the
# approval or fails on the rejection, so a head is reviewed once. Only a twin
# that waited and finds no verdict fails and asks for a re-run rather than
# reviewing past the job's time budget (Tenant Agent m2152 item 3). A route
# label (agent:, model:, effort:) added while an older review of the head
# runs ends on that review; add it again after it to review under the new
# route. The guard reads the runs with the job's own token (`actions: read`).
# Gitea is unchanged.
# v5.9.6 (2026-11-08, Tenant Agent m2119 item 4): the review job's
# `runs-on: codex` line carries a `lab-string-ok:` waiver, so a copy's
# Releasability step reads 0 (go-signal #128). No behaviour change.
# v5.9.5 (2026-11-08): the two `A && B || die` lines (the identity probe
# check and the Codex refresh timeout) are if-statements, so shellcheck
# SC2015 is clean in hosted Lint (go-signal #126 Lint failed on both at
# v5.9.3). No behaviour change.
# v5.9.4 (2026-11-08, Tenant Agent m2107 item 4): the review job's `if:`
# tests the payload's state and labels (open, `code-review`, `task:ready`,
# not `task:in-progress`), so a run the guard would end skip=closed or
# skip=unrequested or skip=claimed takes no runner; the concurrency group
# moves from the workflow to the job and is one per PR on GitHub. The guard
# is unchanged.
# v5.9.3 (2026-11-08, Tenant Agent m2101 item 2): comments only; the
# internal token-variable name in WHO RUNS WHAT is gone. No behaviour change.
# v5.9.2 (2026-11-07, Tenant Agent m2066 item 3): the GitHub token check
# takes `ghs_` then letters, digits, dot, underscore and hyphen, the form
# GitHub issues installation tokens in now (Infra 19:33Z); v5.9.1 refused
# it and the first codex job on go-enclave failed at the check.
#
# v5.9.1 (2026-11-07, Tenant Agent m2047 item 6): on GitHub the reviewer is
# the repo variable CODEX_REVIEWER and nothing else. Unset or empty, the
# guard fails the job before any API call; it never defaults, because the
# v5.9.0 default `review-codex[bot]` is a foreign App. The company's is
# `automatethethings-codex-review[bot]`. The Gitea path is unchanged.
#
# v5.9.0 (2026-11-07, Tenant Agent m2044 item 5): the codex job runs on
# GitHub as well as Gitea, chosen by github.server_url (FORGE). On GitHub the
# API is api.github.com, the reviewer is the review-codex GitHub App
# (REVIEWER `review-codex[bot]`, or the repo variable CODEX_REVIEWER), and
# /run/reviewer/token holds that App's installation token (`ghs_`), sent as a
# Bearer header and read again before each posting step, since an
# installation token lives one hour and the job up to 75 minutes. An
# installation token cannot read /user, so the guard proves the identity by
# filing a PENDING review (visible to its author only), reading its login and
# deleting it, before any verdict. GitHub's review event is APPROVE and its
# recorded states are APPROVED and CHANGES_REQUESTED (DISMISSED when
# dismissed); my_verdicts reads CHANGES_REQUESTED as REQUEST_CHANGES. Lists
# page with per_page, issue comments included. Module sources come from
# /contents (raw) and /tarball. The review-gate check stays review-request.sh's.
# The opencode job stays Gitea-only for now: on GitHub
# it does not start. The Gitea path is unchanged.
#
# v5.8.3 (2026-10-30, ruling 261(d)): a
# finding that rests only on a source being unavailable here is P2, and a
# security finding never is. When a module is listed as not fetched, the
# prompt says so: a finding whose only ground is that a module's source could
# not be read or checked in this job is filed at P2 (advisory), never P0 or P1,
# so it no longer requests changes on its own. A security finding keeps the
# priority the change itself warrants and is never lowered on that ground.
# Before v5.8.3 such a finding could block the merge as a P1 that no change to
# the PR could answer. The workflow's code is unchanged from v5.8.2.
#
# v5.8.2 (2026-10-29, go-trusted-platform #1206): regression tests for the
# v5.8 public-module fetch, in the handbook beside this template
# (testdata/code-review-modzip-tests.py, run by the handbook's Docs Gate). They
# read modzip.py and the fetch loop out of this file and run them: a real
# module zip against its go.sum h1: is accepted and unpacked byte for byte; a
# tampered zip, a path outside module@version/, a symbolic link and the file
# and size limits are refused with nothing unpacked; the 20-module cap, the
# fetch budget and each "not fetched" reason are listed as written.
# CODE_REVIEW_TEST_YML runs them against a repo's copy. The workflow's code is
# unchanged from v5.8.1.
#
# v5.8.1 (2026-10-29, go-trusted-platform #1206): the two proxy case-encoding
# sed lines carry `# shellcheck disable=SC2001`, so actionlint passes on a
# straight copy; ${var//search/replace} cannot lower-case with \L.
#
# v5.8 (2026-10-29, go-trusted-platform #1205): the public
# modules whose require version the change adds or changes in a go.mod are
# fetched too, as module zips from proxy.golang.org with no token, checked
# against the h1: hash in the go.sum beside that go.mod, and unpacked
# read-only under $DEPS/proxy beside the first-party archives; the prompt
# lists them. A require the base go.mod already has at the same version is
# not fetched, at most 20 are fetched per review and the rest are listed as
# not fetched, and they share the 240 s and 1 GiB fetch budget. Before v5.8 a
# reviewer could not read a bumped public module, so a change to code that
# calls its new API drew a P1 the reviewer could not check.
#
# v5.7 (2026-10-20, Tenant Agent m867 (1), decision 96: fix the template, not
# the project): the template names no lab host and no lab address, so a repo
# copy passes a public-release check with no waiver. OLLAMA_URL has no
# built-in default; unset, the opencode job fails before the model runs. The
# codex job is unchanged.
#
# v5.6 (Tenant Agent m1064, 2026-10-23): a large head is reviewed once in
# full. Codex returned REQUEST_CHANGES on go-quicbaas#1814 (783 files) with a
# P1 that its own coverage was partial, after 280 s of a 1500 s limit at
# medium effort, and on go-quicbaas#1619 (677 files) five times in 14 hours;
# each train rebase made a new head that was again read in part. At 300
# changed files or more, low or medium effort is raised to high, codex runs
# up to 2700 s instead of 1500 s, and the prompt lists every changed file,
# marked as data, with the instruction to read each before the findings. An
# unread file still gets a P1 naming it: the gate never approves code it did
# not read. The verdict shows the effort codex ran at. The job's
# timeout-minutes is 75 (was 55) for the 1200 s more, and the login must
# outlive 75 minutes. Smaller heads are unchanged. A large review holds the
# host's review lock for up to 2730 s; a review that waits past its 600 s
# fails, and the codex sweep (ruling 129) reviews that green head.
#
# v5.5 (Tenant Agent m848, 2026-10-20; decision 69 ruled 2026-10-20: opencode
# is read-only on every repository and off every approval list, and Codex is
# the required reviewer). It lands the v5.2.2 opencode isolation on top of
# v5.4; v5.2.2 itself was never released. From v5.2.2 (Tenant Agent m777,
# decision 57; go-qrdb#891 review 6009 P1 and P2):
# the opencode job no longer gives the model a shell, the token or the
# post. opencode runs as uid 1000 (setpriv, scrubbed environment) with
# OPENCODE_DISABLE_PROJECT_CONFIG=1 and --pure, so no opencode.json,
# .opencode/ plugin, MCP command, AGENTS.md or CLAUDE.md from the PR head
# loads or runs; under a root-written config that allows only read, glob, grep
# and list (no plugin, MCP, LSP or formatter), asserted at run time from
# opencode's own resolved config; over a root-owned checkout it cannot write.
# The model returns the review between nonce marks and the workflow, as root,
# posts it as one COMMENT, so no decisive opencode review can exist. Each run
# is bounded (1500 s, one 600 s resume) and its processes are killed, where
# v5.2.1 had no per-run limit and a hang ran to the job's timeout past the
# advisory cleanup (the hang fix). The job's timeout-minutes is 55 (3300 s):
# the two runs with their kill grace (1530 + 630 s) and the two bounded
# opencode debug calls (2 x 130 s) take at most 2420 s, leaving 880 s for the
# checkout, the guard, the prepare, the post and cleanup (Tenant Agent m780). The guard fails closed when the `opencode`
# account can push to or administer the repository; a pipeline error stays in
# the job log, since the token posts reviews only. The provider address now
# follows OLLAMA_URL (v5.2.1 reached only the /api/tags check). Its review
# reads go through api_all under inherit_errexit, as the codex job's
# do, so a failed page stops the step instead of ending the list (Codex P1 on
# the go-qrdb#936 proof run). The codex job is unchanged.
#
# v5.4 (Tenant Agent m841, 2026-10-20): Codex returned REQUEST_CHANGES on
# the v5.3 rollout PRs for two template defects, both older than v5.3.
#   - The master refresh ran `codex login status`, which exits 0 and renews
#     nothing (codex-cli 0.160.1,
#     verified 2026-10-12). A minimal `codex exec` as root does renew it, so
#     the refresh is one short model call in an empty directory, read-only,
#     at low effort, under the same review lock and timeout.
#   - A failed reviews page could read as an empty list. A command
#     substitution in an argument (`[ "$(my_verdicts ...)" ]`) never stops the
#     step, and the opencode job's lib.sh had no inherit_errexit. Every page
#     read now exits on its own failure, each `$(my_verdicts ...)` is
#     assigned before it is tested, and both lib.sh files set
#     inherit_errexit, so no unread page can let a pass replace a rejection.
#
# v5.3 (Tenant Agent m826, 2026-10-20; owner: "why are we having race
# conditions and still trying to perform double work?!"): one run per head.
# Under v5.2 each push still gave three runs on the same sha (trusted-firmware
# #173 #179 #180, go-qrdb #936): synchronize, then the review-request.sh lock
# (`task:in-progress` added, then removed; Gitea 1.27.1 maps both to
# `labeled`), each taking a `codex` runner slot. Three changes:
#   - a job-level `if:`: a `labeled` event runs the job only for
#     code-review, task:ready, agent:*, model:* or effort:*; every other
#     label starts no job. Safe since automerge v10: branch protection
#     requires only `CI / CI Gate (pull_request)` and automerge gates on the
#     codex review itself, never on this job's context. Never make this
#     context a required check: `skipped` counts as success there
#     (go-trusted-platform #536).
#   - the concurrency group is the PR and its head sha, without
#     cancel-in-progress: a same-sha twin waits for the review in flight and
#     then ends skip=reviewed, never cancels it; a new head is a new group,
#     Gitea cancels the old head's runs on the push, and the old head's run
#     stops skip=stale.
#   - one review path per head: this workflow reviews a PR that carries
#     task:ready, and review-request.sh refuses one, so the
#     two never review the same head.
#
# v5.2.1 (Tenant Agent m766): the qwen host and the Ollama address are no
# longer fixed in the shared body: the opencode job's runs-on carries a
# CUSTOMIZE marker, and its OLLAMA_URL comes from the repo variable with
# today's address as the default, so a repo copy changes neither without
# diverging from the template. No other change.
#
# v5.2 (owner ruling 2026-10-19, Tenant Agent m750 (1), m751 (b)): one review
# run per sha. A label that does not request a review (priority:*, a
# milestone, task:in-progress, ...) runs in a concurrency group of its own, so
# it never cancels a review in progress, and the guard ends it skip=label
# after the standing-rejection check. Only code-review, task:ready, agent:*,
# model:* and effort:* request one; 10-12 to 10-19 the other labels gave 2452
# same-sha excess review runs across six repositories.
#
# v5.1 (owner ruling 2026-10-15: Codex reviews every PR): the codex job reviews
# every `code-review` PR whatever `agent:*` label it carries; v5's skip=routed
# is gone, and its only request skips are v3's (no `code-review` or no
# `task:ready` label, or `task:in-progress`). Under `agent:opencode` codex
# reviews at its catalog default model and the PR's effort (route-labels over
# the labels without agent: and model:), and the opencode job runs only once
# the codex job is green. The opencode review is ADVISORY: it posts COMMENT,
# never APPROVED or REQUEST_CHANGES, and the job turns any decisive review the
# model files into a COMMENT with the same body, so an opencode review alone
# never releases or blocks a PR. A `labeled` run re-reviews with codex only for
# a label that changes codex's route.
#
# v5: the codex job's guard routes the PR with
# `route-labels --pr` (the route-labels script, in the codex-review
# image with the model catalog, model-usage.md §5) over the live labels, and
# parses no label itself. A route error (two labels on one axis, an unknown
# value, a pairing the agent cannot run, `agent:claude`) fails the job with
# the error comment. Codex reviews OpenAI models; `agent:opencode` with an
# Ollama model ended the codex job green with skip=routed (gone in v5.1), and the opencode job
# (`needs: review`, on the route's outputs) reviews on the `qwen` runner with
# `opencode run -m ollama/<model>` against the GPU host's Ollama, posting its own
# review as `opencode` (the port of qwen-review.yml). `labeled` with an
# `agent:*` label re-reviews the head.
#
# v4.2 (go-luks2 #346): the first-party modules a go.mod in the change requires
# (github.com/jeremyhahn/*) are fetched as Gitea tag archives with the reviewer
# token and unpacked read-only under $DEPS, and the prompt says where. The
# image has no Go and the job no module proxy, so v4.1's codex read imports it
# could not resolve and filed P1s for them. A private repository is fetched
# only when the base branch already requires it, so a change cannot pull a
# private module into a public review. Anything not fetched is listed in the
# prompt as missing here, not as a defect. Public modules were not fetched
# until v5.8, which fetches the ones the change adds or bumps.
#
# v4.1: api() sends /user to the instance API, not the
# repository's. v3's identity check asked /api/v1/repos/<owner>/<repo>/user,
# a 404 for every token, so every codex review died before reading the PR.
#
# v3: the label protocol of
# sdlc.md §3. The guard reviews only a PR carrying `code-review` and
# `task:ready`, and stops on one that is `task:in-progress` (a triggered review
# holds it); `labeled` starts the review when `task:ready` is added.
#
# v2, changed from v1 (the trusted-firmware pilot):
# - pull_request_target, so the workflow runs from the base branch and a PR
#   cannot rewrite the job that holds the reviewer token.
# - The job runs in the codex-review image,
#   which carries the review prompt and the findings schema; nothing inline.
# - codex runs as uid 1000 through setpriv with a scrubbed environment, under
#   /root/.codex/.review.lock; the token and its header file are root-only.
# - codex gets a per-job copy of the Codex login without the refresh token,
#   shredded when the job ends; the master login stays root-only (below).
# - The checkout is chowned to uid 1000; no step running as root touches it.
# - A Docker socket or DOCKER_HOST in the job fails it before the token is read.
# - The findings are {summary, findings[{priority,title,body,file,line}]}.
# - model: labels are codex models only (gpt-*, o<n>*); others are ignored, and
#   the runner's model catalog is no longer consulted.
# - The live PR is re-read again just before posting; a moved head posts nothing.
# - A pipeline error edits the one marked error comment on its head.
#
# Kept from v1 (the job-level `if:` is v5.3's): a stale head stops; a standing
# REQUEST_CHANGES on the head is not replaced; the live PR is re-read, not the
# event; everything fails closed; the token is read once into a mode-600 header
# file and never echoed; the job's status is re-derived from the reviews.
```

## Inline notes moved out of the workflow in v5.20.0

Comment paragraphs that opened with a version tag inside code-review.yml v5.19.0's jobs, verbatim, by job and step, in file order.

```text
# [supersede / (job level)]
# v5.12.9: never on a draft (the shared condition's draft clause; its
# label clause is moot here, as this job never runs on `labeled`).
#
# [supersede / Cancel this PR's runs on an older head]
# v5.12.12: every page of each list, at most 10 (1000 runs). The
# list is the workflow's, every PR's runs, so under load this PR's
# older runs sit past the first 100 (Codex on go-quicbaas #2662).
#
# [scope / (job level)]
# v5.12.3: no concurrency group. Cancelling an older run's scope job
# skipped that run's requested review (v5.12.2), so each event's guard
# runs to the end; it is a short API-only job.
# Hosted on github.com: the self-hosted runner hook refuses pull_request_target.
#
# [scope / (job level)]
# v5.14.7: a config-only change (CONFIG_ONLY_PR).
#
# [scope / Does the change touch code, and is it a SPEC row PR?]
# v5.14.7 (ruling 443): a config-only change (CONFIG_ONLY_PR over the live PR, the API's file list, one
# page, and its issue timeline, at most 10 pages) starts no Codex round; its gate needs an allow-listed
# approval instead (config_only in the gates). Anything unread is config=false: a normal review.
#
# [runner / (job level)]
# v5.20.0: and the review route, which runs first; a route to Claude skips the probe.
#
# [runner / (job level)]
# v5.20.0: claude when the route chooses Claude or the codex runner is absent; else codex.
#
# [review / (job level)]
# v5.13.0 (header): on GitHub, for a head in this repository, this job is
# the gate too and carries the required context; on Gitea, and for a fork
# head (which never runs it), it keeps its name.
# v5.19.0 (header): and only while the probe does not read the codex
# runner absent; when it does, this job is skipped under `Codex review`
# and the hosted `norunner` job carries `Code Review (codex)`. A skipped
# or failed probe reads present (today's behaviour).
#
# [review / (job level)]
# v5.13.0: the folded supersede, scope and gate steps' token. The gate
# reads pull requests and the handoff re-runs a newer twin's job, so
# `actions: write` (as the hosted gate had). It is passed to the API
# steps' env alone; codex runs as uid 1000 with a scrubbed environment.
# v5.17.0 B3: checks: read, for the one CI Gate read before a Codex review.
#
# [review / (job level)]
# v5.14.5: the guard's skip= reason, for the hosted gate's message.
#
# [review / (job level)]
# v5.15.0 (owner order 12-04): for review-opencode. codex_unavailable
# is 'true' only on the root evidence lib.sh's unavailable_text reads
# (a usage limit, HTTP 401, a signed-out login); codex_ran is 'true'
# when codex ran on the head (its pre-review); round is this Codex
# round, which a fallback verdict's marker carries.
#
# [review / (job level)]
# v5.13.0 (header, Tenant Agent order 21:20Z): ON GITHUB, A HEAD IN
#
# [review / Cancel this PR's runs on an older head]
# v5.12.12: every page of each list, at most 10 (1000 runs). The
# list is the workflow's, every PR's runs, so under load this PR's
# older runs sit past the first 100 (Codex on go-quicbaas #2662).
#
# [review / Does the change touch code, and is it a SPEC row PR?]
# v5.14.7 (ruling 443): a config-only change (CONFIG_ONLY_PR over the live PR, the API's file list, one
# page, and its issue timeline, at most 10 pages) starts no Codex round; its gate needs an allow-listed
# approval instead (config_only in the gates). Anything unread is config=false: a normal review.
#
# [review / Check the container, the request, the head and any standing verdict]
# v5.13.0: on GitHub from the job's start, before the folded
# supersede and scope steps.
#
# [review / Check the container, the request, the head and any standing verdict]
# v5.17.0 B3: THE CI GATE STATE of a head, from the check-runs list
# on stdin: none, pending, success or failure. Only a check run the
# GitHub Actions app (slug github-actions) posted counts: another
# App cannot post a green CI Gate. code-review-on-ci.yml holds the
# same filter.
#
# [review / Check the container, the request, the head and any standing verdict]
# v5.9.8: put label $1 on the PR and take label $2, when given, off
# it, then read the PR's labels again: Gitea can answer 200 without
# applying a label. GitHub takes names, Gitea the label ids.
# v5.10.8: an empty $1 adds nothing (v5.10.9: the posting step takes
# owner-resume off; v5.10.10: the guard takes off only a leftover).
#
# [review / Check the container, the request, the head and any standing verdict]
# v5.10.8 (Tenant Agent m2349 (2), ruling 416): THE OWNER HOLD. A PR
# labelled `needs-owner` gets no round and no reused approval: the
# run ends red, skip=needs-owner, and posts nothing. $1 is the label
# list the caller read; with none, the live PR's labels are read now.
#
# [review / Check the container, the request, the head and any standing verdict]
# v5.13.0: on GitHub the gate steps run after the review in this
# job (timeout-minutes 3 and 6): their 540 s are not the review's.
#
# [review / Check the container, the request, the head and any standing verdict]
# v5.10.7: THE BASE IS PINNED to the event's. The review key, the
# carry and the review all read $BASE_REF; a PR retargeted since
# this run was created starts no run of its own (no `edited`
# trigger), so this run ends red and carries or posts nothing.
#
# [review / Check the container, the request, the head and any standing verdict]
# v5.14.4 (Software's review of #176): a needs-owner hold is read before the no-review exits, so
# no approval is posted on a held PR.
#
# [review / Check the container, the request, the head and any standing verdict]
# v5.10.5's rule: assigned before jq reads it, and an unreadable
# body dies.
#
# [review / Check the container, the request, the head and any standing verdict]
# v5.10.10: this run's run-name, read once; it must be the
# workflow's, or the twins cannot be told from other PRs' runs.
#
# [review / Check the container, the request, the head and any standing verdict]
# v5.10.5: each lookup is assigned before jq reads it. In an `if`
# condition `set -e` does not apply, so a failed lookup there
# would read as no codex job in progress on this head.
#
# [review / Check the container, the request, the head and any standing verdict]
# v5.10.10: only runs of this PR (the same run-name) are twins;
# a body with no list of runs is unreadable, not "no twins".
#
# [review / Check the container, the request, the head and any standing verdict]
# v5.13.0: a twin's `Code Review (codex)` job counts only
# while its guard runs or after it passed (a review in flight);
# one whose guard was skipped runs the gate steps alone.
# v5.19.0: and only on the codex runner (the label); the
# hosted `norunner` job holds the guard step's name too.
#
# [review / Check the container, the request, the head and any standing verdict]
# v5.14.2 (P1-a): IS AN APPROVAL STILL REUSABLE? The
# guard reuses an approval twice: a head already approved ends
# skip=reviewed, and a same-patch head carries an approval from
# another head. Neither reuses one that a later review voided: a
# review of its head (either job name, CODEX_ATTEMPT_JQ: the review
# steps, never the gate steps) that failed or was cancelled at or
# after the approval, in any run of this PR on that head. A carried
# approval (carried=<sha> in its marker) is read back to its source,
# whose standing verdict must still be an approval, with the same
# attempt check. Prints "ok", or why not; codex then reviews the
# head as a new round. On Gitea the runs are not read (as the twin
# wait).
#
# [review / Check the container, the request, the head and any standing verdict]
# v5.20.0: on GitHub only the routing labels the runner job's route kept
# count (a trusted labeller, a value REVIEW_ROUTES allows); none kept, or
# the route unread, is the defaults (fails closed).
#
# [review / Check the container, the request, the head and any standing verdict]
# v5.20.0: with no kept model: label, REVIEW_ROUTES.codex.model (an OpenAI catalog id) replaces
# the catalog default; REVIEW_TIER's deep tier still runs CODEX_DEEP_MODEL.
#
# [review / Check the container, the request, the head and any standing verdict]
# v5.17.0 B1: on GitHub a file with no patch (binary, too large to
# diff, a rename with no diff, an empty file) is binary: deep.
#
# [review / Check the container, the request, the head and any standing verdict]
# v5.2: a label that does not request a review (priority:*, a
# milestone, task:in-progress, ...) changes nothing to review. It
# ends here, after the standing-rejection check so a rejection still
# fails the context. Since v5.3 the job-level `if:` stops these
# first; this stays for a copy that loses it. Keep this list equal
# to the job's `if:`.
#
# [review / Check the container, the request, the head and any standing verdict]
# v5.14.2 (P1-a): not an approval a later review
# of this head voided (reusable above): codex reviews again.
#
# [review / Check the container, the request, the head and any standing verdict]
# v5.14.2 (P1-a): an approval a later review of its head
# voided, or carried from one, is not carried (reusable above);
# codex reviews this head instead. A rejection is still carried.
#
# [review / Check the container, the request, the head and any standing verdict]
# v5.10.6 (Tenant Agent m2331 (2)): the LIVE pull request again,
# immediately before the carried post. The key is $EVENT_SHA's,
# but an approval is never posted on a head the PR has left, or
# on a PR that is no longer open.
#
# [review / Check the container, the request, the head and any standing verdict]
# v5.10.7: nor on a retargeted PR, nor past `needs-owner`
# (v5.10.8: skip=needs-owner, from the live labels).
#
# [review / Check the container, the request, the head and any standing verdict]
# v5.14.5, owner decision 12-01: five rounds): codex reviews a
# labelled PR five rounds. A round is a codex verdict on a new
# review key; the marker carries its number. Rounds 1 to 5 are
# reviewed on any head; once five rounds are done, an unchanged head
# with no standing approval ends red, skip=round-limit, posts nothing
# and sets no label: its verdict stands. No label changes the limit.
# A PR labelled `needs-owner` is not reviewed (skip=needs-owner),
# and stays held.
# Removing and re-adding `code-review` starts over (that run is
# round 1 again); re-running the run that added it replays its
# event and also starts over. A marker without round= (v5.9.6 or
# before) counts one round per patch, or per head.
#
# [review / Check the container, the request, the head and any standing verdict]
# v5.10.10: only a fresh label (above); its addition's id goes
# into this round's marker as resume=.
#
# [review / Check the container, the request, the head and any standing verdict]
# v5.15.0: the output stays in a root-only file, read only by
# unavailable_text, never printed.
#
# [review / Fetch the first-party modules the change requires]
# v5.10.6: the diff is pinned to $EVENT_SHA, the commit in $SRC; on
# Gitea there is none (pr_diff), and only the requires are fetched.
#
# [review / Review the head with codex as uid 1000]
# v5.10.9 (ruling 418): from the event's base commit, as the key's
# diff is, never origin/<base> as the checkout fetched it later.
#
# [review / Post the verdict]
# v5.12.15: unread files are never a verdict. Real P0/P1 findings
# request changes; otherwise nothing is approved while a changed
# file is unread, and nothing is requested either.
#
# [review / Post the verdict]
# v5.14.4: a rejection at the round limit hands the PR to nobody
# and sets no label; a pushed fix is the next round by right.
#
# [review / Post the verdict]
# v5.10.8 (Tenant Agent m2349 (2), ruling 416; Codex's P1 on
# v5.10.7 at xkey-android #119): no fresh approval past a
# `needs-owner` added while codex ran, read from this live PR.
#
# [review / Post the verdict]
# v5.10.9 (ruling 418): the restarted round's verdict is filed, and
# its marker (round=1) now records the owner's resume, so the
# `owner-resume` label comes off; a label that does not come off
# fails the step (relabel). v5.10.10: the marker's resume= makes
# such a label a leftover, which the next run's guard takes off
# rather than resuming on it again.
# v5.14.5: the workflow neither sets nor takes off any other label.
#
# [review / Confirm a codex verdict stands on this head]
# v5.10.8 (ruling 416): `needs-owner`, read live again immediately
# before the pass: a label added since the guard holds the PR.
#
# [review / Re-arm auto-merge on the approved head]
# v5.12.16: a hold label is never armed or merged here, whatever
# GitHub reads. v5.14.4 (owner decision 12-01): `needs-owner` is the
# only hold; no other label holds anything.
#
# [review / Re-arm auto-merge on the approved head]
# v5.14.1: clean status under a merge queue. A base branch whose
# ruleset requires a merge queue refuses a direct merge, so the PR
# joins the queue instead, pinned to the approved head. The base
# branch has a queue exactly when GraphQL's
# repository.mergeQueue(branch:) is non-null; an unreadable answer
# is a warning, never read as "no queue".
#
# [review / (job level)]
# v5.13.0: the API steps' directory holds only API answers (no token:
# the header is passed on curl's command line from the step's env), and
# the codex runner is long-lived, so it goes with the job.
#
# [review-opencode / (job level)]
# v5.9.0 to v5.14.8: Gitea only. v5.15.0: GitHub too (the header).
# v5.17.0: the event's request (as the codex job's Gitea half), so an
# unrequested event takes no GPU runner; the guard reads the live labels.
#
# [review-opencode / (job level)]
# v5.17.0: no size limit, so the chunked review may run long: GitHub's
# most for a job.
#
# [review-opencode / (job level)]
# v5.15.0 (security review of #210): one opencode review per PR and head.
# Two `labeled` events on one head each run the workflow in a run-id
# group (the workflow's concurrency), so without this group both could
# review the head at once and race to post. As the codex job's group:
# the PR and its head sha, never cancel-in-progress; the second run's
# guard then ends skip=reviewed.
#
# [review-opencode / (job level)]
# v5.16.1: the model-server check's bounded retry (three tries, 20 s
# apart), so a llama-server restart does not fail the job.
#
# [review-opencode / (job level)]
# v5.15.0: on GitHub the codex job's reviewer and token path (the
# header); on Gitea the read-only `opencode` account, as before.
#
# [review-opencode / (job level)]
# v5.15.0 (Infra, 12-04): not OLLAMA_URL, which would hide the
# runner's own. lib.sh takes the runner environment's OLLAMA_URL when
# it is set (the address that works from the job's network on the GPU
# host), else this repo variable, and fails closed when neither is.
#
# [review-opencode / (job level)]
# v5.17.0: the local review model, on every route.
#
# [review-opencode / Check the token, the request, the head, any standing verdict and the model]
# v5.15.0 (Infra, 12-04): the runner environment's OLLAMA_URL (the
# address that works from the job's network on the GPU host) when
# it is set, else the repo variable; empty, the guard fails closed.
# Never printed: the job log is public.
#
# [review-opencode / Check the token, the request, the head, any standing verdict and the model]
# v5.15.0: GitHub's states read as Gitea's (CHANGES_REQUESTED,
# COMMENTED), and on GitHub only the reviews this job posted (the
# opencode-review marker): $REVIEWER is the codex App there.
#
# [review-opencode / Check the token, the request, the head, any standing verdict and the model]
# v5.15.0: any decisive $REVIEWER review standing on THIS head,
# Codex's or a fallback's. The fallback never posts over one.
#
# [review-opencode / Check the token, the request, the head, any standing verdict and the model]
# v5.15.0: Gitea's only. On GitHub $REVIEWER's decisive reviews
# are Codex's (or a fallback's) and are never touched.
#
# [review-opencode / Check the token, the request, the head, any standing verdict and the model]
# v5.15.0 (security review of #210): THE LOG IS PUBLIC. stdin to
# stdout with the model endpoint taken out: OLLAMA_URL's value, its
# host and port, its host and the host's first label, matched
# without regard to case; then any URL, any IPv4 address and any
# IPv6 address. Every opencode log or error text the job prints
# goes through it; a failure prints nothing (the callers).
#
# [review-opencode / Check the token, the request, the head, any standing verdict and the model]
# v5.17.0: NO SIZE LIMIT. A change over GPU_CHUNK_BYTES of diff (or
# GPU_CHUNK_FILES_BYTES of paths) is cut at each file's `diff --git`
# line, a file larger than a chunk in line-bounded pieces, and packed
# in path order (a directory stays together where it fits) into
# OUT/chunk.N.diff and OUT/chunk.N.files. Prints N; 0 = one review.
#
# [review-opencode / Check the token, the request, the head, any standing verdict and the model]
# v5.15.0: THE VERDICT LINE: exactly one line starting with
# VERDICT:, the last non-blank line, `VERDICT: APPROVE` or
# `VERDICT: REQUEST_CHANGES`. v5.17.0: anything else is `none`, and
# so is an APPROVE from a run that was not clean (v5.15.0) or whose
# body names an unnegated P0 or P1 (security review of #210; only
# `no P0 or P1`, `0 P1`, `without P0/P1` and the like are negated).
#
# [review-opencode / Check the token, the request, the head, any standing verdict and the model]
# v5.15.0: agent:opencode is no longer asked. v5.17.0: the GPU
# reviews every requested head, first.
#
# [review-opencode / Check the token, the request, the head, any standing verdict and the model]
# v5.17.0: once per head; a decisive review standing on it ends here too.
# Assigned first: a failed read inside [ "$(...)" ] would not stop the step.
# A COMMENT with no verdict (none) does not count: a re-run reviews again.
# v5.17.0 B4: nor does a spent one (GPU_COMMENT_JQ: a review filed
# from it was dismissed): a re-run reviews the head again.
#
# [review-opencode / Check the token, the request, the head, any standing verdict and the model]
# v5.15.0: fail closed when neither the runner's OLLAMA_URL nor the
# repo variable is set; the address is never printed.
#
# [review-opencode / Review the head with opencode]
# v5.15.0 (security review of #210): the tail can carry the model
# endpoint, and the log is public: redacted, or not printed.
#
# [review-opencode / (job level)]
# v5.17.0: always a COMMENT whose marker carries the verdict and the
# path tier; advisory only (owner ruling 1856): nothing adopts it.
#
# [review-opencode / (job level)]
# v5.15.0: on GitHub only the opencode-marked reviews are read.
#
# [review-opencode / (job level)]
# v5.17.0: advisory only; Code Review (codex) never reads this job's result.
#
# [norunner / (job level)]
# v5.20.0: the route (the runner job): claude chosen, or codex with its runner absent; and Claude's model,
# effort and account, which the marker hands to code-review-claude.yml.
#
# [review-opencode (job level, moved for size)]
# The opencode review (v5): the port of qwen-review.yml, run only when the
# codex job's route says `agent:opencode`, and only after the codex job is
# green (`needs:`), so it adds to the Codex review and never stands in for
# it (v5.1). v5.15.0 changes when it runs and lets it stand in for an
# unavailable Codex (below). Runner `qwen` (CUSTOMIZE, v5.2.1) maps to
# the qwen-review image pinned by digest: opencode, the provider
# $OLLAMA_URL (the repo variable OLLAMA_URL, v5.2.1; required, v5.7), the
# prompt $REVIEW_PROMPT.
# ADVISORY (v5.1): the review is a COMMENT. A JOB-LEVEL `if:` is safe here,
# unlike the codex job: this check is not a required context (only the CI
# gate is), and the codex job reviews every PR whether this job runs or not.
#
# WHO RUNS WHAT (v5.2.2, go-qrdb#891 review 6009 P1/P2). Every `run:` step
# starts as root. Only the commands passed to as_reviewer() (lib.sh) run as
# uid 1000 (`node` in the image): opencode and the checks made as it. The
# model READS and WRITES TEXT, nothing else:
# - opencode runs as uid 1000 through setpriv with a scrubbed environment.
#   The token, its header file and lib.sh are root-only; no forge token
#   variable reaches it.
# - OPENCODE_DISABLE_PROJECT_CONFIG=1 and --pure: no opencode.json,
#   .opencode/ (plugins, agents, commands), AGENTS.md or CLAUDE.md from the
#   PR head is loaded. The config is the image's, rewritten by root into a
#   root-owned file: permission "*" deny with read, glob, grep and list
#   allowed, no plugin, no MCP server, no LSP, no formatter, and the
#   provider pointed at $OLLAMA_URL. The global config directories uid 1000
#   would still load are root-owned and empty.
# - The checkout stays root's and is never chowned: uid 1000 reads it and
#   writes nothing in it. Root's git touches it only with --no-ext-diff and
#   --no-textconv, before uid 1000 runs.
# - Every one of those is checked at run time as uid 1000, and opencode's
#   resolved config and its agent's tools are asserted, before the model runs.
# - Each run is bounded (timeout -k), its output goes to a root-owned file
#   under ::stop-commands::, and every uid 1000 process is killed after it.
# - The model posts nothing. Its last message carries the review body between
#   two marks holding a random nonce; root extracts it and posts it as one
#   COMMENT. The model can no longer file APPROVED or REQUEST_CHANGES, so a
#   hang, a crash or a cancel leaves no decisive review behind (the hang fix).
# - The token holder `opencode` must be able to post reviews and nothing more:
#   the guard fails closed if the account can push to or administer the
#   repository. Pipeline errors go to the job log only: an issue comment
#   would need a wider token.
#
# v5.17.0 (owner ruling 1856, the header): THE GPU HOST IS OUT OF THE CI
# REVIEW LANES. v5.20.0 (ruling 1900): it runs only on a trusted
# `review:gpu` or `review:opencode` that REVIEW_ROUTES.reviewers allows
# (REVIEW_GPU is gone; unset routes start no GPU job). It posts one advisory
# COMMENT whose marker carries its verdict (APPROVE, REQUEST_CHANGES or
# none) and the path tier; nothing adopts it: the codex job does not wait
# for it and no GPU verdict is ever filed. A change over GPU_CHUNK_BYTES
# is reviewed in chunks with a summarising pass, with no bound added.
# (v5.15.0's prereview and fallback modes: README.md.)
# On GitHub $REVIEWER is the codex App (the GitHub identity
# is proved by a PENDING review, as in the codex job; an installation
# token cannot read /user); the opencode reviews carry
# <!-- opencode-review:... --> in their body, which is how this job tells
# them from Codex's. advisory() is Gitea's only: it never touches a
# GitHub review.
# The fork guard is the job's own `if:` as well as the codex job's: a fork
# head never reaches this self-hosted runner.
#
# [review (job level, moved for size)]
# v5.3: a label that does not request a review starts no job. `skipped`
# counts as SUCCESS where Gitea combines required checks, so this context
# is never a required one (go-trusted-platform #536 merged with zero
# reviews when it was); branch protection requires CI Gate, and automerge
# gates on the codex review. Keep the list equal to the guard's case.
# No `container:` or `services:`: the `codex` label maps to the
# codex-review image pinned by digest.
# v5.9.4: the event payload's state and labels are tested here too, so
# a closed PR, one without `code-review` and `task:ready` or one that is
# `task:in-progress` takes no codex runner slot: on GitHub the codex pool
# is one runner for every repository, and a guard that ended skip= in
# the job still held it about 95 s (Infra, Tenant Agent m2107 item 4).
# The guard reads the LIVE pull request again and stays the authority; a
# re-run replays this payload, as it did before.
# v5.10.6 (Tenant Agent m2331 (2)): a head in this repository only; a
# fork's head never takes a codex runner.
# v5.12.9: the shared condition first, then v5.9.4's conditions unchanged.
# v5.13.0 (header): on GitHub every non-draft event of a head in this
# repository runs this job, as it did the gate (v5.12.10): the job named
# `Code Review (codex)` is never skipped. v5.9.4's conditions move to the
# guard step's `if:`, so an event that requests no review is a few API
# calls and the gate step. On Gitea the job's `if:` is v5.12.9's, after
# the scope job (needs.scope.result).
# v5.14.7 skipped this job on any removal but `needs-owner`, so the
# newest suite lost the required check (Codex P1 on go-xkms #2518).
# v5.15.2: on GitHub every removal runs it under the required name with
# the gate steps only (the guard's `if:` takes the removal clause); on
# Gitea the clause sits in the `if:` beside the `labeled` clause.
#
# [review (job level, moved for size)]
# v5.9.7: on GitHub the group is the PR, its head sha and the run id, so
# it never holds a pending run that a newer one could replace: a replaced
# run is cancelled with no `Code Review (codex)` check-run, and a ruleset
# requiring that context then refuses the merge (go-quicraft #683). Twins
# are serialized by the guard's twin wait instead, and a left-behind head
# ends skip=stale. v5.10.10: the twins are the runs of the same PR (by
# run-name) on the head, never another PR's run on the same sha. (v5.9.4
# had one group per PR on GitHub.) On Gitea the
# group stays
# v5.3's, the PR and its head sha: a twin on the same sha waits for the
# review in flight and its guard ends skip=reviewed, and Gitea cancels
# the replaced head's runs on the push.
# v5.12.2: one group per PR and head on both forges, as on Gitea: one
# review runs, one waits, and a newer waiting run replaces an older one.
# The required context is the gate (v5.11.0), so a replaced review run
# leaves no missing required check; its run's gate is replaced too.
# v5.13.0: on GitHub a `labeled` event whose label requests no review
# (it runs the gate steps only) is in a group of its own per PR and head,
# `code-review-gate-codex-<pr>-<sha>`, so it never replaces a pending
# requested review in the review's group (v5.9.4's hazard); every other
# event keeps v5.12.2's group. Never cancel-in-progress: a codex job is
# the head's required context. v5.15.2: a removal other than
# `needs-owner` (gate steps only) joins the gate-codex group too.
# v5.18.0: every event that starts no round (all but ready_for_review
# and the `code-review` label) is in the gate-codex group, so none of
# them replaces a pending requested review.
#
# [review-opencode (job level, moved for size)]
# v5.11.1 (Tenant Agent m2669): NO_REVIEW_PATHS is docs and CI config
# only: docs/, *.md, .github/, .gitea/, changelog.d/.
# v5.11.0 (2026-11-13, ruling 589; go-qrdb #1572 merged with
# no review): THE REQUIRED CHECK IS A GATE. The ruleset requires
# `Code Review (codex)`, and a job its `if:` skips reports success, so a PR
# without `code-review` and `task:ready` passed it unreviewed. The review
# job is now `Codex review`; this job carries the required name, always
# runs (no `if:` can skip it; v5.12.9: but the shared condition, and then
# it carries another name), and passes only when
#   (a) no file the PR changes, base commit to head, is code (NON_CODE_PATHS), or
#   (b) an allowlisted login other than the PR's author (REVIEW_APPROVERS,
#       $REVIEWER first) approved THIS HEAD, and no allowlisted login's
#       latest decisive review, read across every head, is REQUEST_CHANGES
#       (v5.16.0, ruling 590; approval_of). A change request stands on
#       every later head until the same login approves a later head or the
#       review is dismissed; a dismissed approval never counts.
# Anything else fails, the label missing included: no approval, a
# REQUEST_CHANGES, an approval of another head, a fork head, an unreadable
# API, a change list the forge truncates. v5.12.6: a run whose head is
# not approved while a twin's `Codex review` of it is queued or in flight
# fails at once; the twin's gate reads that review's verdict, and on a
# pass re-runs the gate of every newer run on the head that ended red
# (v5.12.7: GitHub reads the context from the newest suite).
#
# [gate (job level, moved for size)]
# v5.12.7 (Codex's P1 on go-xkms #2327): THE TWIN HANDOFF REACHES THE
# NEWEST SUITE. GitHub reads a required context from the newest check
# suite of the workflow on the head, not from the newest check-run: a
# newer run cancelled with no `Code Review (codex)` check left the
# context "expected" over older green ones (go-quicraft #683, v5.9.7).
# So when a newer run's gate failed at once on this run's review in
# flight (an unrelated label's run, its own review skipped), this
# gate's pass is in the older suite and the head stays red. After a
# pass here, every newer run of this PR on the head whose gate ended
# failure or cancelled has that gate re-run: the re-run is in the
# newest suite and reads the verdict again (it keeps its run's needs,
# so a failed review or a hold still fails it). Only the gate job is
# re-run, never a review. Best effort: an API error is a warning, and
# the head stays red (fail closed), never green. The re-run joins the
# gate's group, so it may cancel this job as it ends.
# v5.12.11 (header, ruling 1079; Codex's P1 on go-trusted-platform
# #2227): a newer run still in progress is polled until it ends, then
# its red gate is re-run; past the bound the step fails, never warns.
#
# [gate (job level, moved for size)]
# v5.12.9 (header): the required name only when this job runs. A job
# its `if:` skips reports success, and a skipped `Code Review (codex)`
# would pass the required check unreviewed (v5.11.0). The name is the
# gate's `if:` without always(), so a skipped gate posts `Code Review
# (not requested)`, never the required context.
# jobs.<id>.name reads github, needs, strategy, matrix, vars and inputs
# only: the condition reads github alone.
# v5.12.10 (header): the gate runs on EVERY non-draft event, an
# unrelated label (dept:*, ci:full, task:in-progress) and the hold
# (needs-owner) included, so every non-draft suite
# carries `Code Review (codex)`. With scope and review skipped it reads
# the standing verdict: an approved head passes, a twin's review in
# flight fails at once (that twin's handoff re-runs it), a hold fails.
# v5.13.0 (header): on GitHub a fork head only; for a head in this
# repository the codex job carries `Code Review (codex)`, and this job,
# skipped, is `Code Review (not requested)`, never the required name.
# v5.14.0 (header): never on merge_group, where the `queue` job carries
# the required name; a merge_group event has no pull_request, so the
# fork clause alone would read it as a fork head.
#
# [queue (job level, moved for size)]
# v5.19.0 (header): `Code Review (codex)` while the probe reads the codex
# runner absent. The name is the `if:` without !cancelled() (the gate's
# pattern), so a skipped job never carries the required name. It passes
# on $REVIEWER's approval of the head, and on a sensitive path on the
# Tenant's approval of the head as well. No concurrency group: a re-run
# never cancels a newer run's check.
# v5.20.0 (B2): on the Claude route the hosted gate carries `Code Review (codex)` with the gate's rules; this
# job only starts the Claude review of a head the shared scope reader (the scope job) says needs one.
#
```

## Inline notes moved out of the workflow in v5.21.0

Comment paragraphs moved out of code-review.yml v5.21.0, verbatim, by job and step, in file order.

```text
# [(top) / (top)]
# v5.21.0 (owner ruling 2029): NOT CODE is never sent to a model (CI, gitleaks, govulncheck and InfoSec's guard
# still check it). cr_split, per changed path, first rule that applies: 1. a symlink, a submodule pointer or a
# path in neither tree: CODE; 2. a source suffix (src in cr_split): CODE wherever it lives and whatever it is
# called, except the template suites by name; a generated file (*.pb.go, dist/, *.map) is not code only on a
# generated_verified pattern whose check is green at the head (cr_gen_re); a data file under a source tree
# (pkg|internal|cmd|sdk|api|src|web|app/) is CODE; 3. a shell script: CODE unless under .github/ or scripts/ci-*;
# 4. NON_CODE_PATHS or review_not_code_paths: not code, but a dependency file (deps) is held for the Tenant App
# unless cr_facts passed it; 5. anything else: CODE. Filename rules are anchored to the whole basename.
#
# [(top) / (top)]
# cr_not_code_re BASE HDR... -> NON_CODE_PATHS|^(x)$ for the BASE commit's .github/ci-template-data.json
# review_not_code_paths (anchored extended regexes). It FAILS CLOSED to `^$` (every file code) on an entry not
# anchored, invalid or matching a generic path, or an answer but 200 or 404.
# cr_facts FILES BASE HEAD HDR... -> {modes: {path: {base, head}}, deps: {path: pass|hold}}, or null (not GitHub,
# a tree unread or truncated). deps: a modified go.mod passes when only require versions of the same modules
# change, to a release version or one of ours; go.sum when it adds no module, no foreign pseudo-version and no
# changed hash; package.json when only existing versions change, to exact, ^ or ~ versions. Every other
# dependency file (package-lock.json, yarn.lock, Cargo.lock ...) is held.
# cr_gen_re BASE HEAD HDR... -> the BASE generated_verified patterns whose named check is green at HEAD, or ''.
# cr_split FILES RE FACTS GEN -> {code, not, hold}: with any code file, held entries are code AND listed in hold.
# cr_held FILES BASE HEAD HDR... exports CR_HELD (hold) for cr_sensitive: a mixed head needs the Tenant App too.
#
# [(top) / (top)]
# v5.14.7: the approver of a config-only PR's head (jq, input {pr, reviews: <every review>, head: <sha>}, output
# a login or ""): per reviewer, the latest decisive (APPROVED or CHANGES_REQUESTED), not dismissed review whose
# commit is the head; "" when any allow-listed approver's or $REVIEWER's requests changes, else the first
# allow-listed approver, not the PR's author nor $REVIEWER, whose is APPROVED.
#
# [(top) / (top)]
# v5.14.6: THE SECURITY PATHS (model-usage.md §4, Review tiers), from security-review.md §1: one entry per
# line, `<repository name> <path>`. The repository is a name (go-xkms) or `*` for every repository; the
# path is a directory prefix when it ends in `/`, `**` for every path of the repository, else one file.
# v5.21.0 (ruling 2029 (d)): a head with a CODE file (old or new name) here is a deep review (REVIEW_TIER);
# nothing else is. Change it with security-review.md §1. Every review engine reads it and REVIEW_TIER from
# the base branch's workflow, never a copy and never the PR head's.
#
# [(top) / (top)]
# v5.21.0: THE REVIEW TIER (jq; input {labels, files: the CODE files (cr_split .code) or null when unread, repo};
# output {tier, rule}): unread: complex; a code path on DEEP_REVIEW_PATHS: deep; a model:/effort: label:
# labelled; REVIEW_LARGE_FILES code files or more: complex; else default. A malformed DEEP_REVIEW_PATHS errors.
#
# [(top) / (top)]
# v5.17.0 (owner ruling 1856): THE CODEX-UNAVAILABLE FALLBACK IS THE CLAUDE REVIEW (phase 1). The codex
# job's error step writes the codex-review:unavailable marker and dispatches code-review-claude.yml; no
# GPU verdict stands in.
# Root's (0711: uid 1000 may pass through to its codex-home/, never list):
# the token header, the prompt, the findings, the log of errors, all 0600.
# Outside the checkout, so nothing here can be mistaken for the change.
#
# [(top) / (top)]
# v5.20.1 (N2, N3): cr_fallback HEAD DEFAULT_BRANCH -> {fallback, notes}, the one reader of Claude's fallback marker (the
# route, norunner, code-review-claude.yml). It counts only unedited, as github-actions[bot]'s `<!-- review-fallback head=HEAD
# to=codex run=ID -->`, ID being a workflow_dispatch run of the default branch's code-review-claude.yml for this PR and HEAD,
# created before the comment and not completed before it (any workflow can post as github-actions[bot]; the run binds it).
# Any other is ignored and named in notes. Exits 1 when a comment page or a run is unread. The token goes in a 0600
# header file in the working directory, removed after, never on a command line.
#
# [(top) / (top)]
# v5.14.5 (owner decision 12-02): THE TRUE CAUSE OF NO APPROVAL. skip_cause names a guard skip= reason (GUARD_SKIP) as
# the action that clears it, never a label the PR already carries; both gates and, v5.20.1, the guard's status step.
# v5.21.0 (guard 6): THE COMMIT STATUS `Code Review` (review, gate, queue and norunner jobs, the job token,
# statuses: write), only under REVIEW_GATE=status: success when the head or queue commit passes, else pending.
# The status is then the gate: a designed failure ends the step with a notice (the sensitive-path exit aside).
#
# [scope / Is the change CI/SDLC-only and inside InfoSec's guard?]
# Owner ruling 443 review skip, InfoSec guard Y-1 to Y-8 and Y-10. It reads the
# event data and the pull request through the API only (no checkout). Any
# failed rule, error, missing datum or limit gives skip=false (a normal review
# round). It prints one line per failed rule and path, never file contents.
#
# [runner / Choose the reviewer, model, effort and account]
# Absent: in this workflow's runs (the only one with `codex` jobs) a
# codex job has waited NO_RUNNER_AFTER s or more with no runner, AND no
# codex job is in progress on a runner or started or ended on one in
# that time. Bounds: 2 pages of 100 runs per active status, 2 pages of
# runs completed in 90 min (only those updated in the window opened),
# 60 job reads, 20 s a call, 150 s in all.
#
# [review / Is the change CI/SDLC-only and inside InfoSec's guard?]
# Owner ruling 443 review skip, InfoSec guard Y-1 to Y-8 and Y-10. It reads the
# event data and the pull request through the API only (no checkout). Any
# failed rule, error, missing datum or limit gives skip=false (a normal review
# round). It prints one line per failed rule and path, never file contents.
#
# [review / Check the container, the request, the head and any standing verdict]
# THE LOCK WAITS IN THE JOB'S BUDGET (v5.12.5, Tenant Agent ruling
# 1012). JOB_BUDGET is the review job's timeout-minutes in seconds.
# lock_wait NEED prints the seconds a flock on the review lock may
# wait: the budget left since $WORK/job-start, less the NEED seconds
# the job still uses once it holds the lock. No time left: die.
#
# [review / Check the container, the request, the head and any standing verdict]
# jq -e exits 1 for false; any other non-zero is an unreadable body.
# TWIN ORDER (v5.10.9): run $id comes first when its codex job
# is in progress and (started_at, run id) sorts before
# ($my_start, this run id). A start the API does not give
# (null) sorts first: the run waits rather than review twice.
#
# [review / Check the container, the request, the head and any standing verdict]
# v5.14.6: THE REVIEW TIER (model-usage.md §4, Review tiers; REVIEW_TIER over
# DEEP_REVIEW_PATHS). codex's routing labels are the live labels, less
# agent: and model: under agent:opencode (those are the opencode job's).
# With none of model: or effort:, the tier reads every changed file of
# the PR from the API; a list not read in full is null, and REVIEW_TIER
# fails it closed to the deep tier. deep runs CODEX_DEEP_MODEL at high,
# complex the routed model at high; labelled and default run as routed.
#
# [review / Check the container, the request, the head and any standing verdict]
# FRESHNESS: codex holds no refresh token, so the access token must
# outlive the job (timeout-minutes). Only root refreshes the master,
# under the per-host review lock, never inside the codex run. If the
# refresh path does not renew it, fail closed: never run codex with
# an expiring token.
#
# [review / Fetch the first-party modules the change requires]
# get URL FILE -> the HTTP code; the body goes to FILE. Never dies.
# GitHub (v5.9.0): the API headers, and redirects followed over https
# (curl keeps the Authorization header to the API host only). This
# step reads only the base go.mod files through it: no module comes
# from a forge archive (v5.10.3). Further arguments go to curl.
#
# [review / Re-run a newer twin's failed gate on this head]
# Best effort: an API error is a warning and exit 0, so this run's
# pass stands; the newer gate then stays red (fail closed).
# v5.12.11: a newer run that never ends inside the bound is no
# warning: the step fails (exit 5), so the stuck newest suite is
# visible on this run too.
#
# [review / Re-run a newer twin's failed gate on this head]
# v5.12.11 (header, ruling 1079): a newer run still in progress is
# read again every HANDOFF_POLL_S seconds, for at most
# HANDOFF_WAIT_S seconds over the whole step: 300 s inside the
# gate's 600 s (timeout-minutes 10), which leaves the first step
# and the retried API calls the rest. Only the tests set them.
#
# [review-opencode / Check the token, the request, the head, any standing verdict and the model]
# The one way anything runs as uid 1000 (v5.2.2). env -i: no token,
# no GITHUB_*, no runner variable reaches it. XDG_CONFIG_HOME and
# $HOME/.opencode are root-owned and empty (the run step), so the
# only config opencode loads is OPENCODE_CONFIG, root's. The egress
# proxy passes through as in the codex job; NO_PROXY does not.
#
# [review-opencode / Prepare the reviewer's config, the change and the prompt]
# UNTRUSTED MODEL, UNTRUSTED HEAD. opencode runs as uid 1000 (as_reviewer)
# only after every separation below is checked, and its output reaches
# only root-owned files under ::stop-commands::. opencode exits 0 when the
# model stops talking, so a run that ends with no marked body is resumed
# ONCE with `--continue` (same session, context kept).
#
# [gate / Re-run a newer twin's failed gate on this head]
# Best effort: an API error is a warning and exit 0, so this run's
# pass stands; the newer gate then stays red (fail closed).
# v5.12.11: a newer run that never ends inside the bound is no
# warning: the step fails (exit 5), so the stuck newest suite is
# visible on this run too.
#
# [gate / Re-run a newer twin's failed gate on this head]
# v5.12.11 (header, ruling 1079): a newer run still in progress is
# read again every HANDOFF_POLL_S seconds, for at most
# HANDOFF_WAIT_S seconds over the whole step: 300 s inside the
# gate's 600 s (timeout-minutes 10), which leaves the first step
# and the retried API calls the rest. Only the tests set them.
#
# [gate / Re-run a newer twin's failed gate on this head]
# v5.20.3 (ruling 1900, no silent failure): the review-status:codex comment, out of the review job, which later
# checks out the head: this job checks out nothing and holds pull-requests: write alone. It reads the review job's
# outputs and runs whatever that job's result, so a guard skip=, a failed or a cancelled review is said on the PR in
# the one comment (edited in place; the same text on the same head is not rewritten).
#
# [queue / Require an allowlisted approval of the queued PR's head]
# v5.14.2 (P1-b): THE ORDINARY GATE'S ATTEMPT AND LINEAGE
# CHECKS. The reviews endpoint alone let a requested re-review still
# running, or one that failed or was cancelled with no verdict,
# leave this check green on the older approval. The helpers below
# are both gates' own, verbatim; this job's runs stay hosted.
#
# [queue / Require an allowlisted approval of the queued PR's head]
# v5.16.0: the Codex checks (a non-empty body, no review of the head
# live or failed since, the lineage) hold when the deciding approval
# is $REVIEWER's. Another allowlisted login's approval fails on a
# live review only: a failed or cancelled review does not void it
# (Codex unavailable, ruling 590), and it is never carried.
```

## Inline notes moved out of this repository's workflow in v5.21.0

Comment paragraphs moved out of this repository's code-review.yml v5.21.0, verbatim, by job and step, in file order.

```text
# [(top) / (top)]
# v5.14.7: an added or removed workflow line (not a comment; letter case ignored) matching InfoSec's Y-5
# (triggers, `on:` filter keys, schedules, anchors, aliases) or Y-6 (secrets, permissions, statuses, write
# scopes, id-token, environment:) takes a config-only PR to review; so does a `- item` under such a key or none.
# LOCAL (go-quicraft): environment and cron match when the key is single- or double-quoted too
# (`"environment": production`), as the trigger keys' optional character around them already does.
#
# [review / Check the container, the request, the head and any standing verdict]
# LOCAL (security): the header stays for the reuse branch's gha()
# calls; the EXIT trap set where it is written removes it.
# A twin that waited ends on the first twin's verdict, before any
# route or label case: its approval ends skip=reviewed, its
# rejection fails, and only no verdict asks for a re-run. Too little
# of this job's budget is left to review after a wait.
#
# [review / Check the container, the request, the head and any standing verdict]
# LOCAL (security): P1 "Bind reused approvals to the change
# reviewed against the target base" and P1 "Approval reuse omits
# the context half of the review key". The standing approval is
# reused only when its verdict marker's patch= and ctx= are the
# review key of the change into this event's base, computed as
# below (both empty only where no diff can be read: Gitea, or a
# diff over GitHub's limit, which the gate then refuses); a
# marker with no ctx= does not match. Otherwise (a retarget to
# another base) codex reviews again. P1 "Re-adding code-review
# cannot recover the gate after a failed re-review": nor is it
# reused when a `Codex review` job of this workflow's runs for
# this PR on the head (the gate's history check) failed, was
# cancelled or timed out after the approval was submitted; codex
# then reviews again, never carried, and posts a fresh verdict.
#
# [review / Require a Codex approval of the head, or a no-review change]
# LOCAL (security): P1 "Fail closed when fetching a review-history
# page fails". Every caller runs get_all under `|| fail`, which
# turns errexit off inside it, so a page that get failed would
# end the loop with the pages read so far (an approval passing
# over a newer rejection on the unread page). Each page fetch
# fails the step, and a count that is not a number fails it
# rather than ending the loop, as api_all does.
#
# [review / Require a Codex approval of the head, or a no-review change]
# LOCAL (security): P1 "Preserve the live-base guard in the new
# required gate" and P1 "The no-review exit bypasses the live-base
# guard". Checked before the exemption is granted, since the change
# above is classified against the event's base, and again after
# the twin read: nothing passes past a review job its guard ended red
# on a retarget, nor unless the live PR still has the event's base
# ref and head. P1 "Allow ordinary base-branch advancement without
# failing the gate": the live base sha follows the target branch's
# tip, so only the base ref is compared; $BASE_SHA stays the pin of
# the classified diff.
#
# [review / Require a Codex approval of the head, or a no-review change]
# LOCAL (security): P1 "Preserve failed re-reviews in the required
# gate". A review this run requested (the guard's again path) that
# failed or was cancelled never lets an older approval of the head
# pass; a skipped review job (no review requested) still reads it.
# v5.14.5: held by the template's REVIEW_RESULT case below (v5.12.1
# failure, v5.12.12 cancelled), which runs before any pass and names
# the guard's skip= cause; an earlier copy here pre-empted that cause.
#
# [review / Require a Codex approval of the head, or a no-review change]
# LOCAL (security): P1 "Keep the gate closed while a requested
# re-review is outstanding". An effort or model label on an
# approved head requests a fresh review (the guard's `again` path);
# a title edit or unrelated label that starts another run while
# that review is queued or running skips this run's review job.
# An older approval does not pass while a twin's `Codex review`
# job is queued or in progress on the head: fail at once, whatever
# the standing verdict; that run's gate posts the head's check.
#
# [review / Require a Codex approval of the head, or a no-review change]
# LOCAL (security): P1 "Preserve failed re-reviews across subsequent
# workflow runs". A review an earlier run requested (an effort or
# model label on an approved head) that failed, was cancelled or
# timed out keeps the older approval from passing in every later
# run: one whose review job was skipped or ended at a benign guard
# exit, and after the twin read above. Every completed `Codex review`
# job of this workflow's runs for this PR on the head counts, not
# only the latest, since a later benign exit (skip=reviewed) ends
# success without reviewing. A new approval submitted after the
# failure clears it. P1 "Bind reused approvals to the change
# reviewed against the target base": the approval counts only when
# its verdict marker's patch= is the patch id of the change into the
# event's base ($BASE_SHA...$EVENT_SHA, `git patch-id --verbatim`,
# the review job's key), so an approval into another base (a
# retarget) never passes for a different change. GitHub only: Gitea
# keys reviews by head and is retired for this repository.
#
# [review / Require a Codex approval of the head, or a no-review change]
# P1 "Scope historical failed review jobs to the same pull
# request" and P1 "Grant the gate token permission to read check
# runs": the history is read through the Actions API this job
# may read (actions: read), from this workflow's runs ($wf, read
# by the twin read above) on the head that belong to this PR,
# by its pull_requests or by its run-name, the PR number the
# twin read matches; a run of another PR with the same head is
# not this PR's.
#
# [gate / Require a Codex approval of the head, or a no-review change]
# LOCAL (security): P1 "Fail closed when fetching a review-history
# page fails". Every caller runs get_all under `|| fail`, which
# turns errexit off inside it, so a page that get failed would
# end the loop with the pages read so far (an approval passing
# over a newer rejection on the unread page). Each page fetch
# fails the step, and a count that is not a number fails it
# rather than ending the loop, as api_all does.
#
# [gate / Require a Codex approval of the head, or a no-review change]
# LOCAL (security): P1 "Preserve the live-base guard in the new
# required gate" and P1 "The no-review exit bypasses the live-base
# guard". Checked before the exemption is granted, since the change
# above is classified against the event's base, and again after
# the twin read: nothing passes past a review job its guard ended red
# on a retarget, nor unless the live PR still has the event's base
# ref and head. P1 "Allow ordinary base-branch advancement without
# failing the gate": the live base sha follows the target branch's
# tip, so only the base ref is compared; $BASE_SHA stays the pin of
# the classified diff.
#
# [gate / Require a Codex approval of the head, or a no-review change]
# LOCAL (security): P1 "Preserve failed re-reviews in the required
# gate". A review this run requested (the guard's again path) that
# failed or was cancelled never lets an older approval of the head
# pass; a skipped review job (no review requested) still reads it.
# v5.14.5: held by the template's REVIEW_RESULT case below (v5.12.1
# failure, v5.12.12 cancelled), which runs before any pass and names
# the guard's skip= cause; an earlier copy here pre-empted that cause.
#
# [gate / Require a Codex approval of the head, or a no-review change]
# LOCAL (security): P1 "Keep the gate closed while a requested
# re-review is outstanding". An effort or model label on an
# approved head requests a fresh review (the guard's `again` path);
# a title edit or unrelated label that starts another run while
# that review is queued or running skips this run's review job.
# An older approval does not pass while a twin's `Codex review`
# job is queued or in progress on the head: fail at once, whatever
# the standing verdict; that run's gate posts the head's check.
#
# [gate / Require a Codex approval of the head, or a no-review change]
# LOCAL (security): P1 "Preserve failed re-reviews across subsequent
# workflow runs". A review an earlier run requested (an effort or
# model label on an approved head) that failed, was cancelled or
# timed out keeps the older approval from passing in every later
# run: one whose review job was skipped or ended at a benign guard
# exit, and after the twin read above. Every completed `Codex review`
# job of this workflow's runs for this PR on the head counts, not
# only the latest, since a later benign exit (skip=reviewed) ends
# success without reviewing. A new approval submitted after the
# failure clears it. P1 "Bind reused approvals to the change
# reviewed against the target base": the approval counts only when
# its verdict marker's patch= is the patch id of the change into the
# event's base ($BASE_SHA...$EVENT_SHA, `git patch-id --verbatim`,
# the review job's key), so an approval into another base (a
# retarget) never passes for a different change. GitHub only: Gitea
# keys reviews by head and is retired for this repository.
#
# [gate / Require a Codex approval of the head, or a no-review change]
# P1 "Scope historical failed review jobs to the same pull
# request" and P1 "Grant the gate token permission to read check
# runs": the history is read through the Actions API this job
# may read (actions: read), from this workflow's runs ($wf, read
# by the twin read above) on the head that belong to this PR,
# by its pull_requests or by its run-name, the PR number the
# twin read matches; a run of another PR with the same head is
# not this PR's.
```

## Notes moved out of the workflow in v5.22.0

To keep `code-review.yml` under its size budget, v5.22.0 replaced the comments below with their first line and
the line `(older notes: the version entries in CHANGELOG-code-review.md)`. Each is as it stood in the workflow,
under the version that introduced it, oldest first; a comment that stood in several jobs is listed once.

```text
  # v5.10.9: the event's base COMMIT. The review key's diff, the deps step's
  # base go.mod files and codex's diff all start from its merge base with
  # $EVENT_SHA, so they read one change.

  # v5.10.10 (Tenant Agent m2369, ruling 422): a round started on
  # the owner-resume label records which addition it consumed, so the
  # guard never takes that addition as fresh evidence again, even if
  # the label does not come off below.

  # v5.12.1: InfoSec's guard as its own job, once per event, before the review and the gate; it reads the event
  # and the PR through the API, never the PR's code. CUSTOMIZE: PROTECTED, CI_FILE and GATE_JOB in the step.

  # v5.12.2: one gate per head. A newer event's gate cancels an older one,
  # which no longer holds a hosted runner in the twin wait; the newest
  # gate's check is the head's `Code Review (codex)`.

  # v5.12.8: a new head cancels the runs of this PR's older heads, never a
  # run on this head (header). It gates nothing and nothing needs it.

  # v5.12.11: the callers run get_all inside `|| fail`, where
  # errexit is off, so a failed page returns 3 here and never
  # ends the listing as if it were complete.

  # v5.12.11: the live PR's base must still be $BASE_REF, the base
  # this run's change and verdict belong to: a PR retargeted while
  # the run waited never passes on the old base's exempt diff or
  # approval. Read before the no-review list and again with the
  # hold labels.

  # v5.12.11, v5.14.4: the live PR's base and holds, read before the exemption exit and after the twin read;
  # `needs-owner`, the only hold, fails every pass, an exempt change too.

  # v5.12.11: the base again, and the labels as a list from the
  # live PR (never the event payload): a PR that answers no label
  # list fails closed, never reads as no hold.

  # v5.12.11: the run's status is read BEFORE its jobs, so a run
  # read as completed has final jobs; one still in progress is read
  # again (status, then jobs) until it ends or the bound expires.

  # v5.13.0: the job conditions, on this job's scope steps on GitHub and the scope job's outputs on Gitea; a
  # skipped guard skips every review step (GitHub's gate steps still run). Only `needs-owner` coming off reviews.

  # v5.13.0: in the codex job (a head in this repository on
  # GitHub) a twin's run may also wait for the codex runner or for
  # its job's concurrency group.

  # v5.13.0: a twin is also a codex job that may still review (not started, or its guard running or passed);
  # one with no review or at its own gate step reads the verdict itself.

  # v5.13.0: in a codex job (on the codex runner) the gate is a
  # step: the job is re-run only when that step failed, never one
  # whose review failed or was cancelled (a re-run reviews again).

  # v5.14.0 (header): THE MERGE QUEUE'S `Code Review (codex)`. merge_group
  # only; no review runs here. The queued PR's live state and its standing
  # $REVIEWER verdict on its head decide (v5.16.0: the allowlisted verdict,
  # approval_of); anything unread fails closed.

  # v5.14.4: that account's user id, and the committer GitHub records on every commit Dependabot makes: GitHub
  # itself (web-flow, commit.committer "GitHub" <noreply@github.com>, signed with GitHub's key, reason valid).
  # A commit signed with a user's key carries that user as committer.

  # v5.14.4: a Dependabot dependency update (DEPENDENCY_UPDATE), read from the live PR's author, its
  # commits and the API's file list, one page: a list of 100 files or more is no such update.

  # v5.14.4: a Dependabot dependency update, its author read again from the live PR, ends the same
  # way: the post step approves the head, saying why; Codex does not run.

  # v5.14.4 (owner decision 12-01): reviews are never parked. The
  # limit only keeps codex off an unchanged head: its verdict
  # stands, no label is set, and a pushed head is reviewed.

  # v5.14.4 (owner decision 12-01): the hand-on step is gone. No loop is
  # handed on and the workflow sets no label: a round-limit or
  # `needs-owner` stop is the guard's red verdict alone.

  # v5.14.4 (owner decision 12-01): a Dependabot dependency update
  # (DEPENDENCY_UPDATE over the live PR holds just read, its author
  # and commits, and this change's files) is a no-review change too;
  # anything else is reviewed.

  # v5.14.7: `unlabeled` too; only the removal of `needs-owner` starts a
  # review round (the guard's `if:`), the review the hold stopped; any
  # other removal runs the required gate alone (v5.15.2, go-xkms #2518).

  # v5.14.7 (ruling 443): THE CONFIG-ONLY CLASS (header). CUSTOMIZE the three regexes (extended, over a whole path
  # or login). CONFIG_ONLY_PATHS: CI and SDLC configuration, plus changelog entries; add the repository's workflow
  # testdata directory and each test that pins workflow text, by path (for example `test/ci/workflows/.+`).
  # CONFIG_ONLY_EXCLUDE (letter case ignored): paths that always take a Codex round even when CONFIG_ONLY_PATHS covers
  # them: review, automerge, release, publish, deploy (cd), signing and nightly workflows (InfoSec's PROTECTED and
  # PROTECTED_WORDS), composite actions, scripts a workflow runs, the commit signer registry, CODEOWNERS and release
  # configuration. CONFIG_ONLY_KEEP: workflows kept in the class although CONFIG_ONLY_EXCLUDE names them, and exempt
  # from CONFIG_ONLY_DENY. CONFIG_APPROVERS: who may add CONFIG_LABEL and approve (the owner, the Tenant Agent's App,
  # the Software department's App); an App may approve another App's config-only PR, never its own.

  # v5.14.7: an added or removed workflow line (not a comment; letter case ignored) matching InfoSec's Y-5
  # (triggers, `on:` filter keys, schedules, anchors, aliases) or Y-6 (secrets, permissions, statuses, write
  # scopes, id-token, environment:) takes a config-only PR to review; so does a `- item` under such a key or none.

  # v5.14.7: paths a change is never no-code for, though NON_CODE_PATHS covers them (letter case ignored; read with
  # CONFIG_ONLY_EXCLUDE): every workflow file, composite actions, workflow scripts, the signer registry, CODEOWNERS
  # and release configuration. A trusted author's change of one needs a review like code.

  # v5.14.7 (ruling 443): a config-only change whose head an
  # allow-listed approver approved (config_only) is a no-review
  # change too; anything unread is reviewed.

  # v5.14.7 ran it on an `unlabeled` event only when `needs-owner` came
  # off; since v5.15.2 (go-xkms #2518) every removal keeps the required
  # check here.

  # v5.15.0: the local model's fallback approval (cr_gpu,
  # HEAD_APPROVAL_JQ, v5.19.0 B4) is not Codex's: Codex reviews
  # the head; if Codex is unavailable, Claude does (v5.17.0).

  # v5.16.0 (owner ruling 590): the logins, besides REVIEWER, whose approval of the head passes the gates
  # (comma-separated; approval_of): vars.REVIEW_APPROVERS, else the owner, the Codex review App, the Tenant
  # Agent's App and the Software department's App. Empty on Gitea, where REVIEWER alone approves.

  # v5.16.0 (owner ruling 590, sdlc.md): THE APPROVAL READER, verbatim
  # in both gates and the queue job. approval_of prints, as JSON,
  # what decides head $2 among the reviews $1 of a PR authored by $3
  # whose changed paths are $4 (JSON; null when not read in full, which
  # is sensitive). v5.19.0: cr_head_approval decides. An author unread fails.

  # v5.16.0 (owner ruling 590): the allowlisted verdict on this head
  # (approval_of), the author read from the live PR holds just read.

  # v5.17.0 (B4): THE GPU COMMENT (jq; input every review; $u reviewer, $s head; output {} or {h, v, t, body, at,
  # spent}): $u's latest opencode-review comment on $s; spent when a GPU-verdict review on $s was dismissed since.

  # v5.17.0 (owner ruling 1856; B4): no approval stands in for Codex.
  # The v5.15.0 fallback-approved path (a GPU approval standing while
  # Codex was unavailable) is gone; the caller ends red and the error
  # step dispatches the Claude review.

  # v5.17.0 (owner order 12-05 (5)): seconds and, best effort, the
  # total codex prints after "tokens used" (digits only), per pass.

  # v5.17.0: THE CHUNK SIZE: 192 KiB of diff and 16 KiB of paths fit one 262144-token slot; a larger change is
  # reviewed in chunks of whole files by directory (a larger file in pieces), then summarised.

  # v5.17.0 (owner order 12-05 (5)): ONE USAGE LINE per review, to the
  # job summary and to the review-usage artifact. Empty = not reported.

  # v5.17.0 (owner order 12-05 (4)): a binary file is named in the
  # review as unread and makes the PR security-sensitive; THE PATH TIER
  # is REVIEW_TIER over every path, old and new, with no labels.

  # v5.17.0 (owner order 12-05 (4)): each chunk, then a summarising
  # pass over every chunk's verdict and body (each cut to its share,
  # written by root). APPROVE only when every chunk and the summary
  # approve; any REQUEST_CHANGES rejects; else none.

  # v5.17.0: the Claude review is code-review-claude.yml (workflow_dispatch, default branch), started by the codex
  # job's error step; the Claude token stays on the host, never in this file (which also runs on merge_group).

  # v5.18.0, v5.21.0: A ROUND STARTS on a push, an open or reopen, ready, or `code-review` added; no other label
  # event. One round per head, on a green settled head (below); code-review-on-ci.yml's re-run covers a head pushed
  # while CI ran.

  # v5.19.0 (header): the codex runner probe. Its output picks the job that
  # carries `Code Review (codex)`: the codex job (present) or `norunner`
  # (absent). A failed read or a bound reached reads present.

  # v5.19.0 (B1, B2): every changed path, counted against the live
  # PR's changed_files (cr_paths: a list not read in full is null,
  # sensitive), for the Tenant's part of the decision.

  # v5.20.0 (ruling 1900, no silent failure): cr_notice KEY TEXT [edit-only]: one github-actions[bot] comment per PR and
  # KEY (<!-- review-status:KEY -->), edited in place, `@` defused; the text goes to the step summary too. Never fails;

  # v5.20.0: THE ROUTE (REVIEW_ROUTE_JQ). Never fails: an unread PR or timeline trusts no
  # label. Pages are cut to what the route reads and passed in files, never as arguments.

  # v5.20.0: the route for the reader (CLAUDE_FLOOR_JQ: no label lowers a deep, complex or sensitive change);
  # code-review-claude.yml recomputes it and never reads this line.

  # v5.20.4: $REVIEWER's change request on an older head is no bar here (its round re-reviews
  # the head); one on this head, or any other approver's, stands until approved or dismissed.

  # v5.21.0 (Tenant order, guard 4): the Codex default model, pinned, and the models model-usage.md §4 lists as
  # used. A round whose routed model is not on CODEX_MODELS is Claude's, with a notice; CODEX_DEEP_MODEL off the
  # deep tier is replaced by CODEX_DEFAULT_MODEL.

  # v5.21.0 (guards 2, 5, 7): this repository's daily Codex token budget (unset is zero: every round is Claude's),
  # summed from its own round artifacts. REVIEW_GATE=status (guard 6): designed exits end in success.

  # v5.21.0 (ruling 2029): every page, split into code and not code (NOT_CODE_SH); no code file is code=false.
  # sensitive: a not-code file on REVIEWED_PATHS or CONFIG_ONLY_EXCLUDE (a head of only such files is held
  # for InfoSec's guard or an allowlisted approval, never approved by the workflow).

  # v5.21.0 (guard 6): a designed exit (SKIP MESSAGE) ends red, or with a notice under REVIEW_GATE=status,
  # where the commit status `Code Review` is the gate.

  # v5.21.0 (guards 2, 7): THE DAILY RECORD: this repository's artifacts review-round-<UTC day>-<codex|handoff|hold>-
  # <tier>-<tokens>-<run>-<attempt>[-pr<N>] (listed, not downloaded), plus this runner's rounds not uploaded yet
  # ($CODEX_MASTER/review-pending/<repo>-<day>: "<run>-<attempt> <tier> <tokens>").

  # v5.21.0 (ruling 2029 (b)): a trusted head (TRUSTED_PR) with no code file gets no round; on a green CI Gate the
  # post step approves it and sets the status. One on REVIEWED_PATHS or CONFIG_ONLY_EXCLUDE outside InfoSec's guard
  # waits (skip=infosec-hold); a fork's or an untrusted author's head is reviewed.

  # v5.21.0 (Tenant): on GitHub a head that changes code is reviewed with no label; labels may ask for a
  # round earlier or pick a model, never be required. Gitea keeps code-review and task:ready.

  # v5.21.0 (ruling 2029 (c)): the tier reads the CODE files only; the not-code names go to $WORK/notcode,
  # which the review leaves out of what codex is told to read.

  # v5.21.0 (ruling 2029 (d), guard 4): CODEX_DEEP_MODEL only on the deep tier; a model off CODEX_MODELS
  # is never run (handed to Claude once the head is green, below).

  # v5.21.0 (Tenant order, guard 1): ONE ROUND PER HEAD. A Codex or Claude verdict of $REVIEWER on this sha,
  # standing or dismissed, is its round: no label or re-run starts another (a local model's is not one).

  # v5.21.0 (guards 4, 5): no Codex call on a model off CODEX_MODELS, nor after a usage-limit refusal
  # today: the round is Claude's, with a notice; never failed, never queued. The daily budget (guard 2)
  # is checked in the review step, under the lock its Codex call runs in.

  # v5.21.0 (guard 4): THE DAILY CODEX BUDGET, per repository: today's (UTC) Codex tokens (rounds_today) against
  # REVIEW_CODEX_DAILY_TOKENS; unset, not a count, reached or unread: Claude, with a notice. The check and the call
  # hold the repository's lock on the runner, and the tokens are recorded before it goes.

  # v5.21.0 (owner ruling 2029 (c)): the not-code files ($WORK/notcode, from the guard) are left out of
  # what codex is told to read: the diff command carries pathspec exclusions and the file list is code.

  # v5.21.0 (Tenant order (2), (7); 21:18Z (A), (D)): THE ROUND'S RECORD, an artifact whose name carries it
  # (rounds_today reads the names), and the repository's daily summary line, in the log and the job summary.

  # v5.21.0 (ruling 2029): a head with no code file (NOT_CODE_SH) in this repository is exempt; one
  # touching REVIEWED_PATHS or CONFIG_ONLY_EXCLUDE, from a fork or an untrusted author, needs an allowlisted approval.

  # v5.21.0 (Tenant): a head that changes code is reviewed whatever its branch name or labels; whether it
  # names a SPEC row is ruling 2021's Row check, never a reason to refuse it here.
```
