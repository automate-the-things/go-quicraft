# code-review.yml changelog

What each version of `code-review.yml` changed, newest first. This file ships
with the workflow and sits beside it, in the template and in a repository's
`.github/workflows/`. The template suites under `testdata/` read it there, so a
repository that runs them copies it with the workflow.

```text
# v5.26.3 (2027-01-01): A FEW CHANGED LINES IN A VERY LONG FILE CAN GET A
# VERDICT. The prompts asked for each changed file to be read in full, so a
# file of several thousand lines could stay on the "unread" list in every pass
# and the round ended with no verdict. (1) Every prompt now says once what
# "read" means: the file's whole difference, and the code around each change
# that is needed to judge it, not every line of a long file. (2) The prompt of
# a further pass carries the differences of its files, as data, up to 200000
# bytes in all. A file whose difference does not fit, or is not UTF-8 text, is
# named as not attached and never cut. A difference that git cannot make ends
# the step. A file still unread after the last pass ends the round with no
# verdict, as before. Comments were shortened to keep the file under its size
# limit; they state the same rules.
# v5.26.2 (2026-12-30): FOUR DEFECTS, three in how a waiting review ends; needs
# code-review-claude.yml v1.3.15. (1) same_patch(): when a rejection of another
# head stands and the diff of this head cannot be read (no answer, another
# status than 2xx, an empty or unusable diff, no base sha), the hosted gate
# fails. It read that as "no rejected patch" and could end green, waiting, on a
# patch that was rejected. With no such rejection it asks for no diff. (2) The
# job `Code Review (claude route)` ends green with a notice, not red, once it
# has started Claude's review; only `Code Review (codex)` is the required
# check. It stays red when it could not start one. (3) code-review-claude.yml
# v1.3.15: after a change request by Claude the finish job re-runs the hosted
# gate that ended green while it waited, so the required check turns red; its
# wait job takes the Claude route's job as proof of the round when that job is
# green as well as when it is red. (4) Both workflows cut a pull request text
# longer than 32 KB; the cut ended the step with `Broken pipe`, so such a head
# never got a Claude review.
# v5.26.1 (2026-12-30): Comments and log text only: the comments state
# technical reasons, and the version history is short here. No behaviour
# change.
# v5.26.0 (2026-12-30): SIX DEFECTS. (1) On GitHub `opened` and `reopened` run
# the codex job, as `synchronize` does. (2) code-review-on-ci.yml v1.1.4 also
# reads the hosted gate, which waits for CI Gate on a change with no code and
# has no guard step. (3) The guard writes the header file of the job's token
# before it reads CI Gate for a frontier review. (4) code-review-claude.yml
# v1.3.13: under REVIEW_GATE=status, while the commit status `Code Review` is
# not success, a Claude approval re-runs the whole run, a green one too. (5)
# The hosted gate's token has `checks: read`. (6) code-review-claude.yml
# v1.3.13: the not-code filter ends a section at every `diff --git ` header, a
# quoted one too, so a code file is never taken out of the diff unread. (7)
# code-review-claude.yml v1.3.13: a binary file the change only deletes is not
# an unread entry; an added or changed one is refused, and the reason names it.
# Tests: code-review-v5260-tests.py.
# v5.25.1 (2026-12-30): `CR_WAITING` is exported: shellcheck reported SC2034
# in a repository that runs actionlint with it. No behaviour change.
# v5.25.0 (2026-12-29): A HEAD THAT ONLY WAITS FOR ITS REVIEW DOES NOT END A
# HOSTED JOB RED. The gate job ends 0 with the notice "WAITING FOR A REVIEW,
# this is not an approval" when nobody has decided on the head: no review yet, a
# twin run reviews it, or this run's review job was cancelled. The merge stays
# blocked by the branch rule, which needs an approving review of the last push;
# a repository whose rule does not require one must not take this version.
# Still red: changes requested, an approval by a reviewer who is not listed or
# by the author, a sensitive path without the second approver's approval,
# needs-owner, the rejected patch pushed again, a failed review job of this run,
# a failed or cancelled scope job, an earlier approval beside a cancelled or live
# review, a guard skip that is a refusal, and every read error. The codex job,
# the queue job and Gitea are unchanged. Under REVIEW_GATE=status a waiting head
# keeps the status pending. The gate needs norunner. A label that starts no
# round starts a run with the gate alone. It needs code-review-claude.yml
# v1.3.12, which re-runs the hosted gate of a green run too when Claude approves
# the head.
# Tests: code-review-v5250-tests.py.
# v5.24.2 (2026-12-29): CLAUDE REVIEWS WITH OPUS 5.6. The default model, the
# floor for a deep change (CLAUDE_DEEP_MODEL) and the fallback route are
# claude-opus-5-6. The review host must allow the model before a repository
# takes this version. A model that REVIEW_ROUTES names still wins.
# code-review-claude.yml v1.3.11: the same default.
# v5.24.1 (2026-12-27): ONLY A P0 REQUESTS CHANGES BY DEFAULT. With
# REVIEW_BLOCKING unset the set is `P0`, not `P0 P1`: a round with no P0 posts
# APPROVED, lists its P1 findings in full and carries the line
# <!-- codex-review:tracked p1=<n> -->. A set that names P1 is still honored; a
# malformed one is still `P0 P1` (fail closed). A verdict posted before the
# change stands until its head moves or it is dismissed.
# code-review-claude.yml v1.3.10: the same default and the same tracked line.
# Tests: code-review-v5206-tests.py, code-review-v5220-tests.py,
# code-review-v5240-tests.py.
# v5.24.0 (2026-12-26): A SCOPED ROUND KEEPS ITS BASE. The verdict's marker
# carries base=<sha> and base_ref=<branch>. A second round is scoped only when
# the earlier verdict was against the same base branch and its base commit is an
# ancestor of today's; a marker without them, a retargeted pull request or a
# rewritten base is a full round, with a notice that says which. A P0 blocks
# wherever it is: only P1 to P3 outside the fix diff are follow-up. Both routes
# block on the same set, vars.REVIEW_BLOCKING.
# A SLOW NETWORK. The API reads ask for a compressed answer and may take 300 s
# each, but not run below 1000 B/s for 45 s; the jobs `scope` and `gate` have 25
# minutes for 10, the two steps that list the change's files 15 for 3, and the
# review job 87 for 75.
# code-review-claude.yml v1.3.9: the same base rule and blocking set, and a
# scoped round's diff holds only the paths the pull request itself changes.
# Tests: code-review-v5240-tests.py, code-review-v5220-tests.py.
# v5.23.1 (2026-12-26): the post step reads its count of codex passes in two
# lines, no longer as `A && B || C` (shellcheck SC2015). No behaviour change.
# v5.23.0 (2026-12-26): CODEX_REVIEW=off. With the repository or organization
# variable CODEX_REVIEW at exactly `off`, the probe job says codex_runner=absent
# at once: the route is claude, no `codex` job is made, and `Code Review
# (codex)` is the gate, whose rules are unchanged. Unset, or any other value: as
# v5.22.0. A probe job that fails itself leaves the route unset and still makes
# a codex job (it fails closed). Jobs queued before the variable is set stay
# queued.
# Tests: code-review-v5230-tests.py.
# v5.22.0 (2026-12-21): A SECOND ROUND IS SCOPED. When the reviewer's latest
# verdict on an earlier head lists findings of P0 to P2, left no file unread,
# and that head is an ancestor of this one, codex gets those findings and the
# fix diff only (REVIEW_SCOPE_JQ). It answers each finding FIXED, NOT FIXED or
# REGRESSED; the workflow, not the model, applies the scope. An open earlier
# finding, or a finding in the fix diff, counts; every other finding is listed
# under "Follow-up (not blocking)". The verdict marker carries scoped=<the
# earlier head>. A rebase or a forced push takes a full round. Tests:
# code-review-v5220-tests.py.
# v5.21.2 (2026-12-20): A FAILED CONTINUATION PASS KEEPS THE PASSES BEFORE IT.
# The merged findings of the earlier passes go to the verdict and the files
# the failed pass was given stay unread; with no blocking finding the round
# posts no verdict and fails, never an approval. findings_ok accepts exactly
# one JSON document. Tests: code-review-v5212-tests.py.
# v5.21.1 (2026-12-20): CONTINUATION PASSES REPEAT. Files codex leaves unread
# get another pass while the job has time and the last pass read at least one
# of its files. Findings are merged and de-duplicated; a path codex was not
# given never counts as unread. Tests: code-review-v5211-tests.py.
# v5.21.0 (2026-12-15): THE REVIEW GUARDS. Only code is sent to a model:
# NON_CODE_PATHS, extended per repository by review_not_code_paths in
# ci-template-data.json, lists what is not code; a generated file is code
# unless generated_verified names its pattern with a green regeneration check.
# A dependency change beyond a version change is held for the second approver.
# A head with no code file is approved once its CI Gate is green. One round
# per head, on a green CI Gate settled for REVIEW_STABLE_SECONDS;
# REVIEW_CODEX_DAILY_TOKENS bounds the day's use; a model off CODEX_MODELS, or
# a day after a usage-limit refusal, is Claude's round. The commit status
# `Code Review` is set, and code-review-on-ci.yml starts the round of a head
# that went green.
# Rule Y-6 of the workflow-change guard names statuses and write-all.
# Tests: code-review-v5210-tests.py.
# v5.20.8 (2026-12-15): EACH CODEX-UNAVAILABLE MARKER IS A NEW COMMENT, never
# an edited one, which code-review-claude.yml refuses. An ordinary error still
# edits the head's error comment.
# v5.20.7 (2026-12-14): CI GATE IS ITS NEWEST CHECK RUN ON THE HEAD. A re-run
# adds a check run and leaves the older one, so only the highest id is read.
# Tests: code-review-v5207-tests.py.
# v5.20.6 (2026-12-13): THE BLOCKING SET IS A REPOSITORY VARIABLE.
# REVIEW_BLOCKING names the priorities that request changes; unset it is `P0
# P1`, and a set without P0 or with an unknown token falls back to `P0 P1`.
# Tests: code-review-v5206-tests.py.
# v5.20.5 (2026-12-13): THE CODEX JOB RUNS ONLY ON A ROUND OR CARRY EVENT:
# ready_for_review, synchronize, `labeled` code-review and `unlabeled`
# needs-owner. Every other event runs the hosted scope job and gate alone.
# v5.20.4 (2026-12-12): ON THE CLAUDE ROUTE, A MOVED HEAD IS RE-REVIEWED. The
# reviewer's change request on an older head no longer refuses the new round;
# one on the current head, or any other approver's, still does.
# v5.20.3 (2026-12-10): THE CODEX STATUS COMMENT LEAVES THE JOB THAT CHECKS
# OUT THE HEAD. It moves to the API-only job review-status, which has no
# checkout and holds pull-requests: write alone.
# v5.20.2 (2026-12-10): A PULL REQUEST COMMENT NEEDS pull-requests: write.
# GitHub answers a job token with issues: write alone with HTTP 403, so the
# markers and status comments were lost.
# v5.20.1 (2026-12-09): THE REVIEW CONTROL IS HARDENED. CLAUDE_DEEP_MODEL is a
# literal, so no variable or label lowers it. cr_fallback is the one reader of
# Claude's fallback marker and refuses an edited one, or one not bound to a
# run of the default branch's code-review-claude.yml.
# v5.20.0 (2026-12-09): LABELS AND VARIABLES CHOOSE THE REVIEW, NO FILE
# CHANGE. The route step (REVIEW_ROUTE_JQ) reads `review:`, `model:`,
# `effort:`, `account:` and `agent:` labels set by a REVIEW_LABELERS account,
# within REVIEW_ROUTES; REVIEW_DEFAULT picks the reviewer with no label. The
# version history moved from the header to this file. Tests:
# code-review-v5200-tests.py.
# v5.19.0 (2026-12-09): NO CODEX RUNNER, NO ENDLESS QUEUE. A hosted probe
# reads the codex runner absent when a codex job has waited 600 s and none ran
# in that time; the codex job is then skipped and the hosted norunner job
# carries the required check. A sensitive path (SENSITIVE_PATHS,
# SENSITIVE_WORDS) also needs the second approver. Tests:
# code-review-v5190-tests.py.
# v5.18.0 (2026-12-06): REVIEW ONLY WHAT IS READY. A round starts when the
# pull request is marked ready for review or gets the `code-review` label. A
# push, an open, any other label and a label removal start none; the required
# check reads the standing verdict.
# v5.17.0 (2026-12-05): CODEX REVIEWS, CLAUDE IS ITS FALLBACK. No tier is
# decided by the local model and none of its verdicts is filed; with
# REVIEW_GPU on it only comments. While Codex is unavailable the error step
# starts code-review-claude.yml. Tests: testdata/code-review-v5170-tests.py,
# testdata/code-review-v5170p1-tests.py.
# v5.16.2 (2026-12-05): ONE SWITCH, REVIEW_GPU, TURNS THE LOCAL MODEL OFF. The
# review-opencode job runs only when the variable is `on` or `true`, so no job
# queues for a host that is down. Tests: code-review-v5162-tests.py.
# v5.16.1 (2026-12-05): THE FALLBACK FITS THE MODEL SERVER'S CONTEXT.
# FALLBACK_MAX_DIFF_BYTES is 196608 and FALLBACK_MAX_FILES_BYTES 16384; a
# change over the limits fails closed. Tests: code-review-v5161-tests.py.
# v5.16.0 (2026-12-05): ONE ALLOWLISTED APPROVAL OF THE HEAD IS ENOUGH, with
# no allowlisted REQUEST_CHANGES and a green CI Gate. REVIEW_APPROVERS lists
# the logins; before, the gates accepted only the reviewer's own account.
# Tests: code-review-v5160-tests.py.
# v5.15.2 (2026-12-04): EVERY LABEL REMOVAL KEEPS THE REQUIRED CHECK.
# A removal other than `needs-owner` skipped every job,
# so the newest check suite on the head had no `Code Review (codex)` and the
# head could not merge. The gate now runs. Tests: code-review-v5152-tests.py.
# v5.15.1 (2026-12-04): cancel-in-progress is an expression: false on
# merge_group, so a queue run is never cancelled, and true only on
# `synchronize`, so an event that keeps the head does not cancel its review.
# v5.15.0 (2026-12-04): THE LOCAL MODEL REVIEWS WHEN CODEX IS UNAVAILABLE, AND
# PRE-REVIEWS WHEN IT IS NOT. review-opencode runs on GitHub too; its Ollama
# address is OLLAMA_URL, from the runner environment or the repository
# variable. CODEX REVIEWS EVERY PR, the heads the local model approved
# included. NOT YET BUILT: a review after the merge of a change that merged on
# the fallback approval. (v5.17.0 took the fallback approval out.) Tests:
# code-review-v5150-tests.py.
# v5.14.8 (2026-12-02): v5.14.6 on top of v5.14.7, which shipped first. Tests:
# code-review-v5146-tests.py.
# v5.14.7 (2026-12-02): A CONFIG-ONLY CHANGE NEEDS NO CODEX ROUND, AND
# REMOVING `needs-owner` RESTARTS THE REVIEW. A change whose every path
# matches CONFIG_ONLY_PATHS and none of CONFIG_ONLY_EXCLUDE passes on the
# approval of a CONFIG_APPROVERS account. Tests: code-review-v5147-tests.py.
# v5.14.6 (2026-12-02): GPT-6.2 AND THE REVIEW TIER BY RULE. The default is
# gpt-6.2-sol at medium; REVIEW_TIER picks a deeper tier for a path on
# DEEP_REVIEW_PATHS and more effort for a large or unread change. Tests:
# code-review-v5146-tests.py.
# v5.14.5 (2026-12-02): FIVE ROUNDS, AND THE GATE NAMES THE TRUE CAUSE. An
# unchanged head with no approval after five rounds ends skip=round-limit; a
# moved head is a new round. The red gate says why no verdict stands. Tests:
# code-review-v5145-tests.py.
# v5.14.4 (2026-12-01): REVIEWS ARE NEVER PARKED, AND A DEPENDABOT DEPENDENCY
# UPDATE NEEDS NO ROUND. The workflow sets no label; `needs-owner` is the one
# hold. Tests: code-review-v5144-tests.py.
# v5.14.3 (2026-12-01): A REQUESTED REVIEW CANCELLED BEFORE ITS GUARD STARTED
# IS A FAILED ATTEMPT, so an earlier approval is not reused past it. Tests:
# code-review-v5143-tests.py.
# v5.14.2 (2026-12-01): THE ATTEMPT READERS KNOW THE FOLDED JOB, AND THE QUEUE
# READS THEM: a review that runs in the job `Code Review (codex)` counts as an
# attempt in both gates and in the queue job. Tests:
# code-review-v5142-tests.py.
# v5.14.1 (2026-12-01): THE RE-ARM STEP WORKS WITH AND WITHOUT A MERGE QUEUE.
# It arms squash auto-merge first; when GitHub refuses on a clean status it
# enqueues the head if the base has a queue, and squash-merges it if not.
# Tests: code-review-v5141-tests.py.
# v5.14.0 (2026-12-01): THE MERGE QUEUE. The workflow takes merge_group. No
# review runs on a queue ref; the queue job alone carries the required check
# and reads the pull request's verdict. Tests: code-review-v5140-tests.py.
# v5.13.0 (2026-11-30): A REVIEW NEEDS NO HOSTED RUNNER. For a head in the
# repository, the codex job also runs the steps of the supersede, scope and
# gate jobs, and carries the required check. Tests:
# code-review-v5130-tests.py.
# v5.12.18 (2026-11-29): A WORKFLOW CONCURRENCY GROUP FOR THE EVENTS THAT
# CHANGE OR REOPEN A HEAD: a newer run cancels the pull request's older one,
# queued or in progress. Tests: code-review-v51218-tests.py.
# v5.12.17 (2026-11-29): A head in this repository on `fix/<slug>`, or on a
# `revert/<sha12>` branch, is in review scope like a row branch. Tests:
# code-review-v51217-tests.py.
# v5.12.16 (2026-11-27): The re-arm step never arms or merges a pull request
# that carries a hold label. Tests: code-review-v51216-tests.py.
# v5.12.15 (2026-11-24): INCOMPLETE IS NOT A FINDING. Codex lists the files it
# did not read in `unread`, one more pass reads them, and no verdict rests on
# them.
# v5.12.14 (2026-11-24): Only code is reviewed; a trusted change with no code
# is approved without Codex. Tests: code-review-v51214-tests.py.
# v5.12.13 (2026-11-24): Drafts are not reviewed. The guards read the live
# draft flag, since the payload of a queued or re-run job is stale. Tests:
# code-review-v51213-tests.py.
# v5.12.12 (2026-11-21): THE GATE FAILS CLOSED WHILE A TWIN REVIEWS, approval
# or not, and on a cancelled review. A pushed fix is a new round past the
# round limit. Tests: code-review-v51212-tests.py.
# v5.12.11 (2026-11-21): FIVE FIXES. The guard runs wherever the gate runs; a
# failed page of a listing fails the call; a retargeted pull request never
# passes; the hold labels and the base are read again at the end. Tests:
# code-review-v51211-tests.py.
# v5.12.10 (2026-11-21): EVERY NON-DRAFT SUITE CARRIES THE REQUIRED CHECK,
# because GitHub reads it from the newest check suite of the workflow on the
# head. Tests: code-review-v51210-tests.py.
# v5.12.9 (2026-11-21): A RUN THAT REQUESTS NO REVIEW TAKES NO RUNNER. Its
# gate is skipped under the name `Code Review (not requested)`. Tests:
# code-review-v5129-tests.py.
# v5.12.8 (2026-11-21): A NEW HEAD CANCELS THE OLDER HEADS' RUNS, in the job
# supersede. Tests: code-review-v5128-tests.py.
# v5.12.7 (2026-11-21): THE TWIN HANDOFF REACHES THE NEWEST SUITE: the gate of
# the run that reviewed re-runs the newer run's red gate. Tests:
# code-review-v5127-tests.py.
# v5.12.6 (2026-11-20): THE GATE DOES NOT WAIT FOR A TWIN. It reads the twins
# once, so no hosted runner is held while a review queues. Tests:
# code-review-v5126-tests.py.
# v5.12.5 (2026-11-20): THE REVIEW LOCK WAITS IN THE JOB'S BUDGET, not a fixed
# time.
# v5.12.4 (2026-11-20): The self-hosted review jobs name their reason's
# category for ci.yml's runner check.
# v5.12.3 (2026-11-17): THE SCOPE JOB IS NOT CANCELLED: it has no concurrency
# group.
# v5.12.2 (2026-11-17): ONE REVIEW, ONE GATE PER HEAD for the label events
# that arrive in the same second.
# v5.12.1 (2026-11-17): THE WORKFLOW-CHANGE GUARD IS THE TEMPLATE'S: the
# review skip and its rules run once per event, in the scope job. Tests:
# code-review-v5121-tests.py.
# v5.12.0 (2026-11-16): RE-ARM AFTER THE APPROVAL. On GitHub, squash
# auto-merge is armed again once an approval stands on the head, pinned to
# that head.
# v5.11.3 (2026-11-16): A pull request that exhausts its rounds is not handed
# to the repository's owner.
# v5.11.2 (2026-11-15): A rejection at the last round, and a head past the
# limit, keep the label they have.
# v5.11.1 (2026-11-13): THE NO-REVIEW LIST IS DOCS AND CI CONFIG ONLY. Tests:
# code-review-v5111-tests.py.
# v5.11.0 (2026-11-13): THE REQUIRED CHECK IS A GATE THAT CANNOT BE SKIPPED. A
# skipped job reports success, so the required name moved from the review job
# to a gate job that always runs.
# v5.10.11 (2026-11-10): `api_all` joins its pages through stdin: one
# command-line argument is at most 128 KiB on Linux.
# v5.10.10 (2026-11-10): TWINS ARE RUNS OF THE SAME PULL REQUEST, told apart
# by the run-name. Tests: code-review-v51010-tests.py.
# v5.10.9 (2026-11-10): THE BASE IS ONE COMMIT: the review key, the module
# fetch and codex read the same base sha.
# v5.10.8 (2026-11-09): THE OWNER HOLD, `needs-owner`, comes before every
# reuse of an approval.
# v5.10.7 (2026-11-09): THE BASE IS PINNED to the event's: every live read
# refuses a retargeted pull request.
# v5.10.6 (2026-11-09): The review key is read from a diff pinned to the
# reviewed commit, not to the live head.
# v5.10.5 (2026-11-09): The twin wait fails closed on a failed lookup.
# v5.10.4 (2026-11-09): The key's ctx= is the sha1 of each hunk's whole `@@`
# line with its file's path.
# v5.10.3 (2026-11-09): The module fetch covers each go.sum line a change adds
# or replaces.
# v5.10.2 (2026-11-09): A review is keyed by the patch-id and by the hunks'
# context (ctx=), so an edit moved to another function is a new change.
# v5.10.1 (2026-11-09): The review key is `git patch-id --verbatim`:
# whitespace changes count.
# v5.10.0 (2026-11-09): First-party modules come from proxy.golang.org as
# module zips checked against go.sum and sum.golang.org, never as tag
# archives. Tests: code-review-modzip-tests.py.
# v5.9.8 (2026-11-08): The patch-id review key: a head with the same change
# keeps its verdict. The verdict marker records the round.
# v5.9.7 (2026-11-08): On GitHub the job's concurrency group carries the run
# id, so no run at the same head is dropped.
# v5.9.6 (2026-11-08): A waiver comment on the review job's runs-on line. No
# behaviour change.
# v5.9.5 (2026-11-08): Two `A && B || die` lines are if-statements (shellcheck
# SC2015). No behaviour change.
# v5.9.4 (2026-11-08): The review job's `if:` tests the payload's state and
# labels, so a run the guard would end takes no runner.
# v5.9.3 (2026-11-08): Comments only.
# v5.9.2 (2026-11-07): The token check takes the current form of GitHub's
# installation tokens.
# v5.9.1 (2026-11-07): On GitHub the reviewer is the repository variable
# CODEX_REVIEWER; unset, the job fails. It never defaults.
# v5.9.0 (2026-11-07): The codex job runs on GitHub as well as Gitea, chosen
# by github.server_url (FORGE).
# v5.8.3 (2026-10-30): A finding that rests only on a source being unavailable
# in the job is P2; a security finding never is.
# v5.8.2 (2026-10-29): Regression tests for the public-module fetch. Tests:
# code-review-modzip-tests.py.
# v5.8.1 (2026-10-29): Two lines carry a shellcheck directive, so actionlint
# passes on a straight copy.
# v5.8 (2026-10-29): The public modules a change adds or updates are fetched
# from proxy.golang.org, checked against go.sum, and unpacked read-only for
# the reviewer.
# v5.7 (2026-10-20): OLLAMA_URL has no built-in default; unset, the opencode
# job fails before the model runs.
# v5.6 (2026-10-23): A large head is reviewed once in full: at 300 changed
# files or more, low or medium effort is raised to high.
# v5.5 (2026-10-20): The opencode job gives the model no shell, no token and
# no part in the posting.
# v5.4 (2026-10-20): The Codex login is refreshed by one short model call,
# since `codex login status` renews nothing.
# v5.3 (2026-10-20): One run per head.
# v5.2.1: The opencode host and the Ollama address are per-repository
# settings.
# v5.2 (2026-10-19): One review run per head: a label that requests no review
# never cancels a review in progress.
# v5.1 (2026-10-15): The codex job reviews every requested pull request,
# whatever its `agent:` label.
# v5: The guard routes the pull request by its labels over the model catalog.
# v4.2: The first-party modules a go.mod in the change requires are fetched
# for the reviewer.
# v4.1: The identity check asks the instance API, not the repository's.
# v3: The label protocol: a review needs `code-review` and `task:ready`, and
# stops on `task:in-progress`.
# v2, changed from v1: pull_request_target, so a pull request cannot rewrite
# the job that holds the reviewer token; the prompt and the findings schema
# live in the image; codex runs as uid 1000 with a scrubbed environment and no
# token; the live head is read again before the post; everything fails closed.
```

## Notes on this repository's own additions

The comments marked LOCAL in code-review.yml point here, by job and step, in file order.

```text
# [(top) / (top)]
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
# [review and gate / Require a Codex approval of the head, or a no-review change]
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
# [review and gate / Require a Codex approval of the head, or a no-review change]
# LOCAL (security): P1 "Preserve failed re-reviews in the required
# gate". A review this run requested (the guard's again path) that
# failed or was cancelled never lets an older approval of the head
# pass; a skipped review job (no review requested) still reads it.
# v5.14.5: held by the template's REVIEW_RESULT case below (v5.12.1
# failure, v5.12.12 cancelled), which runs before any pass and names
# the guard's skip= cause; an earlier copy here pre-empted that cause.
#
# [review and gate / Require a Codex approval of the head, or a no-review change]
# LOCAL (security): P1 "Keep the gate closed while a requested
# re-review is outstanding". An effort or model label on an
# approved head requests a fresh review (the guard's `again` path);
# a title edit or unrelated label that starts another run while
# that review is queued or running skips this run's review job.
# An older approval does not pass while a twin's `Codex review`
# job is queued or in progress on the head: fail at once, whatever
# the standing verdict; that run's gate posts the head's check.
#
# [review and gate / Require a Codex approval of the head, or a no-review change]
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
# [review and gate / Require a Codex approval of the head, or a no-review change]
# P1 "Scope historical failed review jobs to the same pull
# request" and P1 "Grant the gate token permission to read check
# runs": the history is read through the Actions API this job
# may read (actions: read), from this workflow's runs ($wf, read
# by the twin read above) on the head that belong to this PR,
# by its pull_requests or by its run-name, the PR number the
# twin read matches; a run of another PR with the same head is
# not this PR's.
```
