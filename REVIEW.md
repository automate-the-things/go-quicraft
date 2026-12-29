# Code review passes

A review of a pull request makes the passes below. The automated review
(`.github/workflows/code-review.yml`) does not pass this file to the reviewer:
its instructions are the prompt in the review image (`REVIEW_PROMPT`).

Give every finding a priority (P0 to P3), the file, and the line in the head.
A P0 or P1 finding requests changes, unless the repository variable
`REVIEW_BLOCKING` names another set. P2 and P3 findings are advisory. In a
round that reviews only the fix for earlier findings, a new finding outside the
fix is listed in the review as follow-up and does not block, except a P0.

## 1. Bugs

Correctness, data loss, concurrency, resource leaks, error handling, and
tests that do not prove the change.

## 2. Security

Authentication, authorization, input validation, injection, secrets in code
or logs, cryptography, and fail-open paths.

## 3. SPEC and plan compliance

The change against `docs/SPEC.md` and `ROADMAP.md`: what a row requires that
the change misses, and what the change does that no row allows. A SPEC-pass
finding is P1.
