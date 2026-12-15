"""Tests for code-review v5.18.0 (owner order 2026-12-06: review only what is
ready) and code-review-on-ci.yml v1.1.0.

Behavioural: the guard's event block is extracted from the workflow and run
in bash for every event; text checks cover the wiring only.

  P  v5.21.0: the v5.18.0 event block (E, P, R, C) is gone: a push, an
     open and a reopen are round events and no label is required
  G  every event that starts no round is in the gate-codex group
  O  code-review-on-ci.yml reads the ten newest runs, newest first, and
     stops at the first that is not done (run against a stubbed API in
     code-review-v5170p1-tests.py O7)

Run: python3 -I software/templates/github-actions/testdata/code-review-v5180-tests.py
"""
import hashlib  # LOCAL (go-quicraft): patch binding
import json  # LOCAL (go-quicraft)
import os
import pathlib
import re
import subprocess
import sys
import tempfile

# v5.21.0: cr_facts (the forge's trees and dependency blobs) and cr_gen_re (no generated file verified) are stubbed in this suite: every changed path is a
# regular file at both commits and every dependency change a version bump. code-review-v5210-tests.py runs the
# real one against a stub forge.
CR_FACTS_STUB = r"""cr_facts() { jq -c '[.[]? | objects | .filename, .previous_filename | strings] as $n
  | {modes: ($n | map({key: ., value: {base: {mode: "100644"}, head: {mode: "100644"}}}) | from_entries),
     deps: ($n | map({key: ., value: "pass"}) | from_entries)}' "$1" 2>/dev/null || echo null; }
cr_gen_re() { :; }
"""

HERE = pathlib.Path(__file__).resolve().parent
# LOCAL (go-quicraft): the suites live in test/buildgates/testdata and take
# the workflow's path as their argument, as their neighbours do; the
# on-CI workflow is read beside it.
WF_PATH = pathlib.Path(sys.argv[1]) if len(sys.argv) > 1 else HERE.parent / "code-review.yml"
WF = WF_PATH.read_text()


# v5.19.0 (Tenant review B1): the head approval's env, HEAD_APPROVAL_JQ and
# its inputs, read from the workflow; every approval_of reads it.
def head_env(src):
    out = {}
    m = re.search(r"\n  HEAD_APPROVAL_JQ: \|\n((?:    [^\n]*\n|\n)+?)(?=  \S|\S)", src)
    out["HEAD_APPROVAL_JQ"] = "".join(l[4:] + "\n" for l in m.group(1).split("\n")) if m else ""
    for k in ("TENANT_APPROVER_ID", "SENSITIVE_PATHS", "SENSITIVE_WORDS", "SENSITIVE_PARTS"):
        m = re.search(r"\n  " + k + r": '([^']*)'\n", src)
        out[k] = m.group(1) if m else ""
    # v5.19.0: no repository list here (code-review-v5190-tests.py tests the reader).
    out["SENSITIVE_REPO_PATHS"] = ""
    # v5.20.1: skip_cause, which both gates eval (CR_SKIP_SH in the workflow env).
    m = re.search(r"\n  CR_SKIP_SH: \|\n((?:    [^\n]*\n|\n)+?)(?=  \S|\S)", src)
    out["CR_SKIP_SH"] = "".join(l[4:] + "\n" for l in m.group(1).split("\n")) if m else ""
    # v5.21.0: the not-code split (NOT_CODE_SH, eval'd by the code steps and both gates); the commit status
    # `Code Review` is stubbed here (code-review-v5210-tests.py runs the real one).
    m = re.search(r"\n  NOT_CODE_SH: \|\n((?:    [^\n]*\n|\n)+?)(?=  \S|\S)", src)
    out["NOT_CODE_SH"] = ("".join(l[4:] + "\n" for l in m.group(1).split("\n")) if m else "") + CR_FACTS_STUB
    out["CR_STATUS_SH"] = "cr_status() { :; }; cr_gate_trap() { :; }"
    out["SENSITIVE_REPO_SH"] = "cr_repo_paths() { SENSITIVE_REPO_PATHS=; export SENSITIVE_REPO_PATHS; }"
    # v5.21.0 (second review, A): cr_held, which every approval site runs, and cr_sensitive read these.
    for k in ("NON_CODE_PATHS", "REVIEWED_PATHS", "CONFIG_ONLY_EXCLUDE"):
        m = re.search(r"\n  " + k + r": '([^']*)'\n", src)
        out[k] = m.group(1) if m else ""
    # A direct cr_head_approval reads no held dependency file; a step that runs cr_held sets its own.
    out["CR_HELD"] = "[]"
    return out


HEAD_ENV = head_env(WF)
# The Tenant as GitHub's review API names it: its App's bot account, by id.
TENANT_USER = {"login": "automatethethings-agent[bot]", "id": int(HEAD_ENV["TENANT_APPROVER_ID"] or 0), "type": "Bot"}
ONCI_PATH = WF_PATH.parent / "code-review-on-ci.yml"
ONCI = ONCI_PATH.read_text() if ONCI_PATH.exists() else None

failed = 0


def check(name, ok, detail=""):
    global failed
    print(f"{'ok  ' if ok else 'FAIL'} {name}{': ' + detail if detail and not ok else ''}")
    if not ok:
        failed += 1


START = "          # v5.18.0 (owner order 12-06): REVIEW ONLY WHAT IS READY."
LIMIT = "          # THE ROUND LIMIT (v5.9.8"
# v5.21.0 (Tenant rule): labels may ask for a round earlier, never be required for one, and a push is a round event,
# so the v5.18.0 event block (E, P, R, C) is gone; code-review-v5210-tests.py L tests what replaced it.
check("P v5.21.0: the v5.18.0 event block is gone", WF.count(START) == 0)
check("P v5.21.0: a push, an open and a reopen are round events", "synchronize:*|opened:*|reopened:*" in WF)

group = ("        && github.event.action != 'ready_for_review'\n"
         "        && (github.event.action != 'labeled' || github.event.label.name != 'code-review')\n"
         "        && 'gate-codex-' || '',\n")
check("G the gate-codex group takes every event that starts no round", WF.count(group) == 1)
check("G the old label list is gone from the group",
      "&& github.event.label.name != 'code-review' && github.event.label.name != 'task:ready'" not in WF)

if ONCI is None:
    print("ok   O code-review-on-ci.yml is not in this copy (a repository on a template before v5.17.0)")
else:
    check("O on-ci reads the ten newest runs, newest first",
          "| sort_by(.run_number) | reverse | .[:10]' > \"$W/runs.json\"" in ONCI)
    check("O on-ci stops at the first run that is not done", "[ \"$d\" = 'done' ] || break" in ONCI)
    check("O on-ci no longer takes the last run alone", "| sort_by(.run_number) | last // {}" not in ONCI)

print(f"{failed} failed")
sys.exit(1 if failed else 0)
