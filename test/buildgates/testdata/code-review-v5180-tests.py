"""Tests for code-review v5.18.0 (owner order 2026-12-06: review only what is
ready) and code-review-on-ci.yml v1.1.0.

Behavioural: the guard's event block is extracted from the workflow and run
in bash for every event; text checks cover the wiring only.

  E  the event block: a round starts on `ready_for_review` and on the
     `code-review` label alone; a push, an open, a reopen, any other label
     and every label removal end skip=not-ready with exit 0 and no output
     but that one line
  P  the block sits after the carried approval and before the round count
     and the CI Gate read, so no event it stops counts a round or reads CI
  R  a head with a standing approval still ends skip=reviewed on a push
  C  both skip_cause lists explain skip=not-ready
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
    out["SENSITIVE_REPO_SH"] = "cr_repo_paths() { SENSITIVE_REPO_PATHS=; export SENSITIVE_REPO_PATHS; }"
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
check("P the block is in the workflow once", WF.count(START) == 1)
a = WF.index(START)
b = WF.index(LIMIT)
block = WF[a:b]
m = re.search(r'^          case "\$\{EVENT_ACTION\}:\$\{EVENT_LABEL\}" in\n.*?^          esac\n', block, re.S | re.M)
check("P the block holds one case statement", m is not None)
case = "\n".join(line[10:] for line in m.group(0).splitlines()) + "\n"


def run(action, label):
    with tempfile.TemporaryDirectory() as d:
        out = os.path.join(d, "out")
        open(out, "w").close()
        env = {**HEAD_ENV, "PATH": os.environ["PATH"], "EVENT_ACTION": action, "EVENT_LABEL": label,
               "GITHUB_OUTPUT": out, "REVIEWER": "codex"}
        r = subprocess.run(["bash", "-euo", "pipefail", "-c", case + "echo PASSED\n"],
                           env=env, capture_output=True, text=True)
        return r.returncode, r.stdout, open(out).read()


for action, label in [("ready_for_review", ""), ("labeled", "code-review")]:
    rc, out, ghout = run(action, label)
    check(f"E {action}:{label} starts a round", rc == 0 and out.strip() == "PASSED" and ghout == "", out + ghout)

for action, label in [("synchronize", ""), ("opened", ""), ("reopened", ""), ("labeled", "task:ready"),
                      ("labeled", "agent:codex"), ("labeled", "model:x"), ("labeled", "effort:high"),
                      ("labeled", "ci:full"), ("labeled", "code-review-later"), ("unlabeled", "needs-owner"),
                      ("unlabeled", "code-review"), ("unlabeled", "ci:full"), ("", "")]:
    rc, out, ghout = run(action, label)
    check(f"E {action}:{label} starts no round", rc == 0 and "PASSED" not in out and ghout == "skip=not-ready\n",
          out + ghout)

# R: a head with a standing approval still ends skip=reviewed on a push: the
# reuse check runs before the event case. The guard's label case, reuse case
# and event case run in order. (The same-patch carry on a push:
# code-review-modzip-tests.py D3.)
def ten(pattern, what):
    hits = re.findall(pattern, WF, re.S | re.M)
    check(f"R {what} is in the workflow once", len(hits) == 1, str(len(hits)))
    return "\n".join(line[10:] for line in hits[0].splitlines()) + "\n" if hits else ""


lab = ten(r'^          case "\$\{EVENT_ACTION\}:\$\{EVENT_LABEL\}" in\n            labeled:code-review\|.*?^          esac\n',
          "the label case")
reuse = ten(r'^          again=""\n          case "\$\{agent\}:.*?^          esac\n', "the reuse case")
STUBS = "owner_hold() { :; }\nreusable() { echo ok; }\nagent=codex\nlabels='[]'\nFORGE=github\nmine=$MINE\n"
# LOCAL (go-quicraft): this repository binds a Codex approval to the patch id
# and hunk context of BASE...HEAD (as code-review-v5147-tests.py U5): the reuse
# reads this change's review key and the failed re-review history, this
# change and no other run, and the approval carries patch= and ctx=.
DIFF = "diff --git a/pkg/x.go b/pkg/x.go\n--- a/pkg/x.go\n+++ b/pkg/x.go\n@@ -1 +1 @@ package x\n-var a = 1\n+var a = 2\n"
PATCH = subprocess.run(["git", "patch-id", "--verbatim"], input=DIFF, capture_output=True, text=True).stdout.split(" ")[0]
CTX = hashlib.sha1("b/pkg/x.go\t@@ -1 +1 @@ package x\n".encode()).hexdigest()
MARKER = f"<!-- codex-review:verdict head={'c' * 40} patch={PATCH} ctx={CTX} -->"
STUBS += ("die() { echo \"die: $*\"; exit 9; }\n"
          "pr_diff() { printf '%s' \"$DIFF\" > \"$1\"; }\ngha() { echo '{\"workflow_runs\": []}'; }\nwf=5\n"
          "WORK=$(pwd)\n")
APPROVED = json.dumps([{"state": "APPROVED", "id": 1, "submitted_at": "2026-12-02T02:00:00Z", "body": MARKER}])
for action, label, mine, want in (
        ("synchronize", "", APPROVED, "skip=reviewed\n"),  # LOCAL (go-quicraft): the review key
        ("synchronize", "", "[]", "skip=not-ready\n"),
        ("labeled", "agent:codex", "[]", "skip=not-ready\n"),
        ("ready_for_review", "", "[]", "")):
    with tempfile.TemporaryDirectory() as d:
        out = os.path.join(d, "out")
        open(out, "w").close()
        env = {**HEAD_ENV, "PATH": os.environ["PATH"], "EVENT_ACTION": action, "EVENT_LABEL": label, "EVENT_SHA": "c" * 40,
               "GITHUB_OUTPUT": out, "REVIEWER": "codex", "MINE": mine,
               "BASE_SHA": "b" * 40, "BASE_REF": "main", "GITHUB_RUN_ID": "77", "PR_NUM": "7", "DIFF": DIFF}  # LOCAL (go-quicraft)
        r = subprocess.run(["bash", "-euo", "pipefail", "-c", STUBS + lab + reuse + case + "echo ROUND\n"],
                           env=env, capture_output=True, text=True, cwd=d)
        got = open(out).read()
    check(f"R {action}:{label} with {'an approval' if mine != '[]' else 'no verdict'}: {want.strip() or 'a round'}",
          r.returncode == 0 and got == want and ("ROUND" in r.stdout) == (want == ""), r.stdout + r.stderr + got)

check("P the block follows the carried approval",
      WF.rindex("Carried the $REVIEWER approval of $psha to $EVENT_SHA: the same patch.", 0, a) > 0)
check("P the block precedes the round count", a < WF.index("          round=$((done_rounds + 1))"))
check("P the block precedes the CI Gate read",
      "ci_gate_state) ||" not in WF or a < WF.index('| ci_gate_state) ||'))

cause = ') echo "this event starts no review round (skip=not-ready):'
# v5.20.1: one skip_cause (CR_SKIP_SH in the workflow env), which both gates eval.
check("C both gates' skip_cause explains not-ready",
      WF.count("not-ready" + cause) == 1 and (WF.count('eval "$CR_SKIP_SH"') >= 2 or WF.count("              not-ready" + cause) == 2),
      str(WF.count("not-ready" + cause)))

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
