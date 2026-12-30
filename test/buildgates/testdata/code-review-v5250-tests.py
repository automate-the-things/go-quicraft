"""code-review-v5250-tests.py -- the regression tests for code-review.yml
v5.25.0: a hosted gate does not end red while a review is only outstanding.

  W. The hosted gate's step, run whole (GITHUB_JOB=gate): with no decision on
     the head it ends 0, says that it waits and is no approval, and writes
     waiting=true. Every refusal and every read error still ends non-zero.
  J. The same heads in any other job, and on Gitea, still end 3.
  S. With REVIEW_GATE=status a waiting head gets the status pending, never
     success; an approved head gets success.
  T. Placement: both copies of outstanding() are the same; the hand-off step
     is skipped while waiting, in the gate job only; the gate needs norunner;
     the Require step has no if of its own.

The harness (the curl stub, the routes) is code-review-v5160-tests.py's.
Nothing reaches the network.

Run: python3 -I code-review-v5250-tests.py [workflow]
"""
import importlib.util
import json
import pathlib
import re
import subprocess
import sys
import tempfile

HERE = pathlib.Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("v5160", HERE / "code-review-v5160-tests.py")
t = importlib.util.module_from_spec(spec)
spec.loader.exec_module(t)
FAILS = 0


def check(ok, name, out=""):
    global FAILS
    print(("ok   " if ok else "FAIL ") + name)
    if not ok:
        FAILS += 1
        print("\n".join("     " + x for x in str(out).splitlines()[-12:]))


DIFF = """diff --git a/pkg/x.go b/pkg/x.go
index 1111111..2222222 100644
--- a/pkg/x.go
+++ b/pkg/x.go
@@ -1,1 +1,1 @@
-a
+b
"""


def marks():
    """The patch id and hunk context of DIFF, as the gate computes them."""
    with tempfile.TemporaryDirectory() as d:
        run = lambda c: subprocess.run(["bash", "-c", c], input=DIFF, cwd=d, capture_output=True, text=True).stdout.split()[0]
        return run("git patch-id --verbatim"), run(
            r"""awk '/^diff --git / { f = $NF; next } /^@@ / { print f "\t" $0 }' | sha1sum""")


def put(routes, *new):
    return list(new) + routes


def gate(reviews, env=None, front=(), job="gate", script=None, **kw):
    """(exit code, output, GITHUB_OUTPUT text, requests) of the gate step."""
    with tempfile.NamedTemporaryFile("r", suffix=".out") as f:
        # LOCAL (go-quicraft): the gate jobs always set REVIEW_SKIP (a retarget).
        e = {**t.gate_env(), "REVIEW_SKIP": "", "GITHUB_JOB": job, "GITHUB_OUTPUT": f.name, **(env or {})}
        rc, out, reqs = t.run_step(script or HOSTED, put(t.routes_for(reviews, **kw), *front), e)
        return rc, out, f.read(), reqs


S = t.scripts()
HOSTED, FOLDED = S["hosted gate"], S["folded gate step"]
H, OLD, REVIEWER, TENANT, LANE, OWNER = t.H, t.OLD, t.REVIEWER, t.TENANT, t.LANE, t.OWNER
rv = t.rv
CANCEL = {"REVIEW_RESULT": "cancelled"}
P, X = marks()
SAME = [rv(1, "CHANGES_REQUESTED", REVIEWER, sha=OLD, dismissed=False,
           body_=f"<!-- codex-review:verdict head={OLD} patch={P} ctx={X} -->")]
# Rejected, then another patch approved on another old head: no verdict stands, and this head has the rejected patch again.
AGAIN = SAME + [rv(2, "APPROVED", REVIEWER, sha="c" * 40)]
# The compare call that asks for a diff gets DIFF; every other call goes to the route table.
DIFFSTUB = ("""eval "$(declare -f curl | sed '1s/curl/curl_routes/')"
curl() { case "$*" in *vnd.github.diff*) printf '%s' "$DIFF_TEXT" > gate-pr.diff; printf 200 ;; *) curl_routes "$@" ;; esac; }
""")
DIFFENV = {"DIFF_TEXT": DIFF}
SENS = [["GET /pulls/7/files?*page=1", 200, json.dumps([{"filename": ".github/workflows/ci.yml"}])]]

WAIT = [
    ("1 no review at all", [], {}),
    ("2 only comments", [rv(1, "COMMENTED", OWNER)], {}),
    ("3 an approval of an older head only", [rv(1, "APPROVED", TENANT, sha=OLD)], {}),
    ("4 a dismissed approval", [rv(1, "DISMISSED", TENANT)], {}),
    ("5 a twin run reviews the head", [], {"twins": (63,)}),
    ("6 the review job was cancelled", [], {"env": CANCEL}),
    ("7 a sensitive path, no review yet", [], {"front": SENS}),
    ("8 the guard skipped: CI pending", [], {"env": {"GUARD_SKIP": "ci-pending"}}),
]
RED = [
    ("1 changes requested", [rv(1, "CHANGES_REQUESTED", OWNER)], {}, "requested changes"),
    ("2 changes requested on an older head", [rv(1, "CHANGES_REQUESTED", REVIEWER, sha=OLD)], {}, "requested changes"),
    ("3 the wrong reviewer approved", [rv(1, "APPROVED", LANE)], {}, "none by another allowlisted"),
    ("4 the wrong reviewer asked for changes", [rv(1, "CHANGES_REQUESTED", LANE)], {}, "none by another allowlisted"),
    ("5 the author approved", [rv(1, "APPROVED", TENANT)], {"author": TENANT}, "other than the author"),
    ("6 a sensitive path approved, not by the Tenant", [rv(1, "APPROVED", REVIEWER)], {"front": SENS}, "sensitive"),
    ("7 the reviews cannot be read", [], {"front": [["GET /pulls/7/reviews?*", 500, "{}"]]}, "::error::"),
    ("8 needs-owner is set", [], {"labels": ("code-review", "needs-owner")}, "needs-owner"),
    ("9 a twin run, changes requested", [rv(1, "CHANGES_REQUESTED", OWNER)], {"twins": (63,)}, "run 63"),
    ("10 a twin run beside an approval", [rv(1, "APPROVED", REVIEWER)], {"twins": (63,)}, "run 63"),
    ("11 cancelled beside an earlier approval", [rv(1, "APPROVED", REVIEWER)], {"env": CANCEL}, "was cancelled"),
    ("12 cancelled, changes requested", [rv(1, "CHANGES_REQUESTED", OWNER)], {"env": CANCEL}, "was cancelled"),
    ("13 the review job failed", [], {"env": {"REVIEW_RESULT": "failure"}}, "review job failed"),
    ("14 the scope job was cancelled", [], {"env": {"SCOPE_RESULT": "cancelled"}}, "scope job"),
    ("15 a review live beside an approval", [rv(1, "APPROVED", TENANT)], {"attempts": t.LIVE}, "run 62"),
    ("16 a review failed after the approval", [rv(1, "APPROVED", REVIEWER)], {"attempts": t.FAILED_AFTER},
     "requested after its approval ended failure"),  # LOCAL (go-quicraft): the words of its own check
    ("17 the guard skipped: round limit", [], {"env": {"GUARD_SKIP": "round-limit"}}, "::error::"),
    ("18 the guard skipped: CI not green", [], {"env": {"GUARD_SKIP": "ci-not-green"}}, "::error::"),
    ("19 an unknown guard skip", [], {"env": {"GUARD_SKIP": "new-reason"}}, "::error::"),
    ("20 the same patch was rejected", AGAIN, {"env": DIFFENV, "script": DIFFSTUB + HOSTED}, "(skip=same-patch)"),
]


def main():
    for label, reviews, kw in WAIT:
        rc, out, gout, _ = gate(reviews, **kw)
        if label.startswith("5 "):
            # LOCAL (go-quicraft): this repository's twin check comes first and
            # is stricter: the gate is red while a twin run reviews the head.
            check(rc != 0 and "is queued or running in run 63" in out and gout == "", f"W{label}: red here (rc {rc})", out)
        else:
            check(rc == 0 and "WAITING FOR A REVIEW, this is not an approval" in out and "::error::" not in out
                  and gout == "waiting=true\n", f"W{label}: waits (rc {rc})", out)
        rc, out, gout, _ = gate(reviews, job="review", script=FOLDED, **kw)
        check(rc == 3 and gout == "", f"J{label}: the codex job still fails (rc {rc})", out)
    for label, reviews, kw, word in RED:
        rc, out, gout, _ = gate(reviews, **kw)
        check(rc != 0 and word in out and "waiting" not in gout, f"R{label}: red (rc {rc})", out)
    for name, env, kw in (("a cancelled review", CANCEL, {}), ("a twin", {}, {"twins": (63,)})):
        rc, out, gout, _ = gate(AGAIN, env={**DIFFENV, **env}, script=DIFFSTUB + HOSTED, **kw)
        # LOCAL (go-quicraft): with a twin its own check fails first.
        words = ("is queued or running in run 63",) if name == "a twin" else ("requested changes on", "the same patch")
        check(rc != 0 and all(w in out for w in words) and "WAITING" not in out and gout == "",
              f"R21 {name}, and the same patch was rejected: red (rc {rc})", out)
    rc, out, gout, _ = gate(AGAIN, env={"DIFF_TEXT": DIFF.replace("+b", "+c")}, script=DIFFSTUB + HOSTED)
    check(rc == 0 and gout == "waiting=true\n", f"W9 another patch was rejected: waits (rc {rc})", out)
    rc, out, gout, _ = gate([rv(1, "APPROVED", TENANT)])
    check(rc == 0 and "approved" in out and gout == "", f"A1 an approval passes and does not wait (rc {rc})", out)
    rc, out, gout, _ = gate([], env={"FORGE": "gitea", "REVIEWER": "codex", "REVIEW_APPROVERS": ""})
    check(rc != 0 and gout == "", f"J9 Gitea still fails (rc {rc})", out)

    # S: the status the trap posts, read from the request body.
    m = t.func(HOSTED, "outstanding")
    trap = next((x for x in HOSTED.split("\n") if "trap 'cr_gate_trap" in x), "")
    spied = HOSTED.replace(trap, trap + '\ncr_status() { echo "STATUS $1"; }', 1)
    helper = re.search(r"\n  CR_STATUS_SH: \|\n((?:    .*\n|\n)+)", t.SRC)
    check(bool(trap) and helper is not None, "S0 the step sets the trap, and CR_STATUS_SH is there")
    env = {"REVIEW_GATE": "status", "CR_STATUS_SH": helper.group(1) if helper else ""}
    for name, reviews, want in (("waiting", [], "pending"), ("approved", [rv(1, "APPROVED", TENANT)], "success")):
        rc, out, _, _ = gate(reviews, env=env, script=spied)
        check(rc == 0 and re.findall(r"STATUS (\w+)", out) == [want], f"S1 {name}: {want} (rc {rc})", out)

    # T: placement.
    check(m is not None and m == t.func(FOLDED, "outstanding"), "T1 outstanding() is the same in both copies")
    jobs = t.jobs_of(t.SRC)
    g, r = jobs["gate"], jobs["review"]
    hand = r"- name: Re-run a newer twin's failed gate on this head\n\s+if: (.*)\n"
    check("steps.require.outputs.waiting != 'true'" in "".join(re.findall(hand, g)), "T2 the gate's hand-off is skipped while waiting")
    check(re.findall(hand, r) == ["success() && env.FORGE == 'github'"], "T3 the codex job's hand-off is unchanged")
    check(re.search(r"(?m)^    needs: \[scope, review, runner, norunner\]$", g) is not None, "T4 the gate needs norunner")
    check("gate" not in "".join(re.findall(r"(?m)^    needs: (.*)$", jobs["norunner"])), "T5 norunner does not need the gate")
    head = g.split("- name: " + t.GATE, 1)[1].split("run: |", 1)[0]
    check("id: require" in head and not re.search(r"(?m)^\s+if:", head), "T6 the Require step has its id and no if", head)
    print("ALL PASS" if not FAILS else f"{FAILS} FAILED", "(code-review v5.25.0)")
    sys.exit(1 if FAILS else 0)


if __name__ == "__main__":
    main()
