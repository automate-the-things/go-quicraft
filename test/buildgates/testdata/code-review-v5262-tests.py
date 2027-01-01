#!/usr/bin/env python3
"""code-review.yml v5.26.2: a diff that cannot be read is no "no rejected patch".

same_patch() answers which rejected head carries the patch of this one. It
answered nothing when the compare call failed, so a head that repeats a
rejected patch could end the gate green (waiting). Now it fails the job when a
rejection stands that the diff would have to be compared with, and asks for no
diff when there is none. The other two repairs of this version are tested in
code-review-v5190-tests.py (the Claude route's exit, the wait step) and
code-review-claude-v134-tests.py (the finish job after a change request).

P1: the pull request text is cut to 32 KB in both workflows. The reader closed
the pipe at the limit, so a longer text ended the step (pipefail).

Run: python3 -I software/templates/github-actions/testdata/code-review-v5262-tests.py
"""
import importlib.util
import json
import pathlib
import re
import subprocess
import sys
import tempfile

HERE = pathlib.Path(__file__).resolve().parent
# LOCAL: the workflows are not beside this directory here; their directory is that of the argument.
WORKFLOWS = pathlib.Path(sys.argv[1]).resolve().parent if len(sys.argv) > 1 else HERE.parent
spec = importlib.util.spec_from_file_location("v5250", HERE / "code-review-v5250-tests.py")
b = importlib.util.module_from_spec(spec)
spec.loader.exec_module(b)
check, gate, rv = b.check, b.gate, b.rv


def stub(answer):
    """The compare call that asks for a diff is logged and gets `answer`; every other call goes to the route table."""
    return ("""eval "$(declare -f curl | sed '1s/curl/curl_routes/')"
curl() { case "$*" in *vnd.github.diff*) echo "DIFF ASKED" >&2; """ + answer + """ ;; *) curl_routes "$@" ;; esac; }
""") + b.HOSTED


GOOD = stub("""printf '%s' "$DIFF_TEXT" > gate-pr.diff; printf 200""")
BROKEN = (
    ("curl fails", "return 28"),
    ("HTTP 500", "echo '{}' > gate-pr.diff; printf 500"),
    ("HTTP 406, a diff too large", "echo '{}' > gate-pr.diff; printf 406"),
    ("an empty diff", ": > gate-pr.diff; printf 200"),
    ("an answer that is no diff", "echo '<html>' > gate-pr.diff; printf 200"),
)
APPROVED_OLD = [rv(1, "APPROVED", b.REVIEWER, sha=b.OLD, body_=b.SAME[0]["body"])]
DISMISSED = [{**b.SAME[0], "dismissed": True, "state": "DISMISSED"}]


def main():
    for name, answer in BROKEN:
        rc, out, gout, _ = gate(b.AGAIN, env=b.DIFFENV, script=stub(answer))
        check(rc == 3 and "cannot read the diff" in out and "WAITING" not in out and gout == "",
              f"D1 a rejected patch may be back, {name}: red (rc {rc})", out)
        for what, reviews in (("no review", []), ("only an approved older head", APPROVED_OLD), ("a dismissed rejection", DISMISSED)):
            rc, out, gout, _ = gate(reviews, script=stub(answer))
            check(rc == 0 and gout == "waiting=true\n" and "DIFF ASKED" not in out,
                  f"D2 {what}, {name}: waits, and no diff is asked for (rc {rc})", out)
    rc, out, gout, _ = gate(b.AGAIN, env={**b.DIFFENV, "BASE_SHA": ""}, script=GOOD)
    check(rc == 3 and "WAITING" not in out and gout == "", f"D3 no base sha to compare with: red (rc {rc})", out)
    rc, out, gout, _ = gate(b.AGAIN, env=b.DIFFENV, script=GOOD)
    check(rc != 0 and "the same patch" in out and gout == "", f"D4 the diff is read and is the rejected patch: red (rc {rc})", out)
    rc, out, gout, _ = gate(b.AGAIN, env={"DIFF_TEXT": b.DIFF.replace("+b", "+c")}, script=GOOD)
    check(rc == 0 and gout == "waiting=true\n", f"D5 the diff is read and is another patch: waits (rc {rc})", out)
    later = b.AGAIN + [rv(3, "APPROVED", b.REVIEWER, sha="d" * 40, body_=b.SAME[0]["body"])]
    rc, out, gout, _ = gate(later, env=b.DIFFENV, script=GOOD)
    check(rc == 0 and gout == "waiting=true\n", f"D6 the same patch was approved after the rejection: waits (rc {rc})", out)
    m = b.t.func(b.HOSTED, "same_patch")
    check(m is not None and m == b.t.func(b.FOLDED, "same_patch"), "T1 same_patch() is the same in both copies")
    for wf in ("code-review.yml", "code-review-claude.yml"):
        lines = re.findall(r"^ *(jq -r '\"Title: .*head -c .*)$", (WORKFLOWS / wf).read_text(), re.M)
        for what, size in (("short", 10), ("400 KB", 400_000)):
            with tempfile.TemporaryDirectory() as d:
                pathlib.Path(d, "data").mkdir()
                pathlib.Path(d, "pr.json").write_text(json.dumps({"title": "t", "body": "x" * size}))
                p = subprocess.run(["bash", "-c", "set -euo pipefail\npr=$(<pr.json)\n" + "\n".join(lines)], cwd=d,
                                   env={"PATH": "/usr/bin:/bin", "CW": d}, capture_output=True, text=True)
                f = pathlib.Path(d, "data", "pr.md")
                got = f.read_text() if f.exists() else p.stdout
            check(len(lines) == 1 and p.returncode == 0 and got == ("Title: t\n\n" + "x" * size + "\n")[:32768],
                  f"P1 {wf}: a {what} pull request text is read, up to 32 KB (rc {p.returncode})", p.stderr[-300:])
    print("ALL PASS" if not b.FAILS else f"{b.FAILS} FAILED", "(code-review v5.26.2)")
    sys.exit(1 if b.FAILS else 0)


if __name__ == "__main__":
    main()
