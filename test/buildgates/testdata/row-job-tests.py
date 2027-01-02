"""ci.yml v1.55: the Row job (one SPEC row per pull request).

The Tenant Agent's 12:47Z order (2026-11-22, ruling 1136): a pull request
from a row/<n>-* branch passes when issue #n is named on the BASE commit in a
docs/SPEC.md table row (SPEC only, ruling 1143 (3)); a pull request with an exempt label
(ci, main-fix, std) passes; anything else is red. The script is read out of
the "Row check" step's heredoc and run against a temporary git repository
whose base commit holds the rows and whose head commit adds one more:

  R0  the job's shape: pull_request only, hosted, the base checked out, in
      CI Gate's needs with a `pull` check line.
  R1  the row in a docs/SPEC.md table: green.
  R2  the row in ROADMAP.md only: red (ruling 1143 (3): SPEC only).
  R3  the row absent: red, and the ::error names the rule.
  R4  an exempt label on a non-row branch: green.
  R5  a non-row branch with no label: red, and the ::error names the rule.
  R6  the row only on the head commit: red (the base is read, not the head).
  R7  #n in SPEC prose, not a table row: red.
  R8  #12 does not match #123.
  R9  owner/repo#n does not count.
  R10 a merge-train/ branch: green.
  R11 (LOCAL) the labels API unreachable: a ::warning, the event's labels
      discarded, and a non-row branch is red (fail closed).
  R12 no base commit: red.
  R13 (LOCAL) the event's labels hold an exempt label the live labels API no
      longer returns: red (the live set replaces the event set).
  R14 (LOCAL) the event's labels hold an exempt label, the live labels lookup
      fails, and the row branch names no SPEC row: red (fail closed).
  R15 (LOCAL) a pull request authored by dependabot[bot] on a non-row
      branch, no label: green.
  R16 (LOCAL) an author login that only resembles dependabot[bot]: red.
  C1  v1.92.0: a fix/ branch changing only .github/ and test/ci/ paths: green.
  C2  a fix/ branch changing a path outside ROW_CI_PATHS: red.
  C3  a "ci:" title on another branch, test/buildgates/ only: green.
  C4  the files API unreachable: a ::warning, and red.
  C5  a rename from outside ROW_CI_PATHS into .github/: red.
  C6  150 CI paths over two pages: green; an empty file list: red.
  C7  a row/ branch is never read as CI-only: red without its row.
  (C1 to C7 are R13 to R19 of the template, whose numbers R13 to R16 are
  LOCAL cases here.)
  F1  git, run in the test repository, reads every gitFixtureSettings value
      of git_fixture_test.go (#1202): no background gc or maintenance.

Run: python3 -I test/buildgates/testdata/row-job-tests.py [ci.yml]
"""
import http.server
import json
import os
import re
import subprocess
import sys
import tempfile
import threading

HERE = os.path.dirname(os.path.abspath(__file__))
YML = sys.argv[1] if len(sys.argv) > 1 else os.path.join(HERE, "..", "..", "..", ".github", "workflows", "ci.yml")
FAILS = []


def check(cond, msg):
    print(("ok   " if cond else "FAIL ") + msg)
    if not cond:
        FAILS.append(msg)


def job_text(text):
    i = text.find("\n  row:\n")
    if i < 0:
        sys.exit("FAIL: no row job in " + YML)
    m = re.compile(r"\n  [a-z][\w-]*:\n").search(text, i + 1)
    return text[i:m.start() if m else len(text)]


def script(job):
    step = job.find("- name: Row check")
    if step < 0:
        sys.exit("FAIL: no Row check step")
    i = job.find("python3 -I - <<'PY'\n", step)
    j = job.find("\n          PY\n", i)
    if i < 0 or j < 0:
        sys.exit("FAIL: no heredoc in the Row check step")
    body = job[job.index("\n", i) + 1:j + 1]
    return "\n".join(l[10:] for l in body.splitlines()) + "\n"


def shape(text, job):
    # v1.67: and never on a held run. v1.92.0: nor on a docs-only pull request.
    check("if: ${{ github.event_name == 'pull_request' && !github.event.pull_request.draft && needs.preflight.outputs.verdict != 'held' && needs.preflight.outputs.docs_only != 'true' }}" in job,
          "R0 the job runs on a ready pull request only, never on a held or docs-only run")
    check("fromJSON(needs.preflight.outputs.runner || '\"ubuntu-latest\"')" in job and "needs: [preflight]" in job,
          "R0 the job runs on CI Gate's selected runner (hosted for a fork's head)")
    check("ref: ${{ github.event.pull_request.base.sha }}" in job and "persist-credentials: false" in job,
          "R0 the base is checked out, with no persisted credentials")
    check("ROW_EXEMPT_LABELS: 'ci main-fix std'" in job, "R0 the exempt labels are an env value")
    check("ROW_EXEMPT_AUTHORS: 'dependabot[bot]'" in job and "PR_AUTHOR: ${{ github.event.pull_request.user.login }}" in job,
          "R0 (LOCAL) the exempt authors are an env value, the author read from the event")
    check("ROW_CI_BRANCHES: 'fix/ ci/'" in job and "ROW_CI_TITLE: 'ci:'" in job
          and "ROW_CI_PATHS: '^\\.github/ ^test/ci/ ^test/buildgates/'" in job,
          "R0 v1.92.0 the CI-only branches, title and paths are env values")
    check("PR_TITLE: ${{ github.event.pull_request.title }}" in job
          and "/pulls/${{ github.event.pull_request.number }}/files?per_page=100" in job,
          "R0 v1.92.0 the title and the files URL come in through env")
    check(re.search(r"permissions:\n\s+contents: read\n\s+pull-requests: read\n", job) is not None,
          "R0 the job token is read-only")
    gate = text[text.find("\n  ci-gate:\n"):]
    needs = re.search(r"needs: \[([^\]]*)\]", gate)
    check(needs is not None and "row" in [s.strip() for s in needs[1].split(",")], "R0 row is in CI Gate's needs")
    check(re.search(r'check row +"\$\{\{ needs\.row\.result \}\}" pull\n', gate) is not None,
          "R0 CI Gate checks row as pull")
    check('[ "$3" = pull ] && [ "${PULL}" != true ]' in gate and "PULL: ${{ github.event_name == 'pull_request' }}" in gate,
          "R0 CI Gate skips a pull job off pull_request only")


def git(repo, *args):
    """Runs git in repo under ENV, never the caller's environment, and
    returns its standard output; a failed command raises."""
    return subprocess.run(["git", "-C", repo, *args], check=True, capture_output=True,
                          text=True, env={**ENV, "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.com",
                                          "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@example.com"}).stdout


# GIT_FIXTURE_SETTINGS are gitFixtureSettings of git_fixture_test.go (#1202):
# `git commit` can start a detached `git maintenance run --auto` or
# `git gc --auto`, which goes on writing into .git/objects after the command
# returns, while the temporary directory is being removed.
GIT_FIXTURE_SETTINGS = [("gc.auto", "0"), ("gc.autoDetach", "false"),
                        ("maintenance.auto", "false"), ("receive.autogc", "false")]

ENV = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": "/nonexistent",
       "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1",
       "GIT_CONFIG_COUNT": str(len(GIT_FIXTURE_SETTINGS))}
for _i, (_k, _v) in enumerate(GIT_FIXTURE_SETTINGS):
    ENV[f"GIT_CONFIG_KEY_{_i}"], ENV[f"GIT_CONFIG_VALUE_{_i}"] = _k, _v


def fixture_settings(r):
    """F1: git, run in the repository under ENV, reads every setting of
    gitFixtureSettings. They are listed again here, so the check does not
    shrink with GIT_FIXTURE_SETTINGS."""
    for key, want in [("gc.auto", "0"), ("gc.autoDetach", "false"),
                      ("maintenance.auto", "false"), ("receive.autogc", "false")]:
        got = subprocess.run(["git", "-C", r, "config", "--get", key], capture_output=True,
                             text=True, env=ENV).stdout.strip()
        check(got == want, f"F1 git reads {key} = {got!r}, want {want!r}: a background gc or "
              "maintenance run can still write into .git/objects while the directory is removed")


def repo(tmp):
    r = os.path.join(tmp, "r")
    os.makedirs(os.path.join(r, "docs"))
    git(r, "init", "-q")
    with open(os.path.join(r, "docs", "SPEC.md"), "w") as f:
        f.write("# SPEC\n\nProse names #77 but is not a row.\n\n"
                "| Row | Issue | State |\n|---|---|---|\n"
                "| Store | #41 | done |\n| Seal | #123 | open |\n| Ext | other/repo#55 | open |\n")
    with open(os.path.join(r, "ROADMAP.md"), "w") as f:
        f.write("# ROADMAP\n\n## v1.2\n\n- Barrier rework (#88)\n")
    git(r, "add", "-A")
    git(r, "commit", "-qm", "base")
    base = git(r, "rev-parse", "HEAD").strip()
    with open(os.path.join(r, "docs", "SPEC.md"), "a") as f:
        f.write("| New | #99 | open |\n")
    git(r, "commit", "-qam", "head adds row 99")
    return r, base


def run(body, cwd, head, base, labels="[]", url="", author="", title="", files=""):
    env = {**ENV, "HEAD_REF": head, "BASE_SHA": base, "EVENT_LABELS": labels,
           "LABELS_URL": url, "PR_AUTHOR": author, "PR_TITLE": title, "FILES_URL": files,
           "ROW_EXEMPT_LABELS": "ci main-fix std", "ROW_EXEMPT_BRANCHES": "merge-train/",
           "ROW_EXEMPT_AUTHORS": "dependabot[bot]",
           "ROW_CI_BRANCHES": "fix/ ci/", "ROW_CI_TITLE": "ci:",
           "ROW_CI_PATHS": "^\\.github/ ^test/ci/ ^test/buildgates/"}
    if url or files:
        env["JOB_" + "TOKEN"] = "placeholder"  # a dummy: only a local test server answers
    r = subprocess.run(["python3", "-I", "-"], input=body, cwd=cwd, env=env,
                       capture_output=True, text=True, timeout=60)
    return r.returncode, r.stdout + r.stderr


class Labels(http.server.BaseHTTPRequestHandler):
    """LOCAL (R13, R14): a labels API on localhost that answers STATUS with LIVE."""
    LIVE = []
    STATUS = 200

    def do_GET(self):
        data = json.dumps([{"name": n} for n in self.LIVE]).encode()
        self.send_response(self.STATUS)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *args):
        pass


# v1.92.0: a local stand-in for the pulls files API. FILES[scenario] is the
# whole list; the server pages it by 100 as the API does.
FILES = {}


class Files(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        m = re.match(r"/(\w+)/files\?per_page=100&page=(\d+)$", self.path)
        if not m or m[1] not in FILES:
            self.send_response(404)
            self.end_headers()
            return
        page = int(m[2])
        body = json.dumps(FILES[m[1]][(page - 1) * 100:page * 100]).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


def live_labels(names, status=200):
    Labels.LIVE = list(names)
    Labels.STATUS = status
    srv = http.server.HTTPServer(("127.0.0.1", 0), Labels)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, f"http://127.0.0.1:{srv.server_address[1]}/labels"


def main():
    text = open(YML).read()
    job = job_text(text)
    shape(text, job)
    body = script(job)
    with tempfile.TemporaryDirectory() as tmp:
        r, base = repo(tmp)
        fixture_settings(r)
        rc, out = run(body, r, "row/41-store", base)
        check(rc == 0 and "docs/SPEC.md" in out, f"R1 row #41 in a SPEC table: green (rc {rc})")
        rc, out = run(body, r, "row/88-barrier", base)
        check(rc == 1 and "::error::Row: issue #88" in out and "ROADMAP.md does not count" in out, f"R2 row #88 in ROADMAP only: red, SPEC only (rc {rc})")
        rc, out = run(body, r, "row/5-missing", base)
        check(rc == 1 and "::error::Row: issue #5" in out and "one SPEC row" in out, f"R3 row #5 absent: red, naming the rule (rc {rc})")
        rc, out = run(body, r, "fix/lint", base, labels='["bug", "main-fix"]')
        check(rc == 0 and "exempt label 'main-fix'" in out, f"R4 the main-fix label: green (rc {rc})")
        rc, out = run(body, r, "fix/lint", base, labels='["bug"]')
        check(rc == 1 and "::error::Row: head branch 'fix/lint' is not row/<n>-*" in out and "one SPEC row" in out,
              f"R5 a non-row branch, no exempt label: red, naming the rule (rc {rc})")
        rc, out = run(body, r, "row/99-new", base)
        check(rc == 1 and "::error::Row: issue #99" in out, f"R6 row #99 only on the head: red, the base is read (rc {rc})")
        rc, out = run(body, r, "row/77-prose", base)
        check(rc == 1, f"R7 #77 in SPEC prose only: red (rc {rc})")
        rc, out = run(body, r, "row/12-short", base)
        check(rc == 1, f"R8 #12 does not match #123 (rc {rc})")
        rc, out = run(body, r, "row/55-other", base)
        check(rc == 1, f"R9 other/repo#55 does not count (rc {rc})")
        rc, out = run(body, r, "merge-train/2026-11-22", base)
        check(rc == 0 and "exempt branch prefix" in out, f"R10 a merge-train/ branch: green (rc {rc})")
        rc, out = run(body, r, "chore/x", base, labels='["std"]', url="http://localhost:9/labels")
        check(rc == 1 and "::warning::Row: the live labels could not be read" in out and "exempt label" not in out
              and "::error::Row: head branch 'chore/x' is not row/<n>-*" in out,
              f"R11 labels API unreachable: warning, event labels discarded, red (rc {rc})")
        rc, out = run(body, r, "row/41-store", "")
        check(rc == 1 and "::error::Row: no base commit" in out, f"R12 no base commit: red (rc {rc})")
        srv, url = live_labels(["bug"])
        try:
            rc, out = run(body, r, "chore/lint", base, labels='["ci"]', url=url)
        finally:
            srv.shutdown()
            srv.server_close()
        check(rc == 1 and "::warning::" not in out and "::error::Row: head branch 'chore/lint' is not row/<n>-*" in out,
              f"R13 an exempt label removed since the event: red, the live labels replace the event's (rc {rc})")
        srv, url = live_labels([], status=500)
        try:
            rc, out = run(body, r, "row/5-missing", base, labels='["ci"]', url=url)
        finally:
            srv.shutdown()
            srv.server_close()
        check(rc == 1 and "::warning::Row: the live labels could not be read" in out and "exempt label" not in out
              and "::error::Row: issue #5" in out,
              f"R14 the live labels lookup fails: the event's exempt label is discarded, no SPEC row: red (rc {rc})")
        rc, out = run(body, r, "dependabot/go_modules/x-1.2.3", base, author="dependabot[bot]")
        check(rc == 0 and "exempt author 'dependabot[bot]'" in out, f"R15 a dependabot[bot] pull request: green (rc {rc})")
        rc, out = run(body, r, "dependabot/go_modules/x-1.2.3", base, author="dependabot")
        check(rc == 1 and "exempt author" not in out and "::error::Row: head branch" in out,
              f"R16 a look-alike author login: red (rc {rc})")
        FILES.update({
            "ci": [{"filename": ".github/workflows/testdata/runner-select-tests.py"},
                   {"filename": "test/ci/workflows/testdata/x.py"}],
            "code": [{"filename": ".github/workflows/ci.yml"}, {"filename": "pkg/store/store.go"}],
            "gates": [{"filename": "test/buildgates/testdata/runner-select-tests.py"}],
            "rename": [{"filename": ".github/moved.go", "previous_filename": "pkg/moved.go"}],
            "many": [{"filename": f".github/workflows/testdata/f{i}.py"} for i in range(150)],
            "empty": [],
        })
        srv = http.server.HTTPServer(("localhost", 0), Files)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        u = f"http://localhost:{srv.server_port}"
        try:
            rc, out = run(body, r, "fix/w1-wait-age", base, files=f"{u}/ci/files?per_page=100")
            check(rc == 0 and "CI-only change (branch prefix 'fix/'): all 2 changed paths" in out,
                  f"C1 fix/ branch, CI paths only: green (rc {rc})")
            rc, out = run(body, r, "fix/w1-wait-age", base, files=f"{u}/code/files?per_page=100")
            check(rc == 1 and "1 changed path(s) are outside ROW_CI_PATHS, first pkg/store/store.go" in out
                  and "::error::Row: head branch 'fix/w1-wait-age'" in out,
                  f"C2 fix/ branch with a code path: red (rc {rc})")
            rc, out = run(body, r, "chore/gates", base, title="CI: W1 wait age", files=f"{u}/gates/files?per_page=100")
            check(rc == 0 and "title prefix 'ci:'" in out, f"C3 ci: title, build gates only: green (rc {rc})")
            rc, out = run(body, r, "fix/w1-wait-age", base, files="http://localhost:9/x/files?per_page=100")
            check(rc == 1 and "::warning::Row: branch prefix 'fix/', but the changed files could not be read" in out,
                  f"C4 files API unreachable: warning, red (rc {rc})")
            rc, out = run(body, r, "ci/move", base, files=f"{u}/rename/files?per_page=100")
            check(rc == 1 and "first pkg/moved.go" in out, f"C5 a rename from outside ROW_CI_PATHS: red (rc {rc})")
            rc, out = run(body, r, "ci/many", base, files=f"{u}/many/files?per_page=100")
            check(rc == 0 and "all 150 changed paths" in out, f"C6 150 CI paths over two pages: green (rc {rc})")
            rc, out = run(body, r, "ci/empty", base, files=f"{u}/empty/files?per_page=100")
            check(rc == 1 and "(no changed files)" in out, f"C6 an empty file list: red (rc {rc})")
            rc, out = run(body, r, "row/5-missing", base, title="ci: x", files=f"{u}/ci/files?per_page=100")
            check(rc == 1 and "::error::Row: issue #5" in out and "CI-only" not in out,
                  f"C7 a row/ branch is never read as CI-only (rc {rc})")
        finally:
            srv.shutdown()
            srv.server_close()
    print(f"{'ALL PASS' if not FAILS else f'{len(FAILS)} FAILED'}")
    sys.exit(1 if FAILS else 0)


main()
