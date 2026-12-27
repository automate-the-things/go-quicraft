"""Tests for ci-template v1.86.2 and v1.86.3: artifact downloads time out and
are retried once.

  D1  ci.yml has at least one actions/download-artifact step.
  D2  every actions/download-artifact step carries timeout-minutes: 10.
  D3  every first try has an id and continue-on-error: true, and the step
      after it is its retry: the same action, inputs and ten-minute limit,
      an id of <first>_retry, and an `if:` that is the first try's condition
      and `steps.<first>.outcome != 'success'`. The retry of a handover into
      runner.temp is continue-on-error (the registry pull follows); the
      retry of any other download is not, so its failure fails the job.
      A repository's own pair is accepted as it is: a retry whose `if:` is
      the first try's condition and `steps.<first>.outcome == 'failure'` (or
      `!= 'success'`), whatever its id, and with no continue-on-error, so a
      failed retry fails the job.
  D4  no download step is tried a third time.
  D5  the step after each retry writes to the job summary from both outcomes
      (from the first try's alone after a repository's own retry, which
      fails the job when it fails) and runs under the first try's condition.
  D6  that step's script names the path the job took: the first try, the
      retry, or the registry pull after two failures (run with bash).
  D7  every IMAGE_TAR in the job that names the download's directory is set
      only when one of the two tries succeeded, so after two failures the
      pull step goes to the registry.
  D8  a step that fails when a hosted job could not take its handover reads
      the expected handover (HANDOFF), not the gated IMAGE_TAR.
  D9  line 1 is ci-template v1.86.3 or later.

  python3 -I test/buildgates/testdata/ci-download-timeout-tests.py
"""
import os
import re
import shutil
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
# LOCAL (go-quicraft): ci.yml lives under .github/workflows/.
CI = os.path.join(HERE, "..", "..", "..", ".github", "workflows", "ci.yml")

failures = []
passed = 0


def check(cond, msg):
    global passed
    if cond:
        passed += 1
    else:
        failures.append(msg)


def steps(lines):
    """[(line number, step lines, job name)] for each `- ` step in a job."""
    out = []
    cur = None
    ind = None
    job = None
    for i, line in enumerate(lines, 1):
        mj = re.match(r"^  ([A-Za-z0-9_-]+):\s*$", line)
        if mj:
            if cur:
                out.append(cur)
                cur = None
            job = mj.group(1)
            continue
        m = re.match(r"^( *)- [A-Za-z-]+:", line)
        if m and len(m.group(1)) >= 6:
            if cur:
                out.append(cur)
            cur = (i, [line], job)
            ind = len(m.group(1))
            continue
        if cur is None:
            continue
        stripped = line.strip()
        if stripped and not stripped.startswith("#") and len(line) - len(line.lstrip()) <= ind:
            out.append(cur)
            cur = None
            continue
        cur[1].append(line)
    if cur:
        out.append(cur)
    return out


def key(step, name):
    for l in step:
        if l.strip().startswith("#"):
            continue
        m = re.match(r"^ *(?:- )?%s: *(.*?)\s*(?:#.*)?$" % re.escape(name), l)
        if m:
            return m.group(1)
    return None


def inner(cond):
    m = re.match(r"^\$\{\{ *(.*?) *\}\}$", cond or "")
    return m.group(1) if m else cond


def code(step):
    return [l for l in step if not l.strip().startswith("#")]


def with_block(step):
    out = []
    on = False
    for l in code(step):
        if re.match(r"^ +with:", l):
            on = True
            continue
        if on and re.match(r"^ {10,}\S", l):
            out.append(l.strip())
        elif on:
            on = False
    return out


LINES = open(CI).read().split("\n")
STEPS = steps(LINES)


def is_dl(s):
    return any(re.match(r"^ *(- )?uses: actions/download-artifact@", l) for l in s)


m1 = re.match(r"^# ci-template: v1\.(\d+)\.(\d+)", LINES[0])
check(m1 and (int(m1.group(1)), int(m1.group(2))) >= (86, 3),
      "D9 line 1 is not ci-template v1.86.3 or later: " + LINES[0][:60])

DL = [(k, n, s, j) for k, (n, s, j) in enumerate(STEPS) if is_dl(s)]
check(DL, "D1 ci.yml has no actions/download-artifact step")

def own_retry(k):
    """True when STEPS[k] is a repository's own retry of the step before it."""
    if k == 0:
        return False
    pn, p, pj = STEPS[k - 1]
    pid = key(p, "id")
    return bool(is_dl(p) and pj == STEPS[k][2] and pid and key(p, "continue-on-error") == "true"
                and re.search(r"steps\.%s\.outcome *(==|!=) *'(failure|success)'" % re.escape(pid),
                              key(STEPS[k][1], "if") or ""))


firsts = []
for k, n, s, j in DL:
    body = "\n".join(code(s))
    check(re.search(r"(?m)^ +timeout-minutes: 10\b", body),
          "D2 the download step at ci.yml line %d has no timeout-minutes: 10" % n)
    sid = key(s, "id")
    if (sid and sid.endswith("_retry")) or own_retry(k):
        continue
    firsts.append((k, n, s, j, sid))

for k, n, s, j, sid in firsts:
    check(sid, "D3 the first try at ci.yml line %d has no id" % n)
    check(key(s, "continue-on-error") == "true",
          "D3 the first try at ci.yml line %d is not continue-on-error: true" % n)
    if not sid:
        continue
    if k + 2 >= len(STEPS):
        check(False, "D3 the first try at ci.yml line %d has no retry and summary after it" % n)
        continue
    rn, r, rj = STEPS[k + 1]
    check(is_dl(r) and rj == j, "D3 the step after the first try at line %d is not a download retry" % n)
    own = own_retry(k + 1) and key(r, "id") != "%s_retry" % sid
    if not own:
        check(key(r, "id") == "%s_retry" % sid, "D3 the retry at line %d is not id %s_retry" % (rn, sid))
    check(key(r, "uses") == key(s, "uses"), "D3 the retry at line %d uses another action" % rn)
    check(with_block(r) == with_block(s), "D3 the retry at line %d has other inputs" % rn)
    check(re.search(r"(?m)^ +timeout-minutes: 10\b", "\n".join(code(r))),
          "D3 the retry at line %d has no timeout-minutes: 10" % rn)
    if own:
        check(key(r, "continue-on-error") is None,
              "D3 the repository's own retry at line %d is continue-on-error, so a failed retry is not seen" % rn)
    elif re.search(r"runner\.temp *\}\}/", key(s, "path") or ""):
        check(key(r, "continue-on-error") == "true",
              "D3 the retry at line %d is not continue-on-error: true" % rn)
    else:
        check(key(r, "continue-on-error") is None,
              "D3 the retry at line %d of a download with no registry pull is continue-on-error" % rn)
    want = "steps.%s.outcome != 'success'" % sid
    fc = inner(key(s, "if"))
    rc = inner(key(r, "if"))
    if own:
        wants = ["steps.%s.outcome == 'failure'" % sid, want]
        ok = [w if not fc else f % (fc, w) for w in wants for f in ("(%s) && %s", "%s && %s")]
        if fc and "||" in fc:
            ok = [w if not fc else "(%s) && %s" % (fc, w) for w in wants]
    else:
        ok = [want if not fc else "(%s) && %s" % (fc, want)]
    check(rc in ok,
          "D3 the retry at line %d does not run on the first try's condition and failure: %s" % (rn, rc))
    # D4: nothing downloads a third time.
    sn, sm, sj = STEPS[k + 2]
    check(not is_dl(sm), "D4 a third download follows the retry at line %d" % rn)
    check(not re.search(r"steps\.%s_retry\.outcome *!= *'success'" % re.escape(sid),
                        "\n".join(l for _, st, jj in STEPS if jj == j and is_dl(st) for l in st)),
          "D4 a download step runs after the retry %s_retry fails" % sid)
    # D5: the summary step.
    sb = "\n".join(code(sm))
    check("GITHUB_STEP_SUMMARY" in sb, "D5 the step at line %d does not write the job summary" % sn)
    check("steps.%s.outcome" % sid in sb and (own or "steps.%s_retry.outcome" % sid in sb),
          "D5 the summary step at line %d does not read both outcomes" % sn)
    check(inner(key(sm, "if")) == fc, "D5 the summary step at line %d runs on another condition" % sn)
    # D6: the script, run with bash for each path.
    run = []
    on = False
    for l in sm:
        if re.match(r"^ +run: \|", l):
            on = True
            continue
        if on:
            if l.strip() and len(l) - len(l.lstrip()) <= 8:
                break
            run.append(l)
    script = "\n".join(x[10:] if x.startswith(" " * 10) else x.strip() for x in run)
    bash = shutil.which("bash")
    if bash and script:
        paths = (("success", "skipped", "first try"),
                 ("failure", "success", "retry"),
                 ("failure", "failure", "registry"))
        if own:
            # The job reaches this step after a failed first try only when
            # its own retry succeeded.
            paths = (("success", "", "first try"), ("failure", "", "retry"))
        for first, retry, want_text in paths:
            with tempfile.TemporaryDirectory() as d:
                summ = os.path.join(d, "summary")
                env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "GITHUB_STEP_SUMMARY": summ,
                       "WHAT": "the download", "FIRST": first, "RETRY": retry}
                p = subprocess.run([bash, "-eo", "pipefail", "-c", script], env=env,
                                   capture_output=True, text=True, timeout=30)
                got = open(summ).read() if os.path.exists(summ) else ""
                check(p.returncode == 0 and want_text in got,
                      "D6 the summary at line %d for %s/%s says %r (rc %d), not %r"
                      % (sn, first, retry, got.strip(), p.returncode, want_text))
                if retry == "failure":
                    check("::warning" in p.stdout, "D6 two failed downloads at line %d warn" % sn)
    else:
        check(False, "D6 no bash, or no script in the summary step at line %d" % sn)
    # D7: IMAGE_TAR lines that name this download's directory.
    dpath = key(s, "path") or ""
    md = re.search(r"/([A-Za-z0-9._-]+)\s*$", dpath)
    ddir = md.group(1) if md else None
    gate = "(steps.%s.outcome == 'success' || steps.%s_retry.outcome == 'success') && " % (sid, sid)
    for nn, st, jj in STEPS[k + 3:]:
        if jj != j:
            break
        if ddir is None:
            break
        for l in code(st):
            mt = re.match(r"^ +IMAGE_TAR: (.*?)\s*(#.*)?$", l)
            if mt and ("/%s/" % ddir) in mt.group(1):
                check(mt.group(1).startswith("${{ " + gate),
                      "D7 IMAGE_TAR in the step at line %d is not gated on %s: %s" % (nn, sid, mt.group(1)[:80]))
        # D8: the handover check reads HANDOFF.
        sb2 = "\n".join(code(st))
        check("$IMAGE_REF$IMAGE_TAR" not in sb2,
              "D8 the step at line %d tests the gated IMAGE_TAR for a handover it could not take" % nn)
        if "$IMAGE_REF$HANDOFF" in sb2:
            check(re.search(r"(?m)^ +HANDOFF: \$\{\{ .*%s" % re.escape(ddir), sb2),
                  "D8 the step at line %d reads HANDOFF but does not set it" % nn)

if failures:
    for f in failures:
        print("FAIL:", f)
    print("ci-download-timeout-tests: %d passed, %d failed" % (passed, len(failures)))
    sys.exit(1)
print("ci-download-timeout-tests: %d download steps (%d retried), %d checks passed"
      % (len(DL), len(firsts), passed))
