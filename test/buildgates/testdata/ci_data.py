"""ci_data v1 (ci-template v1.86.0): where the CI files are, and the
repository's DATA, for the template's tests, so a port copies the tests
unchanged and writes data only.

Two layouts are found by walking up from the test file:
  the handbook:   <dir>/ci.yml beside ci-image-cache.sh (the template)
  a repository:   <root>/.github/workflows/ci.yml, scripts under <root>/scripts/
A repository's data is <root>/.github/ci-template-data.json, one JSON object;
each key replaces the template's default of the same name (the tests list
their keys), and an unknown key fails the load, so a typo is never silent.
The handbook has no data file: every test runs on its defaults.

  import sys, os; sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
  import ci_data
  P = ci_data.paths(__file__)            # P.ci, P.script("ci-image-cache.sh")
  D = ci_data.load(__file__, {"consumers": [...], ...})
  ci_data.script(__file__, "ci-affected.py")   # its path, or None for a recipe

A script lives at scripts/<name> unless the data's script_paths names
another path relative to the root, or null: the repository implements that
script as Makefile recipes (go-luks2) and its own tests hold them, so the
checks that execute the script do not apply (the ci.yml checks still do).
"""
import json
import os

DATA = os.path.join(".github", "ci-template-data.json")


class Paths:
    def __init__(self, root, ci, scripts, template):
        self.root, self.ci, self.scripts, self.template = root, ci, scripts, template

    def script(self, name):
        return os.path.join(self.scripts, name)


def paths(test_file):
    d = os.path.dirname(os.path.abspath(test_file))
    while True:
        if os.path.isfile(os.path.join(d, "ci.yml")) and os.path.isfile(os.path.join(d, "ci-image-cache.sh")):
            return Paths(d, os.path.join(d, "ci.yml"), d, True)
        wf = os.path.join(d, ".github", "workflows", "ci.yml")
        if os.path.isfile(wf):
            return Paths(d, wf, os.path.join(d, "scripts"), False)
        up = os.path.dirname(d)
        if up == d:
            raise SystemExit(f"ci_data: no ci.yml above {test_file}")
        d = up


def load(test_file, defaults):
    p = paths(test_file)
    out = dict(defaults)
    f = os.path.join(p.root, DATA)
    if p.template or not os.path.isfile(f):
        return out
    with open(f, encoding="utf-8") as fh:
        data = json.load(fh)
    if not isinstance(data, dict):
        raise SystemExit(f"ci_data: {DATA} is not a JSON object")
    known = set(defaults) | {"version", "comment"}
    # A key another test reads is allowed here; only a key no test knows fails.
    known |= KNOWN_KEYS
    bad = sorted(set(data) - known)
    if bad:
        raise SystemExit(f"ci_data: {DATA} has unknown key(s): {', '.join(bad)}")
    for k in defaults:
        if k in data:
            out[k] = data[k]
    return out


def script(test_file, name):
    """The path of the template script `name`, or None when the repository
    implements it as Makefile recipes (data script_paths: {name: null})."""
    p = paths(test_file)
    if p.template:
        return p.script(name)
    over = load(test_file, {"script_paths": {}})["script_paths"]
    if not isinstance(over, dict):
        raise SystemExit(f"ci_data: {DATA} script_paths is not an object")
    if name in over:
        return None if over[name] is None else os.path.join(p.root, over[name])
    return p.script(name)


# Every key a template test reads (ci-v185-tests.py, ci-v186-tests.py).
KNOWN_KEYS = {
    "consumers", "go_cache_saves", "class_jobs", "pool_jobs", "it_needs",
    "aggregators", "selector_jobs", "go_scoped_jobs", "audit_exempt",
    "it_family", "unit_job", "unit_selection", "soak", "cache_classes",
    "it_build_target", "it_shards", "schedule",
    "script_paths", "cache_cmd", "resolve_token", "build_step_jobs", "it_apk_sum",
    "output_gates", "once_skip_queue", "lint_gates", "coverage_job", "actions_write_jobs",
}
