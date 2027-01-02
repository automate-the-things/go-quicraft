"""Tests for release-on-push.yml and release-publish.sh.

Every tag has a release and the numbers are contiguous: the tag is pushed only
after the gates passed and a complete draft exists. A local bare repository is
the remote; a stub gh keeps the releases in a JSON file; a stub docker logs.

  python3 -I test/buildgates/testdata/release-publish-tests.py
"""
import json
import os
import re
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(HERE)))
SCRIPT = os.path.join(ROOT, "scripts", "release-publish.sh")
WORKFLOW = os.path.join(ROOT, ".github", "workflows", "release-on-push.yml")

GH = r'''#!/usr/bin/env python3
import json, os, subprocess, sys
d = os.environ["STUB_DIR"]; path = d + "/releases.json"
r = json.load(open(path)) if os.path.exists(path) else {}
a = sys.argv[1:]
open(d + "/calls", "a").write("gh " + " ".join(a[:3]) + "\n")
if os.environ.get("GH_FAIL") == a[1]:
    sys.exit("HTTP 502")
if a[0] == "run":
    c = a[a.index("--commit") + 1]
    assert a == ["run", "list", "--workflow", "CI", "--branch", "main", "--event", "push", "--commit", c,
                 "--json", "conclusion", "--jq", '.[] | "run \\(.conclusion)"'], a
    runs = json.load(open(d + "/runs.json")) if os.path.exists(d + "/runs.json") else {}
    print("\n".join("run " + x for x in runs.get(c, []))); sys.exit()
assert a[0] == "release", a
cmd, tag = a[1], a[2]
if cmd == "list":
    assert a[2:] == ["--limit", "1000", "--json", "tagName,isDraft", "--jq", ".[] | select(.isDraft) | .tagName"], a
    print("\n".join(t for t in r if r[t]["draft"])); sys.exit()
if cmd == "view":
    if tag not in r: sys.exit("release not found")
    if "isDraft" in a: print(str(r[tag]["draft"]).lower())
    elif "isDraft,name" in a: print(str(r[tag]["draft"]).lower(), r[tag]["name"])
    else: print("\n".join("%s %d" % (n, s) for n, s in r[tag]["assets"]))
elif cmd == "create":
    if tag in r: sys.exit("a release with the same tag name already exists")
    if [x for x in a if x.startswith("--target")]: sys.exit("HTTP 403: Resource not accessible by integration (--target)")
    tagged = subprocess.run(["git", "ls-remote", "--tags", "origin", tag], capture_output=True, text=True).stdout
    skip, files = False, []
    for x in a[3:]:
        if skip: skip = False; continue
        if x in ("--title", "--notes-file"): skip = True; continue
        if not x.startswith("--"): files.append([os.path.basename(x), os.path.getsize(x)])
    if os.environ.get("GH_LOSE_ASSET"): files.pop()
    r[tag] = {"draft": "--draft" in a, "pre": "--prerelease" in a,
              "notes": open(a[a.index("--notes-file") + 1]).read(), "assets": files, "tagged_first": bool(tagged),
              "name": a[a.index("--title") + 1]}
    if os.environ.get("GH_MEANWHILE"): subprocess.run(["sh", "-ec", os.environ["GH_MEANWHILE"]], check=True)
elif cmd == "edit":
    if a[3] == "--title": r[tag]["name"] = a[4]
    else:
        assert a[3:] == ["--draft=false"], a
        r[tag]["draft"] = False
elif cmd == "delete":
    assert "--cleanup-tag" not in a
    del r[tag]
else: sys.exit("stub gh: unexpected " + " ".join(a))
json.dump(r, open(path, "w"))
'''
DOCKER = '#!/bin/sh\necho "docker $*" >> "$STUB_DIR/calls"\n[ -z "$DOCKER_FAIL" ]\n'
# GitHub's refusal, for the job's token only: a tag on a commit whose workflow
# files are not those of main. A person's push has no JOB_TOKEN here.
UPDATE = r'''#!/bin/sh
case "$JOB_TOKEN $1" in "1 refs/tags/"*) ;; *) exit 0 ;; esac
git diff --quiet "$3^{commit}" refs/heads/main -- .github/workflows && exit 0
echo "refusing to allow a GitHub App to create or update a workflow without workflows permission" >&2
exit 1
'''
CI_FILE = ".github/workflows/ci.yml"

# git_fixture_test.go's gitFixtureSettings: a push can start a detached
# maintenance run on the receiving side, which goes on writing below the
# directory while it is removed. The environment does not reach that side, so
# they go into the bare repository's own configuration file.
GIT_FIXTURE_SETTINGS = (("gc.auto", "0"), ("gc.autoDetach", "false"),
                        ("maintenance.auto", "false"), ("receive.autogc", "false"))

failures = []


def check(cond, msg):
    if not cond:
        failures.append(msg)


class Repo:
    def __init__(self, root):
        self.work, self.stub, self.assets = (os.path.join(root, x) for x in ("work", "stub", "assets"))
        self.bare = os.path.join(root, "remote.git")
        os.mkdir(self.stub), os.mkdir(self.assets)
        for name, body in (("gh", GH), ("docker", DOCKER)):
            with open(os.path.join(self.stub, name), "w") as f:
                f.write(body)
            os.chmod(os.path.join(self.stub, name), 0o700)
        self.env = {"PATH": self.stub + ":" + os.environ["PATH"], "HOME": root, "STUB_DIR": self.stub,
                    "GIT_CONFIG_NOSYSTEM": "1", "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.com",
                    "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@example.com",
                    "RELEASE_MODULES": "sdk/go", "RELEASE_IMAGES": "ghcr.io/o/r/x"}
        subprocess.run(["git", "init", "-q", "--bare", "-b", "main", self.bare], check=True, env=self.env)
        hook = os.path.join(self.bare, "hooks", "update")
        os.makedirs(os.path.dirname(hook), exist_ok=True)
        with open(hook, "w") as f:
            f.write(UPDATE)
        os.chmod(hook, 0o700)
        for key, value in GIT_FIXTURE_SETTINGS:
            subprocess.run(["git", "config", "--file", os.path.join(self.bare, "config"), key, value], check=True, env=self.env)
        subprocess.run(["git", "init", "-q", "-b", "main", self.work], check=True, env=self.env)
        self.git("remote", "add", "origin", self.bare)
        with open(os.path.join(self.work, "VERSION"), "w") as f:
            f.write("0.1.0-alpha\n")
        self.git("add", "VERSION")
        with open(os.path.join(self.assets, "tool.tar.gz"), "w") as f:
            f.write("binary")
        with open(os.path.join(self.assets, "SHA256SUMS"), "w") as f:
            f.write(subprocess.run(["sha256sum", "tool.tar.gz"], cwd=self.assets, capture_output=True, text=True).stdout)

    def git(self, *a):
        return subprocess.run(["git", *a], cwd=self.work, env=self.env, check=True, capture_output=True, text=True).stdout.strip()

    def commit(self, msg):
        self.git("commit", "-q", "--allow-empty", "-m", msg)
        self.git("push", "-q", "origin", "main")
        return self.git("rev-parse", "HEAD")

    def change(self, *paths, push=True):
        for p in paths:
            full = os.path.join(self.work, p)
            os.makedirs(os.path.dirname(full), exist_ok=True)
            with open(full, "a") as f:
                f.write("x\n")
            self.git("add", p)
        self.git("commit", "-q", "-m", " ".join(paths))
        if push:
            self.git("push", "-q", "origin", "main")
        return self.git("rev-parse", "HEAD")

    def runs(self, **by_commit):
        with open(os.path.join(self.stub, "runs.json"), "w") as f:
            json.dump({k[1:]: v for k, v in by_commit.items()}, f)

    def script(self, *a, **env):
        out = subprocess.run(["bash", SCRIPT, *a], cwd=self.work, env={**self.env, "JOB_TOKEN": "1", **env}, capture_output=True, text=True)
        return out.returncode, out.stdout + out.stderr

    def plan(self, sha, **env):
        self.git("checkout", "-q", sha)
        path = os.path.join(self.stub, "output")
        open(path, "w").close()
        rc, out = self.script("plan", HEAD_SHA=sha, GITHUB_OUTPUT=path, **env)
        self.git("checkout", "-q", "main")
        return rc, out, dict(x.split("=", 1) for x in open(path).read().splitlines())

    def finish(self, sha, **env):
        path = os.path.join(self.stub, "output")
        open(path, "w").close()
        rc, out = self.script("finish", HEAD_SHA=sha, GITHUB_OUTPUT=path, **env)
        return rc, out, open(path).read().strip()

    def publish(self, tag, sha, **env):
        self.git("checkout", "-q", sha)
        rc, out = self.script("publish", self.assets, RELEASE_TAG=tag, RELEASE_SHA=sha, **env)
        self.git("checkout", "-q", "main")
        return rc, out

    def release(self, tag, sha, **env):
        """publish with an output file: also the lines it wrote there."""
        path = os.path.join(self.stub, "output")
        open(path, "w").close()
        rc, out = self.publish(tag, sha, GITHUB_OUTPUT=path, **env)
        return rc, out, open(path).read().split()

    def wrap_git(self, lines):
        """Shell lines that run before every git command of the script."""
        real = subprocess.run(["which", "git"], capture_output=True, text=True).stdout.strip()
        with open(os.path.join(self.stub, "git"), "w") as f:
            f.write(f'#!/bin/sh\ngit() {{ {real} "$@"; }}\n{lines}\nexec {real} "$@"\n')
        os.chmod(os.path.join(self.stub, "git"), 0o700)

    def tags(self):
        out = self.git("ls-remote", "--tags", "origin")
        return {x.split("refs/tags/")[1] for x in out.splitlines() if not x.endswith("^{}")}

    def releases(self):
        path = os.path.join(self.stub, "releases.json")
        return json.load(open(path)) if os.path.exists(path) else {}

    def calls(self):
        path = os.path.join(self.stub, "calls")
        return open(path).read().splitlines() if os.path.exists(path) else []


def case(fn):
    with tempfile.TemporaryDirectory() as root:
        fn(Repo(root), fn.__name__)


def green(r, n):
    a = r.commit("first")
    rc, out, o = r.plan(a)
    check(rc == 0 and o == {"tag": "v0.1.0-alpha", "version": "0.1.0-alpha", "sha": a}, f"{n}: VERSION is the floor: {out} {o}")
    check(r.tags() == set() and r.releases() == {}, f"{n}: plan writes nothing")
    rc, out = r.publish("v0.1.0-alpha", a)
    rel = r.releases().get("v0.1.0-alpha", {})
    check(rc == 0 and rel.get("draft") is False and rel.get("pre"), f"{n}: published pre-release: {out}")
    check(rel.get("name") == "v0.1.0-alpha", f"{n}: the final title {rel.get('name')}")
    check(rel.get("tagged_first") is False, f"{n}: the draft exists before the tag")
    check(r.tags() == {"v0.1.0-alpha", "sdk/go/v0.1.0-alpha"}, f"{n}: lockstep tags {r.tags()}")
    check({r.git("-C", r.bare, "rev-parse", t + "^{commit}") for t in r.tags()} == {a}, f"{n}: every tag names the released commit")
    check(f"docker buildx imagetools create --tag ghcr.io/o/r/x:v0.1.0-alpha ghcr.io/o/r/x:sha-{a}" in r.calls(), f"{n}: image tag")
    b = r.commit("second")
    rc, out, o = r.plan(b)
    check(o.get("tag") == "v0.1.1-alpha", f"{n}: next PATCH {o}")
    rc, out = r.publish("v0.1.1-alpha", b)
    notes = r.releases().get("v0.1.1-alpha", {}).get("notes", "")
    check(rc == 0 and "- second" in notes and "- first" not in notes, f"{n}: notes since the last tag: {notes!r} {out}")
    rc, out, o = r.plan(b)
    check(rc == 0 and o == {}, f"{n}: a rerun has nothing to release")
    rc, out, o = r.plan(a)
    check(rc == 0 and o == {}, f"{n}: an older green commit gets no number")


def failed_gate_uses_no_number(r, n):
    a = r.commit("gate fails here")
    _, _, first = r.plan(a)
    b = r.commit("fixed")
    _, _, second = r.plan(b)
    check(first["tag"] == second["tag"] == "v0.1.0-alpha" and r.tags() == set(), f"{n}: {first} {second}")


def push_dies_then_resumes(r, n):
    a = r.commit("first")
    rc, _ = r.publish("v0.1.0-alpha", a, DOCKER_FAIL="1")
    check(rc != 0 and r.releases()["v0.1.0-alpha"]["draft"], f"{n}: the image step fails after the tag")
    b = r.commit("second")
    rc, out, o = r.plan(b)
    check(rc != 0 and o == {}, f"{n}: no new number while the draft waits: {out} {o}")
    rc, out, o = r.finish(b, DOCKER_FAIL="1")
    check(rc != 0 and o == "" and r.releases()["v0.1.0-alpha"]["draft"], f"{n}: finish fails with its image step: {out}")
    before = r.releases()["v0.1.0-alpha"]
    seen = len(r.calls())
    rc, out, o = r.finish(b)
    after = r.releases()["v0.1.0-alpha"]
    check(rc == 0 and o == "finished=v0.1.0-alpha" and after == {**before, "draft": False}, f"{n}: the same draft is published: {out}")
    check(not [c for c in r.calls()[seen:] if "create v" in c or "delete" in c], f"{n}: no second draft: {r.calls()[seen:]}")
    check(f"docker buildx imagetools create --tag ghcr.io/o/r/x:v0.1.0-alpha ghcr.io/o/r/x:sha-{a}" in r.calls()[seen:], f"{n}: image of the old commit")
    rc, out, o = r.finish(b)
    check(rc == 0 and o == "", f"{n}: nothing left to finish: {out}")
    _, _, o = r.plan(b)
    check(o.get("tag") == "v0.1.1-alpha" and o.get("sha") == b, f"{n}: the same run then releases its own commit: {o}")


def finish_lookup_fails_once(r, n):
    # A failed lookup must not read as "no interrupted release".
    a = r.commit("first")
    r.publish("v0.1.0-alpha", a, DOCKER_FAIL="1")
    rc, out, o = r.finish(a, GH_FAIL="view")
    check(rc != 0 and "cannot tell" in out and o == "" and r.releases()["v0.1.0-alpha"]["draft"], f"{n}: {rc} {out}")
    rc, out, o = r.finish(a)
    check(rc == 0 and o == "finished=v0.1.0-alpha", f"{n}: the next run finishes it: {out}")


def older_draft_is_named(r, n):
    a = r.commit("first")
    r.publish("v0.1.0-alpha", a, DOCKER_FAIL="1")
    b = r.commit("second")
    r.git("tag", "v0.2.0", b)
    r.git("push", "-q", "origin", "v0.2.0")
    c = r.commit("third")
    rc, out, o = r.finish(c)
    check(rc == 0 and o == "" and r.releases()["v0.1.0-alpha"]["draft"], f"{n}: finish looks at the highest tag only: {out}")
    rc, out, o = r.plan(c)
    check(rc == 0 and o.get("tag") == "v0.2.1-alpha", f"{n}: the warning holds no release: {out} {o}")
    check(out.count("::warning::") == 1 and "::warning::release v0.1.0-alpha is still a draft" in out, f"{n}: the draft is named: {out}")
    rc, out, o = r.plan(c, GH_FAIL="list")
    check(rc == 0 and o.get("tag") == "v0.2.1-alpha" and "::warning::cannot list the draft releases" in out, f"{n}: a failed lookup is said: {out} {o}")
    # The draft of the next number is replaced by the next publish: not an older one.
    r.publish("v0.2.1-alpha", c, GH_LOSE_ASSET="1")
    rc, out, o = r.plan(c)
    check(r.releases()["v0.2.1-alpha"]["draft"] and "release v0.2.1-alpha is still" not in out, f"{n}: a newer draft is not named: {out}")
    path = os.path.join(r.stub, "releases.json")
    rel = r.releases()
    rel["v0.1.0-alpha"]["draft"] = False
    json.dump(rel, open(path, "w"))
    rc, out, o = r.plan(c)
    check(rc == 0 and "::warning::" not in out, f"{n}: no warning once it is published: {out}")


def draft_of_the_same_number(r, n):
    path = os.path.join(r.stub, "releases.json")
    a = r.commit("first")
    r.publish("v0.1.0-alpha", a, DOCKER_FAIL="1")
    entry = r.releases()["v0.1.0-alpha"]
    b = r.commit("second")
    for highest, older, newer in (("v0.2.0-alpha", (), ("v0.2.0-rc.2", "v0.2.0")), ("v0.2.0", ("v0.2.0-alpha", "v0.2.0-rc.10"), ("v0.2.1-rc.1",))):
        r.git("tag", highest, b)
        r.git("push", "-q", "origin", highest)
        for draft in older + newer:
            json.dump({draft: dict(entry)}, open(path, "w"))
            rc, out, o = r.plan(b)
            named = f"::warning::release {draft} is still a draft and older than {highest}" in out
            check(rc == 0 and named == (draft in older) and out.count("::warning::") == named, f"{n}: draft {draft} beside {highest}: {out}")


def another_commit_checked_out(r, n):
    a = r.commit("first")
    r.commit("second")  # stays checked out
    path = os.path.join(r.stub, "output")
    open(path, "w").close()
    for args, env in ((("plan",), {"HEAD_SHA": a, "GITHUB_OUTPUT": path}),
                      (("publish", r.assets), {"RELEASE_TAG": "v0.1.0-alpha", "RELEASE_SHA": a})):
        rc, out = r.script(*args, **env)
        check(rc != 0 and f"the checkout is not {a}" in out, f"{n}: {args[0]}: {rc} {out}")
        check(open(path).read() == "" and r.tags() == set() and r.releases() == {}, f"{n}: {args[0]} leaves nothing: {r.tags()} {r.releases()}")


def version_without_patch(r, n):
    with open(os.path.join(r.work, "VERSION"), "w") as f:
        f.write("1.0\n")
    r.git("add", "VERSION")
    rc, out, o = r.plan(r.commit("first"))
    check(rc != 0 and "VERSION does not name" in out and o == {}, f"{n}: {rc} {out} {o}")
    check(r.tags() == set() and r.releases() == {}, f"{n}: leaves nothing: {r.tags()} {r.releases()}")


def publish_rerun_keeps_the_draft(r, n):
    a = r.commit("first")
    r.publish("v0.1.0-alpha", a, DOCKER_FAIL="1")
    seen = len(r.calls())
    rc, out = r.publish("v0.1.0-alpha", a)
    check(rc == 0 and r.releases()["v0.1.0-alpha"]["draft"] is False, f"{n}: {out}")
    check(not [c for c in r.calls()[seen:] if "delete" in c], f"{n}: a tagged draft is never deleted")


def draft_deleted_by_a_person(r, n):
    a = r.commit("first")
    r.publish("v0.1.0-alpha", a, DOCKER_FAIL="1")
    os.unlink(os.path.join(r.stub, "releases.json"))
    b = r.commit("second")
    rc, out, o = r.finish(b)
    check(rc == 0 and o == "", f"{n}: no draft to finish: {out}")
    rc, out, o = r.plan(b)
    check(rc == 0 and o.get("tag") == "v0.1.0-alpha" and o.get("sha") == a, f"{n}: made again first: {out} {o}")
    rc, out = r.publish("v0.1.0-alpha", a)
    check(rc == 0 and r.releases()["v0.1.0-alpha"]["draft"] is False, f"{n}: {out}")


def draft_deleted_then_upload_dies(r, n):
    # The tag stands, so only the title tells a half-uploaded draft from a checked one.
    a = r.commit("first")
    r.publish("v0.1.0-alpha", a, DOCKER_FAIL="1")
    os.unlink(os.path.join(r.stub, "releases.json"))
    rc, out = r.publish("v0.1.0-alpha", a, GH_LOSE_ASSET="1")
    check(rc != 0 and "every asset" in out, f"{n}: the second upload fails: {out}")
    b = r.commit("second")
    rc, out, o = r.finish(b)
    check(rc == 0 and o == "" and r.releases()["v0.1.0-alpha"]["draft"], f"{n}: finish publishes no incomplete draft: {out}")
    rc, out, o = r.plan(b)
    check(rc == 0 and o.get("tag") == "v0.1.0-alpha" and o.get("sha") == a, f"{n}: the old tag is made again: {out} {o}")
    rc, out = r.publish("v0.1.0-alpha", a)
    rel = r.releases()["v0.1.0-alpha"]
    check(rc == 0 and rel["draft"] is False and len(rel["assets"]) == 2, f"{n}: a rerun of publish replaces it: {out}")


def draft_incomplete_or_stale(r, n):
    a = r.commit("first")
    rc, out = r.publish("v0.1.0-alpha", a, GH_LOSE_ASSET="1")
    check(rc != 0 and "every asset" in out and r.tags() == set(), f"{n}: an incomplete draft pushes no tag: {out}")
    rc, out = r.publish("v0.1.0-alpha", a)
    check(rc == 0 and len(r.releases()["v0.1.0-alpha"]["assets"]) == 2, f"{n}: the stale draft is replaced: {out}")


def hand_tags(r, n):
    a = r.commit("first")
    r.git("tag", "v0.3.0-alpha", a)
    r.git("push", "-q", "origin", "v0.3.0-alpha")
    rc, out, o = r.finish(a)
    check(rc == 0 and o == "", f"{n}: finish leaves a hand tag alone: {out}")
    rc, out, o = r.plan(a)
    check(rc == 0 and o == {}, f"{n}: a hand tag without a release is left alone: {out}")
    b = r.commit("second")
    _, _, o = r.plan(b)
    check(o.get("tag") == "v0.3.1-alpha", f"{n}: the highest tag counts: {o}")
    r.git("tag", "v0.3.1-alpha", b)
    r.git("push", "-q", "origin", "v0.3.1-alpha")
    rc, out = r.publish("v0.3.1-alpha", b)
    check(rc != 0 and r.releases() == {}, f"{n}: a hand tag taken meanwhile is not adopted: {out}")


def tag(r, name, sha):
    r.git("tag", name, sha)
    r.git("push", "-q", "origin", name)


def candidate_does_not_count(r, n):
    a = r.commit("first")
    tag(r, "v1.0.9-alpha", a)
    b = r.commit("second")
    tag(r, "v1.1.0-rc.1", b)
    rc, out, o = r.plan(b)
    check(rc == 0 and o == {} and "is contained in v1.1.0-rc.1" in out, f"{n}: a candidate's commit gets no alpha: {out} {o}")
    rc, out = r.publish("v1.0.10-alpha", b)
    check(rc != 0 and "v1.1.0-rc.1, tagged while the gates ran" in out and r.releases() == {}, f"{n}: nor when it was tagged while the gates ran: {out}")
    c = r.commit("third")
    _, out, o = r.plan(c)
    check(o.get("tag") == "v1.0.10-alpha", f"{n}: the alphas stay below the candidate: {out} {o}")
    rc, out = r.publish("v1.0.10-alpha", c)
    notes = r.releases().get("v1.0.10-alpha", {}).get("notes", "")
    check(rc == 0 and "- second" in notes and "- third" in notes and "- first" not in notes, f"{n}: notes since the last alpha: {notes!r} {out}")
    with open(os.path.join(r.work, "VERSION"), "w") as f:
        f.write("1.1.0-rc.1\n")
    r.git("add", "VERSION")
    d = r.commit("VERSION names the candidate")
    _, out, o = r.plan(d)
    check(o.get("tag") == "v1.0.11-alpha", f"{n}: a candidate in VERSION is no floor: {out} {o}")
    tag(r, "v1.1.0", d)
    rc, out, o = r.plan(d)
    check(rc == 0 and o == {}, f"{n}: a stable tag's commit gets no alpha: {out} {o}")
    e = r.commit("fifth")
    _, out, o = r.plan(e)
    check(o.get("tag") == "v1.1.1-alpha", f"{n}: a stable tag counts: {out} {o}")


def only_a_candidate(r, n):
    a = r.commit("first")
    tag(r, "v0.2.0-rc.1", a)
    b = r.commit("second")
    _, out, o = r.plan(b)
    check(o.get("tag") == "v0.1.0-alpha", f"{n}: VERSION is the floor: {out} {o}")
    with open(os.path.join(r.work, "VERSION"), "w") as f:
        f.write("0.2.0-rc.1\n")
    r.git("add", "VERSION")
    rc, out, o = r.plan(r.commit("third"))
    check(rc != 0 and o == {} and "no number to count from" in out, f"{n}: no number is invented: {out} {o}")


def interrupted_below_a_candidate(r, n):
    a = r.commit("first")
    r.publish("v0.1.0-alpha", a, DOCKER_FAIL="1")
    b = r.commit("second")
    tag(r, "v0.2.0-rc.1", b)
    c = r.commit("third")
    rc, out, o = r.finish(c)
    check(rc == 0 and o == "finished=v0.1.0-alpha" and r.releases()["v0.1.0-alpha"]["draft"] is False, f"{n}: {out}")
    _, out, o = r.plan(c)
    check(o.get("tag") == "v0.1.1-alpha", f"{n}: then the next number: {out} {o}")


def docs_after_a_candidate(r, n):
    a = r.change("main.go")
    r.publish("v0.1.0-alpha", a)
    b = r.change("main.go")
    tag(r, "v0.2.0-rc.1", b)
    d1, d2 = r.change("docs/a.md"), r.change("docs/b.md")
    for tested in (b, d1):
        r.runs(**{"c" + tested: ["success"]})
        rc, out, o = r.plan(d2)
        check(rc == 0 and o == {}, f"{n}: the code is the candidate's: {out} {o}")
    c = r.change("main.go")
    d3, d4 = r.change("docs/c.md"), r.change("docs/d.md")
    tag(r, "v0.2.0-rc.2", d3)
    r.runs(**{"c" + d3: ["success"]})
    rc, out, o = r.plan(d4)
    check(rc == 0 and o == {}, f"{n}: the tested commit is a candidate: {out} {o}")
    r.runs(**{"c" + c: ["success"]})
    rc, out, o = r.plan(d4)
    check(rc == 0 and o == {}, f"{n}: the candidate contains the code: {out} {o}")
    e = r.change("main.go")
    d5 = r.change("docs/e.md")
    r.runs(**{"c" + e: ["success"]})
    rc, out, o = r.plan(d5)
    check(rc == 0 and o.get("tag") == "v0.1.1-alpha" and o.get("sha") == e, f"{n}: code since the candidate is released: {out} {o}")


def delayed_run_below_a_candidate(r, n):
    a = r.commit("first")
    tag(r, "v1.0.9-alpha", a)
    b = r.commit("second")
    _, out, o = r.plan(b)
    check(o.get("tag") == "v1.0.10-alpha", f"{n}: before the candidate: {out} {o}")
    c = r.commit("third")
    tag(r, "v1.1.0-rc.1", c)
    rc, out = r.publish("v1.0.10-alpha", b)
    check(rc != 0 and "v1.1.0-rc.1, tagged while the gates ran" in out and r.releases() == {}, f"{n}: tagged on a later commit while the gates ran: {out}")
    rc, out, o = r.plan(b)
    check(rc == 0 and o == {} and "is contained in v1.1.0-rc.1" in out, f"{n}: a green run that ends late: {out} {o}")


def only_the_exact_form_is_a_candidate(r, n):
    a = r.commit("first")
    tag(r, "v1.0.9-alpha", a)

    def version(text):
        with open(os.path.join(r.work, "VERSION"), "w") as f:
            f.write(text + "\n")
        r.git("add", "VERSION")
        return r.plan(r.commit("VERSION " + text))

    for text in ("1.1-rc.1", "1.1.0.1-rc.1", "x-rc.1", "01.1.0-rc.1"):
        rc, out, o = version(text)
        check(rc != 0 and o == {} and "does not name an X.Y.Z version" in out, f"{n}: VERSION {text}: {out} {o}")
    for text in ("9.0.0-rc!", "9.0.0-", "9.0.0-a..b", "9.0.0-a/b", "9.0.0+", "vv9.0.0", "9.0.0x",
                 "9.0.0\n4", "9.0.0\n\n4", "9.0.0 4", "9.0.\n0", "9.0.0-rc.\n1", "", " "):
        rc, out, o = version(text)
        check(rc != 0 and o == {} and "does not name an X.Y.Z version" in out, f"{n}: VERSION {text}: {out} {o}")
    for text, want in ((" 1.0.12 \r\n\n", "v1.0.12-alpha"), ("1.1.0+build.7", "v1.1.0-alpha"), ("1.1.1-beta.2+b-1", "v1.1.1-alpha"), ("1.2.0-beta-rcfix", "v1.2.0-alpha"), ("1.3.0-rc.0", "v1.3.0-alpha"), ("1.4.0-rc.1x", "v1.4.0-alpha"),
                       ("1.5.0-rc.1", "v1.0.10-alpha"), ("v1.5.0-rc.12", "v1.0.10-alpha")):
        rc, out, o = version(text)
        check(rc == 0 and o.get("tag") == want, f"{n}: VERSION {text}: {out} {o}")
    b = r.commit("second")
    tag(r, "v1.2.0-beta-rcfix", b)
    _, out, o = r.plan(b)
    check(o == {} and "already is v1.2.0-beta-rcfix" in out, f"{n}: such a tag counts: {out} {o}")
    c = r.commit("third")
    _, out, o = r.plan(c)
    check(o.get("tag") == "v1.2.1-alpha", f"{n}: and gives the next number: {out} {o}")
    tag(r, "v1.1.0-beta-rcfix", c)
    _, out, o = r.plan(c)
    check(o.get("tag") == "v1.2.1-alpha", f"{n}: a lower one keeps no alpha back: {out} {o}")


def only_a_whole_stable_tag_names_a_release(r, n):
    a = r.commit("first")
    tag(r, "v1.0.9-alpha", a)
    b = r.commit("second")
    for name in ("v0.misc", "v0", "v1.0", "v01.0.0", "v0.9.0.1"):
        tag(r, name, b)
        rc, out, o = r.plan(b)
        check(rc == 0 and o.get("tag") == "v1.0.10-alpha", f"{n}: {name} keeps no alpha back: {out} {o}")
    tag(r, "v0.9.0", b)
    rc, out, o = r.plan(b)
    check(rc == 0 and o == {} and "v0.9.0" in out, f"{n}: a lower stable tag does: {out} {o}")


def tagged_during_the_upload(r, n):
    a = r.commit("first")
    tag(r, "v1.0.9-alpha", a)
    b = r.commit("second")
    before = r.tags()
    push = f"git push -q origin {b}:refs/tags/"
    for name, want in (("v1.1.0-rc.1", "v1.1.0-rc.1, tagged while the gates ran"), ("v0.9.0", "v0.9.0, tagged while"),
                       ("v1.2.0-alpha", "v1.2.0-alpha was tagged on")):
        rc, out = r.publish("v1.0.10-alpha", b, GH_MEANWHILE=push + name)
        check(rc != 0 and want in out, f"{n}: {name} pushed during the upload stops the alpha: {rc} {out}")
        check(r.tags() == before | {name}, f"{n}: {name}: no tag is pushed: {r.tags()}")
        check(r.releases() == {}, f"{n}: {name}: the draft is gone: {r.releases()}")
        if failures:
            return   # the release is out; the next round would only repeat that
        r.git("fetch", "-q", "--tags", "origin")
        r.git("push", "-q", "origin", ":refs/tags/" + name)
        r.git("tag", "-d", name)
    rc, out = r.publish("v1.0.10-alpha", b, GH_MEANWHILE=push + "v1.1.0-rc.1", GH_FAIL="delete")
    check(rc != 0 and "could not be deleted" in out and r.tags() == before | {"v1.1.0-rc.1"},
          f"{n}: a draft that cannot be deleted is named: {rc} {out}")
    r.git("fetch", "-q", "--tags", "origin")
    r.git("push", "-q", "origin", ":refs/tags/v1.1.0-rc.1")
    r.git("tag", "-d", "v1.1.0-rc.1")
    rc, out = r.publish("v1.0.10-alpha", b, GH_MEANWHILE=push + "v0.misc")
    check(rc == 0 and r.releases().get("v1.0.10-alpha", {}).get("draft") is False, f"{n}: another tag stops nothing: {rc} {out}")


def nested_tag_taken(r, n):
    a = r.commit("first")
    r.git("tag", "sdk/go/v0.1.0-alpha", a)
    r.git("push", "-q", "origin", "sdk/go/v0.1.0-alpha")
    rc, out, o = r.plan(a)
    check(rc != 0 and o == {} and "already exists" in out, f"{n}: {out}")


def refusals(r, n):
    a = r.commit("first")
    rc, out = r.publish("v0.1.0-alpha", a, GH_FAIL="view")
    check(rc != 0 and "cannot tell" in out and r.tags() == set(), f"{n}: an unreadable release is not a missing one: {out}")
    r.git("checkout", "-q", "-b", "side")
    r.git("commit", "-q", "--allow-empty", "-m", "side")
    side = r.git("rev-parse", "HEAD")
    r.git("checkout", "-q", "main")
    rc, out, o = r.plan(side)
    check(rc != 0 and "not on main" in out and o == {}, f"{n}: a commit off main: {out}")
    with open(os.path.join(r.assets, "tool.tar.gz"), "a") as f:
        f.write("x")
    rc, out = r.publish("v0.1.0-alpha", a)
    check(rc != 0 and "SHA256SUMS" in out and r.releases() == {}, f"{n}: a wrong checksum: {out}")
    os.unlink(os.path.join(r.assets, "SHA256SUMS"))
    rc, out = r.publish("v0.1.0-alpha", a)
    check(rc != 0 and "no SHA256SUMS" in out and r.releases() == {}, f"{n}: missing checksums: {out}")
    r.git("config", "remote.origin.url", r.bare + ".gone")
    rc, out, o = r.plan(a)
    check(rc != 0 and o == {}, f"{n}: an unreadable remote allocates nothing: {out}")


def unreadable_tags(r, n):
    # Only ls-remote fails: it must not read as "the tag is free".
    a = r.commit("first")
    real = subprocess.run(["which", "git"], capture_output=True, text=True).stdout.strip()
    with open(os.path.join(r.stub, "git"), "w") as f:
        f.write(f'#!/bin/sh\n[ "$1" = ls-remote ] && [ -n "$LS_FAIL" ] && exit 128\nexec {real} "$@"\n')
    os.chmod(os.path.join(r.stub, "git"), 0o700)
    rc, out, o = r.plan(a, LS_FAIL="1")
    check(rc != 0 and o == {}, f"{n}: plan: {out}")
    rc, out = r.publish("v0.1.0-alpha", a, LS_FAIL="1")
    check(rc != 0 and r.releases() == {} and r.tags() == set(), f"{n}: publish: {out}")


def nested_tag_moved(r, n):
    # A lockstep tag of an interrupted release that moved or is gone stops it.
    a = r.commit("first")
    r.publish("v0.1.0-alpha", a, DOCKER_FAIL="1")
    b = r.commit("second")
    for args in (("tag", "-f", "sdk/go/v0.1.0-alpha", b), ("tag", "-d", "sdk/go/v0.1.0-alpha")):
        r.git("-C", r.bare, *args)
        r.git("fetch", "-q", "--tags", "--force", "--prune-tags", "origin")  # the next run starts from a fresh checkout
        rc, out, o = r.finish(b)
        check(rc != 0 and "a person must look" in out and o == "", f"{n}: finish after {args[1]}: {out}")
        rc, out = r.publish("v0.1.0-alpha", a)
        check(rc != 0 and r.releases()["v0.1.0-alpha"]["draft"], f"{n}: publish after {args[1]}: {out}")


def nested_tag_taken_meanwhile(r, n):
    # Another writer takes the lockstep tag after the last check: only the atomic push can refuse the set.
    a = r.commit("first")
    real = subprocess.run(["which", "git"], capture_output=True, text=True).stdout.strip()
    with open(os.path.join(r.stub, "git"), "w") as f:
        f.write(f'#!/bin/sh\n[ "$1" != push ] || [ -z "$RACE" ] || {real} -C {r.bare} tag sdk/go/v0.1.0-alpha {a} || exit 3\nexec {real} "$@"\n')
    os.chmod(os.path.join(r.stub, "git"), 0o700)
    rc, out = r.publish("v0.1.0-alpha", a, RACE="1")
    check(rc != 0 and r.tags() == {"sdk/go/v0.1.0-alpha"} and r.releases()["v0.1.0-alpha"]["draft"], f"{n}: {out} {r.tags()}")


def divergent_tag(r, n):
    r.commit("first")
    r.git("checkout", "-q", "-b", "side")
    r.git("commit", "-q", "--allow-empty", "-m", "side")
    r.git("tag", "v0.2.0-alpha")
    r.git("push", "-q", "origin", "v0.2.0-alpha")
    r.git("checkout", "-q", "main")
    b = r.commit("second")
    rc, out, o = r.plan(b)
    check(rc != 0 and "divergent" in out and o == {}, f"{n}: {out}")


def docs_only_commits(r, n):
    a = r.change("main.go")
    rc, out, o = r.plan(a)
    check(rc == 0 and o.get("sha") == a and not [c for c in r.calls() if c.startswith("gh run")], f"{n}: a code commit needs no lookup: {out}")
    r.publish("v0.1.0-alpha", a)
    d = r.change("README.md", "docs/a.png")
    rc, out, o = r.plan(d)
    check(rc == 0 and o == {} and "documentation only" in out, f"{n}: docs after a release: {out} {o}")
    b = r.change("main.go", "docs/b.md")
    d1, d2 = r.change("docs/c.md"), r.change("x/y.md")
    want = {"tag": "v0.1.1-alpha", "version": "0.1.1-alpha", "sha": b}
    r.runs(**{"c" + b: ["success"], "c" + d1: ["success"]})
    rc, out, o = r.plan(d2)
    check(rc == 0 and o == want, f"{n}: a green code commit whose run was replaced is released: {out} {o}")
    for name, runs in (("red", ["failure"]), ("cancelled", ["cancelled"]), ("running", [""])):
        r.runs(**{"c" + b: runs, "c" + d1: ["success"], "c" + d2: ["success"]})
        rc, out, o = r.plan(d2)
        check(rc == 0 and o == {}, f"{n}: a {name} code commit is not released on a docs run: {out} {o}")
    r.runs()
    rc, out, o = r.plan(d2)
    check(rc == 0 and o == {}, f"{n}: no run at all: {out} {o}")
    # b and d1 arrived in one push: d1's run tested b.
    r.runs(**{"c" + d1: ["success"], "c" + d2: ["success"]})
    rc, out, o = r.plan(d2)
    check(rc == 0 and o == {**want, "sha": d1}, f"{n}: the head of the push that held the code: {out} {o}")
    rc, out, o = r.plan(d2, GH_FAIL="list")
    check(rc != 0 and o == {}, f"{n}: a failed lookup plans nothing: {out} {o}")
    r.publish("v0.1.1-alpha", d1)
    rc, out, o = r.plan(d2)
    check(rc == 0 and o == {}, f"{n}: docs after that release: {out} {o}")
    e = r.commit("empty")
    rc, out, o = r.plan(e)
    check(rc == 0 and o.get("sha") == e, f"{n}: an empty diff is not documentation: {out} {o}")


def same_workflow_files(r, n):
    a = r.change("main.go", CI_FILE)
    rc, out, o = r.release("v0.1.0-alpha", a)
    check(rc == 0 and o == ["published=true"] and "::notice::" not in out, f"{n}: {out} {o}")
    check(r.releases()["v0.1.0-alpha"]["draft"] is False and len(r.tags()) == 2, f"{n}: published as before: {r.tags()}")
    rc, out, o = r.release("v0.1.0-alpha", a)
    check(rc == 0 and o == ["published=true"] and "already published" in out, f"{n}: a rerun says so too: {out} {o}")
    # Main moved on, before and during the upload, without a workflow change.
    b = r.change("main.go")
    r.change("main.go", ".github/dependabot.yml")
    late = r.change("other.go", push=False)
    rc, out, o = r.release("v0.1.1-alpha", b, GH_MEANWHILE=f"git push -q origin {late}:refs/heads/main")
    check(r.git("ls-remote", "origin", "refs/heads/main").split()[0] == late, f"{n}: main moved during the upload")
    check(rc == 0 and o == ["published=true"] and r.releases()["v0.1.1-alpha"]["draft"] is False, f"{n}: main moved on: {out} {o}")


def released_next(r, n, sha, tag="v0.1.0-alpha"):
    """The run of the commit after a stop: the stopped release's number."""
    rc, out, o = r.plan(sha)
    check(rc == 0 and o.get("tag") == tag, f"{n}: the next run takes the same number: {out} {o}")
    if "sha" not in o:
        return
    rc, out, done = r.release(o["tag"], o["sha"])
    check(rc == 0 and done == ["published=true"] and r.releases().get(tag, {}).get("draft") is False, f"{n}: and publishes: {out} {done}")
    check(r.tags() == {tag, "sdk/go/" + tag}, f"{n}: one tag set: {r.tags()}")


def workflow_changed_before_the_draft(r, n):
    a = r.change("main.go", CI_FILE, ".github/workflows/old.yml")
    r.git("rm", "-q", ".github/workflows/old.yml")
    changes = [r.commit("a deleted workflow file"), r.change(".github/workflows/new.yml"), r.change(CI_FILE)]
    for main, names in zip(changes, (["old.yml"], ["new.yml", "old.yml"], ["ci.yml", "new.yml", "old.yml"])):
        r.git("push", "-q", "-f", "origin", main + ":refs/heads/main")
        rc, out, o = r.release("v0.1.0-alpha", a)
        notice = [x for x in out.splitlines() if x.startswith("::notice::")]
        listed = ", ".join(".github/workflows/" + x for x in names)
        check(rc == 0 and o == ["published=false"], f"{n}: a clean stop: {rc} {out} {o}")
        check(len(notice) == 1 and all(x in notice[0] for x in (a, "v0.1.0-alpha", f"({listed})", "newer commit on main publishes")), f"{n}: the notice: {out}")
        check(r.tags() == set() and r.releases() == {}, f"{n}: no tag, no draft: {r.tags()} {r.releases()}")
    rc, out = r.publish("v0.1.0-alpha", a)
    check(rc == 0 and "::notice::" in out, f"{n}: the same without an output file: {rc} {out}")
    released_next(r, n, changes[-1])


def workflow_changed_beside_an_old_draft(r, n):
    a = r.change("main.go", CI_FILE)
    r.publish("v0.1.0-alpha", a, GH_LOSE_ASSET="1")
    before = r.releases()
    b = r.change(CI_FILE)
    rc, out, o = r.release("v0.1.0-alpha", a)
    check(rc == 0 and o == ["published=false"] and before and r.releases() == before, f"{n}: an earlier draft is left: {out} {o}")
    rc, out, o = r.release("v0.2.0-alpha", a)
    check(rc != 0 and o == [] and "no longer the next version" in out, f"{n}: the refusals come first: {out} {o}")
    released_next(r, n, b)


def workflow_changed_just_before_the_comparison(r, n):
    # After publish's first fetch of main: the comparison reads main again.
    a = r.change("main.go", CI_FILE)
    b = r.change(CI_FILE, push=False)
    r.wrap_git(f'[ "$1" != ls-remote ] || git push -q origin {b}:refs/heads/main')
    rc, out, o = r.release("v0.1.0-alpha", a)
    check(rc == 0 and o == ["published=false"], f"{n}: {rc} {out} {o}")
    check(not [c for c in r.calls() if c.startswith("gh release create")], f"{n}: no draft was made: {r.calls()}")


def workflow_changed_during_the_upload(r, n):
    a = r.change("main.go", CI_FILE)
    b = r.change(CI_FILE, push=False)
    rc, out, o = r.release("v0.1.0-alpha", a, GH_MEANWHILE=f"git push -q origin {b}:refs/heads/main")
    check(rc == 0 and o == ["published=false"] and f"({CI_FILE})" in out, f"{n}: a clean stop: {rc} {out} {o}")
    check([c for c in r.calls() if c.startswith("gh release create")] and r.releases() == {}, f"{n}: the draft is gone: {r.releases()}")
    check(r.tags() == set(), f"{n}: no tag: {r.tags()}")
    released_next(r, n, b)


def workflow_changed_and_the_draft_stays(r, n):
    a = r.change("main.go", CI_FILE)
    b = r.change(CI_FILE, push=False)
    rc, out, o = r.release("v0.1.0-alpha", a, GH_MEANWHILE=f"git push -q origin {b}:refs/heads/main", GH_FAIL="delete")
    check(rc == 0 and o == ["published=false"] and "::warning::the draft of v0.1.0-alpha could not be deleted" in out, f"{n}: {rc} {out} {o}")
    check(r.tags() == set() and r.releases()["v0.1.0-alpha"]["draft"], f"{n}: no tag: {r.tags()}")
    released_next(r, n, b)


def documentation_after_a_workflow_change(r, n):
    a = r.change("main.go", CI_FILE)
    b, d = r.change(CI_FILE), r.change("docs/a.md")
    rc, out, o = r.release("v0.1.0-alpha", a)
    check(rc == 0 and o == ["published=false"], f"{n}: the stop: {rc} {out} {o}")
    r.runs(**{"c" + b: ["success"]})
    released_next(r, n, d)
    peeled = r.git("ls-remote", "origin", "refs/tags/v0.1.0-alpha^{}").split()
    check(peeled[:1] == [b], f"{n}: the workflow commit is released: {peeled}")


def tags_exist_and_workflows_differ(r, n):
    a = r.change("main.go", CI_FILE)
    r.publish("v0.1.0-alpha", a, DOCKER_FAIL="1")
    tagged, drafts = r.tags(), r.releases()
    b = r.change(CI_FILE)
    check(len(tagged) == 2 and drafts["v0.1.0-alpha"]["draft"], f"{n}: interrupted after the tags: {tagged}")
    rc, out, o = r.release("v0.1.0-alpha", a)
    check(rc == 0 and o == ["published=true"] and r.releases()["v0.1.0-alpha"]["draft"] is False, f"{n}: publish finishes it: {out} {o}")
    path = os.path.join(r.stub, "releases.json")
    with open(path, "w") as f:
        json.dump(drafts, f)
    rc, out, o = r.finish(b)
    check(rc == 0 and o == "finished=v0.1.0-alpha" and r.releases()["v0.1.0-alpha"]["draft"] is False, f"{n}: finish does: {out} {o}")
    os.unlink(path)
    rc, out, o = r.release("v0.1.0-alpha", a)
    check(rc == 0 and o == ["published=true"] and r.releases()["v0.1.0-alpha"]["draft"] is False, f"{n}: a deleted draft is made again: {out} {o}")
    check(r.tags() == tagged, f"{n}: the tags stay: {r.tags()}")


def comparison_fails(r, n):
    a = r.change("main.go", CI_FILE)
    flag = os.path.join(r.stub, "broken")
    r.wrap_git(f'[ ! -e {flag} ] || case "$*" in $(cat {flag})) exit 128 ;; esac')
    for broken in ("diff*", "fetch*--no-tags*"):
        seen = len(r.calls())
        with open(flag, "w") as f:
            f.write(broken)
        rc, out, o = r.release("v0.1.0-alpha", a)
        check(rc != 0 and o == [] and "::error::cannot" in out and "::notice::" not in out, f"{n}: {broken} before the draft: {rc} {out} {o}")
        check(r.tags() == set() and not [c for c in r.calls()[seen:] if "create" in c], f"{n}: {broken}: nothing is made: {r.calls()[seen:]}")
        os.unlink(flag)
        rc, out, o = r.release("v0.1.0-alpha", a, GH_MEANWHILE=f"printf '%s' '{broken}' > {flag}")
        check(rc != 0 and o == [] and "::error::cannot" in out and "::notice::" not in out, f"{n}: {broken} after the upload: {rc} {out} {o}")
        check(r.tags() == set() and r.releases() == {}, f"{n}: {broken}: no tag and no draft stays: {r.tags()} {r.releases()}")
    if os.path.exists(flag):
        os.unlink(flag)
    rc, out, o = r.release("v0.1.0-alpha", a)
    check(rc == 0 and o == ["published=true"], f"{n}: then it is published: {out} {o}")


def plan_stops(r, n, sha, chosen, *names, tag="v0.1.0-alpha"):
    """plan for `sha`, which chooses `chosen`: a notice and no outputs."""
    rc, out, o = r.plan(sha)
    notice = [x for x in out.splitlines() if x.startswith("::notice::")]
    check(rc == 0 and o == {}, f"{n}: a clean stop without outputs: {rc} {out} {o}")
    check(len(notice) == 1 and all(x in notice[0] for x in (chosen, tag, f"({', '.join(names)})")), f"{n}: the notice: {out}")
    check("becomes" not in out and "::error::" not in out, f"{n}: nothing else is said: {out}")


def plan_behind_a_workflow_change(r, n):
    new = ".github/workflows/new.yml"
    a = r.change("main.go", CI_FILE)
    b = r.change(CI_FILE, new)
    plan_stops(r, n, a, a, CI_FILE, new)
    check(r.tags() == set() and r.releases() == {}, f"{n}: nothing is made: {r.tags()} {r.releases()}")
    released_next(r, n, b)


def plan_reads_main_again(r, n):
    # The workflow change lands after plan's first fetch of main.
    a = r.change("main.go", CI_FILE)
    b = r.change(CI_FILE, push=False)
    r.wrap_git(f'[ "$1" != ls-remote ] || git push -q origin {b}:refs/heads/main')
    plan_stops(r, n, a, a, CI_FILE)


def plan_for_documentation_behind_a_workflow_change(r, n):
    a = r.change("main.go", CI_FILE)
    r.publish("v0.1.0-alpha", a)
    b, d = r.change("main.go"), r.change("docs/a.md")
    r.runs(**{"c" + b: ["success"]})
    rc, out, o = r.plan(d)
    check(rc == 0 and o.get("sha") == b and "::notice::" not in out, f"{n}: equal files: {out} {o}")
    # Between the two: the only such file that counts as documentation.
    note = ".github/workflows/README.md"
    e = r.change(note)
    plan_stops(r, n, e, b, note, tag="v0.1.1-alpha")
    # After the documentation commit, whose own files are those of b.
    c = r.change(CI_FILE)
    plan_stops(r, n, d, b, note, CI_FILE, tag="v0.1.1-alpha")
    rc, out, o = r.plan(c)
    check(rc == 0 and o == {"tag": "v0.1.1-alpha", "version": "0.1.1-alpha", "sha": c}, f"{n}: the next commit: {out} {o}")
    rc, out, done = r.release("v0.1.1-alpha", c)
    check(rc == 0 and done == ["published=true"], f"{n}: and is published: {out} {done}")


def plan_when_main_moved_on(r, n):
    a = r.change("main.go", CI_FILE)
    want = {"tag": "v0.1.0-alpha", "version": "0.1.0-alpha", "sha": a}
    for moved in ("nothing", "main.go", ".github/dependabot.yml", "sub/.github/workflows/ci.yml"):
        if moved != "nothing":
            r.change(moved)
        rc, out, o = r.plan(a)
        check(rc == 0 and o == want and "::notice::" not in out, f"{n}: {moved} changed: {out} {o}")


def plan_with_a_tag_and_no_release(r, n):
    a = r.change("main.go", CI_FILE)
    r.publish("v0.1.0-alpha", a, DOCKER_FAIL="1")
    tagged = r.tags()
    b = r.change(CI_FILE)
    os.unlink(os.path.join(r.stub, "releases.json"))
    rc, out, o = r.plan(b)
    check(len(tagged) == 2 and rc == 0 and o == {"tag": "v0.1.0-alpha", "version": "0.1.0-alpha", "sha": a}, f"{n}: handed out again: {out} {o}")
    check("::notice::" not in out, f"{n}: it is not stopped: {out}")
    rc, out, done = r.release("v0.1.0-alpha", a)
    check(rc == 0 and done == ["published=true"] and r.tags() == tagged, f"{n}: and published: {out} {done}")


def plan_comparison_fails(r, n):
    a = r.change("main.go", CI_FILE)
    flag = os.path.join(r.stub, "broken")
    r.wrap_git(f'[ ! -e {flag} ] || case "$*" in $(cat {flag})) exit 128 ;; esac')
    for broken in ("diff*FETCH_HEAD*", "fetch*--no-tags*"):
        with open(flag, "w") as f:
            f.write(broken)
        rc, out, o = r.plan(a)
        check(rc != 0 and o == {} and "::error::cannot" in out and "::notice::" not in out, f"{n}: {broken}: {rc} {out} {o}")
        os.unlink(flag)
    rc, out, o = r.plan(a)
    check(rc == 0 and o.get("sha") == a, f"{n}: then it gets its number: {out} {o}")


for fn in (green, docs_only_commits, failed_gate_uses_no_number, push_dies_then_resumes, finish_lookup_fails_once,
           older_draft_is_named, draft_of_the_same_number, another_commit_checked_out, version_without_patch, publish_rerun_keeps_the_draft,
           draft_deleted_by_a_person, draft_deleted_then_upload_dies, draft_incomplete_or_stale, hand_tags,
           candidate_does_not_count, only_a_candidate, interrupted_below_a_candidate, docs_after_a_candidate,
           delayed_run_below_a_candidate, only_the_exact_form_is_a_candidate,
           only_a_whole_stable_tag_names_a_release, tagged_during_the_upload,
           nested_tag_taken, nested_tag_moved, nested_tag_taken_meanwhile, divergent_tag, refusals, unreadable_tags,
           same_workflow_files, workflow_changed_before_the_draft, workflow_changed_beside_an_old_draft,
           workflow_changed_just_before_the_comparison, workflow_changed_during_the_upload,
           workflow_changed_and_the_draft_stays, documentation_after_a_workflow_change,
           tags_exist_and_workflows_differ, comparison_fails,
           plan_behind_a_workflow_change, plan_reads_main_again, plan_for_documentation_behind_a_workflow_change,
           plan_when_main_moved_on, plan_with_a_tag_and_no_release, plan_comparison_fails):
    case(fn)

# ---- the workflow --------------------------------------------------------------
text = open(WORKFLOW).read()
jobs = dict(re.findall(r"^  ([a-z-]+):\n((?:    .*\n|\n)+)", text.split("\njobs:\n")[1], re.M))
check(list(jobs) == ["plan", "gates", "build", "sign", "publish", "cut-off", "failure-issue"], f"jobs {list(jobs)}")
check("needs: [plan, gates]" in jobs["build"] and "needs: [plan, gates, build, sign]" in jobs["publish"], "publish waits for every gate")
check("needs: [plan, gates, build]\n" in jobs["sign"] and "if:" not in jobs["sign"], "the SBOMs are signed after the build, always")
check([j for j in jobs if "environment:" in jobs[j]] == ["sign"] == [j for j in jobs if "secrets.RELEASE_SIGNING_KEY" in jobs[j]], "one job reaches the signing key")
check("checkout@" not in jobs["sign"] and "scripts/" not in jobs["sign"] and "permissions: {}" in jobs["sign"], "the signing job runs nothing of the repository")
check("if:" not in jobs["publish"].split("steps:")[0], "publish carries no `if` that could run it past a failed gate")
check("    if: ${{ needs.plan.outputs.tag != '' }}\n" in jobs["gates"], "a plan without a tag skips the gates")
check([j for j in ("build", "publish") if re.search(r"^    if:", jobs[j], re.M)] == [], "and with them the build and the publication")
check([j for j in jobs if "release-publish.sh publish" in jobs[j]] == ["publish"], "one job publishes")
check(jobs["plan"].index("release-publish.sh finish") < jobs["plan"].index("release-publish.sh plan"), "an interrupted release is finished before a number is given")
check("contains(needs.*.result, 'cancelled')" in jobs["cut-off"] and "exit 1" in jobs["cut-off"] and "sign, publish]" in jobs["cut-off"] and "sign, publish, cut-off]" in jobs["failure-issue"], "a cancelled job opens the issue")
check("git push" not in text and "gh workflow run" not in text, "the workflow itself pushes no tag and dispatches nothing")
check("cancel-in-progress: false" in text and "'release-on-push' || format(" in text, "one serialized group, red CI runs outside it")
check("actions: read" in jobs["plan"], "plan can read the CI runs")
check("contents: write" not in jobs["gates"] + jobs["build"] + jobs["sign"], "gates, build and sign cannot write a tag")
check("published: ${{ steps.publish.outputs.published }}" in jobs["publish"].split("steps:")[0], "publish gives its output")
step = jobs["publish"].split("- name: Draft, tag, publish\n")[1]
check(step.startswith("        id: publish\n") and "release-publish.sh publish" in step, "the output is that of the publishing step")
check("needs.publish.outputs.published == 'true'" in text.split("\nname:")[0], "the head comment names the condition of a later job")


def reports(published="", finished="", **results):
    """Does the failure-issue job run? Its own condition, evaluated."""
    cond = re.search(r"^    if: \$\{\{ (.*) \}\}$", jobs["failure-issue"], re.M).group(1)
    result = {**dict.fromkeys(("plan", "gates", "build", "sign", "publish"), "success"), "cut-off": "skipped", **results}
    for old, new in (("always()", "True"), ("github.server_url", repr("https://github.com")),
                     ("contains(needs.*.result, 'failure')", repr("failure" in result.values())),
                     ("needs.publish.outputs.published", repr(published)), ("needs.publish.result", repr(result["publish"])),
                     ("needs.plan.outputs.finished", repr(finished)), ("&&", "and"), ("||", "or")):
        cond = cond.replace(old, new)
    return eval(cond, {"__builtins__": {}})


skipped = dict.fromkeys(("gates", "build", "sign", "publish"), "skipped")
check(reports(published="true") is True, "a published release closes the failure issue")
check(reports(published="false") is False, "a stopped release neither opens nor closes it")
check(reports(finished="v0.1.0-alpha", **skipped) is True, "a finished release closes it")
check(reports(**skipped) is False, "a run with nothing to release leaves it")
check(reports(publish="failure") is True, "a failed publish opens it")

if failures:
    print("\n".join("FAIL " + f for f in failures))
    sys.exit(1)
print("ok: release-on-push.yml and release-publish.sh")
