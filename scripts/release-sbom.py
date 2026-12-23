#!/usr/bin/env python3
# Copyright 2026 Jeremy Hahn
# Licensed under the Apache License, Version 2.0.

"""Build and inventory the Go source modules shipped by a release tag."""

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from urllib.parse import quote


# The release contains the whole source tree. Discover new modules as well as
# the seven identified by SPEC row sbom. Fixture modules are not artifacts.
REQUIRED_MODULES = {
    Path("."),
    Path("contrib/dragonboat"),
    Path("test/performance"),
    Path("test/performance/dragonboat"),
    Path("test/performance/etcd"),
    Path("test/performance/quicraft"),
    Path("tools/gotestsum"),
}
# Public identity used for release SBOM signatures.
RELEASE_PRINCIPAL = "go-quicraft-release"
SIGNATURE_NAMESPACE = "go-quicraft-sbom"


def command(*args, cwd=None, env=None):
    return subprocess.check_output(args, cwd=cwd, env=env, text=True)


def module_dirs():
    files = command("git", "ls-files", "-z", "--", "go.mod", "*/go.mod")
    dirs = {
        Path(file).parent
        for file in files.split("\0")
        if file
        and not any(part == "testdata" or part.startswith((".", "_"))
                    for part in Path(file).parts[:-1])
    }
    missing = REQUIRED_MODULES - dirs
    if missing:
        raise ValueError(f"missing release modules: {sorted(map(str, missing))}")
    if len({asset_name(directory) for directory in dirs}) != len(dirs):
        raise ValueError("module paths collide in release asset names")
    return sorted(dirs)


def asset_name(directory):
    return ("root" if directory == Path(".") else
            directory.as_posix().replace("/", "-")) + ".cdx.json"


def json_stream(text):
    decoder = json.JSONDecoder()
    remaining = text.lstrip()
    while remaining:
        value, end = decoder.raw_decode(remaining)
        yield value
        remaining = remaining[end:].lstrip()


def component(path, version, commit=None):
    if not path or not version:
        raise ValueError(f"module identity is incomplete: {path!r} {version!r}")
    purl = "pkg:golang/" + quote(path, safe="/") + "@" + quote(version, safe="") + "?type=module"
    result = {
        "type": "library",
        "bom-ref": purl,
        "name": path,
        "version": version,
        "purl": purl,
    }
    if commit:
        result["properties"] = [{"name": "go-quicraft:release-commit", "value": commit}]
    return result


def build_module(directory, build_dir, env):
    # A module can declare tools without containing any packages of its own.
    # Build the declared tools too, using this module's selected dependency
    # versions, and keep any resulting executables outside the source tree.
    definition = json.loads(command("go", "mod", "edit", "-json", cwd=directory, env=env))
    packages = command("go", "list", "-f",
                       "{{if or .GoFiles .CgoFiles}}{{.Name}} {{.ImportPath}}{{end}}",
                       "./...", cwd=directory, env=env).strip().splitlines()
    tools = [tool["Path"] for tool in definition.get("Tool", [])]
    if not packages and not tools:
        raise ValueError(f"{directory}: release module has no packages or tools to build")
    libraries = []
    executables = list(tools)
    for package in filter(None, packages):
        name, path = package.split()
        (executables if name == "main" else libraries).append(path)
    if libraries:
        subprocess.run(["go", "build", *libraries], cwd=directory, env=env, check=True)
    if executables:
        subprocess.run(["go", "build", "-o", str(build_dir), *executables],
                       cwd=directory, env=env, check=True)


def inventory(directory, directories, tag, commit, env):
    modules = list(json_stream(command("go", "list", "-m", "-json", "all",
                                       cwd=directory, env=env)))
    mains = [module for module in modules if module.get("Main")]
    if len(mains) != 1:
        raise ValueError(f"{directory}: expected one main module, got {len(mains)}")
    main = mains[0]
    subject = component(main["Path"], tag, commit)
    components = []
    selected = {main["Path"]: (main["Path"], subject["bom-ref"])}
    for module in modules:
        if module.get("Error"):
            raise ValueError(f"{directory}: Go could not resolve {module['Path']}")
        if module is main:
            continue
        path, version = module["Path"], module["Version"]
        if path in selected:
            raise ValueError(f"{directory}: duplicate selected module {path}")
        replacement = module.get("Replace")
        if replacement and not replacement.get("Version"):
            local = Path(replacement["Dir"]).resolve()
            if local not in directories:
                raise ValueError(f"{directory}: replacement {path} is outside the release modules")
            item = component(path, tag, commit)
        elif replacement:
            item = component(replacement["Path"], replacement["Version"])
            item["properties"] = [{"name": "go-quicraft:replaces", "value": f"{path}@{version}"}]
        else:
            item = component(path, version)
        components.append(item)
        selected[path] = (f"{path}@{version}", item["bom-ref"])

    # go mod graph includes requirements at versions that MVS did not select.
    # Retain edges from the selected versions, targeting the resolved version
    # of each dependency.
    edges = {ref: set() for _, ref in selected.values()}
    if len(edges) != len(selected):
        raise ValueError(f"{directory}: duplicate component references")
    graph = command("go", "mod", "graph", cwd=directory, env=env)
    for line in graph.splitlines():
        source, target = line.split()
        source_path = source.split("@", 1)[0]
        target_path = target.split("@", 1)[0]
        if source_path not in selected or selected[source_path][0] != source:
            continue
        if target_path in {"go", "toolchain"}:
            continue
        if target_path not in selected:
            raise ValueError(f"{directory}: unresolved graph dependency {target}")
        edges[selected[source_path][1]].add(selected[target_path][1])
    return {
        "$schema": "http://cyclonedx.org/schema/bom-1.6.schema.json",
        "bomFormat": "CycloneDX",
        "specVersion": "1.6",
        "version": 1,
        "metadata": {"component": subject},
        "components": components,
        "dependencies": [
            {"ref": ref, "dependsOn": sorted(dependencies)}
            for ref, dependencies in sorted(edges.items())
        ],
    }


def generate(output, tag, commit):
    if not commit or command("git", "rev-parse", "HEAD").strip() != commit:
        raise ValueError("SBOM checkout does not match the validated release commit")
    if not tag.startswith("v") or len(tag) < 2:
        raise ValueError("missing release tag")
    subprocess.run(["git", "diff", "--quiet", "HEAD", "--"], check=True)
    modules = module_dirs()
    directories = {directory.resolve() for directory in modules}
    output.mkdir()
    env = dict(os.environ, GOWORK="off", GOFLAGS="-mod=readonly")
    for directory in modules:
        with tempfile.TemporaryDirectory(prefix="release-build-") as temp:
            build_module(directory, Path(temp), env)
        bom = inventory(directory, directories, tag, commit, env)
        (output / asset_name(directory)).write_text(json.dumps(bom, indent=2) + "\n",
                                                    encoding="utf-8")
    subprocess.run(["git", "diff", "--quiet", "HEAD", "--"], check=True)


def sign(output):
    # Keep the private key out of the build environment. The release signer
    # supplies it only to this step. Verify against the independently
    # provisioned public verifier before publishing any detached signature.
    key = os.environ.pop("RELEASE_SIGNING_KEY", "")
    if not key.strip():
        raise ValueError("RELEASE_SIGNING_KEY is missing")
    signers = os.environ.get("RELEASE_SBOM_ALLOWED_SIGNERS", "").strip()
    if not signers:
        raise ValueError("RELEASE_SBOM_ALLOWED_SIGNERS is missing")
    fields = signers.split()
    if len(signers.splitlines()) != 1 or len(fields) != 3 or fields[0] != RELEASE_PRINCIPAL:
        raise ValueError("RELEASE_SBOM_ALLOWED_SIGNERS must name exactly one release public key")
    # Use the same anchor as the Git release recipe. Public source exports
    # omit that file, so their release owner supplies the canonical anchor
    # separately. A configured variable cannot override a tracked anchor.
    anchor_path = ".release-allowed-signers"
    if command("git", "ls-tree", "--name-only", "HEAD", "--", anchor_path).strip():
        trusted = command("git", "show", f"HEAD:{anchor_path}")
    else:
        trusted = os.environ.get("RELEASE_ALLOWED_SIGNERS", "")
    if not trusted.strip():
        raise ValueError("canonical release allowed-signers is missing")
    expected = {asset_name(directory) for directory in module_dirs()}
    if {path.name for path in output.iterdir()} != expected:
        raise ValueError("release SBOM asset set is incomplete or contains unexpected files")
    with tempfile.TemporaryDirectory(prefix="release-sbom-sign-") as temp:
        allowed_signers = Path(temp) / "sbom-allowed-signers"
        allowed_signers.write_text(signers + "\n", encoding="utf-8")
        release_anchor = Path(temp) / "release-allowed-signers"
        release_anchor.write_text(trusted.rstrip() + "\n", encoding="utf-8")
        private_key = Path(temp) / "release-key"
        fd = os.open(private_key, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(key.rstrip() + "\n")
        for name in sorted(expected):
            asset = output / name
            if json.loads(asset.read_text(encoding="utf-8")).get("bomFormat") != "CycloneDX":
                raise ValueError(f"{asset}: invalid CycloneDX SBOM")
            copy = Path(temp) / name
            shutil.copyfile(asset, copy)
            subprocess.run(["ssh-keygen", "-Y", "sign", "-f", str(private_key),
                            "-n", SIGNATURE_NAMESPACE, str(copy)],
                           check=True, stdin=subprocess.DEVNULL, timeout=60)
            # Bind the SBOM identity to an actual authorized release key,
            # before accepting the separately provisioned public verifier.
            signature = str(copy) + ".sig"
            principals = subprocess.check_output(
                ["ssh-keygen", "-Y", "find-principals", "-f", str(release_anchor), "-s", signature],
                text=True, timeout=60).splitlines()
            if not principals:
                raise ValueError("signing key is outside the canonical release trust anchor")
            for principal in principals:
                with asset.open("rb") as handle:
                    result = subprocess.run(
                        ["ssh-keygen", "-Y", "verify", "-f", str(release_anchor),
                         "-I", principal, "-n", SIGNATURE_NAMESPACE, "-s", signature],
                        stdin=handle, timeout=60)
                if result.returncode == 0:
                    break
            else:
                raise ValueError("SBOM signature is not authorized by the canonical release trust anchor")
            with asset.open("rb") as handle:
                subprocess.run(["ssh-keygen", "-Y", "verify", "-f", str(allowed_signers),
                                "-I", RELEASE_PRINCIPAL, "-n", SIGNATURE_NAMESPACE,
                                "-s", str(copy) + ".sig"],
                               check=True, stdin=handle, timeout=60)
        for name in sorted(expected):
            signature = name + ".sig"
            shutil.move(str(Path(temp) / signature), output / signature)
        shutil.move(str(allowed_signers), output / allowed_signers.name)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="operation", required=True)
    generate_parser = commands.add_parser("generate")
    generate_parser.add_argument("output", type=Path)
    generate_parser.add_argument("tag")
    generate_parser.add_argument("commit")
    sign_parser = commands.add_parser("sign")
    sign_parser.add_argument("output", type=Path)
    args = parser.parse_args()
    try:
        if args.operation == "generate":
            generate(args.output.resolve(), args.tag, args.commit)
        else:
            sign(args.output.resolve())
    except (OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
        print(f"release SBOM {args.operation} failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
