#!/usr/bin/env python3
# Copyright 2026 Jeremy Hahn
# Licensed under the Apache License, Version 2.0.

"""Build and inventory the Go source modules shipped by a release tag, and
name the sources of the programs in its images."""

import argparse
import gzip
from http.client import HTTPException
import io
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import urlopen
import zlib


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
# Where the sources of the programs in a release image are: the build recipes
# of Alpine, each with the address and checksum of its upstream archive, and
# the public Go module proxy.
APORTS = "https://gitlab.alpinelinux.org/alpine/aports/-/tree"
GO_PROXY = "https://proxy.golang.org"
SOURCE_REFERENCE = "source-distribution"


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


def apk_entries(text, origin):
    """Yield the entries of an apk package database or index as dictionaries
    of their first P, V, A, L, o and c lines."""
    found = False
    for block in text.split("\n\n"):
        entry = {}
        for line in filter(None, block.split("\n")):
            if line[1:2] != ":":
                raise ValueError(f"{origin}: malformed line {line[:80]!r}")
            if line[0] in "PVALoc":
                entry.setdefault(line[0], line[2:])
        if not entry:
            continue
        if not entry.get("P") or not entry.get("V"):
            raise ValueError(f"{origin}: an entry has no name or no version")
        found = True
        yield entry
    if not found:
        raise ValueError(f"{origin}: no packages")


def installed_packages(text):
    """Return the entries of an image's package database by package name, and
    the architecture of the image."""
    packages = {}
    for entry in apk_entries(text, "package database"):
        if entry["P"] in packages:
            raise ValueError(f"{entry['P']}: twice in the package database")
        if not entry.get("L", "").strip():
            raise ValueError(f"{entry['P']}: the package database gives no licence")
        packages[entry["P"]] = entry
    arches = {entry.get("A", "") for entry in packages.values()} - {"noarch"}
    if len(arches) != 1 or not re.fullmatch(r"[a-z0-9_]+", min(arches)):
        raise ValueError(f"package database: want one architecture, got {sorted(arches)}")
    return packages, arches.pop()


def fetch(url):
    # A server or connection fault gets two more tries; a refusal (4xx) none.
    for wait in (2, 5, None):
        try:
            with urlopen(url, timeout=60) as response:
                return response.read()
        except (OSError, HTTPException) as error:
            if wait is None or (isinstance(error, HTTPError) and error.code < 500):
                raise ValueError(f"{url}: {error}") from error
        time.sleep(wait)


def package_repositories(text, arch):
    """Return, by source package, the names of the image's repositories that
    hold it. The package database does not say it: aports keeps a package in
    main/ or in community/, and only the indexes tell which."""
    origins = {}
    for line in filter(None, map(str.strip, text.splitlines())):
        if line.startswith("#"):
            continue
        match = re.fullmatch(r"https?://\S+/([a-z]+)/?", line)
        if not match:
            raise ValueError(f"repositories: cannot read the line {line!r}")
        url = f"{line.rstrip('/')}/{arch}/APKINDEX.tar.gz"
        try:
            # A signed index is several gzip members, which read as one tar.
            with tarfile.open(fileobj=io.BytesIO(gzip.decompress(fetch(url)))) as archive:
                index = archive.extractfile("APKINDEX").read().decode("utf-8")
        except (OSError, EOFError, zlib.error, tarfile.TarError, KeyError, AttributeError,
                UnicodeDecodeError) as error:
            raise ValueError(f"{url}: not a package index: {error}") from error
        for entry in apk_entries(index, url):
            origins.setdefault(entry.get("o") or entry["P"], set()).add(match[1])
    if not origins:
        raise ValueError("repositories: the image names none")
    return origins


def trivy_property(item, name):
    values = [prop.get("value") for prop in item.get("properties", [])
              if prop.get("name") == f"aquasecurity:trivy:{name}"]
    return values[0] if len(values) == 1 and isinstance(values[0], str) else ""


def names_gpl(text):
    """Say whether a licence text names the GPL or the LGPL. AGPL is neither."""
    return re.search(r"(?<![A-Za-z0-9])L?GPL", text) is not None


def is_gpl(item):
    """Say whether the inventory gives a component a GPL or LGPL licence."""
    found = False
    for entry in item.get("licenses", []):
        licence = entry.get("license", {})
        text = entry.get("expression") or licence.get("id") or licence.get("name")
        if not isinstance(text, str) or not text:
            raise ValueError(f"{item['name']}: a licence entry names no licence")
        found = found or names_gpl(text)
    return found


def aports_address(item, packages, origins):
    """Return the address of the source package an Alpine component was built
    from, after the check that the package database has the same package."""
    name, version = item["name"], item.get("version")
    source = trivy_property(item, "SrcName")
    if not source:
        raise ValueError(f"{name}: the inventory gives no SrcName")
    entry = packages.get(name)
    if entry is None:
        raise ValueError(f"{name}: not in the package database")
    if not version == trivy_property(item, "SrcVersion") == entry["V"]:
        raise ValueError(f"{name}: version {version} of source version "
                         f"{trivy_property(item, 'SrcVersion')!r} in the inventory, "
                         f"{entry['V']} in the package database")
    if entry.get("o") != source:
        raise ValueError(f"{name}: source package {source} in the inventory, "
                         f"{entry.get('o')} in the package database")
    if not re.fullmatch(r"[0-9a-f]{40}", entry.get("c", "")):
        raise ValueError(f"{name}: the package database gives no commit")
    repositories = sorted(origins.get(source, ()))
    if len(repositories) != 1:
        raise ValueError(f"{name}: source package {source} is in "
                         f"{' and '.join(repositories) or 'no repository of the image'}")
    return f"{APORTS}/{entry['c']}/{repositories[0]}/{quote(source, safe='')}"


def module_address(item):
    """Return the address of a module's archive on the public module proxy."""
    path, version = item["name"], item.get("version")
    if not re.fullmatch(r"v\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?(\+incompatible)?", str(version)):
        raise ValueError(f"{path}: {version} is no released version")
    # The proxy spells an upper-case letter as "!" and its lower case.
    path, version = (re.sub("[A-Z]", lambda letter: "!" + letter[0].lower(), text)
                     for text in (path, version))
    return f"{GO_PROXY}/{quote(path, safe='/!')}/@v/{quote(version, safe='!+')}.zip"


def main_module(program, items, dependencies):
    """Return the component of a Go program's main module."""
    targets = dependencies.get(program.get("bom-ref"), [])
    if len(targets) != 1 or targets[0] not in items:
        raise ValueError(f"{program['name']}: want one main module, got {targets}")
    return items[targets[0]]


def name_sources(bom, packages, arch, repositories):
    """Add to an image inventory the source address of every GPL and LGPL
    Alpine package and of the main module of every Go program. An Alpine
    package is under the GPL or LGPL when the inventory or the package database
    says so; one that has no licence in one of the two is refused."""
    components = bom["components"]
    items = {item["bom-ref"]: item for item in components}
    if len(items) != len(components):
        raise ValueError("inventory: two components share a bom-ref")
    dependencies = {entry["ref"]: entry.get("dependsOn", []) for entry in bom["dependencies"]}
    origins = package_repositories(repositories, arch)
    addresses = {}
    addressed = set()
    for item in sorted(components, key=lambda item: item["name"]):
        if item.get("components"):
            raise ValueError(f"{item['name']}: holds components of its own")
        if any(ref.get("type") == SOURCE_REFERENCE for ref in item.get("externalReferences", [])):
            raise ValueError(f"{item['name']}: already has a source address")
        gpl = is_gpl(item)
        if trivy_property(item, "PkgType") == "alpine":
            address = aports_address(item, packages, origins)
            if not item.get("licenses"):
                raise ValueError(f"{item['name']}: the inventory gives no licence")
            if gpl or names_gpl(packages[item["name"]]["L"]):
                addresses[item["bom-ref"]] = address
                addressed.add(item["name"])
        elif item.get("type") == "application" and trivy_property(item, "Type") == "gobinary":
            # The programs of the Go distribution are no module of the proxy.
            # Their source is in the Go release the image names, under a BSD
            # licence, so they are left out.
            module = main_module(item, items, dependencies)
            if module["name"] not in {"stdlib", "cmd"}:
                addresses[module["bom-ref"]] = module_address(module)
    for ref, item in items.items():
        if is_gpl(item) and ref not in addresses:
            raise ValueError(f"{item['name']}: has a GPL or LGPL licence and no source address")
    for name, entry in packages.items():
        if names_gpl(entry["L"]) and name not in addressed:
            raise ValueError(f"{name}: has a GPL or LGPL licence in the package database "
                             "and no source address in the inventory")
    for ref, address in addresses.items():
        items[ref].setdefault("externalReferences", []).append(
            {"type": SOURCE_REFERENCE, "url": address})


def image(inventory_file, packages_file, repositories_file, output):
    if output.exists():
        raise ValueError(f"{output}: already exists")
    try:
        bom = json.loads(inventory_file.read_text(encoding="utf-8"))
    except ValueError as error:
        raise ValueError(f"inventory: not JSON: {error}") from error
    if not isinstance(bom, dict) or bom.get("bomFormat") != "CycloneDX":
        raise ValueError("inventory: not a CycloneDX document")
    packages, arch = installed_packages(packages_file.read_text(encoding="utf-8"))
    try:
        name_sources(bom, packages, arch, repositories_file.read_text(encoding="utf-8"))
    except (AttributeError, KeyError, TypeError) as error:
        raise ValueError(f"inventory: malformed: {error!r}") from error
    # No reader ever sees half a file, and a failure leaves none.
    with tempfile.TemporaryDirectory(prefix=".release-image-", dir=output.parent) as temp:
        complete = Path(temp) / output.name
        complete.write_text(json.dumps(bom, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        os.replace(complete, output)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="operation", required=True)
    generate_parser = commands.add_parser("generate")
    generate_parser.add_argument("output", type=Path)
    generate_parser.add_argument("tag")
    generate_parser.add_argument("commit")
    sign_parser = commands.add_parser("sign")
    sign_parser.add_argument("output", type=Path)
    image_parser = commands.add_parser("image")
    for name in ("inventory", "packages", "repositories", "output"):
        image_parser.add_argument(name, type=Path)
    args = parser.parse_args()
    try:
        if args.operation == "generate":
            generate(args.output.resolve(), args.tag, args.commit)
        elif args.operation == "image":
            image(args.inventory, args.packages, args.repositories, args.output)
        else:
            sign(args.output.resolve())
    except (OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
        print(f"release SBOM {args.operation} failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
