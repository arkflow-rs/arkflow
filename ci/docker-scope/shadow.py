#!/usr/bin/env python3
"""Advisory only: never feed this result into a build or required check."""
import json
import os
import re
import subprocess
from pathlib import Path

ROOTS = (b"docs/docs/", b"docs/i18n/zh-Hans/docusaurus-plugin-content-docs/current/")
PAGE = re.compile(rb"(?:[a-z0-9][a-z0-9_-]*/)*[a-z0-9][a-z0-9_-]*\.md")
INDEXES = {b"docs/static/" + n for n in
           (b"llms.txt", b"llms-full.txt", b"search-index.json", b"search-index.json.gz")}
SHA = re.compile(r"[0-9a-f]{40}")


def git(*args):
    return subprocess.check_output(("git", *args), stderr=subprocess.DEVNULL, timeout=35)


def docs_path(path):
    return path in INDEXES or any(path.startswith(root) and PAGE.fullmatch(path[len(root):])
                                  for root in ROOTS)


def docs_delta(before, after, count):
    # Without rename detection an actual rename has a deletion; reject all deletions.
    raw = git("diff", "--raw", "-z", "--no-abbrev", "--no-renames", "--no-ext-diff",
              "--ignore-submodules=none", before, after, "--").split(b"\0")
    if len(raw) != 2 * count + 1 or raw[-1] != b"":
        return None
    paths = set()
    for header, path in zip(raw[0:-1:2], raw[1:-1:2]):
        modes = header.split()
        if len(modes) != 5 or (modes[0], modes[1], modes[4]) not in {
            (b":100644", b"100644", b"M"), (b":000000", b"100644", b"A")
        } or not docs_path(path):
            return None
        paths.add(path)
    return paths if len(paths) == count else None


def excluded_context():
    # Both root-context Rust Dockerfiles currently inherit the same .dockerignore.
    # A future negation or per-Dockerfile override needs review before making predictions.
    ignore = Path(".dockerignore")
    if not ignore.is_file() or ignore.is_symlink() or any(os.path.lexists(f + ".dockerignore")
            for f in ("docker/Dockerfile", "docker/Dockerfile.server")):
        return False
    rules = [line.strip() for line in ignore.read_bytes().splitlines()]
    return b"/docs" in rules and not any(line.startswith(b"!") for line in rules)


def decision(env, event, fetch=True):
    if env.get("GITHUB_EVENT_NAME") != "pull_request":
        return "full: not an ordinary PR"
    pr = event["pull_request"]
    repo = env["GITHUB_REPOSITORY"]
    if any(pr[side]["repo"]["full_name"] != repo for side in ("head", "base")):
        return "full: different repository"
    if pr["base"]["ref"] != "main" or not excluded_context():
        return "full: unverified build context"
    base, head, merge = pr["base"]["sha"], pr["head"]["sha"], env["GITHUB_SHA"]
    count = pr["changed_files"]
    if (not all(SHA.fullmatch(s) for s in (base, head, merge)) or
            type(count) is not int or not 0 < count <= 3000):
        return "full: incomplete event"
    if git("rev-parse", "HEAD").decode().strip() != merge:
        return "full: checkout did not match event"
    # cat-file sees actual parents even in checkout@v4's shallow merge checkout.
    parents = [line[7:].decode() for line in git("cat-file", "commit", merge)
               .split(b"\n\n", 1)[0].splitlines() if line.startswith(b"parent ")]
    if parents != [base, head]:
        return "full: PR merge parents did not match event"
    if fetch:
        # One small, bounded history fetch on one existing runner. Never unshallow.
        git("fetch", "--no-tags", "--no-write-fetch-head", "--depth=32",
            "--filter=blob:none", "origin", base, head)
    ancestors = git("merge-base", "--all", base, head).decode().splitlines()
    if len(ancestors) != 1:
        return "full: no unique merge base in available history"
    common = ancestors[0]
    shallow = Path(git("rev-parse", "--git-path", "shallow").decode().strip())
    if shallow.exists() and set(shallow.read_bytes().splitlines()).intersection(
            git("rev-list", base, head, "--not", common).splitlines()):
        return "full: incomplete PR history"
    # Require both the full PR change set and its effective merged change set to agree.
    source = docs_delta(common, head, count)
    if source and source == docs_delta(base, merge, count):
        return f"docs-only candidate: {count} file(s); engine/server still build"
    return "full: non-docs, unsupported change, or file-count mismatch"


if __name__ == "__main__":
    try:
        result = decision(os.environ, json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text()))
    except (OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError):
        result = "full: event or comparison unavailable"
    print(f"Docker scope (shadow only): {result}")
