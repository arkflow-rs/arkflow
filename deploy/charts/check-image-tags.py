#!/usr/bin/env python3
"""Helm render ↔ registry pull-consistency check (polish-release-hotpath).

Renders the chart's three modes, extracts every ghcr.io image reference the
render produces, and verifies each tag actually exists in the registry. A
chart whose default tag points at a nonexistent image installs into
ImagePullBackOff — this gate keeps the documented install path real.

Requires: helm on PATH, python3, network access to ghcr.io.
"""

import re
import subprocess
import sys
import urllib.request
import json

CHART = "deploy/charts/arkflow"
IMAGE_REF = re.compile(r"image:\s*[\"']?(ghcr\.io/arkflow-rs/[A-Za-z0-9._/-]+):([A-Za-z0-9._-]+)[\"']?")

MODES = [
    ("standalone", []),
    ("agent", ["-f", f"{CHART}/values-agent.yaml"]),
    ("control-plane", ["-f", f"{CHART}/values-controlplane.yaml"]),
]


def render(mode, extra):
    out = subprocess.run(
        ["helm", "template", f"assert-{mode}", CHART, *extra],
        check=True, capture_output=True, text=True,
    ).stdout
    refs = set()
    for match in IMAGE_REF.finditer(out):
        refs.add((match.group(1), match.group(2)))
    return refs


def tag_exists(repo, tag):
    # Anonymous pull token + a HEAD on the manifest. Works for public GHCR
    # images; a private image would 403 (treated as a failure worth surfacing).
    token_url = f"https://ghcr.io/token?scope=repository:{repo}:pull"
    with urllib.request.urlopen(token_url, timeout=30) as response:
        token = json.load(response)["token"]
    request = urllib.request.Request(
        f"https://ghcr.io/v2/{repo}/manifests/{tag}",
        headers={
            "Authorization": f"Bearer {token}",
            "Accept": ",".join([
                "application/vnd.oci.image.index.v1+json",
                "application/vnd.docker.distribution.manifest.list.v2+json",
                "application/vnd.oci.image.manifest.v1+json",
                "application/vnd.docker.distribution.manifest.v2+json",
            ]),
        },
        method="HEAD",
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return response.status == 200
    except urllib.error.HTTPError as error:
        if error.code in (401, 403, 404):
            return False
        raise


def main():
    refs = set()
    for mode, extra in MODES:
        mode_refs = render(mode, extra)
        if not mode_refs:
            print(f"FAIL: mode {mode} rendered no ghcr.io image reference")
            return 1
        print(f"{mode}: {len(mode_refs)} image reference(s)")
        refs |= mode_refs

    failures = []
    for repo, tag in sorted(refs):
        ok = tag_exists(repo, tag)
        print(f"  {repo}:{tag} -> {'PULLABLE' if ok else 'MISSING'}")
        if not ok:
            failures.append(f"{repo}:{tag}")

    if failures:
        print(f"FAIL: {len(failures)} rendered image tag(s) do not exist on ghcr.io: {', '.join(failures)}")
        print("A bare chart install would hit ImagePullBackOff. Fix Chart.yaml appVersion / values tags.")
        return 1
    print("ALL RENDERED IMAGE TAGS PULLABLE")
    return 0


if __name__ == "__main__":
    sys.exit(main())
