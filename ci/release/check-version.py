"""Preflight shared by binary, image and chart publishers; call at the repo root."""
import re
import sys
import tomllib
from pathlib import Path

# Docker tags cannot represent SemVer build metadata (+...). Reject rather than
# letting the image and the chart independently normalize it to different tags.
number = r"(?:0|[1-9][0-9]*)"
identifier = rf"(?:{number}|[0-9A-Za-z-]*[A-Za-z-][0-9A-Za-z-]*)"
version = rf"{number}\.{number}\.{number}(?:-{identifier}(?:\.{identifier})*)?"
tag = sys.argv[1]
if not re.fullmatch("v" + version, tag, re.ASCII) or len(tag) > 128:
    sys.exit(f"Invalid release tag {tag!r}: use vMAJOR.MINOR.PATCH[-prerelease] (max 128 characters)")

workspace = tomllib.loads(Path("Cargo.toml").read_text())["workspace"]["package"]["version"]
chart = Path("deploy/charts/arkflow/Chart.yaml").read_text()


def chart_value(field):
    # Chart.yaml declares these scalar version fields at the top level.
    match = re.search(rf"""^{field}:\s*["']?([^\s"']+)["']?\s*(?:\#.*)?$""", chart, re.M)
    if not match:
        sys.exit(f"Missing chart {field}")
    return match[1]


app = chart_value("appVersion")
if tag[1:] != workspace or workspace != app:
    sys.exit(f"Release version mismatch: tag={tag}, workspace={workspace}, chart appVersion={app}")
chart_version = chart_value("version")
if not re.fullmatch(version, chart_version, re.ASCII) or ("-" in tag) != ("-" in chart_version):
    sys.exit(f"Chart version {chart_version!r} must match the release channel of {tag}")
print(f"OK: tag={tag}, workspace={workspace}, chart={chart_version}, appVersion={app}")
