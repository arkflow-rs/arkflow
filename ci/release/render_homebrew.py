"""Render the arkflow-agent Homebrew formula from the release artifacts.

Usage:
    render_homebrew.py <template> <output> <version> <dist-dir>

`<dist-dir>` must contain the four `arkflow-agent-<version>-<target>.tar.gz`
checksum files written by the release pipeline (`<sha256>  <archive>` per
line). The top-level url/sha256 pair is a fallback default; the per-platform
blocks override it for each Homebrew OS/arch combination. Fails closed when
any of the four target checksums is missing.
"""
import sys
from pathlib import Path

TARGETS = [
    "x86_64-unknown-linux-gnu",
    "aarch64-unknown-linux-gnu",
    "x86_64-apple-darwin",
    "aarch64-apple-darwin",
]


def read_sha256(dist: Path, version: str, target: str) -> str:
    checksum_file = dist / f"arkflow-agent-{version}-{target}.tar.gz.sha256"
    if not checksum_file.exists():
        raise SystemExit(f"missing release checksum file: {checksum_file}")
    # sha256sum/shasum write "<digest>  <filename>"; the digest is the first
    # field and the filename may be absent in hand-written fixtures.
    digest = checksum_file.read_text().strip().split()[0]
    if len(digest) != 64 or any(character not in "0123456789abcdef" for character in digest):
        raise SystemExit(f"{checksum_file} does not start with a sha256 digest")
    return digest


def render(template: Path, version: str, dist: Path) -> str:
    text = template.read_text()
    base_target = TARGETS[0]
    replacements = {
        "@VERSION@": version,
        "@URL@": _url(version, base_target),
        "@SHA256@": read_sha256(dist, version, base_target),
    }
    for target in TARGETS:
        replacements[f"@URL_{target}@"] = _url(version, target)
        replacements[f"@SHA256_{target}@"] = read_sha256(dist, version, target)
    for placeholder, value in replacements.items():
        if placeholder not in text:
            raise SystemExit(f"template {template} does not contain {placeholder}")
        text = text.replace(placeholder, value)
    leftover = [mark for mark in text.split() if mark.startswith("@") and mark.endswith("@")]
    if leftover:
        raise SystemExit(f"template still contains unresolved placeholders: {leftover}")
    return text


def _url(version: str, target: str) -> str:
    return (
        f"https://github.com/arkflow-rs/arkflow/releases/download/v{version}"
        f"/arkflow-agent-{version}-{target}.tar.gz"
    )


def main() -> None:
    if len(sys.argv) != 5:
        raise SystemExit(__doc__)
    template, output = (Path(value) for value in sys.argv[1:3])
    version = sys.argv[3]
    dist = Path(sys.argv[4])
    output.write_text(render(template, version, dist))
    print(f"wrote {output} for arkflow-agent {version}")


if __name__ == "__main__":
    main()
