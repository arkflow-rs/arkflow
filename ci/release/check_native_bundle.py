"""Fail release on an unexpected host Python link or hard glibc > Ubuntu 24.04."""
import re
import sys

PYTHON_DEP = re.compile(r"(^|/)(?:libpython[^/]*|Python\.framework)(/|$)", re.IGNORECASE)
MAC_LIBRARY = "@rpath/libpython3.13.dylib"
MAC_RPATH = "@executable_path/python/lib"
LINUX_LIBRARY = "libpython3.13.so.1.0"
LINUX_RPATH = "$ORIGIN/python/lib"


def validate(mode, text):
    if mode == "Linux":
        deps = re.findall(r"\(NEEDED\).*?Shared library: \[([^\]]+)\]", text)
        paths = re.findall(r"\((?:RPATH|RUNPATH)\).*?\[([^\]]+)\]", text)
        if paths != [LINUX_RPATH]:
            raise ValueError(f"Unexpected binary RPATH/RUNPATH: {paths}")
        expected = LINUX_LIBRARY
    elif mode == "macOS":
        deps = re.findall(r"^\s+(.+?) \(compatibility version [^\n]+\)$", text, re.MULTILINE)
        expected = MAC_LIBRARY
    elif mode == "macOS-rpath":
        paths = re.findall(r"^\s*path (.+?) \(offset \d+\)$", text, re.MULTILINE)
        if paths != [MAC_RPATH]:
            raise ValueError(f"Unexpected binary LC_RPATH: {paths}")
        return
    elif mode == "glibc":
        versions = re.findall(r"Name: GLIBC_([0-9]+(?:\.[0-9]+)*)\s+Flags:\s+(\S+)", text)
        if not versions:
            raise ValueError("Missing glibc requirements")
        too_new = [v for v,f in versions if "WEAK" not in f.upper()
                   and tuple(map(int, v.split("."))) > (2, 39)]
        if too_new:
            raise ValueError(f"Hard glibc ABI requirement above 2.39: {too_new}")
        return
    else:
        raise ValueError(f"Unsupported verification mode {mode}")
    python = [dep for dep in deps if PYTHON_DEP.search(dep)]
    if python != [expected]:
        raise ValueError(f"Expected only bundled Python link {expected}; found {python}")


if __name__ == "__main__":
    listing = sys.stdin.read()
    print(listing, end="")
    try:
        validate(sys.argv[1], listing)
    except (ValueError, IndexError) as error:
        print(f"::error::{error}", file=sys.stderr)
        sys.exit(1)
