"""Stage authenticated, relocatable CPython + PyArrow on a native runner.

Sources: pinned immutable python-build-standalone release (GitHub SHA-256)
and Apache Arrow's pinned CPython wheels (PyPI SHA-256).
"""
import argparse
import concurrent.futures
import hashlib
import json
import os
import re
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile
import urllib.parse
import urllib.request

LOCK_PATH = Path(__file__).with_name("python-runtime-lock.json")
LOCK = json.loads(LOCK_PATH.read_text())
MARKER = f"CPython {LOCK['python_version']}\n"


def download(url, path, expected_sha256):
    digest = hashlib.sha256()
    with urllib.request.urlopen(url, timeout=120) as stream, path.open("xb") as file:
        while chunk := stream.read(1 << 20):
            digest.update(chunk)
            file.write(chunk)
    if digest.hexdigest() != expected_sha256:
        raise ValueError(f"SHA-256 mismatch: {path.name}")
    print(f"Verified {path.name}: {digest.hexdigest()}", flush=True)


def fetch_upstream_text(directory, entry):
    name, expected_blob = entry
    commit = LOCK["pbs_source_commit"]
    url = f"https://raw.githubusercontent.com/astral-sh/python-build-standalone/{commit}/{name}"
    with urllib.request.urlopen(url, timeout=60) as stream:
        data = stream.read()
    # Verify the pinned source tree's blob. No executable content fetched.
    oid = hashlib.sha1(f"blob {len(data)}\0".encode() + data).hexdigest()
    if oid != expected_blob:
        raise ValueError(f"Unexpected source blob for {name}")
    (directory / Path(name).name).write_bytes(data)


def python_env():
    return {
        key: value for key, value in os.environ.items()
        if not key.startswith(("PYTHON", "PIP_", "LD_", "DYLD_"))
    }


def verify_layout(runtime, target):
    version = LOCK["python_majmin"]
    library = (f"libpython{version}.dylib" if target.endswith("apple-darwin")
               else f"libpython{version}.so.1.0")
    required = (
        runtime / "bin/python3",
        runtime / f"lib/{library}",
        runtime / f"lib/python{version}/encodings/__init__.py",
        runtime / f"lib/python{version}/os.py",
        runtime / f"lib/python{version}/LICENSE.txt",
    )
    if any(not p.is_file() for p in required):
        raise ValueError("Incomplete standalone Python runtime")


def write_pyo3_config(runtime, target, dest):
    """PBS sysconfig LIBDIR is its build-time path, not the relocated lib/.
    Derive the ABI from the verified interpreter; explicitly link its local
    shared library instead of PyO3 discovering /install/lib or the host.
    """
    verify_layout(runtime, target)
    probe = subprocess.run(
        [runtime / "bin/python3", "-I", "-B", "-c",
         "import json,platform,struct,sysconfig; "
         "keys=['Py_ENABLE_SHARED','Py_DEBUG','Py_REF_DEBUG','Py_TRACE_REFS',"
         "'Py_GIL_DISABLED','COUNT_ALLOCS','LDLIBRARY']; "
         "print(json.dumps(dict(platform=platform.python_implementation(),"
         "version=platform.python_version(),pointer_width=struct.calcsize('P')*8,"
         "config={k:sysconfig.get_config_var(k) for k in keys})))"],
        env=python_env(), capture_output=True, text=True, check=True,
    )
    abi = json.loads(probe.stdout)
    config = abi["config"]
    version = LOCK["python_majmin"]
    expected_library = (f"libpython{version}.dylib" if target.endswith("apple-darwin")
                        else f"libpython{version}.so")
    if (abi["platform"] != "CPython" or abi["version"] != LOCK["python_version"]
            or abi["pointer_width"] != 64 or not config["Py_ENABLE_SHARED"]
            or config["LDLIBRARY"] != expected_library
            or any(config[key] for key in
                   ("Py_DEBUG", "Py_REF_DEBUG", "Py_TRACE_REFS",
                    "Py_GIL_DISABLED", "COUNT_ALLOCS"))):
        raise ValueError(f"Unexpected bundled Python build ABI: {abi}")
    # PyO3 0.28 InterpreterConfig fields (standard CPython, full API).
    # This config lives only in RUNNER_TEMP, never in the archive.
    dest.write_text(
        "implementation=CPython\n"
        f"version={version}\n"
        "shared=true\nabi3=false\n"
        f"lib_name=python{version}\n"
        f"lib_dir={runtime / 'lib'}\n"
        f"executable={runtime / 'bin/python3'}\n"
        "pointer_width=64\n"
    )


def stage(target, dest):
    if dest.exists():
        raise FileExistsError(dest)
    config = LOCK["targets"][target]
    with tempfile.TemporaryDirectory(dir=dest.parent) as temporary:
        root = Path(temporary)
        tar_name = f"cpython-{LOCK['python_version']}+{LOCK['pbs_tag']}-{target}-install_only_stripped.tar.gz"
        url = (
            "https://github.com/astral-sh/python-build-standalone/releases/download/"
            f"{LOCK['pbs_tag']}/{urllib.parse.quote(tar_name)}"
        )
        archive = root / tar_name
        download(url, archive, config["python_sha256"])
        wheel = root / config["wheel_url"].rsplit("/", 1)[-1]
        download(config["wheel_url"], wheel, config["wheel_sha256"])
        extracted = root / "extract"
        extracted.mkdir()
        # Verify before extraction; data filter also rejects unsafe paths.
        with tarfile.open(archive, "r:gz") as package:
            package.extractall(extracted, filter="data")
        runtime = extracted / "python"
        verify_layout(runtime, target)
        interpreter = runtime / "bin/python3"
        site_packages = runtime / f"lib/python{LOCK['python_majmin']}/site-packages"
        # Exact verified wheel, no package index or dependency resolution.
        # Preserve wheel dist-info and license notices.
        subprocess.run(
            [interpreter, "-I", "-m", "pip", "--isolated", "--disable-pip-version-check",
             "install", "--no-index", "--no-deps", "--no-compile", "--target", site_packages,
             wheel],
            env={**python_env(), "PIP_CONFIG_FILE": os.devnull}, check=True,
        )
        licenses = runtime / "licenses/python-build-standalone"
        licenses.mkdir(parents=True, exist_ok=True)
        # Install-only distributions omit the full build archive's license
        # directory. Carry all upstream license texts (a superset) plus
        # the notices shipped by Python, pip and the installed wheel.
        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
            list(pool.map(lambda entry: fetch_upstream_text(licenses, entry),
                          LOCK["pbs_license_git_blobs"].items()))
        # The included Berkeley DB-backed _dbm extension carries the
        # Sleepycat license's source-availability condition. Carry the exact
        # upstream source manifest as well as the license texts and source
        # repo so redistributors can obtain sources and patches for this build.
        fetch_upstream_text(licenses, ("pythonbuild/downloads.json",
                                       LOCK["pbs_download_manifest_git_blob"]))
        source_manifest = json.loads((licenses / "downloads.json").read_text())
        arkflow_sha = os.environ.get("GITHUB_SHA", "")
        arkflow_source = (
            f"https://github.com/arkflow-rs/arkflow/tree/{arkflow_sha}"
            if re.fullmatch(r"[a-f0-9]{40}", arkflow_sha)
            else "https://github.com/arkflow-rs/arkflow (local development checkout)"
        )
        (runtime / "licenses/ARKFLOW-BUNDLE.txt").write_text(
            f"CPython {LOCK['python_version']}, python-build-standalone {LOCK['pbs_tag']}\n"
            f"https://github.com/astral-sh/python-build-standalone/tree/{LOCK['pbs_source_commit']}\n"
            "The bundled python-build-standalone/downloads.json identifies "
            "the exact upstream source archives and hashes. "
            "The source repository above contains the build scripts and patches.\n"
            f"CPython source: {source_manifest['cpython-3.13']['url']}\n"
            f"Berkeley DB source: {source_manifest['bdb']['url']}\n"
            f"ArkFlow corresponding source: {arkflow_source}\n"
            f"PyArrow {LOCK['pyarrow_version']}: https://pypi.org/project/pyarrow/\n"
            "Python-build-standalone license texts are an upstream superset; "
            "Python and the installed wheel also carry their own notices.\n"
        )
        wheel_licenses = site_packages / f"pyarrow-{LOCK['pyarrow_version']}.dist-info/licenses"
        for notice in ("LICENSE.txt", "NOTICE.txt"):
            if not (wheel_licenses / notice).is_file():
                raise ValueError(f"Missing PyArrow wheel notice: {notice}")
        (runtime / ".arkflow-bundled-runtime").write_text(MARKER)
        shutil.move(runtime, dest)
    verify_layout(dest, target)
    subprocess.run(
        [dest / "bin/python3", "-I", "-c",
         "import pathlib,sys,pyarrow as pa; "
         "assert pathlib.Path(sys.prefix).resolve()==pathlib.Path(sys.argv[1]).resolve(); "
         "assert pathlib.Path(pa.__file__).resolve().is_relative_to(pathlib.Path(sys.prefix).resolve()); "
         "assert pa.__version__==sys.argv[2]; "
         "assert pa.record_batch([pa.array([2])],names=['v']).num_rows==1",
         dest, LOCK["pyarrow_version"]],
        env=python_env(), check=True,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("target", choices=LOCK["targets"])
    parser.add_argument("dest", type=Path)
    parser.add_argument("--pyo3-config", type=Path)
    args = parser.parse_args()
    runtime = args.dest.resolve()
    stage(args.target, runtime)
    if args.pyo3_config:
        write_pyo3_config(runtime, args.target, args.pyo3_config.resolve())
