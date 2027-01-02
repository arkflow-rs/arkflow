"""Execute a real Arrow->Python->Arrow UDF using an extracted native archive."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from stage_python_runtime import LOCK, MARKER, python_env


def wait_for_result(command, workdir, env, expected, timeout=120):
    """The standalone engine is a daemon: stop it only after observing output."""
    out = workdir / "stdout.log"
    err = workdir / "stderr.log"
    with out.open("wb") as stdout, err.open("wb") as stderr:
        child = subprocess.Popen(command, cwd=workdir, env=env, stdout=stdout, stderr=stderr)
        try:
            deadline = time.monotonic() + timeout
            while True:
                lines = out.read_text(errors="replace").splitlines()
                for line in lines:
                    try:
                        if json.loads(line) == expected:
                            if child.poll() is None:
                                child.terminate()
                            if child.wait(timeout=20) != 0:
                                raise RuntimeError(f"Engine failed to shut down: {child.returncode}")
                            return
                    except json.JSONDecodeError:
                        continue
                if child.poll() is not None:
                    # Read once more because the daemon may have just exited.
                    for line in out.read_text(errors="replace").splitlines():
                        try:
                            if json.loads(line) == expected and child.returncode == 0:
                                return
                        except json.JSONDecodeError:
                            continue
                    raise RuntimeError(f"Engine exited {child.returncode} without expected output")
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"Missing expected output {expected}")
                time.sleep(0.1)
        finally:
            if child.poll() is None:
                child.kill()
                child.wait()
            print(out.read_text(errors="replace"), end="")
            print(err.read_text(errors="replace"), end="", file=sys.stderr)


def smoke(package: Path):
    runtime = package / "python"
    assert (runtime / ".arkflow-bundled-runtime").read_text() == MARKER
    source = f"""def transform(batch):
    import pathlib, sys
    import pyarrow as pa
    import pyarrow.compute as pc
    root = pathlib.Path({str(runtime)!r}).resolve()
    assert sys.flags.isolated == 1
    assert pathlib.Path(sys.prefix).resolve() == root
    assert pathlib.Path(pa.__file__).resolve().is_relative_to(root)
    assert pa.__version__ == {LOCK['pyarrow_version']!r}
    return [pa.RecordBatch.from_arrays([pc.multiply(batch.column('value'), 2)], names=['doubled'])]
"""
    config = {"streams": [{
        "id": "release-python-udf",
        "input": {"type": "memory", "messages": ['{"value":21}']},
        "pipeline": {"processors": [
            {"type": "json_to_arrow"},
            {"type": "python", "script": source, "function": "transform", "python_path": []},
        ]},
        "output": {"type": "stdout", "codec": {"type": "json"}, "append_newline": True},
    }]}
    # Run from an unrelated cwd without PYTHONHOME/PYTHONPATH/loader overrides.
    with tempfile.TemporaryDirectory() as temp:
        config_path = Path(temp) / "pipeline.yaml"
        config_path.write_text(json.dumps(config))
        # A CLI installed as a symlink must still find the extracted runtime.
        entry = Path(temp) / "arkflow"
        entry.symlink_to(package / "arkflow")
        wait_for_result(
            [entry, "--config", config_path], Path(temp),
            python_env(), {"doubled": 42},
        )


if __name__ == "__main__":
    smoke(Path(sys.argv[1]).resolve())
