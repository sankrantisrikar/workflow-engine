"""Start the demo program for the browser tests and the recording."""
from __future__ import annotations

import subprocess
from contextlib import contextmanager
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
READY = "body[data-ready=yes]"


@contextmanager
def running_demo():
    """Yield the page's address. The program opens its port before it prints the address."""
    binary = ROOT / "bin" / "workflow"
    subprocess.run(["go", "build", "-o", str(binary), "./cmd/workflow"], cwd=ROOT, check=True)
    process = subprocess.Popen([str(binary), "demo", "-open=false"], cwd=ROOT, stdout=subprocess.PIPE, text=True)
    try:
        line = process.stdout.readline()
        if "http://" not in line:
            raise RuntimeError(f"the demo did not start: {line!r}")
        yield line.split()[-1]
    finally:
        process.terminate()
        process.wait(timeout=10)
