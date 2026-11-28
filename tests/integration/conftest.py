import os
import subprocess
import sys
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(scope="session")
def pipeline():
    """Initialise topics et schémas, puis lance validator et detector en sous-processus."""
    subprocess.run([sys.executable, "-m", "scripts.init_infra"], cwd=ROOT, check=True, timeout=180)

    env = {**os.environ, "INSTANCE_ID": "ci", "METRICS_PORT": "0"}
    procs = [subprocess.Popen([sys.executable, "-m", module], cwd=ROOT, env=env)
             for module in ("validator.main", "detector.main")]
    time.sleep(20)
    try:
        yield procs
    finally:
        for proc in procs:
            proc.terminate()
        for proc in procs:
            try:
                proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                proc.kill()