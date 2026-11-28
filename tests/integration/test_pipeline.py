import subprocess
import sys

import pytest

from tests.integration.conftest import ROOT

pytestmark = pytest.mark.integration


@pytest.mark.parametrize("script", ["scripts.validator_check", "scripts.detector_check"])
def test_end_to_end_scenarios(pipeline, script):
    result = subprocess.run([sys.executable, "-m", script], cwd=ROOT, capture_output=True, text=True, timeout=240)
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-1500:]
    assert "PASS" in result.stdout