import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))
sys.path.insert(0, os.path.join(ROOT, "local"))


@pytest.fixture(scope="session")
def spark():
    from run_local import get_spark

    s = get_spark()
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()
