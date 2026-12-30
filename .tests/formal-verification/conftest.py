import importlib.util
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

# Reuse the canonical ssh_tools autouse fixture and helpers from .tests/tests/conftest.py.
_spec = importlib.util.spec_from_file_location(
    "dot_tests_conftest", REPO_ROOT / ".tests" / "tests" / "conftest.py"
)
_shared = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_shared)

SshTools = _shared.SshTools
ssh_tools = _shared.ssh_tools
tmp_data_dir = _shared.tmp_data_dir
