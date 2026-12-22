"""Helpers the test modules share: where the job code is, and a stand-in for psycopg."""
import sys
import types
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
JOBS_DIR = PROJECT_ROOT / "jobs"


def add_jobs_to_path() -> None:
    """Make the job modules importable. Works on the host and in the container, where the project
    folder is /opt/kloudkart."""
    if str(JOBS_DIR) not in sys.path:
        sys.path.insert(0, str(JOBS_DIR))


def stub_psycopg() -> None:
    """baseline_poller imports psycopg at the top but its cleaning rules never use it, so the rule tests
    run without the driver installed."""
    sys.modules.setdefault("psycopg", types.ModuleType("psycopg"))
