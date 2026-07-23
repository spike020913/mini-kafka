import pathlib
import subprocess
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "clients" / "python"))
sys.path.insert(0, str(ROOT / "tests"))

from cluster_util import BROKER_BIN, LocalCluster  # noqa: E402


def _ensure_stubs() -> str | None:
    """Returns a skip reason, or None if integration tests can run."""
    if not BROKER_BIN.exists():
        return f"broker binary not built ({BROKER_BIN}); run scripts/build.sh"
    try:
        import grpc  # noqa: F401
    except ImportError:
        return "grpcio not installed (pip install -r requirements.txt)"
    try:
        from minikafka.gen import pb  # noqa: F401
    except ImportError:
        r = subprocess.run(["bash", str(ROOT / "scripts" / "gen_python.sh")],
                           capture_output=True)
        if r.returncode != 0:
            return f"stub generation failed: {r.stderr.decode()[:200]}"
        from minikafka.gen import pb  # noqa: F401
    return None


@pytest.fixture(scope="session")
def integration():
    reason = _ensure_stubs()
    if reason:
        pytest.skip(reason)


@pytest.fixture(scope="module")
def cluster(integration, tmp_path_factory):
    """Shared 3-broker cluster (tests must use unique topics/groups)."""
    c = LocalCluster(tmp_path_factory.mktemp("mkc"), n=3)
    try:
        c.wait_ready()
        yield c
    finally:
        c.stop()


@pytest.fixture
def fresh_cluster(integration, tmp_path):
    """Private 3-broker cluster for destructive (failover) tests."""
    c = LocalCluster(tmp_path / "mkc", n=3)
    try:
        c.wait_ready()
        yield c
    finally:
        c.stop()
