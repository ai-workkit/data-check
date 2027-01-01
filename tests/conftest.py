import os
import shutil
import socket
import subprocess
from collections.abc import Iterator
from pathlib import Path

import pytest
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.utils.config import Config


@pytest.fixture
def lake(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Catalog:
    """실제 Iceberg 표를 만드는 로컬 카탈로그. 명령줄도 같은 이름 lake로 엶."""
    monkeypatch.setenv("PYICEBERG_CATALOG__LAKE__TYPE", "sql")
    monkeypatch.setenv("PYICEBERG_CATALOG__LAKE__URI", f"sqlite:///{tmp_path}/catalog.db")
    monkeypatch.setenv("PYICEBERG_CATALOG__LAKE__WAREHOUSE", f"file://{tmp_path}/warehouse")
    # pyiceberg는 불러올 때 환경 변수를 한 번만 읽음
    monkeypatch.setattr("pyiceberg.catalog._ENV_CONFIG", Config())
    catalog = load_catalog("lake")
    catalog.create_namespace("shop")
    return catalog


def _postgres_bin() -> Path | None:
    # libpq만 설치한 곳에는 initdb가 있어도 서버가 없음
    found = shutil.which("postgres")
    if found:
        return Path(found).resolve().parent
    installed = sorted(Path("/usr/lib/postgresql").glob("*/bin"))
    return installed[-1] if installed else None


@pytest.fixture(scope="session")
def postgres(tmp_path_factory: pytest.TempPathFactory) -> Iterator[str]:
    """시험용 Postgres를 임시 폴더에 띄우고 접속 주소를 냄."""
    binaries = _postgres_bin()
    if binaries is None:
        if os.environ.get("CI"):
            pytest.fail("CI에 Postgres가 없음")
        pytest.skip("Postgres가 설치돼 있지 않음")
    # 유닉스 소켓 경로는 길이 제한이 있어 TCP만 씀
    data = tmp_path_factory.mktemp("pg") / "data"
    run = lambda *command: subprocess.run([str(c) for c in command], check=True, capture_output=True)  # noqa: E731
    password = data.parent / "password"
    password.write_text("secret-pass")
    run(binaries / "initdb", "-D", data, "-U", "tester", "-A", "scram-sha-256", f"--pwfile={password}")
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    options = f"-p {port} -c listen_addresses=127.0.0.1 -c unix_socket_directories="
    run(binaries / "pg_ctl", "-D", data, "-o", options, "-l", data.parent / "log", "-w", "start")
    try:
        yield f"postgresql://tester:secret-pass@127.0.0.1:{port}/postgres"
    finally:
        run(binaries / "pg_ctl", "-D", data, "-m", "immediate", "stop")
