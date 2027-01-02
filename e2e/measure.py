"""큰 표에서 `compare`의 시간, 최대 메모리, 임시 디스크를 잼. Docker 없이 로컬 파일로 돌림.

    uv run python e2e/measure.py --rows 10000000 --memory-limit 1GB --memory-limit 512MB

id, 32자 글자, DECIMAL, 시각, 상태의 다섯 열을 만듦. 오른쪽은 10만 행마다 한 행이 없고 한 행의 값이 다름.
찾은 차이가 만든 것과 다르면 1로 끝남. 만든 파일은 끝나면 지움. 1천만 행에 디스크가 3.5GB쯤 필요함.
"""

import argparse
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

import duckdb

EVERY = 100_000
# 자식이 쓴 최대 메모리는 그 자식만 기다린 프로세스에서 읽어야 앞 실행과 섞이지 않음
CHILD = """
import resource, subprocess, sys
code = subprocess.run(sys.argv[1:], stdout=subprocess.DEVNULL).returncode
peak = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
print(code, peak if sys.platform == "darwin" else peak * 1024)
"""


def make(path: Path, rows: int, where: str, more: str) -> None:
    duckdb.sql(
        f"""
        COPY (
            SELECT i AS id, md5(i::VARCHAR) AS customer,
                (i * 7919 % 1000003)::DECIMAL(18, 2) + CASE WHEN {more} THEN 1 ELSE 0 END AS amount,
                TIMESTAMP '2026-01-01' + INTERVAL (i) SECOND AS updated_at,
                CASE i % 3 WHEN 0 THEN 'paid' WHEN 1 THEN 'open' ELSE 'void' END AS status
            FROM range({rows}) t(i) WHERE {where}
        ) TO '{path}' (FORMAT parquet)
        """
    )


def used(folder: Path) -> int:
    total = 0
    for path in folder.rglob("*"):
        try:
            total += path.stat().st_blocks * 512 if path.is_file() else 0
        except FileNotFoundError:  # 재는 사이에 DuckDB가 지운 임시 파일
            continue
    return total


def measure(left: Path, right: Path, limit: str | None, rows: int) -> bool:
    with tempfile.TemporaryDirectory(dir=left.parent) as name:
        folder, output = Path(name), left.parent / "out.json"
        output.unlink(missing_ok=True)
        command = [
            sys.executable,
            "-c",
            "from data_check.cli import main; raise SystemExit(main())",
            "compare",
        ]
        command += ["--left", f"parquet:{left}", "--right", f"parquet:{right}", "--key", "id"]
        command += ["--json", str(output), *(["--memory-limit", limit] if limit else [])]
        peak, done = 0, threading.Event()

        def watch() -> None:
            nonlocal peak
            while not done.wait(0.05):
                peak = max(peak, used(folder))

        watcher = threading.Thread(target=watch)
        watcher.start()
        started = time.monotonic()
        try:
            child = subprocess.run(
                [sys.executable, "-c", CHILD, *command],
                env=os.environ | {"TMPDIR": name},
                stdout=subprocess.PIPE,
                text=True,
                check=True,
            )
        finally:
            seconds = time.monotonic() - started
            done.set()
            watcher.join()
    code, memory = map(int, child.stdout.split())
    found = json.loads(output.read_text()).get("differences", {})
    right_answer = code == 1 and found == {
        "missing": rows // EVERY,
        "extra": 0,
        "duplicated": 0,
        "changed": rows // EVERY,
        "ambiguous": 0,
        "pending": 0,
    }
    verdict = "맞음" if right_answer else f"틀림(종료 코드 {code}, {found})"
    print(
        f"{rows}행 상한 {limit or '없음'}: {seconds:.1f}초, 메모리 {memory / 2**20:.0f}MiB, "
        f"임시 디스크 {peak / 2**20:.0f}MiB, {verdict}",
        flush=True,
    )
    return right_answer


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--rows", type=int, default=10_000_000, help=f"왼쪽의 행 수. {EVERY}의 배수")
    parser.add_argument("--memory-limit", action="append", help="여러 번 적을 수 있음. 없으면 상한 없이 잼")
    arguments = parser.parse_args()
    if arguments.rows <= 0 or arguments.rows % EVERY:
        parser.error(f"--rows는 {EVERY}의 배수여야 함")
    with tempfile.TemporaryDirectory(prefix="data-check-measure-") as name:
        left, right = Path(name) / "l.parquet", Path(name) / "r.parquet"
        make(left, arguments.rows, "true", "false")
        make(right, arguments.rows, f"i % {EVERY} <> 7", f"i % {EVERY} = 11")
        size = (left.stat().st_size + right.stat().st_size) / 2**20
        print(f"DuckDB {duckdb.__version__}, 두 Parquet 파일 {size:.0f}MiB", flush=True)
        results = [measure(left, right, limit, arguments.rows) for limit in arguments.memory_limit or [None]]
    return 0 if all(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
