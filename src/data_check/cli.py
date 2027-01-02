"""명령줄. 종료 코드 0은 통과, 1은 문제를 찾음, 2는 확인하지 못함."""

from __future__ import annotations

import argparse
import json
import math
import os
import re
import sys
from collections.abc import Sequence
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb

from data_check import compare as comparing
from data_check import rewind as rewinding
from data_check import stall as stalling
from data_check.errors import Undecidable
from data_check.flink import (
    manifest_writer,
    read_checkpoint_id,
    read_job,
    read_waiting_manifests,
    savepoint_job_id,
    unread_sink_state,
)
from data_check.kafka import check_offsets, input_after, input_between, read_offsets
from data_check.report import to_markdown
from data_check.sources import load_iceberg

_EXIT = {
    "pass": 0,
    "safe": 0,
    "committing": 0,
    "idle": 0,
    "stalled": 1,
    "fail": 1,
    "unsafe": 1,
    "rollback_first": 1,
    "undecidable": 2,
}
_UNITS = {"s": 1, "m": 60, "h": 3600, "d": 86400}


def _duration(text: str) -> timedelta:
    match = re.fullmatch(r"(\d+)([smhd])", text)
    if not match:
        raise argparse.ArgumentTypeError("30s, 10m, 2h, 1d처럼 적음")
    return timedelta(seconds=int(match[1]) * _UNITS[match[2]])


def _tolerance(text: str) -> tuple[str, float]:
    column, separator, value = text.rpartition("=")
    try:
        number = float(value)
    except ValueError:
        number = math.nan
    if not separator or not column or not math.isfinite(number) or number < 0:
        raise argparse.ArgumentTypeError("열=오차로 적음(예: amount=0.01)")
    return column, number


def _job_id(text: str) -> str:
    # 짧게 받으면 다른 작업의 id도 앞부분이 맞을 수 있음
    if not re.fullmatch(r"[0-9a-fA-F]{32}", text):
        raise argparse.ArgumentTypeError("job id는 32자리 16진수")
    return text.lower()


def _time(text: str) -> datetime:
    try:
        value = datetime.fromisoformat(text)
    except ValueError:
        value = datetime.min
    if value.tzinfo is None:
        raise argparse.ArgumentTypeError("시간대까지 적음(예: 2026-01-02T03:04:05+09:00)")
    return value


def _positive(text: str) -> int:
    if not text.isdigit():
        raise argparse.ArgumentTypeError("0 이상의 정수로 적음")
    return int(text)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="data-check", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    compare = commands.add_parser("compare", help="두 표를 키로 맞춰 비교함")
    source = (
        "iceberg:카탈로그.네임스페이스.표[@스냅샷·태그·브랜치], postgres:환경변수/스키마.표, parquet:경로"
    )
    compare.add_argument("--left", required=True, help=f"기준 표. {source}")
    compare.add_argument("--right", required=True, help="확인할 표. 적는 법은 --left와 같음")
    compare.add_argument("--key", action="append", required=True, help="행을 맞출 열. 여러 번 적을 수 있음")
    compare.add_argument("--ignore", action="append", default=[], help="비교하지 않을 열(예: 적재 시각)")
    compare.add_argument("--tolerance", action="append", default=[], type=_tolerance, metavar="열=오차")
    compare.add_argument("--where", help="양쪽에 똑같이 거는 조건(DuckDB SQL)")
    compare.add_argument("--lag-column", help="아직 도착하지 않은 행을 가릴 갱신 시각 열")
    compare.add_argument("--lag", type=_duration, help="도착을 기다려 줄 시간(예: 10m)")
    compare.add_argument("--samples", type=_positive, default=10, help="종류마다 보일 키 수(기본 10)")
    compare.add_argument(
        "--show-values", action="store_true", help="달라진 값도 보임. 개인 정보가 나올 수 있음"
    )
    compare.add_argument("--memory-limit", help="메모리 상한(예: 4GB). 넘으면 디스크를 씀")

    rewind = commands.add_parser("rewind", help="Flink를 savepoint로 되돌려도 되는지 진단함")
    rewind.add_argument("--table", required=True, help="카탈로그.네임스페이스.표")
    rewind.add_argument("--branch", default="main")
    rewind.add_argument("--operator-id", help="표에 쓰는 Flink 작업이 여럿일 때 고를 operator id")
    rewind.add_argument(
        "--job-id", type=_job_id, help="savepoint를 만든 작업의 job id. savepoint 폴더 이름으로 모를 때 줌"
    )
    point = rewind.add_mutually_exclusive_group(required=True)
    point.add_argument("--savepoint", help="savepoint 폴더나 _metadata 파일")
    point.add_argument("--checkpoint-id", type=_positive, help="savepoint의 checkpoint 번호")
    rewind.add_argument(
        "--savepoint-time", type=_time, help="savepoint를 시작한 시각(예: 2026-01-02T03:04:05+09:00)"
    )
    rewind.add_argument(
        "--independent-writers",
        action="store_true",
        help="이 표에 쓰는 다른 작업이 되돌릴 작업과 다른 데이터를 쓴다고 확인함",
    )
    kafka = rewind.add_mutually_exclusive_group(required=True)
    kafka.add_argument("--kafka-offsets", help='savepoint의 위치 JSON({"토픽": {"0": 123}})')
    kafka.add_argument("--skip-kafka", action="store_true", help="Kafka 보존 확인을 건너뜀. 결과에 남음")
    rewind.add_argument("--kafka-bootstrap", help="Kafka 주소. --kafka-offsets와 함께 씀")

    rewind.add_argument("--kafka-config", type=Path, help="인증 등 librdkafka 설정 JSON 파일")

    stall = commands.add_parser("stall", help="작업은 도는데 표에 새 커밋이 없는 까닭을 진단함")
    stall.add_argument("--table", required=True, help="카탈로그.네임스페이스.표")
    stall.add_argument("--branch", default="main")
    stall.add_argument("--operator-id", help="표에 쓰는 Flink 작업이 여럿일 때 고를 operator id")
    where = stall.add_mutually_exclusive_group(required=True)
    where.add_argument("--flink-url", help="Flink REST 주소(예: http://jobmanager:8081)")
    where.add_argument(
        "--checkpoint-id", type=_positive, help="REST를 못 쓸 때, 마지막으로 성공한 checkpoint 번호"
    )
    stall.add_argument("--flink-headers", type=Path, help='인증 헤더 JSON 파일({"Authorization": "..."})')
    stall.add_argument("--job-id", help="Flink 작업 id. REST에 도는 작업이 하나면 없어도 됨")
    stall.add_argument(
        "--restored-checkpoint-id",
        type=_positive,
        help="--checkpoint-id와 씀. 작업을 이어받은 checkpoint 번호, 상태 없이 시작했으면 0",
    )
    stall.add_argument(
        "--writes-table",
        action="store_true",
        help="이 작업이 이 표에 쓴다고 확인함(작업 그래프에 이름이 없을 때)",
    )
    inputs = stall.add_mutually_exclusive_group(required=True)
    inputs.add_argument("--kafka-topic", action="append", help="작업이 읽는 토픽. 여러 번 적을 수 있음")
    inputs.add_argument("--kafka-offsets", help='표에 반영된 것으로 아는 위치 JSON({"토픽": {"0": 123}})')
    inputs.add_argument("--skip-kafka", action="store_true", help="입력 확인을 건너뜀. 결과에 남음")
    stall.add_argument("--kafka-bootstrap", help="Kafka 주소. --kafka-topic이나 --kafka-offsets와 함께 씀")
    stall.add_argument("--kafka-config", type=Path, help="인증 등 librdkafka 설정 JSON 파일")

    for command in (compare, rewind, stall):
        command.add_argument("--json", type=Path, help="결과 JSON을 쓸 파일")
        command.add_argument("--markdown", type=Path, help="결과 Markdown을 쓸 파일")
    return parser


def _run(arguments: argparse.Namespace) -> dict[str, Any]:
    if arguments.command == "compare":
        return comparing.compare(
            arguments.left,
            arguments.right,
            comparing.Options(
                keys=arguments.key,
                ignore=arguments.ignore,
                tolerance=dict(arguments.tolerance),
                where=arguments.where,
                lag_column=arguments.lag_column,
                lag=arguments.lag or timedelta(0),
                samples=arguments.samples,
                show_values=arguments.show_values,
                memory_limit=arguments.memory_limit,
            ),
        )
    if arguments.command == "stall":
        return _stall(arguments)
    opened = load_iceberg(arguments.table)
    waiting: dict[int, bool] | None = None
    unread: str | None = None
    carried: set[tuple[str, str, int]] = set()
    jobs = [arguments.job_id] if arguments.job_id else []
    if arguments.savepoint:
        if named := savepoint_job_id(arguments.savepoint):
            jobs.append(named)
        checkpoint_id = read_checkpoint_id(arguments.savepoint)
        places = [opened.metadata.location]
        for name in ("write.metadata.path", "flink.manifests.location"):
            if place := opened.metadata.properties.get(name):
                places.append(place)
        waiting = {}
        found = read_waiting_manifests(arguments.savepoint, places)
        unread = unread_sink_state(arguments.savepoint, found)
        for manifest, number in found.items():
            there = opened.io.new_input(manifest).exists()
            waiting[number] = waiting.get(number, True) and there
            carried.add((*manifest_writer(manifest), number))
    else:
        checkpoint_id = arguments.checkpoint_id
    problems = None
    if arguments.kafka_offsets:
        problems = check_offsets(
            arguments.kafka_bootstrap, read_offsets(arguments.kafka_offsets), arguments.kafka_config
        )
    return rewinding.diagnose(
        opened.metadata,
        arguments.table,
        checkpoint_id,
        branch=arguments.branch,
        operator_id=arguments.operator_id,
        savepoint_time=arguments.savepoint_time,
        independent_writers=arguments.independent_writers,
        waiting=waiting,
        unread=unread,
        carried=carried,
        savepoint_jobs=jobs,
        kafka_problems=problems,
    )


def _stall(arguments: argparse.Namespace) -> dict[str, Any]:
    # 표를 Flink보다 먼저 읽어야 표의 번호가 작업의 번호보다 앞서 보이는 엇갈림이 없음
    opened = load_iceberg(arguments.table)
    job = None
    if arguments.flink_url:
        job = read_job(arguments.flink_url, arguments.job_id, arguments.flink_headers)
    bootstrap, config = arguments.kafka_bootstrap, arguments.kafka_config
    find_input: stalling.FindInput | None = None
    if arguments.kafka_topic:
        topics = arguments.kafka_topic

        def find_input(after: int, before: int) -> list[str]:
            return input_between(bootstrap, topics, after, before, config)

    elif arguments.kafka_offsets:
        offsets = read_offsets(arguments.kafka_offsets)

        def find_input(after: int, before: int) -> list[str]:
            return input_after(bootstrap, offsets, config)

    return stalling.diagnose(
        opened.metadata,
        arguments.table,
        job=job,
        checkpoint_id=arguments.checkpoint_id,
        restored_id=arguments.restored_checkpoint_id,
        job_id=arguments.job_id,
        branch=arguments.branch,
        operator_id=arguments.operator_id,
        writes_table=arguments.writes_table,
        find_input=find_input,
    )


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    arguments = parser.parse_args(argv)
    if arguments.command == "compare" and bool(arguments.lag_column) != bool(arguments.lag):
        parser.error("--lag-column과 --lag는 함께 적음")
    if arguments.command == "rewind" and bool(arguments.kafka_offsets) != bool(arguments.kafka_bootstrap):
        parser.error("--kafka-offsets와 --kafka-bootstrap은 함께 적음")
    if arguments.command == "stall":
        if bool(arguments.kafka_topic or arguments.kafka_offsets) != bool(arguments.kafka_bootstrap):
            parser.error("--kafka-topic이나 --kafka-offsets는 --kafka-bootstrap과 함께 적음")
        if arguments.flink_url and arguments.restored_checkpoint_id is not None:
            parser.error("--restored-checkpoint-id는 --checkpoint-id와 씀")
        if arguments.checkpoint_id is not None and arguments.flink_headers:
            parser.error("--flink-headers는 --flink-url과 씀")
    try:
        result = _run(arguments)
    except Undecidable as error:
        result = _failed(str(error))
    except (duckdb.ConversionException, duckdb.InvalidInputException, duckdb.OutOfRangeException) as error:
        result = _failed(
            f"값을 읽거나 형을 바꾸지 못함({type(error).__name__}). 행의 값이 섞일 수 있어 자세한 글은 가림"
        )
    except duckdb.OutOfMemoryException as error:
        # DuckDB가 덧붙이는 방법(SET ...)은 이 명령에서 쓸 수 없어 첫 줄만 보임
        result = _failed(
            f"메모리나 임시 디스크가 모자라 끝내지 못함({str(error).splitlines()[0]}). "
            "--memory-limit을 늘리거나 --where로 구간을 나눔. 임시 파일은 TMPDIR에 둠"
        )
    except Exception as error:
        # 도구가 멈춘 것을 「문제를 찾음」(1)과 섞지 않음
        result = _failed(f"{type(error).__name__}: {_redact(str(error))}")
    markdown = to_markdown(result)
    sys.stdout.write(markdown)
    try:
        if arguments.json:
            arguments.json.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
        if arguments.markdown:
            arguments.markdown.write_text(markdown)
    except OSError as error:
        sys.stderr.write(f"결과 파일을 쓰지 못함: {error}\n")
        return _EXIT["undecidable"]
    return _EXIT[result["verdict"]]


def _failed(reason: str) -> dict[str, Any]:
    return {"schema": "data-check.error/v1", "verdict": "undecidable", "reasons": [reason]}


def _redact(text: str) -> str:
    """환경 변수에 든 접속 주소와 비밀값이 오류 글에 섞여 나오지 않게 가림."""
    for name, value in os.environ.items():
        if len(value) >= 6 and re.search(r"KEY|SECRET|TOKEN|PASSW|DSN|URL|URI|CREDENTIAL", name, re.I):
            text = text.replace(value, f"[{name}]")
    text = re.sub(r"(://[^/\s:@]*:)[^@\s]+@", r"\1***@", text)
    return re.sub(r"(password\s*=\s*)('[^']*'|\S+)", r"\1***", text, flags=re.I)


if __name__ == "__main__":
    sys.exit(main())
