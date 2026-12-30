"""Flink의 checkpoint·savepoint 파일과 REST API를 읽음. 읽기만 함."""

from __future__ import annotations

import json
import re
import struct
import urllib.error
import urllib.request
from collections.abc import Iterable
from dataclasses import dataclass
from email.message import Message
from pathlib import Path
from typing import IO, Any
from urllib.parse import urlsplit

from data_check.errors import Undecidable

# Flink의 Checkpoints 클래스가 쓰는 앞부분: 매직(int), 형식 판(int), checkpoint 번호(long). 빅엔디언
_MAGIC = 0x4960672D
_HEADER = struct.Struct(">Iiq")
# checkpoint를 켜지 않은 작업의 간격. CheckpointCoordinatorConfiguration.DISABLED_CHECKPOINT_INTERVAL
_DISABLED_INTERVAL = 2**63 - 1
# 1판은 1.2 이전이라 번호 뒤의 꼴이 다르고, 7판부터는 아직 확인하지 않음
_VERSIONS = range(2, 7)


def _metadata_file(path: str) -> Path:
    file = Path(path.removeprefix("file://"))
    return file / "_metadata" if file.is_dir() else file


def read_waiting_manifests(path: str, folders: Iterable[str]) -> dict[str, int]:
    """savepoint가 품은, 아직 표에 커밋되지 않은 manifest의 경로와 checkpoint 번호.

    Iceberg의 두 sink는 manifest 경로를 상태에 글자 그대로 적고 파일 이름에 번호를 넣음
    (jobId-operatorId-subtask-attempt-checkpointId-count.avro). 상태가 작으면 `_metadata` 안에 있음.
    """
    file = _metadata_file(path)
    try:
        content = file.read_bytes()
    except OSError as error:
        raise Undecidable(f"savepoint를 읽지 못함: {file} ({error.strerror})") from error
    found = {}
    for folder in folders:
        pattern = re.escape(folder.rstrip("/").encode()) + rb"/[^\x00-\x1f]*?-\d{5}-\d+-(\d+)-\d{5}\.avro"
        for match in re.finditer(pattern, content):
            found[match[0].decode(errors="replace")] = int(match[1])
    return found


def savepoint_job_id(path: str) -> str | None:
    """폴더 이름에서 savepoint를 만든 작업의 job id(또는 앞 6자리)를 읽음. 알 수 없으면 None.

    Flink의 savepoint 폴더는 `savepoint-<job id 앞 6자리>-<임의값>`, 남겨 둔 checkpoint는 `<job id>/chk-N`.
    Flink Kubernetes Operator 옛 판(1.4, 1.7)의 FlinkSessionJob은 id 앞 8자리가 늘 00000000이나 ffffffff라
    그 앞 6자리로는 작업을 가르지 못함.
    """
    folder = _metadata_file(path).resolve().parent
    if found := re.fullmatch(r"savepoint-([0-9a-f]{6})-[0-9a-f]+", folder.name):
        return None if found[1] in ("000000", "ffffff") else found[1]
    if re.fullmatch(r"chk-\d+", folder.name) and re.fullmatch(r"[0-9a-f]{32}", folder.parent.name):
        return folder.parent.name
    return None


def manifest_writer(manifest: str) -> tuple[str, str]:
    """manifest 파일 이름 앞의 Flink job id와 operator id."""
    job_id, _, operator_id = manifest.rsplit("/", 1)[-1].rsplit("-", 4)[0].partition("-")
    return job_id, operator_id


def read_checkpoint_id(path: str) -> int:
    """`_metadata` 파일이나 그 파일이 든 폴더에서 checkpoint 번호를 읽음."""
    if "://" in path and not path.startswith("file://"):
        raise Undecidable(f"원격 savepoint는 직접 읽지 못함: {path}. _metadata를 내려받거나 번호를 적음")
    file = _metadata_file(path)
    try:
        with file.open("rb") as stream:
            header = stream.read(_HEADER.size)
    except OSError as error:
        raise Undecidable(f"savepoint를 읽지 못함: {file} ({error.strerror})") from error
    if len(header) < _HEADER.size:
        raise Undecidable(f"savepoint 정보가 잘려 있음: {file}")
    magic, version, checkpoint_id = _HEADER.unpack(header)
    if magic != _MAGIC:
        raise Undecidable(f"Flink savepoint 정보가 아님: {file}")
    if version not in _VERSIONS:
        raise Undecidable(f"모르는 savepoint 형식 {version}판: {file}")
    if checkpoint_id < 0:
        raise Undecidable(f"savepoint의 checkpoint 번호가 음수임: {checkpoint_id}")
    return int(checkpoint_id)


@dataclass(frozen=True)
class Job:
    """실행 중인 작업에서 커밋 진단에 쓰는 것. 시각은 모두 epoch 밀리초."""

    job_id: str
    state: str
    started_ms: int
    now_ms: int
    # 작업 그래프의 operator 이름. 어느 표에 어떤 sink로 쓰는지 가림
    operators: str
    # checkpoint를 켜지 않은 작업이면 None
    interval_ms: int | None
    timeout_ms: int
    latest_id: int | None
    latest_ms: int | None
    restored_id: int | None
    restored_ms: int | None
    failed: int
    # (시각, 예외 이름, stack trace). stack trace는 판정에만 쓰고 결과에 내보내지 않음
    errors: tuple[tuple[int, str, str], ...]
    # checkpoint 사이에 두는 최소 시간. REST에서 읽지 못하면 None
    min_pause_ms: int | None = None


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """인증 헤더가 다른 곳으로 따라가지 않게 넘겨주기를 따르지 않음."""

    def redirect_request(
        self,
        req: urllib.request.Request,
        fp: IO[bytes],
        code: int,
        msg: str,
        headers: Message,
        newurl: str,
    ) -> None:
        return None


def _headers(path: Path | None) -> dict[str, str]:
    if path is None:
        return {}
    try:
        headers = json.loads(path.read_text())
    except (OSError, ValueError) as error:
        # 토큰이 든 파일이라 내용은 옮기지 않음
        raise Undecidable(f"Flink 헤더 파일을 읽지 못함: {path} ({type(error).__name__})") from None
    if not isinstance(headers, dict) or not all(isinstance(v, str) for v in headers.values()):
        raise Undecidable(f"Flink 헤더 파일은 이름과 글자 값의 묶음이어야 함: {path}")
    return headers


class _Rest:
    def __init__(self, url: str, headers: Path | None) -> None:
        parsed = urlsplit(url)
        if parsed.scheme not in ("http", "https") or not parsed.netloc or "@" in parsed.netloc:
            raise Undecidable("Flink 주소는 http(s)://호스트:포트 꼴로 적음. 인증은 --flink-headers로 줌")
        self._url = url.rstrip("/")
        self._headers = _headers(headers)
        self._opener = urllib.request.build_opener(_NoRedirect)

    def get(self, path: str, *, missing_ok: bool = False) -> Any:
        """GET만 함. 주소에는 비밀이 들 수 있어 오류 글에는 경로만 남김."""
        request = urllib.request.Request(self._url + path, headers=self._headers)  # noqa: S310
        try:
            with self._opener.open(request, timeout=30) as response:
                return json.load(response)
        except urllib.error.HTTPError as error:
            if missing_ok and error.code == 404:
                return None
            raise Undecidable(f"Flink REST {path}: HTTP {error.code}") from None
        except (OSError, ValueError) as error:
            raise Undecidable(f"Flink REST {path}: {type(error).__name__}") from None


def _pick_job(rest: _Rest, job_id: str | None) -> str:
    if job_id is not None:
        if not re.fullmatch(r"[0-9a-f]{32}", job_id):
            raise Undecidable(f"Flink job id는 16진수 32자리임: {job_id}")
        return job_id
    finished = {"FINISHED", "CANCELED", "FAILED"}
    active = [j for j in rest.get("/jobs/overview")["jobs"] if j["state"] not in finished]
    if len(active) != 1:
        found = [f"{j['jid']}({j['name']})" for j in active]
        raise Undecidable(f"실행 중인 작업이 하나가 아님. --job-id로 고름: {found}")
    return str(active[0]["jid"])


def read_job(url: str, job_id: str | None = None, headers: Path | None = None) -> Job:
    """REST API에서 작업 상태, checkpoint, 최근 예외를 읽음."""
    rest = _Rest(url, headers)
    picked = _pick_job(rest, job_id)
    try:
        detail = rest.get(f"/jobs/{picked}")
        # checkpoint를 켜지 않은 작업은 간격이 아주 큰 값이거나 404
        config = rest.get(f"/jobs/{picked}/checkpoints/config", missing_ok=True)
        if config and int(config["interval"]) >= _DISABLED_INTERVAL:
            config = None
        stats = rest.get(f"/jobs/{picked}/checkpoints", missing_ok=True) if config else None
        history = rest.get(f"/jobs/{picked}/exceptions?maxExceptions=20")
        latest = (stats or {}).get("latest") or {}
        completed, restored = latest.get("completed") or {}, latest.get("restored") or {}
        names = [v["name"] for v in detail["vertices"]]
        names += [n.get("description", "") for n in (detail.get("plan") or {}).get("nodes", [])]
        errors = []
        for entry in (history.get("exceptionHistory") or {}).get("entries", []):
            group = [entry, *entry.get("concurrentExceptions", [])]
            trace = "\n".join(str(e.get("stacktrace", "")) for e in group)
            errors.append((int(entry["timestamp"]), str(entry.get("exceptionName", "")), trace))
        return Job(
            job_id=picked,
            state=str(detail["state"]),
            started_ms=int(detail["start-time"]),
            now_ms=int(detail["now"]),
            operators="\n".join(names),
            interval_ms=int(config["interval"]) if config else None,
            timeout_ms=int(config["timeout"]) if config else 0,
            latest_id=int(completed["id"]) if completed else None,
            latest_ms=int(completed["latest_ack_timestamp"]) if completed else None,
            restored_id=int(restored["id"]) if restored else None,
            restored_ms=int(restored["restore_timestamp"]) if restored else None,
            failed=int(((stats or {}).get("counts") or {}).get("failed", 0)),
            errors=tuple(errors),
            min_pause_ms=int(config["min_pause"]) if config and "min_pause" in config else None,
        )
    except (KeyError, TypeError, AttributeError, ValueError) as error:
        # 오류 글에는 응답의 값이 섞일 수 있어 종류만 남김
        raise Undecidable(f"Flink REST 응답의 꼴이 다름({type(error).__name__})") from None
